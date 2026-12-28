const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-B_Qckwhs.js","part-v2-DBst0P_N.js","res-v2-CkF9toCg.css"])))=>i.map(i=>d[i]);
import{br as my}from"./part-v2-DBst0P_N.js";var gy=Object.create,Su=Object.defineProperty,vy=Object.getOwnPropertyDescriptor,by=Object.getOwnPropertyNames,ky=Object.getPrototypeOf,yy=Object.prototype.hasOwnProperty,wy=(r,o,l)=>o in r?Su(r,o,{enumerable:!0,configurable:!0,writable:!0,value:l}):r[o]=l,n7=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(o,l)=>(typeof require<"u"?require:o)[l]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),vn=(r,o)=>()=>(o||r((o={exports:{}}).exports,o),o.exports),xy=(r,o)=>{for(var l in o)Su(r,l,{get:o[l],enumerable:!0})},Ey=(r,o,l,i)=>{if(o&&typeof o=="object"||typeof o=="function")for(let u of by(o))!yy.call(r,u)&&u!==l&&Su(r,u,{get:()=>o[u],enumerable:!(i=vy(o,u))||i.enumerable});return r},ce=(r,o,l)=>(l=r!=null?gy(ky(r)):{},Ey(o||!r||!r.__esModule?Su(l,"default",{value:r,enumerable:!0}):l,r)),Na=(r,o,l)=>wy(r,typeof o!="symbol"?o+"":o,l);function Cy(r){var u;let o=r.trim().replace(/\s+/g," ");if(!o)return"未配置库房";let l=o.split(/\s*[·|｜]\s*/)[0];if(l!==o)return l;let i=o.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return i?i[1]:((u=o.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:u[1])||o}var Sy=["A楼","B楼","C楼","D楼","E楼","H楼"],Fu=["A楼","B楼","C楼","D楼","E楼","H楼","110站"];function w0(r){return r==="building_admin"||r==="professional_engineer"?Fu:r==="inventory_admin"||r==="purchase_applicant"?Sy:null}function Fy(r,o,l){let i=w0(r);return i?i.includes(o)?l===void 0?!0:Array.isArray(l)&&l.length>0&&l.length<=i.length&&l[0]===o&&new Set(l).size===l.length&&l.every(u=>i.includes(u)):!1:l===void 0&&o===null}var Dy=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],x0="/risk-inspection-dashboard/cross",Ay=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:x0,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],gu="/exhaust-valve-map",lf=Ay.map(r=>r.path),mg=new Set([...lf,gu]);function sf(r){return Array.isArray(r)&&r.length<=mg.size&&r.every(o=>typeof o=="string"&&mg.has(o))&&new Set(r).size===r.length}function By(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var Ny="/purchase-inventory-management";function _y(r){return r==="/purchase-inventory-management/apply/new"}var jy=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),gg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),Ry="/monthly-schedule",E0=[Ry,"/today-operations-panorama",x0],Oy="/construction-management",sl="/contract-management",vg="/inventory-management",bg="/operations-tools-management";function C0(r,o){let l=By(o);if(l===gu||l.startsWith(gu+"/"))return!1;if(r==="site_member")return E0.some(d=>l===d||l.startsWith(`${d}/`))||C0("guest",o);if(r==="admin")return!0;if(r==="guest"&&l.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>l===d||l.startsWith(`${d}/`))||l==="/system-configuration"||l.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return gg.has(l)||[...jy].some(d=>l===d||l.startsWith(`${d}/`));if(l===Oy)return r!=="guest";let i=gg.has(l),u=l===Ny||_y(l);return r==="editor"?!(l===sl||l.startsWith(`${sl}/`)):r==="inventory_admin"?i||l===vg||l===bg:r==="building_admin"?i||l===vg||l===bg||l==="/equipment-ledger-management"||l==="/equipment-lifecycle-dashboard"||u||l==="/training-certification-management"||l==="/risk-inspection-dashboard"||l==="/quality-assessment"||l==="/monthly-alarm-overview":r==="purchase_admin"?i||u||l===sl||l.startsWith(`${sl}/`):r==="purchase_applicant"?i||u:r==="duty_editor"?i:r==="supply_chain_admin"?i||u||l===sl||l.startsWith(`${sl}/`):i}function S0(r,o){return r==="site_member"&&(o==null?void 0:o.site_member)===void 0?[...new Set([...S0("guest",o),...E0])]:r==="admin"?[...lf]:((o==null?void 0:o[r])??lf.filter(l=>C0(r,l))).filter(l=>l!==gu)}var ul=["read","export","refresh"],Jr=["read","create","update","delete","export","refresh"],kf=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:Jr},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[...Jr,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[...Jr,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[...Jr,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:ul},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...ul,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:ul},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:ul},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:ul},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[...Jr,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[...Jr,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[...Jr,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:ul},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[...Jr,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:Jr},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:Jr},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:Jr},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[...Jr,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function Ta(r){return kf.find(o=>o.id===r)}function uf(r,o){return r===null||Array.isArray(r)&&r.length>0&&r.length<=o.length&&r.every(l=>typeof l=="string"&&o.includes(l))&&new Set(r).size===r.length}function Du(r){if(!Array.isArray(r)||r.length>100)return!1;let o=new Set;return r.every(l=>{if(!l||typeof l!="object"||Array.isArray(l)||Object.keys(l).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof l.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(l.id)||o.has(l.id)||!["allow","deny"].includes(l.effect))return!1;o.add(l.id);let i=kf.find(u=>u.id===l.module);return!!i&&Array.isArray(l.actions)&&l.actions.length>0&&l.actions.length<=i.actions.length&&l.actions.every(u=>typeof u=="string"&&i.actions.includes(u))&&new Set(l.actions).size===l.actions.length&&uf(l.buildings,Fu)&&uf(l.specialties,zi)&&(i.scoped||l.buildings===null&&l.specialties===null)})}function La(r){let o=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(l=>typeof l=="string"?l.trim().replace(/^([abcdeh])楼$/i,(i,u)=>`${u.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return o.length&&o.every(l=>Fu.includes(l))?[...new Set(o)]:[]}function po(r){let o=A0(r),l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return o.length&&o.length===l.length?o:[]}function vl(r,o){if(r.module!==o.module||!r.actions.includes(o.action))return!1;let l=La(o.building),i=po(o.specialty);return(r.buildings===null||l.length>0&&l.every(u=>r.buildings.includes(u)))&&(r.specialties===null||i.length>0&&i.every(u=>r.specialties.includes(u)))}function yf(r,o){if(r.effect!=="deny"||r.module!==o.module||!r.actions.includes(o.action))return!1;let l=La(o.building),i=po(o.specialty);return(r.buildings===null||!l.length||l.some(u=>r.buildings.includes(u)))&&(r.specialties===null||!i.length||i.some(u=>r.specialties.includes(u)))}function _i(r,o){if(r.role==="admin")return!0;if(o.module==="file_publication_table")return!1;if(o.module==="file_publication")return o.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(o.module==="organization_profile")return r.role==="editor";if(o.module==="personnel_time_insights")return!1;if(o.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(o.module==="change_requests")return o.action==="create"&&r.role!=="site_member";if(o.module==="personality"&&o.action==="create")return r.role!=="site_member";if(o.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(o.module==="change_management"&&o.action==="delete")return["editor","duty_editor"].includes(r.role);if(o.module==="personnel_schedule")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="non_duty_schedule")return r.role==="editor"||o.action==="read"&&r.role==="site_member";if(o.module==="schedule_diagnostics")return r.role==="editor";if(o.module==="attendance")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="schedule_assignments"&&o.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let l=Ta(o.module);if(!l)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(o.module))return o.action==="read"?S0(r.role).includes(l.page):o.action==="create"&&["leave_requests","overtime_requests"].includes(o.module)?!0:o.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&o.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(o.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!l.scoped)return!0;let u=po(o.specialty);if(!u.length||!u.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=La(o.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let i=["purchase","inventory","stocktake","contracts","tools"].includes(o.module);if(r.role==="editor")return o.module!=="contracts"&&(o.module==="purchase"&&o.action==="delete"||!["delete","approve","order"].includes(o.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return i;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(o.action))return!1;let u=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=La(o.building);return u.includes(o.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function zy(r,o){return wf(r,o,!1)}function Py(r){let o=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),l=(o.personalRules===void 0||Du(o.personalRules))&&(!o.effectiveAuthorization||xf(o.effectiveAuthorization,o.role==="admin"));return i=>l?wf(o,i,!0):{allowed:!1,source:"none"}}function wf(r,o,l){let i=kf.find(v=>v.id===o.module);if(!i||!i.actions.includes(o.action)||!l&&r.personalRules!==void 0&&!Du(r.personalRules))return{allowed:!1,source:"none"};if(o.module==="inventory"&&o.action==="borrow"){let v=r.effectiveAuthorization;if(v&&!l&&!xf(v,r.role==="admin"))return{allowed:!1,source:"none"};let m=(v?[...v.overrides.rules,...v.baseline.rules,...(v.baseline.grantSnapshots||[]).flatMap(N=>[...N.baseline.rules,...N.overrides.rules,...(N.overrideLayers||[]).flatMap(I=>I.rules)])]:r.personalRules||[]).filter(N=>N.module==="inventory"&&N.actions.includes("borrow")),y=La(o.building),k=po(o.specialty);if(m.length&&y.length&&k.length&&y.length*k.length>1){let N=y.flatMap(I=>k.map(x=>wf(r,{...o,building:I,specialty:x},!0)));return N.find(I=>!I.allowed)||N[0]}m.some(N=>vl(N,o)||yf(N,o))||(o={...o,action:"create"})}if(r.effectiveAuthorization)return Ty(r,o,l);let u=r.personalRules||[],d=u.filter(v=>vl(v,o)),f=La(o.building),h=po(o.specialty);if(i.scoped&&u.some(v=>v.module===o.module&&v.actions.includes(o.action)&&(v.buildings!==null&&!f.length||v.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let b=i.scoped&&f.length&&h.length?f.flatMap(v=>h.map(m=>({...o,building:v,specialty:m}))):[o];return b.some(v=>u.some(m=>m.effect==="deny"&&vl(m,v)))?{allowed:!1,source:"deny"}:b.every(v=>_i(r,v)||u.some(m=>m.effect==="allow"&&vl(m,v)))?{allowed:!0,source:d.some(v=>v.effect==="allow")||!_i(r,o)?"allow":"role"}:{allowed:!1,source:"none"}}function Ty(r,o,l=!1){let i=r.effectiveAuthorization,u=Ta(o.module);if(!l&&!xf(i,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=La(o.building),f=po(o.specialty),h=i.baseline.grantSnapshots||[],b=(u.scoped&&d.length&&f.length?d.flatMap(v=>f.map(m=>({...o,building:v,specialty:m}))):[o]).map(v=>{let m=yg(i.overrides,v,r,i.baseline);if(m)return m;let y=[wg(i.baseline,r,v),...h.map(k=>{let N={...r,purchaseBuilding:k.scope.building,buildings:k.scope.buildings,specialties:k.scope.specialties};for(let I of[...k.overrideLayers||[]].reverse().concat([k.overrides])){let x=yg(I,v,N,k.baseline);if(x)return x}return wg(k.baseline,N,v)})];return y.find(k=>k.allowed)||y.find(k=>k.source==="deny")||{allowed:!1,source:"none"}});return b.some(v=>!v.allowed)?{allowed:!1,source:b.some(v=>v.source==="deny")?"deny":"none"}:{allowed:!0,source:b.some(v=>v.source==="allow")?"allow":"role"}}function kg(r,o){return!!r&&Du(r.rules)&&sf(r.pages)&&(r.nativeRole===null||Dy.includes(r.nativeRole))&&(o||r.nativeRole!=="admin")}function Md(r){return!!r&&Du(r.rules)&&sf(r.allowPages)&&sf(r.denyPages)}function xf(r,o=!1){if(!r||!["follow","independent"].includes(r.mode)||!kg(r.baseline,o)||!Md(r.overrides))return!1;let l=r.baseline.grantSnapshots;return l===void 0||Array.isArray(l)&&l.length<=8&&l.every(i=>{var u;return!!i&&kg(i.baseline,o)&&!("grantSnapshots"in i.baseline)&&Md(i.overrides)&&(i.overrideLayers===void 0||Array.isArray(i.overrideLayers)&&i.overrideLayers.length<=8&&i.overrideLayers.every(Md))&&!!i.scope&&Fy(i.baseline.nativeRole||"guest",i.scope.building,i.scope.buildings)&&(i.scope.specialties===void 0||uf(i.scope.specialties,zi))&&(!["professional_admin","professional_engineer"].includes(i.baseline.nativeRole||"")||!!((u=i.scope.specialties)!=null&&u.length))})}function F0(r,o,l){let i=Ta(l.module);return l.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(l.module)?r.nativeRole!==null&&_i({...o,role:r.nativeRole},l):!i.scoped||l.module==="exhaust_valves"?!0:r.nativeRole===null?!1:D0(r,o,l)}function D0(r,o,l){if(r.nativeRole===null||!Ta(l.module).scoped)return!0;let i=o.buildings||(o.purchaseBuilding?[o.purchaseBuilding]:[]),u=La(l.building),d=po(l.specialty);return(!w0(r.nativeRole)||u.length>0&&u.every(f=>i.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=o.specialties)==null?void 0:h.includes(f)}))}function yg(r,o,l,i){let u=Ta(o.module).page,d=r.rules.filter(f=>vl(f,o));if(r.denyPages.includes(u)||r.rules.some(f=>yf(f,o)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(o.action==="read"&&r.allowPages.includes(u)&&F0(i,l,o))return{allowed:!0,source:"allow"}}function wg(r,o,l){let i=r.rules.filter(d=>vl(d,l));if(r.rules.some(d=>yf(d,l)))return{allowed:!1,source:"deny"};if(i.some(d=>d.effect==="allow")&&D0(r,o,l))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(l.module)){let d=r.nativeRole!==null&&_i({...o,role:r.nativeRole},l);return{allowed:d,source:d?"role":"none"}}let u=l.action==="read"?r.pages.includes(Ta(l.module).page)&&F0(r,o,l):r.nativeRole!==null&&_i({...o,role:r.nativeRole},l);return{allowed:u,source:u?"role":"none"}}function Ly(r,o){return My(Py(r),o)}function My(r,o){return Ta(o.module)?Ta(o.module).scoped?Fu.some(l=>zi.some(i=>r({...o,building:l,specialty:i}).allowed)):r(o).allowed:!1}var zi=["电气","暖通","弱电","消防","EHS","土建"];function A0(r){let o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],l=i=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[i]||i;return zi.filter(i=>o.some(u=>typeof u=="string"&&l(u.trim().toUpperCase())===i))}function Iy(r,o,l){if(o==="all")return!0;let i=!(r!=null&&r.trim());if(o==="unassigned")return i;let u=A0(r);return o==="own"?i||u.some(d=>l.includes(d)):u.some(d=>d===o)}function Ni(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function vu(r,o){var u,d;if(!((u=o==null?void 0:o.photos)!=null&&u.length)||o.inventory.recordId!==r.inventory.recordId||o.inventory.building!==r.inventory.building||o.inventory.specialty!==r.inventory.specialty)return r;let l=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),i=o.photos.filter(f=>!l.has(f.id));return i.length?{...r,photos:[...r.photos||[],...i]}:r}function xg(r,o){if(!r||!o||Ni(r)!==Ni(o))return r;let l=new Map(o.lines.map(d=>[d.inventory.recordId,d])),i=o.version>r.version&&o.lines.length===r.lines.length&&r.lines.every(d=>{let f=l.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty}),u=r.lines.map(d=>{let f=l.get(d.inventory.recordId);return f&&i&&f.version>=d.version?vu(f,d):vu(d,f)});return{...i?o:r,browseLines:r.browseLines,browseStatus:r.browseStatus,lines:u}}function Uy(r,o,l){let i=new Set(l.map(d=>d.recordId)),u=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return o.filter(d=>u.has(d)&&!i.has(d))}var Ef=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function $y(r){let o=new Map;for(let l of r){let i=o.get(l.error)||[];i.push(l.building),o.set(l.error,i)}return[...o].map(([l,i])=>`${i.join("、")}：${l}`).join("；")}function Eg(r,o){let[l,i]=r.split("-").map(Number);return new Date(Date.UTC(l,i-1+o,1)).toISOString().slice(0,7)}function B0(r,o=Ef()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=o?r:o}function qy(r){return Cy(r)}var Vy=new Intl.Collator("zh-CN",{numeric:!0});function Wy(r){let o=new Map;for(let i of r){let u=qy(i.inventory.location),d=o.get(u)||[];d.push(i),o.set(u,d)}let l=Vy.compare;return[...o].sort(([i],[u])=>l(i,u)).map(([i,u])=>({name:i,total:u.length,confirmed:u.filter(d=>d.status==="confirmed").length,lines:u.sort((d,f)=>l(d.inventory.location,f.inventory.location)||l(d.inventory.sku,f.inventory.sku)||l(d.inventory.recordId,f.inventory.recordId))}))}function Hy(r,o,l){let i=0,u=(o-1)*l,d=u+l;return r.flatMap(f=>{let h=Math.max(0,u-i),b=Math.min(f.lines.length,d-i);return i+=f.lines.length,b>h?[{...f,lines:f.lines.slice(h,b)}]:[]})}function N0(r,o){var l,i,u,d;return o.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((l=o.person)==null?void 0:l.recordId)!==((i=r.confirmer)==null?void 0:i.recordId)||((u=o.person)==null?void 0:u.openId)!==((d=r.confirmer)==null?void 0:d.openId)||o.note!==r.note}function cf(r,o){return o.quantityUnit===void 0?!!r.quantityReviewRequired:o.quantityUnit!==r.inventory.unit}function Qy(r,o){return r.lines.filter(l=>l.status==="draft").map(l=>{let i=o.get(`review:${r.month}:${r.building}:${l.inventory.recordId}`);if(i&&!cf(l,i)&&i.baseVersion!==void 0&&i.baseVersion!==l.version)throw new Error(`${l.inventory.name}：草稿版本已变化，请先核对该条记录`);let u=i&&!cf(l,i)?_0(i.quantity)??l.actualQuantity:l.actualQuantity,d=(i==null?void 0:i.note)??l.note;if(u!==null&&Math.abs(u-l.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${l.inventory.name}：请填写差异说明`);return{recordId:l.inventory.recordId,expectedVersion:l.version,expectedBookQuantity:l.inventory.quantity,actualQuantity:u,confirmer:i?i.person:l.confirmer,note:d}})}function _0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function j0(r){return r.actualQuantity!==null&&Math.abs(r.actualQuantity-r.inventory.quantity)>1e-6}function Ky(r,o,l){let i=l.normalize("NFKC").toLowerCase().trim().split(/\s+/).filter(Boolean);return r.filter(u=>{var h,b;if(o==="pending"&&u.status!=="draft"||o==="confirmed"&&u.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(o)){if(u.status!=="confirmed"||u.actualQuantity===null)return!1;let v=u.actualQuantity-u.inventory.quantity;if(o==="surplus"&&v<=1e-6||o==="shortage"&&v>=-1e-6||o==="matched"&&Math.abs(v)>1e-6)return!1}if(o==="difference"&&!j0(u))return!1;if(!i.length)return!0;let d=u.inventory,f=[d.name,d.sku,d.location,d.specification,d.brand,d.specialty,(h=u.confirmer)==null?void 0:h.name,(b=u.confirmer)==null?void 0:b.employeeNo].join(" ").normalize("NFKC").toLowerCase();return i.every(v=>f.includes(v))})}function Zt(r){var u,d,f,h,b;let o=r||{},l=(d=(u=o.response)==null?void 0:u.data)==null?void 0:d.message;if(typeof l=="string")return l;if(Array.isArray(l))return l.join("；");let i=(h=(f=o.response)==null?void 0:f.data)==null?void 0:h.detail;return typeof i=="string"&&i!=="Bad Request"?i:((b=o.response)==null?void 0:b.status)===400?"盘点请求格式未被接收，请刷新清单后重试":["ECONNABORTED","ETIMEDOUT"].includes(o.code||"")||o.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":o.message||"未能确认保存结果，请保留草稿并重试"}var Jy=vn(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.portal"),i=Symbol.for("react.fragment"),u=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),b=Symbol.for("react.forward_ref"),v=Symbol.for("react.suspense"),m=Symbol.for("react.memo"),y=Symbol.for("react.lazy"),k=Symbol.for("react.activity"),N=Symbol.iterator;function I(E){return E===null||typeof E!="object"?null:(E=N&&E[N]||E["@@iterator"],typeof E=="function"?E:null)}var x={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},J=Object.assign,A={};function R(E,L,W){this.props=E,this.context=L,this.refs=A,this.updater=W||x}R.prototype.isReactComponent={},R.prototype.setState=function(E,L){if(typeof E!="object"&&typeof E!="function"&&E!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,E,L,"setState")},R.prototype.forceUpdate=function(E){this.updater.enqueueForceUpdate(this,E,"forceUpdate")};function O(){}O.prototype=R.prototype;function H(E,L,W){this.props=E,this.context=L,this.refs=A,this.updater=W||x}var D=H.prototype=new O;D.constructor=H,J(D,R.prototype),D.isPureReactComponent=!0;var se=Array.isArray;function ie(){}var X={H:null,A:null,T:null,S:null},we=Object.prototype.hasOwnProperty;function fe(E,L,W){var te=W.ref;return{$$typeof:o,type:E,key:L,ref:te!==void 0?te:null,props:W}}function ge(E,L){return fe(E.type,L,E.props)}function De(E){return typeof E=="object"&&E!==null&&E.$$typeof===o}function Z(E){var L={"=":"=0",":":"=2"};return"$"+E.replace(/[=:]/g,function(W){return L[W]})}var pe=/\/+/g;function Se(E,L){return typeof E=="object"&&E!==null&&E.key!=null?Z(""+E.key):L.toString(36)}function q(E){switch(E.status){case"fulfilled":return E.value;case"rejected":throw E.reason;default:switch(typeof E.status=="string"?E.then(ie,ie):(E.status="pending",E.then(function(L){E.status==="pending"&&(E.status="fulfilled",E.value=L)},function(L){E.status==="pending"&&(E.status="rejected",E.reason=L)})),E.status){case"fulfilled":return E.value;case"rejected":throw E.reason}}throw E}function V(E,L,W,te,ne){var ee=typeof E;(ee==="undefined"||ee==="boolean")&&(E=null);var xe=!1;if(E===null)xe=!0;else switch(ee){case"bigint":case"string":case"number":xe=!0;break;case"object":switch(E.$$typeof){case o:case l:xe=!0;break;case y:return xe=E._init,V(xe(E._payload),L,W,te,ne)}}if(xe)return ne=ne(E),xe=te===""?"."+Se(E,0):te,se(ne)?(W="",xe!=null&&(W=xe.replace(pe,"$&/")+"/"),V(ne,L,W,"",function(Be){return Be})):ne!=null&&(De(ne)&&(ne=ge(ne,W+(ne.key==null||E&&E.key===ne.key?"":(""+ne.key).replace(pe,"$&/")+"/")+xe)),L.push(ne)),1;xe=0;var He=te===""?".":te+":";if(se(E))for(var Ue=0;Ue<E.length;Ue++)te=E[Ue],ee=He+Se(te,Ue),xe+=V(te,L,W,ee,ne);else if(Ue=I(E),typeof Ue=="function")for(E=Ue.call(E),Ue=0;!(te=E.next()).done;)te=te.value,ee=He+Se(te,Ue++),xe+=V(te,L,W,ee,ne);else if(ee==="object"){if(typeof E.then=="function")return V(q(E),L,W,te,ne);throw L=String(E),Error("Objects are not valid as a React child (found: "+(L==="[object Object]"?"object with keys {"+Object.keys(E).join(", ")+"}":L)+"). If you meant to render a collection of children, use an array instead.")}return xe}function T(E,L,W){if(E==null)return E;var te=[],ne=0;return V(E,te,"","",function(ee){return L.call(W,ee,ne++)}),te}function ye(E){if(E._status===-1){var L=E._result;L=L(),L.then(function(W){(E._status===0||E._status===-1)&&(E._status=1,E._result=W)},function(W){(E._status===0||E._status===-1)&&(E._status=2,E._result=W)}),E._status===-1&&(E._status=0,E._result=L)}if(E._status===1)return E._result.default;throw E._result}var Ce=typeof reportError=="function"?reportError:function(E){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var L=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof E=="object"&&E!==null&&typeof E.message=="string"?String(E.message):String(E),error:E});if(!window.dispatchEvent(L))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",E);return}console.error(E)},G={map:T,forEach:function(E,L,W){T(E,function(){L.apply(this,arguments)},W)},count:function(E){var L=0;return T(E,function(){L++}),L},toArray:function(E){return T(E,function(L){return L})||[]},only:function(E){if(!De(E))throw Error("React.Children.only expected to receive a single React element child.");return E}};r.Activity=k,r.Children=G,r.Component=R,r.Fragment=i,r.Profiler=d,r.PureComponent=H,r.StrictMode=u,r.Suspense=v,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=X,r.__COMPILER_RUNTIME={__proto__:null,c:function(E){return X.H.useMemoCache(E)}},r.cache=function(E){return function(){return E.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(E,L,W){if(E==null)throw Error("The argument must be a React element, but you passed "+E+".");var te=J({},E.props),ne=E.key;if(L!=null)for(ee in L.key!==void 0&&(ne=""+L.key),L)!we.call(L,ee)||ee==="key"||ee==="__self"||ee==="__source"||ee==="ref"&&L.ref===void 0||(te[ee]=L[ee]);var ee=arguments.length-2;if(ee===1)te.children=W;else if(1<ee){for(var xe=Array(ee),He=0;He<ee;He++)xe[He]=arguments[He+2];te.children=xe}return fe(E.type,ne,te)},r.createContext=function(E){return E={$$typeof:h,_currentValue:E,_currentValue2:E,_threadCount:0,Provider:null,Consumer:null},E.Provider=E,E.Consumer={$$typeof:f,_context:E},E},r.createElement=function(E,L,W){var te,ne={},ee=null;if(L!=null)for(te in L.key!==void 0&&(ee=""+L.key),L)we.call(L,te)&&te!=="key"&&te!=="__self"&&te!=="__source"&&(ne[te]=L[te]);var xe=arguments.length-2;if(xe===1)ne.children=W;else if(1<xe){for(var He=Array(xe),Ue=0;Ue<xe;Ue++)He[Ue]=arguments[Ue+2];ne.children=He}if(E&&E.defaultProps)for(te in xe=E.defaultProps,xe)ne[te]===void 0&&(ne[te]=xe[te]);return fe(E,ee,ne)},r.createRef=function(){return{current:null}},r.forwardRef=function(E){return{$$typeof:b,render:E}},r.isValidElement=De,r.lazy=function(E){return{$$typeof:y,_payload:{_status:-1,_result:E},_init:ye}},r.memo=function(E,L){return{$$typeof:m,type:E,compare:L===void 0?null:L}},r.startTransition=function(E){var L=X.T,W={};X.T=W;try{var te=E(),ne=X.S;ne!==null&&ne(W,te),typeof te=="object"&&te!==null&&typeof te.then=="function"&&te.then(ie,Ce)}catch(ee){Ce(ee)}finally{L!==null&&W.types!==null&&(L.types=W.types),X.T=L}},r.unstable_useCacheRefresh=function(){return X.H.useCacheRefresh()},r.use=function(E){return X.H.use(E)},r.useActionState=function(E,L,W){return X.H.useActionState(E,L,W)},r.useCallback=function(E,L){return X.H.useCallback(E,L)},r.useContext=function(E){return X.H.useContext(E)},r.useDebugValue=function(){},r.useDeferredValue=function(E,L){return X.H.useDeferredValue(E,L)},r.useEffect=function(E,L){return X.H.useEffect(E,L)},r.useEffectEvent=function(E){return X.H.useEffectEvent(E)},r.useId=function(){return X.H.useId()},r.useImperativeHandle=function(E,L,W){return X.H.useImperativeHandle(E,L,W)},r.useInsertionEffect=function(E,L){return X.H.useInsertionEffect(E,L)},r.useLayoutEffect=function(E,L){return X.H.useLayoutEffect(E,L)},r.useMemo=function(E,L){return X.H.useMemo(E,L)},r.useOptimistic=function(E,L){return X.H.useOptimistic(E,L)},r.useReducer=function(E,L,W){return X.H.useReducer(E,L,W)},r.useRef=function(E){return X.H.useRef(E)},r.useState=function(E){return X.H.useState(E)},r.useSyncExternalStore=function(E,L,W){return X.H.useSyncExternalStore(E,L,W)},r.useTransition=function(){return X.H.useTransition()},r.version="19.2.4"}),je=vn((r,o)=>{o.exports=Jy()}),Xy=vn(r=>{function o(q,V){var T=q.length;q.push(V);e:for(;0<T;){var ye=T-1>>>1,Ce=q[ye];if(0<u(Ce,V))q[ye]=V,q[T]=Ce,T=ye;else break e}}function l(q){return q.length===0?null:q[0]}function i(q){if(q.length===0)return null;var V=q[0],T=q.pop();if(T!==V){q[0]=T;e:for(var ye=0,Ce=q.length,G=Ce>>>1;ye<G;){var E=2*(ye+1)-1,L=q[E],W=E+1,te=q[W];if(0>u(L,T))W<Ce&&0>u(te,L)?(q[ye]=te,q[W]=T,ye=W):(q[ye]=L,q[E]=T,ye=E);else if(W<Ce&&0>u(te,T))q[ye]=te,q[W]=T,ye=W;else break e}}return V}function u(q,V){var T=q.sortIndex-V.sortIndex;return T!==0?T:q.id-V.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,b=[],v=[],m=1,y=null,k=3,N=!1,I=!1,x=!1,J=!1,A=typeof setTimeout=="function"?setTimeout:null,R=typeof clearTimeout=="function"?clearTimeout:null,O=typeof setImmediate<"u"?setImmediate:null;function H(q){for(var V=l(v);V!==null;){if(V.callback===null)i(v);else if(V.startTime<=q)i(v),V.sortIndex=V.expirationTime,o(b,V);else break;V=l(v)}}function D(q){if(x=!1,H(q),!I)if(l(b)!==null)I=!0,se||(se=!0,De());else{var V=l(v);V!==null&&Se(D,V.startTime-q)}}var se=!1,ie=-1,X=5,we=-1;function fe(){return J?!0:!(r.unstable_now()-we<X)}function ge(){if(J=!1,se){var q=r.unstable_now();we=q;var V=!0;try{e:{I=!1,x&&(x=!1,R(ie),ie=-1),N=!0;var T=k;try{t:{for(H(q),y=l(b);y!==null&&!(y.expirationTime>q&&fe());){var ye=y.callback;if(typeof ye=="function"){y.callback=null,k=y.priorityLevel;var Ce=ye(y.expirationTime<=q);if(q=r.unstable_now(),typeof Ce=="function"){y.callback=Ce,H(q),V=!0;break t}y===l(b)&&i(b),H(q)}else i(b);y=l(b)}if(y!==null)V=!0;else{var G=l(v);G!==null&&Se(D,G.startTime-q),V=!1}}break e}finally{y=null,k=T,N=!1}V=void 0}}finally{V?De():se=!1}}}var De;typeof O=="function"?De=function(){O(ge)}:typeof MessageChannel<"u"?(Z=new MessageChannel,pe=Z.port2,Z.port1.onmessage=ge,De=function(){pe.postMessage(null)}):De=function(){A(ge,0)};var Z,pe;function Se(q,V){ie=A(function(){q(r.unstable_now())},V)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(q){q.callback=null},r.unstable_forceFrameRate=function(q){0>q||125<q?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):X=0<q?Math.floor(1e3/q):5},r.unstable_getCurrentPriorityLevel=function(){return k},r.unstable_next=function(q){switch(k){case 1:case 2:case 3:var V=3;break;default:V=k}var T=k;k=V;try{return q()}finally{k=T}},r.unstable_requestPaint=function(){J=!0},r.unstable_runWithPriority=function(q,V){switch(q){case 1:case 2:case 3:case 4:case 5:break;default:q=3}var T=k;k=q;try{return V()}finally{k=T}},r.unstable_scheduleCallback=function(q,V,T){var ye=r.unstable_now();switch(typeof T=="object"&&T!==null?(T=T.delay,T=typeof T=="number"&&0<T?ye+T:ye):T=ye,q){case 1:var Ce=-1;break;case 2:Ce=250;break;case 5:Ce=1073741823;break;case 4:Ce=1e4;break;default:Ce=5e3}return Ce=T+Ce,q={id:m++,callback:V,priorityLevel:q,startTime:T,expirationTime:Ce,sortIndex:-1},T>ye?(q.sortIndex=T,o(v,q),l(b)===null&&q===l(v)&&(x?(R(ie),ie=-1):x=!0,Se(D,T-ye))):(q.sortIndex=Ce,o(b,q),I||N||(I=!0,se||(se=!0,De()))),q},r.unstable_shouldYield=fe,r.unstable_wrapCallback=function(q){var V=k;return function(){var T=k;k=V;try{return q.apply(this,arguments)}finally{k=T}}}}),Gy=vn((r,o)=>{o.exports=Xy()}),Zy=vn(r=>{var o=je();function l(v){var m="https://react.dev/errors/"+v;if(1<arguments.length){m+="?args[]="+encodeURIComponent(arguments[1]);for(var y=2;y<arguments.length;y++)m+="&args[]="+encodeURIComponent(arguments[y])}return"Minified React error #"+v+"; visit "+m+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function i(){}var u={d:{f:i,r:function(){throw Error(l(522))},D:i,C:i,L:i,m:i,X:i,S:i,M:i},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(v,m,y){var k=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:k==null?null:""+k,children:v,containerInfo:m,implementation:y}}var h=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function b(v,m){if(v==="font")return"";if(typeof m=="string")return m==="use-credentials"?m:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=u,r.createPortal=function(v,m){var y=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!m||m.nodeType!==1&&m.nodeType!==9&&m.nodeType!==11)throw Error(l(299));return f(v,m,null,y)},r.flushSync=function(v){var m=h.T,y=u.p;try{if(h.T=null,u.p=2,v)return v()}finally{h.T=m,u.p=y,u.d.f()}},r.preconnect=function(v,m){typeof v=="string"&&(m?(m=m.crossOrigin,m=typeof m=="string"?m==="use-credentials"?m:"":void 0):m=null,u.d.C(v,m))},r.prefetchDNS=function(v){typeof v=="string"&&u.d.D(v)},r.preinit=function(v,m){if(typeof v=="string"&&m&&typeof m.as=="string"){var y=m.as,k=b(y,m.crossOrigin),N=typeof m.integrity=="string"?m.integrity:void 0,I=typeof m.fetchPriority=="string"?m.fetchPriority:void 0;y==="style"?u.d.S(v,typeof m.precedence=="string"?m.precedence:void 0,{crossOrigin:k,integrity:N,fetchPriority:I}):y==="script"&&u.d.X(v,{crossOrigin:k,integrity:N,fetchPriority:I,nonce:typeof m.nonce=="string"?m.nonce:void 0})}},r.preinitModule=function(v,m){if(typeof v=="string")if(typeof m=="object"&&m!==null){if(m.as==null||m.as==="script"){var y=b(m.as,m.crossOrigin);u.d.M(v,{crossOrigin:y,integrity:typeof m.integrity=="string"?m.integrity:void 0,nonce:typeof m.nonce=="string"?m.nonce:void 0})}}else m==null&&u.d.M(v)},r.preload=function(v,m){if(typeof v=="string"&&typeof m=="object"&&m!==null&&typeof m.as=="string"){var y=m.as,k=b(y,m.crossOrigin);u.d.L(v,y,{crossOrigin:k,integrity:typeof m.integrity=="string"?m.integrity:void 0,nonce:typeof m.nonce=="string"?m.nonce:void 0,type:typeof m.type=="string"?m.type:void 0,fetchPriority:typeof m.fetchPriority=="string"?m.fetchPriority:void 0,referrerPolicy:typeof m.referrerPolicy=="string"?m.referrerPolicy:void 0,imageSrcSet:typeof m.imageSrcSet=="string"?m.imageSrcSet:void 0,imageSizes:typeof m.imageSizes=="string"?m.imageSizes:void 0,media:typeof m.media=="string"?m.media:void 0})}},r.preloadModule=function(v,m){if(typeof v=="string")if(m){var y=b(m.as,m.crossOrigin);u.d.m(v,{as:typeof m.as=="string"&&m.as!=="script"?m.as:void 0,crossOrigin:y,integrity:typeof m.integrity=="string"?m.integrity:void 0})}else u.d.m(v)},r.requestFormReset=function(v){u.d.r(v)},r.unstable_batchedUpdates=function(v,m){return v(m)},r.useFormState=function(v,m,y){return h.H.useFormState(v,m,y)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),Au=vn((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Zy()}),Yy=vn(r=>{var o=Gy(),l=je(),i=Au();function u(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function v(e){if(f(e)!==e)throw Error(u(188))}function m(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(u(188));return t!==e?null:e}for(var n=e,a=t;;){var s=n.return;if(s===null)break;var c=s.alternate;if(c===null){if(a=s.return,a!==null){n=a;continue}break}if(s.child===c.child){for(c=s.child;c;){if(c===n)return v(s),e;if(c===a)return v(s),t;c=c.sibling}throw Error(u(188))}if(n.return!==a.return)n=s,a=c;else{for(var p=!1,g=s.child;g;){if(g===n){p=!0,n=s,a=c;break}if(g===a){p=!0,a=s,n=c;break}g=g.sibling}if(!p){for(g=c.child;g;){if(g===n){p=!0,n=c,a=s;break}if(g===a){p=!0,a=c,n=s;break}g=g.sibling}if(!p)throw Error(u(189))}}if(n.alternate!==a)throw Error(u(190))}if(n.tag!==3)throw Error(u(188));return n.stateNode.current===n?e:t}function y(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=y(e),t!==null)return t;e=e.sibling}return null}var k=Object.assign,N=Symbol.for("react.element"),I=Symbol.for("react.transitional.element"),x=Symbol.for("react.portal"),J=Symbol.for("react.fragment"),A=Symbol.for("react.strict_mode"),R=Symbol.for("react.profiler"),O=Symbol.for("react.consumer"),H=Symbol.for("react.context"),D=Symbol.for("react.forward_ref"),se=Symbol.for("react.suspense"),ie=Symbol.for("react.suspense_list"),X=Symbol.for("react.memo"),we=Symbol.for("react.lazy"),fe=Symbol.for("react.activity"),ge=Symbol.for("react.memo_cache_sentinel"),De=Symbol.iterator;function Z(e){return e===null||typeof e!="object"?null:(e=De&&e[De]||e["@@iterator"],typeof e=="function"?e:null)}var pe=Symbol.for("react.client.reference");function Se(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===pe?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case J:return"Fragment";case R:return"Profiler";case A:return"StrictMode";case se:return"Suspense";case ie:return"SuspenseList";case fe:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case x:return"Portal";case H:return e.displayName||"Context";case O:return(e._context.displayName||"Context")+".Consumer";case D:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case X:return t=e.displayName||null,t!==null?t:Se(e.type)||"Memo";case we:t=e._payload,e=e._init;try{return Se(e(t))}catch{}}return null}var q=Array.isArray,V=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,T=i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ye={pending:!1,data:null,method:null,action:null},Ce=[],G=-1;function E(e){return{current:e}}function L(e){0>G||(e.current=Ce[G],Ce[G]=null,G--)}function W(e,t){G++,Ce[G]=e.current,e.current=t}var te=E(null),ne=E(null),ee=E(null),xe=E(null);function He(e,t){switch(W(ee,t),W(ne,e),W(te,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Lm(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Lm(t),e=Mm(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}L(te),W(te,e)}function Ue(){L(te),L(ne),L(ee)}function Be(e){e.memoizedState!==null&&W(xe,e);var t=te.current,n=Mm(t,e.type);t!==n&&(W(ne,e),W(te,n))}function Ne(e){ne.current===e&&(L(te),L(ne)),xe.current===e&&(L(xe),yi._currentValue=ye)}var wt,bt;function Qe(e){if(wt===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);wt=t&&t[1]||"",bt=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+wt+e+bt}var re=!1;function Ke(e,t){if(!e||re)return"";re=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var K=function(){throw Error()};if(Object.defineProperty(K.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(K,[])}catch(M){var z=M}Reflect.construct(e,[],K)}else{try{K.call()}catch(M){z=M}e.call(K.prototype)}}else{try{throw Error()}catch(M){z=M}(K=e())&&typeof K.catch=="function"&&K.catch(function(){})}}catch(M){if(M&&z&&typeof M.stack=="string")return[M.stack,z.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var s=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");s&&s.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var c=a.DetermineComponentFrameRoot(),p=c[0],g=c[1];if(p&&g){var w=p.split(`
`),j=g.split(`
`);for(s=a=0;a<w.length&&!w[a].includes("DetermineComponentFrameRoot");)a++;for(;s<j.length&&!j[s].includes("DetermineComponentFrameRoot");)s++;if(a===w.length||s===j.length)for(a=w.length-1,s=j.length-1;1<=a&&0<=s&&w[a]!==j[s];)s--;for(;1<=a&&0<=s;a--,s--)if(w[a]!==j[s]){if(a!==1||s!==1)do if(a--,s--,0>s||w[a]!==j[s]){var U=`
`+w[a].replace(" at new "," at ");return e.displayName&&U.includes("<anonymous>")&&(U=U.replace("<anonymous>",e.displayName)),U}while(1<=a&&0<=s);break}}}finally{re=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?Qe(n):""}function lt(e,t){switch(e.tag){case 26:case 27:case 5:return Qe(e.type);case 16:return Qe("Lazy");case 13:return e.child!==t&&t!==null?Qe("Suspense Fallback"):Qe("Suspense");case 19:return Qe("SuspenseList");case 0:case 15:return Ke(e.type,!1);case 11:return Ke(e.type.render,!1);case 1:return Ke(e.type,!0);case 31:return Qe("Activity");default:return""}}function Oe(e){try{var t="",n=null;do t+=lt(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var Mt=Object.prototype.hasOwnProperty,ze=o.unstable_scheduleCallback,ft=o.unstable_cancelCallback,Zr=o.unstable_shouldYield,it=o.unstable_requestPaint,Ot=o.unstable_now,Al=o.unstable_getCurrentPriorityLevel,Ii=o.unstable_ImmediatePriority,wo=o.unstable_UserBlockingPriority,cn=o.unstable_NormalPriority,Ui=o.unstable_LowPriority,Ma=o.unstable_IdlePriority,Ia=o.log,$i=o.unstable_setDisableYieldValue,Gn=null,er=null;function Cr(e){if(typeof Ia=="function"&&$i(e),er&&typeof er.setStrictMode=="function")try{er.setStrictMode(Gn,e)}catch{}}var tr=Math.clz32?Math.clz32:xo,Bl=Math.log,Nl=Math.LN2;function xo(e){return e>>>=0,e===0?32:31-(Bl(e)/Nl|0)|0}var Ua=256,bn=262144,Zn=4194304;function Lr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function xt(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var s=0,c=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var g=a&134217727;return g!==0?(a=g&~c,a!==0?s=Lr(a):(p&=g,p!==0?s=Lr(p):n||(n=g&~e,n!==0&&(s=Lr(n))))):(g=a&~c,g!==0?s=Lr(g):p!==0?s=Lr(p):n||(n=a&~e,n!==0&&(s=Lr(n)))),s===0?0:t!==0&&t!==s&&(t&c)===0&&(c=s&-s,n=t&-t,c>=n||c===32&&(n&4194048)!==0)?t:s}function Pe(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function $a(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Eo(){var e=Zn;return Zn<<=1,(Zn&62914560)===0&&(Zn=4194304),e}function fr(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function Yn(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function ea(e,t,n,a,s,c){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var g=e.entanglements,w=e.expirationTimes,j=e.hiddenUpdates;for(n=p&~n;0<n;){var U=31-tr(n),K=1<<U;g[U]=0,w[U]=-1;var z=j[U];if(z!==null)for(j[U]=null,U=0;U<z.length;U++){var M=z[U];M!==null&&(M.lane&=-536870913)}n&=~K}a!==0&&ta(e,a,0),c!==0&&s===0&&e.tag!==0&&(e.suspendedLanes|=c&~(p&~t))}function ta(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-tr(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function zt(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-tr(n),s=1<<a;s&t|e[a]&t&&(e[a]|=t),n&=~s}}function dn(e,t){var n=t&-t;return n=(n&42)!==0?1:ra(n),(n&(e.suspendedLanes|t))!==0?0:n}function ra(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Sr(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function _l(){var e=T.p;return e!==0?e:(e=window.event,e===void 0?32:sg(e.type))}function kn(e,t){var n=T.p;try{return T.p=e,t()}finally{T.p=n}}var Kt=Math.random().toString(36).slice(2),pt="__reactFiber$"+Kt,ht="__reactProps$"+Kt,Fr="__reactContainer$"+Kt,jl="__reactEvents$"+Kt,Co="__reactListeners$"+Kt,na="__reactHandles$"+Kt,Rl="__reactResources$"+Kt,Mr="__reactMarker$"+Kt;function Ae(e){delete e[pt],delete e[ht],delete e[jl],delete e[Co],delete e[na]}function aa(e){var t=e[pt];if(t)return t;for(var n=e.parentNode;n;){if(t=n[Fr]||n[pt]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=Hm(e);e!==null;){if(n=e[pt])return n;e=Hm(e)}return t}e=n,n=e.parentNode}return null}function yn(e){if(e=e[pt]||e[Fr]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Yr(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(u(33))}function pr(e){var t=e[Rl];return t||(t=e[Rl]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function gt(e){e[Mr]=!0}var At=new Set,hr={};function wn(e,t){en(e,t),en(e+"Capture",t)}function en(e,t){for(hr[e]=t,e=0;e<t.length;e++)At.add(t[e])}var rr=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),xn={},Ol={};function $u(e){return Mt.call(Ol,e)?!0:Mt.call(xn,e)?!1:rr.test(e)?Ol[e]=!0:(xn[e]=!0,!1)}function So(e,t,n){if($u(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function Fo(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function Ir(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function It(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function qa(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function nr(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var s=a.get,c=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return s.call(this)},set:function(p){n=""+p,c.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function Va(e){if(!e._valueTracker){var t=qa(e)?"checked":"value";e._valueTracker=nr(e,t,""+e[t])}}function zl(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=qa(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function Dr(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var Do=/[\n"\\]/g;function ar(e){return e.replace(Do,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function Pl(e,t,n,a,s,c,p,g){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+It(t)):e.value!==""+It(t)&&(e.value=""+It(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?tn(e,p,It(t)):n!=null?tn(e,p,It(n)):a!=null&&e.removeAttribute("value"),s==null&&c!=null&&(e.defaultChecked=!!c),s!=null&&(e.checked=s&&typeof s!="function"&&typeof s!="symbol"),g!=null&&typeof g!="function"&&typeof g!="symbol"&&typeof g!="boolean"?e.name=""+It(g):e.removeAttribute("name")}function Ao(e,t,n,a,s,c,p,g){if(c!=null&&typeof c!="function"&&typeof c!="symbol"&&typeof c!="boolean"&&(e.type=c),t!=null||n!=null){if(!(c!=="submit"&&c!=="reset"||t!=null)){Va(e);return}n=n!=null?""+It(n):"",t=t!=null?""+It(t):n,g||t===e.value||(e.value=t),e.defaultValue=t}a=a??s,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=g?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),Va(e)}function tn(e,t,n){t==="number"&&Dr(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function En(e,t,n,a){if(e=e.options,t){t={};for(var s=0;s<n.length;s++)t["$"+n[s]]=!0;for(n=0;n<e.length;n++)s=t.hasOwnProperty("$"+e[n].value),e[n].selected!==s&&(e[n].selected=s),s&&a&&(e[n].defaultSelected=!0)}else{for(n=""+It(n),t=null,s=0;s<e.length;s++){if(e[s].value===n){e[s].selected=!0,a&&(e[s].defaultSelected=!0);return}t!==null||e[s].disabled||(t=e[s])}t!==null&&(t.selected=!0)}}function qi(e,t,n){if(t!=null&&(t=""+It(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+It(n):""}function Vi(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(u(92));if(q(a)){if(1<a.length)throw Error(u(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=It(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),Va(e)}function Cn(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var qu=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Wi(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||qu.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function Hi(e,t,n){if(t!=null&&typeof t!="object")throw Error(u(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var s in t)a=t[s],t.hasOwnProperty(s)&&n[s]!==a&&Wi(e,s,a)}else for(var c in t)t.hasOwnProperty(c)&&Wi(e,c,t[c])}function Tl(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var Ll=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),Qi=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function Bo(e){return Qi.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function rn(){}var Et=null;function No(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var Sn=null,oa=null;function la(e){var t=yn(e);if(t&&(e=t.stateNode)){var n=e[ht]||null;e:switch(e=t.stateNode,t.type){case"input":if(Pl(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+ar(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var s=a[ht]||null;if(!s)throw Error(u(90));Pl(a,s.value,s.defaultValue,s.defaultValue,s.checked,s.defaultChecked,s.type,s.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&zl(a)}break e;case"textarea":qi(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&En(e,!!n.multiple,t,!1)}}}var Fn=!1;function Ml(e,t,n){if(Fn)return e(t,n);Fn=!0;try{var a=e(t);return a}finally{if(Fn=!1,(Sn!==null||oa!==null)&&(_s(),Sn&&(t=Sn,e=oa,oa=Sn=null,la(t),e)))for(t=0;t<e.length;t++)la(e[t])}}function ia(e,t){var n=e.stateNode;if(n===null)return null;var a=n[ht]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(u(231,t,typeof n));return n}var Ur=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),_o=!1;if(Ur)try{Dn={},Object.defineProperty(Dn,"passive",{get:function(){_o=!0}}),window.addEventListener("test",Dn,Dn),window.removeEventListener("test",Dn,Dn)}catch{_o=!1}var Dn,nn=null,jo=null,C=null;function Q(){if(C)return C;var e,t=jo,n=t.length,a,s="value"in nn?nn.value:nn.textContent,c=s.length;for(e=0;e<n&&t[e]===s[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===s[c-a];a++);return C=s.slice(e,1<a?1-a:void 0)}function Y(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function le(){return!0}function oe(){return!1}function ue(e){function t(n,a,s,c,p){this._reactName=n,this._targetInst=s,this.type=a,this.nativeEvent=c,this.target=p,this.currentTarget=null;for(var g in e)e.hasOwnProperty(g)&&(n=e[g],this[g]=n?n(c):c[g]);return this.isDefaultPrevented=(c.defaultPrevented!=null?c.defaultPrevented:c.returnValue===!1)?le:oe,this.isPropagationStopped=oe,this}return k(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=le)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=le)},persist:function(){},isPersistent:le}),t}var Ze={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Ct=ue(Ze),Jt=k({},Ze,{view:0,detail:0}),Ar=ue(Jt),Wa,Vu,Il,Ki=k({},Jt,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Hu,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Il&&(Il&&e.type==="mousemove"?(Wa=e.screenX-Il.screenX,Vu=e.screenY-Il.screenY):Vu=Wa=0,Il=e),Wa)},movementY:function(e){return"movementY"in e?e.movementY:Vu}}),If=ue(Ki),gb=k({},Ki,{dataTransfer:0}),vb=ue(gb),bb=k({},Jt,{relatedTarget:0}),Wu=ue(bb),kb=k({},Ze,{animationName:0,elapsedTime:0,pseudoElement:0}),yb=ue(kb),wb=k({},Ze,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),xb=ue(wb),Eb=k({},Ze,{data:0}),Uf=ue(Eb),Cb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},Sb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Fb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Db(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Fb[e])?!!t[e]:!1}function Hu(){return Db}var Ab=k({},Jt,{key:function(e){if(e.key){var t=Cb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=Y(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?Sb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Hu,charCode:function(e){return e.type==="keypress"?Y(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?Y(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Bb=ue(Ab),Nb=k({},Ki,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),$f=ue(Nb),_b=k({},Jt,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Hu}),jb=ue(_b),Rb=k({},Ze,{propertyName:0,elapsedTime:0,pseudoElement:0}),Ob=ue(Rb),zb=k({},Ki,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),Pb=ue(zb),Tb=k({},Ze,{newState:0,oldState:0}),Lb=ue(Tb),Mb=[9,13,27,32],Qu=Ur&&"CompositionEvent"in window,Ul=null;Ur&&"documentMode"in document&&(Ul=document.documentMode);var Ib=Ur&&"TextEvent"in window&&!Ul,qf=Ur&&(!Qu||Ul&&8<Ul&&11>=Ul),Vf=" ",Wf=!1;function Hf(e,t){switch(e){case"keyup":return Mb.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Qf(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var Ro=!1;function Ub(e,t){switch(e){case"compositionend":return Qf(t);case"keypress":return t.which!==32?null:(Wf=!0,Vf);case"textInput":return e=t.data,e===Vf&&Wf?null:e;default:return null}}function $b(e,t){if(Ro)return e==="compositionend"||!Qu&&Hf(e,t)?(e=Q(),C=jo=nn=null,Ro=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return qf&&t.locale!=="ko"?null:t.data;default:return null}}var qb={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Kf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!qb[e.type]:t==="textarea"}function Jf(e,t,n,a){Sn?oa?oa.push(a):oa=[a]:Sn=a,t=Is(t,"onChange"),0<t.length&&(n=new Ct("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var $l=null,ql=null;function Vb(e){jm(e,0)}function Ji(e){var t=Yr(e);if(zl(t))return e}function Xf(e,t){if(e==="change")return t}var Gf=!1;Ur&&(Ur?(Xi="oninput"in document,Xi||(Ju=document.createElement("div"),Ju.setAttribute("oninput","return;"),Xi=typeof Ju.oninput=="function"),Ku=Xi):Ku=!1,Gf=Ku&&(!document.documentMode||9<document.documentMode));var Ku,Xi,Ju;function Zf(){$l&&($l.detachEvent("onpropertychange",Yf),ql=$l=null)}function Yf(e){if(e.propertyName==="value"&&Ji(ql)){var t=[];Jf(t,ql,e,No(e)),Ml(Vb,t)}}function Wb(e,t,n){e==="focusin"?(Zf(),$l=t,ql=n,$l.attachEvent("onpropertychange",Yf)):e==="focusout"&&Zf()}function Hb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ji(ql)}function Qb(e,t){if(e==="click")return Ji(t)}function Kb(e,t){if(e==="input"||e==="change")return Ji(t)}function Jb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var Br=typeof Object.is=="function"?Object.is:Jb;function Vl(e,t){if(Br(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var s=n[a];if(!Mt.call(t,s)||!Br(e[s],t[s]))return!1}return!0}function ep(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function tp(e,t){var n=ep(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=ep(n)}}function rp(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?rp(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function np(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=Dr(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=Dr(e.document)}return t}function Xu(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Xb=Ur&&"documentMode"in document&&11>=document.documentMode,Oo=null,Gu=null,Wl=null,Zu=!1;function ap(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;Zu||Oo==null||Oo!==Dr(a)||(a=Oo,"selectionStart"in a&&Xu(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),Wl&&Vl(Wl,a)||(Wl=a,a=Is(Gu,"onSelect"),0<a.length&&(t=new Ct("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=Oo)))}function Ha(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var zo={animationend:Ha("Animation","AnimationEnd"),animationiteration:Ha("Animation","AnimationIteration"),animationstart:Ha("Animation","AnimationStart"),transitionrun:Ha("Transition","TransitionRun"),transitionstart:Ha("Transition","TransitionStart"),transitioncancel:Ha("Transition","TransitionCancel"),transitionend:Ha("Transition","TransitionEnd")},Yu={},op={};Ur&&(op=document.createElement("div").style,"AnimationEvent"in window||(delete zo.animationend.animation,delete zo.animationiteration.animation,delete zo.animationstart.animation),"TransitionEvent"in window||delete zo.transitionend.transition);function Qa(e){if(Yu[e])return Yu[e];if(!zo[e])return e;var t=zo[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in op)return Yu[e]=t[n];return e}var lp=Qa("animationend"),ip=Qa("animationiteration"),sp=Qa("animationstart"),Gb=Qa("transitionrun"),Zb=Qa("transitionstart"),Yb=Qa("transitioncancel"),up=Qa("transitionend"),cp=new Map,ec="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");ec.push("scrollEnd");function an(e,t){cp.set(e,t),wn(t,[e])}var Gi=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},$r=[],Po=0,tc=0;function Zi(){for(var e=Po,t=tc=Po=0;t<e;){var n=$r[t];$r[t++]=null;var a=$r[t];$r[t++]=null;var s=$r[t];$r[t++]=null;var c=$r[t];if($r[t++]=null,a!==null&&s!==null){var p=a.pending;p===null?s.next=s:(s.next=p.next,p.next=s),a.pending=s}c!==0&&dp(n,s,c)}}function Yi(e,t,n,a){$r[Po++]=e,$r[Po++]=t,$r[Po++]=n,$r[Po++]=a,tc|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function rc(e,t,n,a){return Yi(e,t,n,a),es(e)}function Ka(e,t){return Yi(e,null,null,t),es(e)}function dp(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var s=!1,c=e.return;c!==null;)c.childLanes|=n,a=c.alternate,a!==null&&(a.childLanes|=n),c.tag===22&&(e=c.stateNode,e===null||e._visibility&1||(s=!0)),e=c,c=c.return;return e.tag===3?(c=e.stateNode,s&&t!==null&&(s=31-tr(n),e=c.hiddenUpdates,a=e[s],a===null?e[s]=[t]:a.push(t),t.lane=n|536870912),c):null}function es(e){if(50<pi)throw pi=0,dd=null,Error(u(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var To={};function ek(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function Nr(e,t,n,a){return new ek(e,t,n,a)}function nc(e){return e=e.prototype,!(!e||!e.isReactComponent)}function An(e,t){var n=e.alternate;return n===null?(n=Nr(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function fp(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function ts(e,t,n,a,s,c){var p=0;if(a=e,typeof e=="function")nc(e)&&(p=1);else if(typeof e=="string")p=ny(e,n,te.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case fe:return e=Nr(31,n,t,s),e.elementType=fe,e.lanes=c,e;case J:return Ja(n.children,s,c,t);case A:p=8,s|=24;break;case R:return e=Nr(12,n,t,s|2),e.elementType=R,e.lanes=c,e;case se:return e=Nr(13,n,t,s),e.elementType=se,e.lanes=c,e;case ie:return e=Nr(19,n,t,s),e.elementType=ie,e.lanes=c,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case H:p=10;break e;case O:p=9;break e;case D:p=11;break e;case X:p=14;break e;case we:p=16,a=null;break e}p=29,n=Error(u(130,e===null?"null":typeof e,"")),a=null}return t=Nr(p,n,t,s),t.elementType=e,t.type=a,t.lanes=c,t}function Ja(e,t,n,a){return e=Nr(7,e,a,t),e.lanes=n,e}function ac(e,t,n){return e=Nr(6,e,null,t),e.lanes=n,e}function pp(e){var t=Nr(18,null,null,0);return t.stateNode=e,t}function oc(e,t,n){return t=Nr(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var hp=new WeakMap;function qr(e,t){if(typeof e=="object"&&e!==null){var n=hp.get(e);return n!==void 0?n:(t={value:e,source:t,stack:Oe(t)},hp.set(e,t),t)}return{value:e,source:t,stack:Oe(t)}}var Lo=[],Mo=0,rs=null,Hl=0,Vr=[],Wr=0,sa=null,fn=1,pn="";function Bn(e,t){Lo[Mo++]=Hl,Lo[Mo++]=rs,rs=e,Hl=t}function mp(e,t,n){Vr[Wr++]=fn,Vr[Wr++]=pn,Vr[Wr++]=sa,sa=e;var a=fn;e=pn;var s=32-tr(a)-1;a&=~(1<<s),n+=1;var c=32-tr(t)+s;if(30<c){var p=s-s%5;c=(a&(1<<p)-1).toString(32),a>>=p,s-=p,fn=1<<32-tr(t)+s|n<<s|a,pn=c+e}else fn=1<<c|n<<s|a,pn=e}function lc(e){e.return!==null&&(Bn(e,1),mp(e,1,0))}function ic(e){for(;e===rs;)rs=Lo[--Mo],Lo[Mo]=null,Hl=Lo[--Mo],Lo[Mo]=null;for(;e===sa;)sa=Vr[--Wr],Vr[Wr]=null,pn=Vr[--Wr],Vr[Wr]=null,fn=Vr[--Wr],Vr[Wr]=null}function gp(e,t){Vr[Wr++]=fn,Vr[Wr++]=pn,Vr[Wr++]=sa,fn=t.id,pn=t.overflow,sa=e}var $t=null,st=null,Ve=!1,ua=null,Hr=!1,sc=Error(u(519));function ca(e){var t=Error(u(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw Ql(qr(t,e)),sc}function vp(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[pt]=e,t[ht]=a,n){case"dialog":Ie("cancel",t),Ie("close",t);break;case"iframe":case"object":case"embed":Ie("load",t);break;case"video":case"audio":for(n=0;n<mi.length;n++)Ie(mi[n],t);break;case"source":Ie("error",t);break;case"img":case"image":case"link":Ie("error",t),Ie("load",t);break;case"details":Ie("toggle",t);break;case"input":Ie("invalid",t),Ao(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":Ie("invalid",t);break;case"textarea":Ie("invalid",t),Vi(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||Pm(t.textContent,n)?(a.popover!=null&&(Ie("beforetoggle",t),Ie("toggle",t)),a.onScroll!=null&&Ie("scroll",t),a.onScrollEnd!=null&&Ie("scrollend",t),a.onClick!=null&&(t.onclick=rn),t=!0):t=!1,t||ca(e,!0)}function bp(e){for($t=e.return;$t;)switch($t.tag){case 5:case 31:case 13:Hr=!1;return;case 27:case 3:Hr=!0;return;default:$t=$t.return}}function Io(e){if(e!==$t)return!1;if(!Ve)return bp(e),Ve=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||Cd(e.type,e.memoizedProps)),n=!n),n&&st&&ca(e),bp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));st=Wm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));st=Wm(e)}else t===27?(t=st,Ca(e.type)?(e=Bd,Bd=null,st=e):st=t):st=$t?Qr(e.stateNode.nextSibling):null;return!0}function Xa(){st=$t=null,Ve=!1}function uc(){var e=ua;return e!==null&&(br===null?br=e:br.push.apply(br,e),ua=null),e}function Ql(e){ua===null?ua=[e]:ua.push(e)}var cc=E(null),Ga=null,Nn=null;function da(e,t,n){W(cc,t._currentValue),t._currentValue=n}function _n(e){e._currentValue=cc.current,L(cc)}function dc(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function fc(e,t,n,a){var s=e.child;for(s!==null&&(s.return=e);s!==null;){var c=s.dependencies;if(c!==null){var p=s.child;c=c.firstContext;e:for(;c!==null;){var g=c;c=s;for(var w=0;w<t.length;w++)if(g.context===t[w]){c.lanes|=n,g=c.alternate,g!==null&&(g.lanes|=n),dc(c.return,n,e),a||(p=null);break e}c=g.next}}else if(s.tag===18){if(p=s.return,p===null)throw Error(u(341));p.lanes|=n,c=p.alternate,c!==null&&(c.lanes|=n),dc(p,n,e),p=null}else p=s.child;if(p!==null)p.return=s;else for(p=s;p!==null;){if(p===e){p=null;break}if(s=p.sibling,s!==null){s.return=p.return,p=s;break}p=p.return}s=p}}function Uo(e,t,n,a){e=null;for(var s=t,c=!1;s!==null;){if(!c){if((s.flags&524288)!==0)c=!0;else if((s.flags&262144)!==0)break}if(s.tag===10){var p=s.alternate;if(p===null)throw Error(u(387));if(p=p.memoizedProps,p!==null){var g=s.type;Br(s.pendingProps.value,p.value)||(e!==null?e.push(g):e=[g])}}else if(s===xe.current){if(p=s.alternate,p===null)throw Error(u(387));p.memoizedState.memoizedState!==s.memoizedState.memoizedState&&(e!==null?e.push(yi):e=[yi])}s=s.return}e!==null&&fc(t,e,n,a),t.flags|=262144}function ns(e){for(e=e.firstContext;e!==null;){if(!Br(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Za(e){Ga=e,Nn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function qt(e){return kp(Ga,e)}function as(e,t){return Ga===null&&Za(e),kp(e,t)}function kp(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},Nn===null){if(e===null)throw Error(u(308));Nn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else Nn=Nn.next=t;return n}var tk=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},rk=o.unstable_scheduleCallback,nk=o.unstable_NormalPriority,Bt={$$typeof:H,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function pc(){return{controller:new tk,data:new Map,refCount:0}}function Kl(e){e.refCount--,e.refCount===0&&rk(nk,function(){e.controller.abort()})}var Jl=null,hc=0,$o=0,qo=null;function ak(e,t){if(Jl===null){var n=Jl=[];hc=0,$o=vd(),qo={status:"pending",value:void 0,then:function(a){n.push(a)}}}return hc++,t.then(yp,yp),t}function yp(){if(--hc===0&&Jl!==null){qo!==null&&(qo.status="fulfilled");var e=Jl;Jl=null,$o=0,qo=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function ok(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(s){n.push(s)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var s=0;s<n.length;s++)(0,n[s])(t)},function(s){for(a.status="rejected",a.reason=s,s=0;s<n.length;s++)(0,n[s])(void 0)}),a}var wp=V.S;V.S=function(e,t){am=Ot(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ak(e,t),wp!==null&&wp(e,t)};var Ya=E(null);function mc(){var e=Ya.current;return e!==null?e:at.pooledCache}function os(e,t){t===null?W(Ya,Ya.current):W(Ya,t.pool)}function xp(){var e=mc();return e===null?null:{parent:Bt._currentValue,pool:e}}var Vo=Error(u(460)),gc=Error(u(474)),ls=Error(u(542)),is={then:function(){}};function Ep(e){return e=e.status,e==="fulfilled"||e==="rejected"}function Cp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(rn,rn),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Fp(e),e;default:if(typeof t.status=="string")t.then(rn,rn);else{if(e=at,e!==null&&100<e.shellSuspendCounter)throw Error(u(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var s=t;s.status="fulfilled",s.value=a}},function(a){if(t.status==="pending"){var s=t;s.status="rejected",s.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Fp(e),e}throw to=t,Vo}}function eo(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(to=n,Vo):n}}var to=null;function Sp(){if(to===null)throw Error(u(459));var e=to;return to=null,e}function Fp(e){if(e===Vo||e===ls)throw Error(u(483))}var Wo=null,Xl=0;function ss(e){var t=Xl;return Xl+=1,Wo===null&&(Wo=[]),Cp(Wo,e,t)}function Gl(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function us(e,t){throw t.$$typeof===N?Error(u(525)):(e=Object.prototype.toString.call(t),Error(u(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function Dp(e){function t(B,S){if(e){var _=B.deletions;_===null?(B.deletions=[S],B.flags|=16):_.push(S)}}function n(B,S){if(!e)return null;for(;S!==null;)t(B,S),S=S.sibling;return null}function a(B){for(var S=new Map;B!==null;)B.key!==null?S.set(B.key,B):S.set(B.index,B),B=B.sibling;return S}function s(B,S){return B=An(B,S),B.index=0,B.sibling=null,B}function c(B,S,_){return B.index=_,e?(_=B.alternate,_!==null?(_=_.index,_<S?(B.flags|=67108866,S):_):(B.flags|=67108866,S)):(B.flags|=1048576,S)}function p(B){return e&&B.alternate===null&&(B.flags|=67108866),B}function g(B,S,_,$){return S===null||S.tag!==6?(S=ac(_,B.mode,$),S.return=B,S):(S=s(S,_),S.return=B,S)}function w(B,S,_,$){var ke=_.type;return ke===J?U(B,S,_.props.children,$,_.key):S!==null&&(S.elementType===ke||typeof ke=="object"&&ke!==null&&ke.$$typeof===we&&eo(ke)===S.type)?(S=s(S,_.props),Gl(S,_),S.return=B,S):(S=ts(_.type,_.key,_.props,null,B.mode,$),Gl(S,_),S.return=B,S)}function j(B,S,_,$){return S===null||S.tag!==4||S.stateNode.containerInfo!==_.containerInfo||S.stateNode.implementation!==_.implementation?(S=oc(_,B.mode,$),S.return=B,S):(S=s(S,_.children||[]),S.return=B,S)}function U(B,S,_,$,ke){return S===null||S.tag!==7?(S=Ja(_,B.mode,$,ke),S.return=B,S):(S=s(S,_),S.return=B,S)}function K(B,S,_){if(typeof S=="string"&&S!==""||typeof S=="number"||typeof S=="bigint")return S=ac(""+S,B.mode,_),S.return=B,S;if(typeof S=="object"&&S!==null){switch(S.$$typeof){case I:return _=ts(S.type,S.key,S.props,null,B.mode,_),Gl(_,S),_.return=B,_;case x:return S=oc(S,B.mode,_),S.return=B,S;case we:return S=eo(S),K(B,S,_)}if(q(S)||Z(S))return S=Ja(S,B.mode,_,null),S.return=B,S;if(typeof S.then=="function")return K(B,ss(S),_);if(S.$$typeof===H)return K(B,as(B,S),_);us(B,S)}return null}function z(B,S,_,$){var ke=S!==null?S.key:null;if(typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint")return ke!==null?null:g(B,S,""+_,$);if(typeof _=="object"&&_!==null){switch(_.$$typeof){case I:return _.key===ke?w(B,S,_,$):null;case x:return _.key===ke?j(B,S,_,$):null;case we:return _=eo(_),z(B,S,_,$)}if(q(_)||Z(_))return ke!==null?null:U(B,S,_,$,null);if(typeof _.then=="function")return z(B,S,ss(_),$);if(_.$$typeof===H)return z(B,S,as(B,_),$);us(B,_)}return null}function M(B,S,_,$,ke){if(typeof $=="string"&&$!==""||typeof $=="number"||typeof $=="bigint")return B=B.get(_)||null,g(S,B,""+$,ke);if(typeof $=="object"&&$!==null){switch($.$$typeof){case I:return B=B.get($.key===null?_:$.key)||null,w(S,B,$,ke);case x:return B=B.get($.key===null?_:$.key)||null,j(S,B,$,ke);case we:return $=eo($),M(B,S,_,$,ke)}if(q($)||Z($))return B=B.get(_)||null,U(S,B,$,ke,null);if(typeof $.then=="function")return M(B,S,_,ss($),ke);if($.$$typeof===H)return M(B,S,_,as(S,$),ke);us(S,$)}return null}function de(B,S,_,$){for(var ke=null,Je=null,ve=S,Re=S=0,qe=null;ve!==null&&Re<_.length;Re++){ve.index>Re?(qe=ve,ve=null):qe=ve.sibling;var Xe=z(B,ve,_[Re],$);if(Xe===null){ve===null&&(ve=qe);break}e&&ve&&Xe.alternate===null&&t(B,ve),S=c(Xe,S,Re),Je===null?ke=Xe:Je.sibling=Xe,Je=Xe,ve=qe}if(Re===_.length)return n(B,ve),Ve&&Bn(B,Re),ke;if(ve===null){for(;Re<_.length;Re++)ve=K(B,_[Re],$),ve!==null&&(S=c(ve,S,Re),Je===null?ke=ve:Je.sibling=ve,Je=ve);return Ve&&Bn(B,Re),ke}for(ve=a(ve);Re<_.length;Re++)qe=M(ve,B,Re,_[Re],$),qe!==null&&(e&&qe.alternate!==null&&ve.delete(qe.key===null?Re:qe.key),S=c(qe,S,Re),Je===null?ke=qe:Je.sibling=qe,Je=qe);return e&&ve.forEach(function(Ba){return t(B,Ba)}),Ve&&Bn(B,Re),ke}function Ee(B,S,_,$){if(_==null)throw Error(u(151));for(var ke=null,Je=null,ve=S,Re=S=0,qe=null,Xe=_.next();ve!==null&&!Xe.done;Re++,Xe=_.next()){ve.index>Re?(qe=ve,ve=null):qe=ve.sibling;var Ba=z(B,ve,Xe.value,$);if(Ba===null){ve===null&&(ve=qe);break}e&&ve&&Ba.alternate===null&&t(B,ve),S=c(Ba,S,Re),Je===null?ke=Ba:Je.sibling=Ba,Je=Ba,ve=qe}if(Xe.done)return n(B,ve),Ve&&Bn(B,Re),ke;if(ve===null){for(;!Xe.done;Re++,Xe=_.next())Xe=K(B,Xe.value,$),Xe!==null&&(S=c(Xe,S,Re),Je===null?ke=Xe:Je.sibling=Xe,Je=Xe);return Ve&&Bn(B,Re),ke}for(ve=a(ve);!Xe.done;Re++,Xe=_.next())Xe=M(ve,B,Re,Xe.value,$),Xe!==null&&(e&&Xe.alternate!==null&&ve.delete(Xe.key===null?Re:Xe.key),S=c(Xe,S,Re),Je===null?ke=Xe:Je.sibling=Xe,Je=Xe);return e&&ve.forEach(function(hy){return t(B,hy)}),Ve&&Bn(B,Re),ke}function nt(B,S,_,$){if(typeof _=="object"&&_!==null&&_.type===J&&_.key===null&&(_=_.props.children),typeof _=="object"&&_!==null){switch(_.$$typeof){case I:e:{for(var ke=_.key;S!==null;){if(S.key===ke){if(ke=_.type,ke===J){if(S.tag===7){n(B,S.sibling),$=s(S,_.props.children),$.return=B,B=$;break e}}else if(S.elementType===ke||typeof ke=="object"&&ke!==null&&ke.$$typeof===we&&eo(ke)===S.type){n(B,S.sibling),$=s(S,_.props),Gl($,_),$.return=B,B=$;break e}n(B,S);break}else t(B,S);S=S.sibling}_.type===J?($=Ja(_.props.children,B.mode,$,_.key),$.return=B,B=$):($=ts(_.type,_.key,_.props,null,B.mode,$),Gl($,_),$.return=B,B=$)}return p(B);case x:e:{for(ke=_.key;S!==null;){if(S.key===ke)if(S.tag===4&&S.stateNode.containerInfo===_.containerInfo&&S.stateNode.implementation===_.implementation){n(B,S.sibling),$=s(S,_.children||[]),$.return=B,B=$;break e}else{n(B,S);break}else t(B,S);S=S.sibling}$=oc(_,B.mode,$),$.return=B,B=$}return p(B);case we:return _=eo(_),nt(B,S,_,$)}if(q(_))return de(B,S,_,$);if(Z(_)){if(ke=Z(_),typeof ke!="function")throw Error(u(150));return _=ke.call(_),Ee(B,S,_,$)}if(typeof _.then=="function")return nt(B,S,ss(_),$);if(_.$$typeof===H)return nt(B,S,as(B,_),$);us(B,_)}return typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint"?(_=""+_,S!==null&&S.tag===6?(n(B,S.sibling),$=s(S,_),$.return=B,B=$):(n(B,S),$=ac(_,B.mode,$),$.return=B,B=$),p(B)):n(B,S)}return function(B,S,_,$){try{Xl=0;var ke=nt(B,S,_,$);return Wo=null,ke}catch(ve){if(ve===Vo||ve===ls)throw ve;var Je=Nr(29,ve,null,B.mode);return Je.lanes=$,Je.return=B,Je}finally{}}}var ro=Dp(!0),Ap=Dp(!1),fa=!1;function vc(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function bc(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function pa(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function ha(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(Ge&2)!==0){var s=a.pending;return s===null?t.next=t:(t.next=s.next,s.next=t),a.pending=t,t=es(e),dp(e,null,n),t}return Yi(e,a,t,n),es(e)}function Zl(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,zt(e,n)}}function kc(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var s=null,c=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};c===null?s=c=p:c=c.next=p,n=n.next}while(n!==null);c===null?s=c=t:c=c.next=t}else s=c=t;n={baseState:a.baseState,firstBaseUpdate:s,lastBaseUpdate:c,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var yc=!1;function Yl(){if(yc){var e=qo;if(e!==null)throw e}}function ei(e,t,n,a){yc=!1;var s=e.updateQueue;fa=!1;var c=s.firstBaseUpdate,p=s.lastBaseUpdate,g=s.shared.pending;if(g!==null){s.shared.pending=null;var w=g,j=w.next;w.next=null,p===null?c=j:p.next=j,p=w;var U=e.alternate;U!==null&&(U=U.updateQueue,g=U.lastBaseUpdate,g!==p&&(g===null?U.firstBaseUpdate=j:g.next=j,U.lastBaseUpdate=w))}if(c!==null){var K=s.baseState;p=0,U=j=w=null,g=c;do{var z=g.lane&-536870913,M=z!==g.lane;if(M?($e&z)===z:(a&z)===z){z!==0&&z===$o&&(yc=!0),U!==null&&(U=U.next={lane:0,tag:g.tag,payload:g.payload,callback:null,next:null});e:{var de=e,Ee=g;z=t;var nt=n;switch(Ee.tag){case 1:if(de=Ee.payload,typeof de=="function"){K=de.call(nt,K,z);break e}K=de;break e;case 3:de.flags=de.flags&-65537|128;case 0:if(de=Ee.payload,z=typeof de=="function"?de.call(nt,K,z):de,z==null)break e;K=k({},K,z);break e;case 2:fa=!0}}z=g.callback,z!==null&&(e.flags|=64,M&&(e.flags|=8192),M=s.callbacks,M===null?s.callbacks=[z]:M.push(z))}else M={lane:z,tag:g.tag,payload:g.payload,callback:g.callback,next:null},U===null?(j=U=M,w=K):U=U.next=M,p|=z;if(g=g.next,g===null){if(g=s.shared.pending,g===null)break;M=g,g=M.next,M.next=null,s.lastBaseUpdate=M,s.shared.pending=null}}while(!0);U===null&&(w=K),s.baseState=w,s.firstBaseUpdate=j,s.lastBaseUpdate=U,c===null&&(s.shared.lanes=0),ka|=p,e.lanes=p,e.memoizedState=K}}function Bp(e,t){if(typeof e!="function")throw Error(u(191,e));e.call(t)}function Np(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)Bp(n[e],t)}var Ho=E(null),cs=E(0);function _p(e,t){e=In,W(cs,e),W(Ho,t),In=e|t.baseLanes}function wc(){W(cs,In),W(Ho,Ho.current)}function xc(){In=cs.current,L(Ho),L(cs)}var _r=E(null),on=null;function ma(e){var t=e.alternate;W(St,St.current&1),W(_r,e),on===null&&(t===null||Ho.current!==null||t.memoizedState!==null)&&(on=e)}function Ec(e){W(St,St.current),W(_r,e),on===null&&(on=e)}function jp(e){e.tag===22?(W(St,St.current),W(_r,e),on===null&&(on=e)):ga()}function ga(){W(St,St.current),W(_r,_r.current)}function jr(e){L(_r),on===e&&(on=null),L(St)}var St=E(0);function ds(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||Dd(n)||Ad(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var jn=0,_e=null,tt=null,Nt=null,fs=!1,Qo=!1,no=!1,ps=0,ti=0,Ko=null,lk=0;function kt(){throw Error(u(321))}function Cc(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!Br(e[n],t[n]))return!1;return!0}function Sc(e,t,n,a,s,c){return jn=c,_e=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,V.H=e===null||e.memoizedState===null?mh:Ic,no=!1,c=n(a,s),no=!1,Qo&&(c=Op(t,n,a,s)),Rp(e),c}function Rp(e){V.H=ai;var t=tt!==null&&tt.next!==null;if(jn=0,Nt=tt=_e=null,fs=!1,ti=0,Ko=null,t)throw Error(u(300));e===null||_t||(e=e.dependencies,e!==null&&ns(e)&&(_t=!0))}function Op(e,t,n,a){_e=e;var s=0;do{if(Qo&&(Ko=null),ti=0,Qo=!1,25<=s)throw Error(u(301));if(s+=1,Nt=tt=null,e.updateQueue!=null){var c=e.updateQueue;c.lastEffect=null,c.events=null,c.stores=null,c.memoCache!=null&&(c.memoCache.index=0)}V.H=gh,c=t(n,a)}while(Qo);return c}function ik(){var e=V.H,t=e.useState()[0];return t=typeof t.then=="function"?ri(t):t,e=e.useState()[0],(tt!==null?tt.memoizedState:null)!==e&&(_e.flags|=1024),t}function Fc(){var e=ps!==0;return ps=0,e}function Dc(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function Ac(e){if(fs){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}fs=!1}jn=0,Nt=tt=_e=null,Qo=!1,ti=ps=0,Ko=null}function or(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return Nt===null?_e.memoizedState=Nt=e:Nt=Nt.next=e,Nt}function Ft(){if(tt===null){var e=_e.alternate;e=e!==null?e.memoizedState:null}else e=tt.next;var t=Nt===null?_e.memoizedState:Nt.next;if(t!==null)Nt=t,tt=e;else{if(e===null)throw _e.alternate===null?Error(u(467)):Error(u(310));tt=e,e={memoizedState:tt.memoizedState,baseState:tt.baseState,baseQueue:tt.baseQueue,queue:tt.queue,next:null},Nt===null?_e.memoizedState=Nt=e:Nt=Nt.next=e}return Nt}function hs(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function ri(e){var t=ti;return ti+=1,Ko===null&&(Ko=[]),e=Cp(Ko,e,t),t=_e,(Nt===null?t.memoizedState:Nt.next)===null&&(t=t.alternate,V.H=t===null||t.memoizedState===null?mh:Ic),e}function ms(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return ri(e);if(e.$$typeof===H)return qt(e)}throw Error(u(438,String(e)))}function Bc(e){var t=null,n=_e.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=_e.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(s){return s.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=hs(),_e.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=ge;return t.index++,n}function Rn(e,t){return typeof t=="function"?t(e):t}function gs(e){var t=Ft();return Nc(t,tt,e)}function Nc(e,t,n){var a=e.queue;if(a===null)throw Error(u(311));a.lastRenderedReducer=n;var s=e.baseQueue,c=a.pending;if(c!==null){if(s!==null){var p=s.next;s.next=c.next,c.next=p}t.baseQueue=s=c,a.pending=null}if(c=e.baseState,s===null)e.memoizedState=c;else{t=s.next;var g=p=null,w=null,j=t,U=!1;do{var K=j.lane&-536870913;if(K!==j.lane?($e&K)===K:(jn&K)===K){var z=j.revertLane;if(z===0)w!==null&&(w=w.next={lane:0,revertLane:0,gesture:null,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null}),K===$o&&(U=!0);else if((jn&z)===z){j=j.next,z===$o&&(U=!0);continue}else K={lane:0,revertLane:j.revertLane,gesture:null,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null},w===null?(g=w=K,p=c):w=w.next=K,_e.lanes|=z,ka|=z;K=j.action,no&&n(c,K),c=j.hasEagerState?j.eagerState:n(c,K)}else z={lane:K,revertLane:j.revertLane,gesture:j.gesture,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null},w===null?(g=w=z,p=c):w=w.next=z,_e.lanes|=K,ka|=K;j=j.next}while(j!==null&&j!==t);if(w===null?p=c:w.next=g,!Br(c,e.memoizedState)&&(_t=!0,U&&(n=qo,n!==null)))throw n;e.memoizedState=c,e.baseState=p,e.baseQueue=w,a.lastRenderedState=c}return s===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function _c(e){var t=Ft(),n=t.queue;if(n===null)throw Error(u(311));n.lastRenderedReducer=e;var a=n.dispatch,s=n.pending,c=t.memoizedState;if(s!==null){n.pending=null;var p=s=s.next;do c=e(c,p.action),p=p.next;while(p!==s);Br(c,t.memoizedState)||(_t=!0),t.memoizedState=c,t.baseQueue===null&&(t.baseState=c),n.lastRenderedState=c}return[c,a]}function zp(e,t,n){var a=_e,s=Ft(),c=Ve;if(c){if(n===void 0)throw Error(u(407));n=n()}else n=t();var p=!Br((tt||s).memoizedState,n);if(p&&(s.memoizedState=n,_t=!0),s=s.queue,Oc(Lp.bind(null,a,s,e),[e]),s.getSnapshot!==t||p||Nt!==null&&Nt.memoizedState.tag&1){if(a.flags|=2048,Jo(9,{destroy:void 0},Tp.bind(null,a,s,n,t),null),at===null)throw Error(u(349));c||(jn&127)!==0||Pp(a,t,n)}return n}function Pp(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=_e.updateQueue,t===null?(t=hs(),_e.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Tp(e,t,n,a){t.value=n,t.getSnapshot=a,Mp(t)&&Ip(e)}function Lp(e,t,n){return n(function(){Mp(t)&&Ip(e)})}function Mp(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!Br(e,n)}catch{return!0}}function Ip(e){var t=Ka(e,2);t!==null&&kr(t,e,2)}function jc(e){var t=or();if(typeof e=="function"){var n=e;if(e=n(),no){Cr(!0);try{n()}finally{Cr(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Rn,lastRenderedState:e},t}function Up(e,t,n,a){return e.baseState=n,Nc(e,tt,typeof a=="function"?a:Rn)}function sk(e,t,n,a,s){if(ks(e))throw Error(u(485));if(e=t.action,e!==null){var c={payload:s,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){c.listeners.push(p)}};V.T!==null?n(!0):c.isTransition=!1,a(c),n=t.pending,n===null?(c.next=t.pending=c,$p(t,c)):(c.next=n.next,t.pending=n.next=c)}}function $p(e,t){var n=t.action,a=t.payload,s=e.state;if(t.isTransition){var c=V.T,p={};V.T=p;try{var g=n(s,a),w=V.S;w!==null&&w(p,g),qp(e,t,g)}catch(j){Rc(e,t,j)}finally{c!==null&&p.types!==null&&(c.types=p.types),V.T=c}}else try{c=n(s,a),qp(e,t,c)}catch(j){Rc(e,t,j)}}function qp(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){Vp(e,t,a)},function(a){return Rc(e,t,a)}):Vp(e,t,n)}function Vp(e,t,n){t.status="fulfilled",t.value=n,Wp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,$p(e,n)))}function Rc(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Wp(t),t=t.next;while(t!==a)}e.action=null}function Wp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Hp(e,t){return t}function Qp(e,t){if(Ve){var n=at.formState;if(n!==null){e:{var a=_e;if(Ve){if(st){t:{for(var s=st,c=Hr;s.nodeType!==8;){if(!c){s=null;break t}if(s=Qr(s.nextSibling),s===null){s=null;break t}}c=s.data,s=c==="F!"||c==="F"?s:null}if(s){st=Qr(s.nextSibling),a=s.data==="F!";break e}}ca(a)}a=!1}a&&(t=n[0])}}return n=or(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Hp,lastRenderedState:t},n.queue=a,n=fh.bind(null,_e,a),a.dispatch=n,a=jc(!1),c=Mc.bind(null,_e,!1,a.queue),a=or(),s={state:t,dispatch:null,action:e,pending:null},a.queue=s,n=sk.bind(null,_e,s,c,n),s.dispatch=n,a.memoizedState=e,[t,n,!1]}function Kp(e){var t=Ft();return Jp(t,tt,e)}function Jp(e,t,n){if(t=Nc(e,t,Hp)[0],e=gs(Rn)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=ri(t)}catch(p){throw p===Vo?ls:p}else a=t;t=Ft();var s=t.queue,c=s.dispatch;return n!==t.memoizedState&&(_e.flags|=2048,Jo(9,{destroy:void 0},uk.bind(null,s,n),null)),[a,c,e]}function uk(e,t){e.action=t}function Xp(e){var t=Ft(),n=tt;if(n!==null)return Jp(t,n,e);Ft(),t=t.memoizedState,n=Ft();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function Jo(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=_e.updateQueue,t===null&&(t=hs(),_e.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function Gp(){return Ft().memoizedState}function vs(e,t,n,a){var s=or();_e.flags|=e,s.memoizedState=Jo(1|t,{destroy:void 0},n,a===void 0?null:a)}function bs(e,t,n,a){var s=Ft();a=a===void 0?null:a;var c=s.memoizedState.inst;tt!==null&&a!==null&&Cc(a,tt.memoizedState.deps)?s.memoizedState=Jo(t,c,n,a):(_e.flags|=e,s.memoizedState=Jo(1|t,c,n,a))}function Zp(e,t){vs(8390656,8,e,t)}function Oc(e,t){bs(2048,8,e,t)}function ck(e){_e.flags|=4;var t=_e.updateQueue;if(t===null)t=hs(),_e.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function Yp(e){var t=Ft().memoizedState;return ck({ref:t,nextImpl:e}),function(){if((Ge&2)!==0)throw Error(u(440));return t.impl.apply(void 0,arguments)}}function eh(e,t){return bs(4,2,e,t)}function th(e,t){return bs(4,4,e,t)}function rh(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function nh(e,t,n){n=n!=null?n.concat([e]):null,bs(4,4,rh.bind(null,t,e),n)}function zc(){}function ah(e,t){var n=Ft();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&Cc(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function oh(e,t){var n=Ft();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&Cc(t,a[1]))return a[0];if(a=e(),no){Cr(!0);try{e()}finally{Cr(!1)}}return n.memoizedState=[a,t],a}function Pc(e,t,n){return n===void 0||(jn&1073741824)!==0&&($e&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=lm(),_e.lanes|=e,ka|=e,n)}function lh(e,t,n,a){return Br(n,t)?n:Ho.current!==null?(e=Pc(e,n,a),Br(e,t)||(_t=!0),e):(jn&42)===0||(jn&1073741824)!==0&&($e&261930)===0?(_t=!0,e.memoizedState=n):(e=lm(),_e.lanes|=e,ka|=e,t)}function ih(e,t,n,a,s){var c=T.p;T.p=c!==0&&8>c?c:8;var p=V.T,g={};V.T=g,Mc(e,!1,t,n);try{var w=s(),j=V.S;if(j!==null&&j(g,w),w!==null&&typeof w=="object"&&typeof w.then=="function"){var U=ok(w,a);ni(e,t,U,zr(e))}else ni(e,t,a,zr(e))}catch(K){ni(e,t,{then:function(){},status:"rejected",reason:K},zr())}finally{T.p=c,p!==null&&g.types!==null&&(p.types=g.types),V.T=p}}function dk(){}function Tc(e,t,n,a){if(e.tag!==5)throw Error(u(476));var s=sh(e).queue;ih(e,s,t,ye,n===null?dk:function(){return uh(e),n(a)})}function sh(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:ye,baseState:ye,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Rn,lastRenderedState:ye},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Rn,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function uh(e){var t=sh(e);t.next===null&&(t=e.alternate.memoizedState),ni(e,t.next.queue,{},zr())}function Lc(){return qt(yi)}function ch(){return Ft().memoizedState}function dh(){return Ft().memoizedState}function fk(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=zr();e=pa(n);var a=ha(t,e,n);a!==null&&(kr(a,t,n),Zl(a,t,n)),t={cache:pc()},e.payload=t;return}t=t.return}}function pk(e,t,n){var a=zr();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},ks(e)?ph(t,n):(n=rc(e,t,n,a),n!==null&&(kr(n,e,a),hh(n,t,a)))}function fh(e,t,n){var a=zr();ni(e,t,n,a)}function ni(e,t,n,a){var s={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(ks(e))ph(t,s);else{var c=e.alternate;if(e.lanes===0&&(c===null||c.lanes===0)&&(c=t.lastRenderedReducer,c!==null))try{var p=t.lastRenderedState,g=c(p,n);if(s.hasEagerState=!0,s.eagerState=g,Br(g,p))return Yi(e,t,s,0),at===null&&Zi(),!1}catch{}finally{}if(n=rc(e,t,s,a),n!==null)return kr(n,e,a),hh(n,t,a),!0}return!1}function Mc(e,t,n,a){if(a={lane:2,revertLane:vd(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},ks(e)){if(t)throw Error(u(479))}else t=rc(e,n,a,2),t!==null&&kr(t,e,2)}function ks(e){var t=e.alternate;return e===_e||t!==null&&t===_e}function ph(e,t){Qo=fs=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function hh(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,zt(e,n)}}var ai={readContext:qt,use:ms,useCallback:kt,useContext:kt,useEffect:kt,useImperativeHandle:kt,useLayoutEffect:kt,useInsertionEffect:kt,useMemo:kt,useReducer:kt,useRef:kt,useState:kt,useDebugValue:kt,useDeferredValue:kt,useTransition:kt,useSyncExternalStore:kt,useId:kt,useHostTransitionStatus:kt,useFormState:kt,useActionState:kt,useOptimistic:kt,useMemoCache:kt,useCacheRefresh:kt};ai.useEffectEvent=kt;var mh={readContext:qt,use:ms,useCallback:function(e,t){return or().memoizedState=[e,t===void 0?null:t],e},useContext:qt,useEffect:Zp,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,vs(4194308,4,rh.bind(null,t,e),n)},useLayoutEffect:function(e,t){return vs(4194308,4,e,t)},useInsertionEffect:function(e,t){vs(4,2,e,t)},useMemo:function(e,t){var n=or();t=t===void 0?null:t;var a=e();if(no){Cr(!0);try{e()}finally{Cr(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=or();if(n!==void 0){var s=n(t);if(no){Cr(!0);try{n(t)}finally{Cr(!1)}}}else s=t;return a.memoizedState=a.baseState=s,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:s},a.queue=e,e=e.dispatch=pk.bind(null,_e,e),[a.memoizedState,e]},useRef:function(e){var t=or();return e={current:e},t.memoizedState=e},useState:function(e){e=jc(e);var t=e.queue,n=fh.bind(null,_e,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:zc,useDeferredValue:function(e,t){var n=or();return Pc(n,e,t)},useTransition:function(){var e=jc(!1);return e=ih.bind(null,_e,e.queue,!0,!1),or().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=_e,s=or();if(Ve){if(n===void 0)throw Error(u(407));n=n()}else{if(n=t(),at===null)throw Error(u(349));($e&127)!==0||Pp(a,t,n)}s.memoizedState=n;var c={value:n,getSnapshot:t};return s.queue=c,Zp(Lp.bind(null,a,c,e),[e]),a.flags|=2048,Jo(9,{destroy:void 0},Tp.bind(null,a,c,n,t),null),n},useId:function(){var e=or(),t=at.identifierPrefix;if(Ve){var n=pn,a=fn;n=(a&~(1<<32-tr(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=ps++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=lk++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:Lc,useFormState:Qp,useActionState:Qp,useOptimistic:function(e){var t=or();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=Mc.bind(null,_e,!0,n),n.dispatch=t,[e,t]},useMemoCache:Bc,useCacheRefresh:function(){return or().memoizedState=fk.bind(null,_e)},useEffectEvent:function(e){var t=or(),n={impl:e};return t.memoizedState=n,function(){if((Ge&2)!==0)throw Error(u(440));return n.impl.apply(void 0,arguments)}}},Ic={readContext:qt,use:ms,useCallback:ah,useContext:qt,useEffect:Oc,useImperativeHandle:nh,useInsertionEffect:eh,useLayoutEffect:th,useMemo:oh,useReducer:gs,useRef:Gp,useState:function(){return gs(Rn)},useDebugValue:zc,useDeferredValue:function(e,t){var n=Ft();return lh(n,tt.memoizedState,e,t)},useTransition:function(){var e=gs(Rn)[0],t=Ft().memoizedState;return[typeof e=="boolean"?e:ri(e),t]},useSyncExternalStore:zp,useId:ch,useHostTransitionStatus:Lc,useFormState:Kp,useActionState:Kp,useOptimistic:function(e,t){var n=Ft();return Up(n,tt,e,t)},useMemoCache:Bc,useCacheRefresh:dh};Ic.useEffectEvent=Yp;var gh={readContext:qt,use:ms,useCallback:ah,useContext:qt,useEffect:Oc,useImperativeHandle:nh,useInsertionEffect:eh,useLayoutEffect:th,useMemo:oh,useReducer:_c,useRef:Gp,useState:function(){return _c(Rn)},useDebugValue:zc,useDeferredValue:function(e,t){var n=Ft();return tt===null?Pc(n,e,t):lh(n,tt.memoizedState,e,t)},useTransition:function(){var e=_c(Rn)[0],t=Ft().memoizedState;return[typeof e=="boolean"?e:ri(e),t]},useSyncExternalStore:zp,useId:ch,useHostTransitionStatus:Lc,useFormState:Xp,useActionState:Xp,useOptimistic:function(e,t){var n=Ft();return tt!==null?Up(n,tt,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:Bc,useCacheRefresh:dh};gh.useEffectEvent=Yp;function Uc(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:k({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var $c={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=zr(),s=pa(a);s.payload=t,n!=null&&(s.callback=n),t=ha(e,s,a),t!==null&&(kr(t,e,a),Zl(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=zr(),s=pa(a);s.tag=1,s.payload=t,n!=null&&(s.callback=n),t=ha(e,s,a),t!==null&&(kr(t,e,a),Zl(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=zr(),a=pa(n);a.tag=2,t!=null&&(a.callback=t),t=ha(e,a,n),t!==null&&(kr(t,e,n),Zl(t,e,n))}};function vh(e,t,n,a,s,c,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,c,p):t.prototype&&t.prototype.isPureReactComponent?!Vl(n,a)||!Vl(s,c):!0}function bh(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&$c.enqueueReplaceState(t,t.state,null)}function ao(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=k({},n));for(var s in e)n[s]===void 0&&(n[s]=e[s])}return n}function kh(e){Gi(e)}function yh(e){console.error(e)}function wh(e){Gi(e)}function ys(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function xh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(s){setTimeout(function(){throw s})}}function qc(e,t,n){return n=pa(n),n.tag=3,n.payload={element:null},n.callback=function(){ys(e,t)},n}function Eh(e){return e=pa(e),e.tag=3,e}function Ch(e,t,n,a){var s=n.type.getDerivedStateFromError;if(typeof s=="function"){var c=a.value;e.payload=function(){return s(c)},e.callback=function(){xh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){xh(t,n,a),typeof s!="function"&&(ya===null?ya=new Set([this]):ya.add(this));var g=a.stack;this.componentDidCatch(a.value,{componentStack:g!==null?g:""})})}function hk(e,t,n,a,s){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&Uo(t,n,s,!0),n=_r.current,n!==null){switch(n.tag){case 31:case 13:return on===null?js():n.alternate===null&&yt===0&&(yt=3),n.flags&=-257,n.flags|=65536,n.lanes=s,a===is?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),hd(e,a,s)),!1;case 22:return n.flags|=65536,a===is?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),hd(e,a,s)),!1}throw Error(u(435,n.tag))}return hd(e,a,s),js(),!1}if(Ve)return t=_r.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=s,a!==sc&&(e=Error(u(422),{cause:a}),Ql(qr(e,n)))):(a!==sc&&(t=Error(u(423),{cause:a}),Ql(qr(t,n))),e=e.current.alternate,e.flags|=65536,s&=-s,e.lanes|=s,a=qr(a,n),s=qc(e.stateNode,a,s),kc(e,s),yt!==4&&(yt=2)),!1;var c=Error(u(520),{cause:a});if(c=qr(c,n),fi===null?fi=[c]:fi.push(c),yt!==4&&(yt=2),t===null)return!0;a=qr(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=s&-s,n.lanes|=e,e=qc(n.stateNode,a,e),kc(n,e),!1;case 1:if(t=n.type,c=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||c!==null&&typeof c.componentDidCatch=="function"&&(ya===null||!ya.has(c))))return n.flags|=65536,s&=-s,n.lanes|=s,s=Eh(s),Ch(s,e,n,a),kc(n,s),!1}n=n.return}while(n!==null);return!1}var Vc=Error(u(461)),_t=!1;function Vt(e,t,n,a){t.child=e===null?Ap(t,null,n,a):ro(t,e.child,n,a)}function Sh(e,t,n,a,s){n=n.render;var c=t.ref;if("ref"in a){var p={};for(var g in a)g!=="ref"&&(p[g]=a[g])}else p=a;return Za(t),a=Sc(e,t,n,p,c,s),g=Fc(),e!==null&&!_t?(Dc(e,t,s),On(e,t,s)):(Ve&&g&&lc(t),t.flags|=1,Vt(e,t,a,s),t.child)}function Fh(e,t,n,a,s){if(e===null){var c=n.type;return typeof c=="function"&&!nc(c)&&c.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=c,Dh(e,t,c,a,s)):(e=ts(n.type,null,a,t,t.mode,s),e.ref=t.ref,e.return=t,t.child=e)}if(c=e.child,!Zc(e,s)){var p=c.memoizedProps;if(n=n.compare,n=n!==null?n:Vl,n(p,a)&&e.ref===t.ref)return On(e,t,s)}return t.flags|=1,e=An(c,a),e.ref=t.ref,e.return=t,t.child=e}function Dh(e,t,n,a,s){if(e!==null){var c=e.memoizedProps;if(Vl(c,a)&&e.ref===t.ref)if(_t=!1,t.pendingProps=a=c,Zc(e,s))(e.flags&131072)!==0&&(_t=!0);else return t.lanes=e.lanes,On(e,t,s)}return Wc(e,t,n,a,s)}function Ah(e,t,n,a){var s=a.children,c=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(c=c!==null?c.baseLanes|n:n,e!==null){for(a=t.child=e.child,s=0;a!==null;)s=s|a.lanes|a.childLanes,a=a.sibling;a=s&~c}else a=0,t.child=null;return Bh(e,t,c,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&os(t,c!==null?c.cachePool:null),c!==null?_p(t,c):wc(),jp(t);else return a=t.lanes=536870912,Bh(e,t,c!==null?c.baseLanes|n:n,n,a)}else c!==null?(os(t,c.cachePool),_p(t,c),ga(),t.memoizedState=null):(e!==null&&os(t,null),wc(),ga());return Vt(e,t,s,n),t.child}function oi(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Bh(e,t,n,a,s){var c=mc();return c=c===null?null:{parent:Bt._currentValue,pool:c},t.memoizedState={baseLanes:n,cachePool:c},e!==null&&os(t,null),wc(),jp(t),e!==null&&Uo(e,t,a,!0),t.childLanes=s,null}function ws(e,t){return t=Es({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Nh(e,t,n){return ro(t,e.child,null,n),e=ws(t,t.pendingProps),e.flags|=2,jr(t),t.memoizedState=null,e}function mk(e,t,n){var a=t.pendingProps,s=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(Ve){if(a.mode==="hidden")return e=ws(t,a),t.lanes=536870912,oi(null,e);if(Ec(t),(e=st)?(e=Vm(e,Hr),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:sa!==null?{id:fn,overflow:pn}:null,retryLane:536870912,hydrationErrors:null},n=pp(e),n.return=t,t.child=n,$t=t,st=null)):e=null,e===null)throw ca(t);return t.lanes=536870912,null}return ws(t,a)}var c=e.memoizedState;if(c!==null){var p=c.dehydrated;if(Ec(t),s)if(t.flags&256)t.flags&=-257,t=Nh(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(u(558));else if(_t||Uo(e,t,n,!1),s=(n&e.childLanes)!==0,_t||s){if(a=at,a!==null&&(p=dn(a,n),p!==0&&p!==c.retryLane))throw c.retryLane=p,Ka(e,p),kr(a,e,p),Vc;js(),t=Nh(e,t,n)}else e=c.treeContext,st=Qr(p.nextSibling),$t=t,Ve=!0,ua=null,Hr=!1,e!==null&&gp(t,e),t=ws(t,a),t.flags|=4096;return t}return e=An(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function xs(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(u(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function Wc(e,t,n,a,s){return Za(t),n=Sc(e,t,n,a,void 0,s),a=Fc(),e!==null&&!_t?(Dc(e,t,s),On(e,t,s)):(Ve&&a&&lc(t),t.flags|=1,Vt(e,t,n,s),t.child)}function _h(e,t,n,a,s,c){return Za(t),t.updateQueue=null,n=Op(t,a,n,s),Rp(e),a=Fc(),e!==null&&!_t?(Dc(e,t,c),On(e,t,c)):(Ve&&a&&lc(t),t.flags|=1,Vt(e,t,n,c),t.child)}function jh(e,t,n,a,s){if(Za(t),t.stateNode===null){var c=To,p=n.contextType;typeof p=="object"&&p!==null&&(c=qt(p)),c=new n(a,c),t.memoizedState=c.state!==null&&c.state!==void 0?c.state:null,c.updater=$c,t.stateNode=c,c._reactInternals=t,c=t.stateNode,c.props=a,c.state=t.memoizedState,c.refs={},vc(t),p=n.contextType,c.context=typeof p=="object"&&p!==null?qt(p):To,c.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&(Uc(t,n,p,a),c.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof c.getSnapshotBeforeUpdate=="function"||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(p=c.state,typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount(),p!==c.state&&$c.enqueueReplaceState(c,c.state,null),ei(t,a,c,s),Yl(),c.state=t.memoizedState),typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){c=t.stateNode;var g=t.memoizedProps,w=ao(n,g);c.props=w;var j=c.context,U=n.contextType;p=To,typeof U=="object"&&U!==null&&(p=qt(U));var K=n.getDerivedStateFromProps;U=typeof K=="function"||typeof c.getSnapshotBeforeUpdate=="function",g=t.pendingProps!==g,U||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(g||j!==p)&&bh(t,c,a,p),fa=!1;var z=t.memoizedState;c.state=z,ei(t,a,c,s),Yl(),j=t.memoizedState,g||z!==j||fa?(typeof K=="function"&&(Uc(t,n,K,a),j=t.memoizedState),(w=fa||vh(t,n,w,a,z,j,p))?(U||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount()),typeof c.componentDidMount=="function"&&(t.flags|=4194308)):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=j),c.props=a,c.state=j,c.context=p,a=w):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{c=t.stateNode,bc(e,t),p=t.memoizedProps,U=ao(n,p),c.props=U,K=t.pendingProps,z=c.context,j=n.contextType,w=To,typeof j=="object"&&j!==null&&(w=qt(j)),g=n.getDerivedStateFromProps,(j=typeof g=="function"||typeof c.getSnapshotBeforeUpdate=="function")||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(p!==K||z!==w)&&bh(t,c,a,w),fa=!1,z=t.memoizedState,c.state=z,ei(t,a,c,s),Yl();var M=t.memoizedState;p!==K||z!==M||fa||e!==null&&e.dependencies!==null&&ns(e.dependencies)?(typeof g=="function"&&(Uc(t,n,g,a),M=t.memoizedState),(U=fa||vh(t,n,U,a,z,M,w)||e!==null&&e.dependencies!==null&&ns(e.dependencies))?(j||typeof c.UNSAFE_componentWillUpdate!="function"&&typeof c.componentWillUpdate!="function"||(typeof c.componentWillUpdate=="function"&&c.componentWillUpdate(a,M,w),typeof c.UNSAFE_componentWillUpdate=="function"&&c.UNSAFE_componentWillUpdate(a,M,w)),typeof c.componentDidUpdate=="function"&&(t.flags|=4),typeof c.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&z===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&z===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=M),c.props=a,c.state=M,c.context=w,a=U):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&z===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&z===e.memoizedState||(t.flags|=1024),a=!1)}return c=a,xs(e,t),a=(t.flags&128)!==0,c||a?(c=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:c.render(),t.flags|=1,e!==null&&a?(t.child=ro(t,e.child,null,s),t.child=ro(t,null,n,s)):Vt(e,t,n,s),t.memoizedState=c.state,e=t.child):e=On(e,t,s),e}function Rh(e,t,n,a){return Xa(),t.flags|=256,Vt(e,t,n,a),t.child}var Hc={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Qc(e){return{baseLanes:e,cachePool:xp()}}function Kc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=Or),e}function Oh(e,t,n){var a=t.pendingProps,s=!1,c=(t.flags&128)!==0,p;if((p=c)||(p=e!==null&&e.memoizedState===null?!1:(St.current&2)!==0),p&&(s=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(Ve){if(s?ma(t):ga(),(e=st)?(e=Vm(e,Hr),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:sa!==null?{id:fn,overflow:pn}:null,retryLane:536870912,hydrationErrors:null},n=pp(e),n.return=t,t.child=n,$t=t,st=null)):e=null,e===null)throw ca(t);return Ad(e)?t.lanes=32:t.lanes=536870912,null}var g=a.children;return a=a.fallback,s?(ga(),s=t.mode,g=Es({mode:"hidden",children:g},s),a=Ja(a,s,n,null),g.return=t,a.return=t,g.sibling=a,t.child=g,a=t.child,a.memoizedState=Qc(n),a.childLanes=Kc(e,p,n),t.memoizedState=Hc,oi(null,a)):(ma(t),Jc(t,g))}var w=e.memoizedState;if(w!==null&&(g=w.dehydrated,g!==null)){if(c)t.flags&256?(ma(t),t.flags&=-257,t=Xc(e,t,n)):t.memoizedState!==null?(ga(),t.child=e.child,t.flags|=128,t=null):(ga(),g=a.fallback,s=t.mode,a=Es({mode:"visible",children:a.children},s),g=Ja(g,s,n,null),g.flags|=2,a.return=t,g.return=t,a.sibling=g,t.child=a,ro(t,e.child,null,n),a=t.child,a.memoizedState=Qc(n),a.childLanes=Kc(e,p,n),t.memoizedState=Hc,t=oi(null,a));else if(ma(t),Ad(g)){if(p=g.nextSibling&&g.nextSibling.dataset,p)var j=p.dgst;p=j,a=Error(u(419)),a.stack="",a.digest=p,Ql({value:a,source:null,stack:null}),t=Xc(e,t,n)}else if(_t||Uo(e,t,n,!1),p=(n&e.childLanes)!==0,_t||p){if(p=at,p!==null&&(a=dn(p,n),a!==0&&a!==w.retryLane))throw w.retryLane=a,Ka(e,a),kr(p,e,a),Vc;Dd(g)||js(),t=Xc(e,t,n)}else Dd(g)?(t.flags|=192,t.child=e.child,t=null):(e=w.treeContext,st=Qr(g.nextSibling),$t=t,Ve=!0,ua=null,Hr=!1,e!==null&&gp(t,e),t=Jc(t,a.children),t.flags|=4096);return t}return s?(ga(),g=a.fallback,s=t.mode,w=e.child,j=w.sibling,a=An(w,{mode:"hidden",children:a.children}),a.subtreeFlags=w.subtreeFlags&65011712,j!==null?g=An(j,g):(g=Ja(g,s,n,null),g.flags|=2),g.return=t,a.return=t,a.sibling=g,t.child=a,oi(null,a),a=t.child,g=e.child.memoizedState,g===null?g=Qc(n):(s=g.cachePool,s!==null?(w=Bt._currentValue,s=s.parent!==w?{parent:w,pool:w}:s):s=xp(),g={baseLanes:g.baseLanes|n,cachePool:s}),a.memoizedState=g,a.childLanes=Kc(e,p,n),t.memoizedState=Hc,oi(e.child,a)):(ma(t),n=e.child,e=n.sibling,n=An(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function Jc(e,t){return t=Es({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Es(e,t){return e=Nr(22,e,null,t),e.lanes=0,e}function Xc(e,t,n){return ro(t,e.child,null,n),e=Jc(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function zh(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),dc(e.return,t,n)}function Gc(e,t,n,a,s,c){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:s,treeForkCount:c}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=s,p.treeForkCount=c)}function Ph(e,t,n){var a=t.pendingProps,s=a.revealOrder,c=a.tail;a=a.children;var p=St.current,g=(p&2)!==0;if(g?(p=p&1|2,t.flags|=128):p&=1,W(St,p),Vt(e,t,a,n),a=Ve?Hl:0,!g&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&zh(e,n,t);else if(e.tag===19)zh(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(s){case"forwards":for(n=t.child,s=null;n!==null;)e=n.alternate,e!==null&&ds(e)===null&&(s=n),n=n.sibling;n=s,n===null?(s=t.child,t.child=null):(s=n.sibling,n.sibling=null),Gc(t,!1,s,n,c,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,s=t.child,t.child=null;s!==null;){if(e=s.alternate,e!==null&&ds(e)===null){t.child=s;break}e=s.sibling,s.sibling=n,n=s,s=e}Gc(t,!0,n,null,c,a);break;case"together":Gc(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function On(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),ka|=t.lanes,(n&t.childLanes)===0)if(e!==null){if(Uo(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(u(153));if(t.child!==null){for(e=t.child,n=An(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=An(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function Zc(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&ns(e)))}function gk(e,t,n){switch(t.tag){case 3:He(t,t.stateNode.containerInfo),da(t,Bt,e.memoizedState.cache),Xa();break;case 27:case 5:Be(t);break;case 4:He(t,t.stateNode.containerInfo);break;case 10:da(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Ec(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(ma(t),t.flags|=128,null):(n&t.child.childLanes)!==0?Oh(e,t,n):(ma(t),e=On(e,t,n),e!==null?e.sibling:null);ma(t);break;case 19:var s=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||(Uo(e,t,n,!1),a=(n&t.childLanes)!==0),s){if(a)return Ph(e,t,n);t.flags|=128}if(s=t.memoizedState,s!==null&&(s.rendering=null,s.tail=null,s.lastEffect=null),W(St,St.current),a)break;return null;case 22:return t.lanes=0,Ah(e,t,n,t.pendingProps);case 24:da(t,Bt,e.memoizedState.cache)}return On(e,t,n)}function Th(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)_t=!0;else{if(!Zc(e,n)&&(t.flags&128)===0)return _t=!1,gk(e,t,n);_t=(e.flags&131072)!==0}else _t=!1,Ve&&(t.flags&1048576)!==0&&mp(t,Hl,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=eo(t.elementType),t.type=e,typeof e=="function")nc(e)?(a=ao(e,a),t.tag=1,t=jh(null,t,e,a,n)):(t.tag=0,t=Wc(null,t,e,a,n));else{if(e!=null){var s=e.$$typeof;if(s===D){t.tag=11,t=Sh(null,t,e,a,n);break e}else if(s===X){t.tag=14,t=Fh(null,t,e,a,n);break e}}throw t=Se(e)||e,Error(u(306,t,""))}}return t;case 0:return Wc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,s=ao(a,t.pendingProps),jh(e,t,a,s,n);case 3:e:{if(He(t,t.stateNode.containerInfo),e===null)throw Error(u(387));a=t.pendingProps;var c=t.memoizedState;s=c.element,bc(e,t),ei(t,a,null,n);var p=t.memoizedState;if(a=p.cache,da(t,Bt,a),a!==c.cache&&fc(t,[Bt],n,!0),Yl(),a=p.element,c.isDehydrated)if(c={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=c,t.memoizedState=c,t.flags&256){t=Rh(e,t,a,n);break e}else if(a!==s){s=qr(Error(u(424)),t),Ql(s),t=Rh(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(st=Qr(e.firstChild),$t=t,Ve=!0,ua=null,Hr=!0,n=Ap(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(Xa(),a===s){t=On(e,t,n);break e}Vt(e,t,a,n)}t=t.child}return t;case 26:return xs(e,t),e===null?(n=Xm(t.type,null,t.pendingProps,null))?t.memoizedState=n:Ve||(n=t.type,e=t.pendingProps,a=Us(ee.current).createElement(n),a[pt]=t,a[ht]=e,Wt(a,n,e),gt(a),t.stateNode=a):t.memoizedState=Xm(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Be(t),e===null&&Ve&&(a=t.stateNode=Qm(t.type,t.pendingProps,ee.current),$t=t,Hr=!0,s=st,Ca(t.type)?(Bd=s,st=Qr(a.firstChild)):st=s),Vt(e,t,t.pendingProps.children,n),xs(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&Ve&&((s=a=st)&&(a=Vk(a,t.type,t.pendingProps,Hr),a!==null?(t.stateNode=a,$t=t,st=Qr(a.firstChild),Hr=!1,s=!0):s=!1),s||ca(t)),Be(t),s=t.type,c=t.pendingProps,p=e!==null?e.memoizedProps:null,a=c.children,Cd(s,c)?a=null:p!==null&&Cd(s,p)&&(t.flags|=32),t.memoizedState!==null&&(s=Sc(e,t,ik,null,null,n),yi._currentValue=s),xs(e,t),Vt(e,t,a,n),t.child;case 6:return e===null&&Ve&&((e=n=st)&&(n=Wk(n,t.pendingProps,Hr),n!==null?(t.stateNode=n,$t=t,st=null,e=!0):e=!1),e||ca(t)),null;case 13:return Oh(e,t,n);case 4:return He(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=ro(t,null,a,n):Vt(e,t,a,n),t.child;case 11:return Sh(e,t,t.type,t.pendingProps,n);case 7:return Vt(e,t,t.pendingProps,n),t.child;case 8:return Vt(e,t,t.pendingProps.children,n),t.child;case 12:return Vt(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,da(t,t.type,a.value),Vt(e,t,a.children,n),t.child;case 9:return s=t.type._context,a=t.pendingProps.children,Za(t),s=qt(s),a=a(s),t.flags|=1,Vt(e,t,a,n),t.child;case 14:return Fh(e,t,t.type,t.pendingProps,n);case 15:return Dh(e,t,t.type,t.pendingProps,n);case 19:return Ph(e,t,n);case 31:return mk(e,t,n);case 22:return Ah(e,t,n,t.pendingProps);case 24:return Za(t),a=qt(Bt),e===null?(s=mc(),s===null&&(s=at,c=pc(),s.pooledCache=c,c.refCount++,c!==null&&(s.pooledCacheLanes|=n),s=c),t.memoizedState={parent:a,cache:s},vc(t),da(t,Bt,s)):((e.lanes&n)!==0&&(bc(e,t),ei(t,null,null,n),Yl()),s=e.memoizedState,c=t.memoizedState,s.parent!==a?(s={parent:a,cache:a},t.memoizedState=s,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=s),da(t,Bt,a)):(a=c.cache,da(t,Bt,a),a!==s.cache&&fc(t,[Bt],n,!0))),Vt(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(u(156,t.tag))}function zn(e){e.flags|=4}function Yc(e,t,n,a,s){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(s&335544128)===s)if(e.stateNode.complete)e.flags|=8192;else if(cm())e.flags|=8192;else throw to=is,gc}else e.flags&=-16777217}function Lh(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!tg(t))if(cm())e.flags|=8192;else throw to=is,gc}function Cs(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Eo():536870912,e.lanes|=t,Yo|=t)}function li(e,t){if(!Ve)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function ut(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var s=e.child;s!==null;)n|=s.lanes|s.childLanes,a|=s.subtreeFlags&65011712,a|=s.flags&65011712,s.return=e,s=s.sibling;else for(s=e.child;s!==null;)n|=s.lanes|s.childLanes,a|=s.subtreeFlags,a|=s.flags,s.return=e,s=s.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function vk(e,t,n){var a=t.pendingProps;switch(ic(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return ut(t),null;case 1:return ut(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),_n(Bt),Ue(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(Io(t)?zn(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,uc())),ut(t),null;case 26:var s=t.type,c=t.memoizedState;return e===null?(zn(t),c!==null?(ut(t),Lh(t,c)):(ut(t),Yc(t,s,null,a,n))):c?c!==e.memoizedState?(zn(t),ut(t),Lh(t,c)):(ut(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&zn(t),ut(t),Yc(t,s,e,a,n)),null;case 27:if(Ne(t),n=ee.current,s=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&zn(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return ut(t),null}e=te.current,Io(t)?vp(t):(e=Qm(s,a,n),t.stateNode=e,zn(t))}return ut(t),null;case 5:if(Ne(t),s=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&zn(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return ut(t),null}if(c=te.current,Io(t))vp(t);else{var p=Us(ee.current);switch(c){case 1:c=p.createElementNS("http://www.w3.org/2000/svg",s);break;case 2:c=p.createElementNS("http://www.w3.org/1998/Math/MathML",s);break;default:switch(s){case"svg":c=p.createElementNS("http://www.w3.org/2000/svg",s);break;case"math":c=p.createElementNS("http://www.w3.org/1998/Math/MathML",s);break;case"script":c=p.createElement("div"),c.innerHTML="<script><\/script>",c=c.removeChild(c.firstChild);break;case"select":c=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?c.multiple=!0:a.size&&(c.size=a.size);break;default:c=typeof a.is=="string"?p.createElement(s,{is:a.is}):p.createElement(s)}}c[pt]=t,c[ht]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)c.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=c;e:switch(Wt(c,s,a),s){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&zn(t)}}return ut(t),Yc(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&zn(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(u(166));if(e=ee.current,Io(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,s=$t,s!==null)switch(s.tag){case 27:case 5:a=s.memoizedProps}e[pt]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||Pm(e.nodeValue,n)),e||ca(t,!0)}else e=Us(e).createTextNode(a),e[pt]=t,t.stateNode=e}return ut(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=Io(t),n!==null){if(e===null){if(!a)throw Error(u(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(557));e[pt]=t}else Xa(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;ut(t),e=!1}else n=uc(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(jr(t),t):(jr(t),null);if((t.flags&128)!==0)throw Error(u(558))}return ut(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(s=Io(t),a!==null&&a.dehydrated!==null){if(e===null){if(!s)throw Error(u(318));if(s=t.memoizedState,s=s!==null?s.dehydrated:null,!s)throw Error(u(317));s[pt]=t}else Xa(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;ut(t),s=!1}else s=uc(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=s),s=!0;if(!s)return t.flags&256?(jr(t),t):(jr(t),null)}return jr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,s=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(s=a.alternate.memoizedState.cachePool.pool),c=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(c=a.memoizedState.cachePool.pool),c!==s&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),Cs(t,t.updateQueue),ut(t),null);case 4:return Ue(),e===null&&kd(t.stateNode.containerInfo),ut(t),null;case 10:return _n(t.type),ut(t),null;case 19:if(L(St),a=t.memoizedState,a===null)return ut(t),null;if(s=(t.flags&128)!==0,c=a.rendering,c===null)if(s)li(a,!1);else{if(yt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(c=ds(e),c!==null){for(t.flags|=128,li(a,!1),e=c.updateQueue,t.updateQueue=e,Cs(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)fp(n,e),n=n.sibling;return W(St,St.current&1|2),Ve&&Bn(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&Ot()>Bs&&(t.flags|=128,s=!0,li(a,!1),t.lanes=4194304)}else{if(!s)if(e=ds(c),e!==null){if(t.flags|=128,s=!0,e=e.updateQueue,t.updateQueue=e,Cs(t,e),li(a,!0),a.tail===null&&a.tailMode==="hidden"&&!c.alternate&&!Ve)return ut(t),null}else 2*Ot()-a.renderingStartTime>Bs&&n!==536870912&&(t.flags|=128,s=!0,li(a,!1),t.lanes=4194304);a.isBackwards?(c.sibling=t.child,t.child=c):(e=a.last,e!==null?e.sibling=c:t.child=c,a.last=c)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=Ot(),e.sibling=null,n=St.current,W(St,s?n&1|2:n&1),Ve&&Bn(t,a.treeForkCount),e):(ut(t),null);case 22:case 23:return jr(t),xc(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(ut(t),t.subtreeFlags&6&&(t.flags|=8192)):ut(t),n=t.updateQueue,n!==null&&Cs(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&L(Ya),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),_n(Bt),ut(t),null;case 25:return null;case 30:return null}throw Error(u(156,t.tag))}function bk(e,t){switch(ic(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return _n(Bt),Ue(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return Ne(t),null;case 31:if(t.memoizedState!==null){if(jr(t),t.alternate===null)throw Error(u(340));Xa()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(jr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(u(340));Xa()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return L(St),null;case 4:return Ue(),null;case 10:return _n(t.type),null;case 22:case 23:return jr(t),xc(),e!==null&&L(Ya),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return _n(Bt),null;case 25:return null;default:return null}}function Mh(e,t){switch(ic(t),t.tag){case 3:_n(Bt),Ue();break;case 26:case 27:case 5:Ne(t);break;case 4:Ue();break;case 31:t.memoizedState!==null&&jr(t);break;case 13:jr(t);break;case 19:L(St);break;case 10:_n(t.type);break;case 22:case 23:jr(t),xc(),e!==null&&L(Ya);break;case 24:_n(Bt)}}function ii(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var s=a.next;n=s;do{if((n.tag&e)===e){a=void 0;var c=n.create,p=n.inst;a=c(),p.destroy=a}n=n.next}while(n!==s)}}catch(g){et(t,t.return,g)}}function va(e,t,n){try{var a=t.updateQueue,s=a!==null?a.lastEffect:null;if(s!==null){var c=s.next;a=c;do{if((a.tag&e)===e){var p=a.inst,g=p.destroy;if(g!==void 0){p.destroy=void 0,s=t;var w=n,j=g;try{j()}catch(U){et(s,w,U)}}}a=a.next}while(a!==c)}}catch(U){et(t,t.return,U)}}function Ih(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{Np(t,n)}catch(a){et(e,e.return,a)}}}function Uh(e,t,n){n.props=ao(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){et(e,t,a)}}function si(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(s){et(e,t,s)}}function hn(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(s){et(e,t,s)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(s){et(e,t,s)}else n.current=null}function $h(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(s){et(e,e.return,s)}}function ed(e,t,n){try{var a=e.stateNode;Lk(a,e.type,n,t),a[ht]=t}catch(s){et(e,e.return,s)}}function qh(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Ca(e.type)||e.tag===4}function td(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||qh(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Ca(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function rd(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=rn));else if(a!==4&&(a===27&&Ca(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(rd(e,t,n),e=e.sibling;e!==null;)rd(e,t,n),e=e.sibling}function Ss(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&Ca(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(Ss(e,t,n),e=e.sibling;e!==null;)Ss(e,t,n),e=e.sibling}function Vh(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,s=t.attributes;s.length;)t.removeAttributeNode(s[0]);Wt(t,a,n),t[pt]=e,t[ht]=n}catch(c){et(e,e.return,c)}}var Pn=!1,jt=!1,nd=!1,Wh=typeof WeakSet=="function"?WeakSet:Set,Ut=null;function kk(e,t){if(e=e.containerInfo,xd=Ks,e=np(e),Xu(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var s=a.anchorOffset,c=a.focusNode;a=a.focusOffset;try{n.nodeType,c.nodeType}catch{n=null;break e}var p=0,g=-1,w=-1,j=0,U=0,K=e,z=null;t:for(;;){for(var M;K!==n||s!==0&&K.nodeType!==3||(g=p+s),K!==c||a!==0&&K.nodeType!==3||(w=p+a),K.nodeType===3&&(p+=K.nodeValue.length),(M=K.firstChild)!==null;)z=K,K=M;for(;;){if(K===e)break t;if(z===n&&++j===s&&(g=p),z===c&&++U===a&&(w=p),(M=K.nextSibling)!==null)break;K=z,z=K.parentNode}K=M}n=g===-1||w===-1?null:{start:g,end:w}}else n=null}n=n||{start:0,end:0}}else n=null;for(Ed={focusedElem:e,selectionRange:n},Ks=!1,Ut=t;Ut!==null;)if(t=Ut,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Ut=e;else for(;Ut!==null;){switch(t=Ut,c=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)s=e[n],s.ref.impl=s.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&c!==null){e=void 0,n=t,s=c.memoizedProps,c=c.memoizedState,a=n.stateNode;try{var de=ao(n.type,s);e=a.getSnapshotBeforeUpdate(de,c),a.__reactInternalSnapshotBeforeUpdate=e}catch(Ee){et(n,n.return,Ee)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)Fd(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Fd(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(u(163))}if(e=t.sibling,e!==null){e.return=t.return,Ut=e;break}Ut=t.return}}function Hh(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:Ln(e,n),a&4&&ii(5,n);break;case 1:if(Ln(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){et(n,n.return,p)}else{var s=ao(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(s,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){et(n,n.return,p)}}a&64&&Ih(n),a&512&&si(n,n.return);break;case 3:if(Ln(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{Np(e,t)}catch(p){et(n,n.return,p)}}break;case 27:t===null&&a&4&&Vh(n);case 26:case 5:Ln(e,n),t===null&&a&4&&$h(n),a&512&&si(n,n.return);break;case 12:Ln(e,n);break;case 31:Ln(e,n),a&4&&Jh(e,n);break;case 13:Ln(e,n),a&4&&Xh(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Ak.bind(null,n),Hk(e,n))));break;case 22:if(a=n.memoizedState!==null||Pn,!a){t=t!==null&&t.memoizedState!==null||jt,s=Pn;var c=jt;Pn=a,(jt=t)&&!c?Mn(e,n,(n.subtreeFlags&8772)!==0):Ln(e,n),Pn=s,jt=c}break;case 30:break;default:Ln(e,n)}}function Qh(e){var t=e.alternate;t!==null&&(e.alternate=null,Qh(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&Ae(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var mt=null,mr=!1;function Tn(e,t,n){for(n=n.child;n!==null;)Kh(e,t,n),n=n.sibling}function Kh(e,t,n){if(er&&typeof er.onCommitFiberUnmount=="function")try{er.onCommitFiberUnmount(Gn,n)}catch{}switch(n.tag){case 26:jt||hn(n,t),Tn(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:jt||hn(n,t);var a=mt,s=mr;Ca(n.type)&&(mt=n.stateNode,mr=!1),Tn(e,t,n),vi(n.stateNode),mt=a,mr=s;break;case 5:jt||hn(n,t);case 6:if(a=mt,s=mr,mt=null,Tn(e,t,n),mt=a,mr=s,mt!==null)if(mr)try{(mt.nodeType===9?mt.body:mt.nodeName==="HTML"?mt.ownerDocument.body:mt).removeChild(n.stateNode)}catch(c){et(n,t,c)}else try{mt.removeChild(n.stateNode)}catch(c){et(n,t,c)}break;case 18:mt!==null&&(mr?(e=mt,$m(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),il(e)):$m(mt,n.stateNode));break;case 4:a=mt,s=mr,mt=n.stateNode.containerInfo,mr=!0,Tn(e,t,n),mt=a,mr=s;break;case 0:case 11:case 14:case 15:va(2,n,t),jt||va(4,n,t),Tn(e,t,n);break;case 1:jt||(hn(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&Uh(n,t,a)),Tn(e,t,n);break;case 21:Tn(e,t,n);break;case 22:jt=(a=jt)||n.memoizedState!==null,Tn(e,t,n),jt=a;break;default:Tn(e,t,n)}}function Jh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{il(e)}catch(n){et(t,t.return,n)}}}function Xh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{il(e)}catch(n){et(t,t.return,n)}}function yk(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Wh),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Wh),t;default:throw Error(u(435,e.tag))}}function Fs(e,t){var n=yk(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var s=Bk.bind(null,e,a);a.then(s,s)}})}function gr(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var s=n[a],c=e,p=t,g=p;e:for(;g!==null;){switch(g.tag){case 27:if(Ca(g.type)){mt=g.stateNode,mr=!1;break e}break;case 5:mt=g.stateNode,mr=!1;break e;case 3:case 4:mt=g.stateNode.containerInfo,mr=!0;break e}g=g.return}if(mt===null)throw Error(u(160));Kh(c,p,s),mt=null,mr=!1,c=s.alternate,c!==null&&(c.return=null),s.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Gh(t,e),t=t.sibling}var ln=null;function Gh(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:gr(t,e),vr(e),a&4&&(va(3,e,e.return),ii(3,e),va(5,e,e.return));break;case 1:gr(t,e),vr(e),a&512&&(jt||n===null||hn(n,n.return)),a&64&&Pn&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var s=ln;if(gr(t,e),vr(e),a&512&&(jt||n===null||hn(n,n.return)),a&4){var c=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,s=s.ownerDocument||s;t:switch(a){case"title":c=s.getElementsByTagName("title")[0],(!c||c[Mr]||c[pt]||c.namespaceURI==="http://www.w3.org/2000/svg"||c.hasAttribute("itemprop"))&&(c=s.createElement(a),s.head.insertBefore(c,s.querySelector("head > title"))),Wt(c,a,n),c[pt]=e,gt(c),a=c;break e;case"link":var p=Ym("link","href",s).get(a+(n.href||""));if(p){for(var g=0;g<p.length;g++)if(c=p[g],c.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&c.getAttribute("rel")===(n.rel==null?null:n.rel)&&c.getAttribute("title")===(n.title==null?null:n.title)&&c.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(g,1);break t}}c=s.createElement(a),Wt(c,a,n),s.head.appendChild(c);break;case"meta":if(p=Ym("meta","content",s).get(a+(n.content||""))){for(g=0;g<p.length;g++)if(c=p[g],c.getAttribute("content")===(n.content==null?null:""+n.content)&&c.getAttribute("name")===(n.name==null?null:n.name)&&c.getAttribute("property")===(n.property==null?null:n.property)&&c.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&c.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(g,1);break t}}c=s.createElement(a),Wt(c,a,n),s.head.appendChild(c);break;default:throw Error(u(468,a))}c[pt]=e,gt(c),a=c}e.stateNode=a}else eg(s,e.type,e.stateNode);else e.stateNode=Zm(s,a,e.memoizedProps);else c!==a?(c===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):c.count--,a===null?eg(s,e.type,e.stateNode):Zm(s,a,e.memoizedProps)):a===null&&e.stateNode!==null&&ed(e,e.memoizedProps,n.memoizedProps)}break;case 27:gr(t,e),vr(e),a&512&&(jt||n===null||hn(n,n.return)),n!==null&&a&4&&ed(e,e.memoizedProps,n.memoizedProps);break;case 5:if(gr(t,e),vr(e),a&512&&(jt||n===null||hn(n,n.return)),e.flags&32){s=e.stateNode;try{Cn(s,"")}catch(de){et(e,e.return,de)}}a&4&&e.stateNode!=null&&(s=e.memoizedProps,ed(e,s,n!==null?n.memoizedProps:s)),a&1024&&(nd=!0);break;case 6:if(gr(t,e),vr(e),a&4){if(e.stateNode===null)throw Error(u(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(de){et(e,e.return,de)}}break;case 3:if(Vs=null,s=ln,ln=$s(t.containerInfo),gr(t,e),ln=s,vr(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{il(t.containerInfo)}catch(de){et(e,e.return,de)}nd&&(nd=!1,Zh(e));break;case 4:a=ln,ln=$s(e.stateNode.containerInfo),gr(t,e),vr(e),ln=a;break;case 12:gr(t,e),vr(e);break;case 31:gr(t,e),vr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 13:gr(t,e),vr(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(As=Ot()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 22:s=e.memoizedState!==null;var w=n!==null&&n.memoizedState!==null,j=Pn,U=jt;if(Pn=j||s,jt=U||w,gr(t,e),jt=U,Pn=j,vr(e),a&8192)e:for(t=e.stateNode,t._visibility=s?t._visibility&-2:t._visibility|1,s&&(n===null||w||Pn||jt||oo(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){w=n=t;try{if(c=w.stateNode,s)p=c.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{g=w.stateNode;var K=w.memoizedProps.style,z=K!=null&&K.hasOwnProperty("display")?K.display:null;g.style.display=z==null||typeof z=="boolean"?"":(""+z).trim()}}catch(de){et(w,w.return,de)}}}else if(t.tag===6){if(n===null){w=t;try{w.stateNode.nodeValue=s?"":w.memoizedProps}catch(de){et(w,w.return,de)}}}else if(t.tag===18){if(n===null){w=t;try{var M=w.stateNode;s?qm(M,!0):qm(w.stateNode,!1)}catch(de){et(w,w.return,de)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,Fs(e,n))));break;case 19:gr(t,e),vr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 30:break;case 21:break;default:gr(t,e),vr(e)}}function vr(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(qh(a)){n=a;break}a=a.return}if(n==null)throw Error(u(160));switch(n.tag){case 27:var s=n.stateNode,c=td(e);Ss(e,c,s);break;case 5:var p=n.stateNode;n.flags&32&&(Cn(p,""),n.flags&=-33);var g=td(e);Ss(e,g,p);break;case 3:case 4:var w=n.stateNode.containerInfo,j=td(e);rd(e,j,w);break;default:throw Error(u(161))}}catch(U){et(e,e.return,U)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Zh(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Zh(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function Ln(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Hh(e,t.alternate,t),t=t.sibling}function oo(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:va(4,t,t.return),oo(t);break;case 1:hn(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&Uh(t,t.return,n),oo(t);break;case 27:vi(t.stateNode);case 26:case 5:hn(t,t.return),oo(t);break;case 22:t.memoizedState===null&&oo(t);break;case 30:oo(t);break;default:oo(t)}e=e.sibling}}function Mn(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,s=e,c=t,p=c.flags;switch(c.tag){case 0:case 11:case 15:Mn(s,c,n),ii(4,c);break;case 1:if(Mn(s,c,n),a=c,s=a.stateNode,typeof s.componentDidMount=="function")try{s.componentDidMount()}catch(j){et(a,a.return,j)}if(a=c,s=a.updateQueue,s!==null){var g=a.stateNode;try{var w=s.shared.hiddenCallbacks;if(w!==null)for(s.shared.hiddenCallbacks=null,s=0;s<w.length;s++)Bp(w[s],g)}catch(j){et(a,a.return,j)}}n&&p&64&&Ih(c),si(c,c.return);break;case 27:Vh(c);case 26:case 5:Mn(s,c,n),n&&a===null&&p&4&&$h(c),si(c,c.return);break;case 12:Mn(s,c,n);break;case 31:Mn(s,c,n),n&&p&4&&Jh(s,c);break;case 13:Mn(s,c,n),n&&p&4&&Xh(s,c);break;case 22:c.memoizedState===null&&Mn(s,c,n),si(c,c.return);break;case 30:break;default:Mn(s,c,n)}t=t.sibling}}function ad(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&Kl(n))}function od(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Kl(e))}function sn(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Yh(e,t,n,a),t=t.sibling}function Yh(e,t,n,a){var s=t.flags;switch(t.tag){case 0:case 11:case 15:sn(e,t,n,a),s&2048&&ii(9,t);break;case 1:sn(e,t,n,a);break;case 3:sn(e,t,n,a),s&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Kl(e)));break;case 12:if(s&2048){sn(e,t,n,a),e=t.stateNode;try{var c=t.memoizedProps,p=c.id,g=c.onPostCommit;typeof g=="function"&&g(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(w){et(t,t.return,w)}}else sn(e,t,n,a);break;case 31:sn(e,t,n,a);break;case 13:sn(e,t,n,a);break;case 23:break;case 22:c=t.stateNode,p=t.alternate,t.memoizedState!==null?c._visibility&2?sn(e,t,n,a):ui(e,t):c._visibility&2?sn(e,t,n,a):(c._visibility|=2,Xo(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),s&2048&&ad(p,t);break;case 24:sn(e,t,n,a),s&2048&&od(t.alternate,t);break;default:sn(e,t,n,a)}}function Xo(e,t,n,a,s){for(s=s&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var c=e,p=t,g=n,w=a,j=p.flags;switch(p.tag){case 0:case 11:case 15:Xo(c,p,g,w,s),ii(8,p);break;case 23:break;case 22:var U=p.stateNode;p.memoizedState!==null?U._visibility&2?Xo(c,p,g,w,s):ui(c,p):(U._visibility|=2,Xo(c,p,g,w,s)),s&&j&2048&&ad(p.alternate,p);break;case 24:Xo(c,p,g,w,s),s&&j&2048&&od(p.alternate,p);break;default:Xo(c,p,g,w,s)}t=t.sibling}}function ui(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,s=a.flags;switch(a.tag){case 22:ui(n,a),s&2048&&ad(a.alternate,a);break;case 24:ui(n,a),s&2048&&od(a.alternate,a);break;default:ui(n,a)}t=t.sibling}}var ci=8192;function Go(e,t,n){if(e.subtreeFlags&ci)for(e=e.child;e!==null;)em(e,t,n),e=e.sibling}function em(e,t,n){switch(e.tag){case 26:Go(e,t,n),e.flags&ci&&e.memoizedState!==null&&ay(n,ln,e.memoizedState,e.memoizedProps);break;case 5:Go(e,t,n);break;case 3:case 4:var a=ln;ln=$s(e.stateNode.containerInfo),Go(e,t,n),ln=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=ci,ci=16777216,Go(e,t,n),ci=a):Go(e,t,n));break;default:Go(e,t,n)}}function tm(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function di(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Ut=a,nm(a,e)}tm(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)rm(e),e=e.sibling}function rm(e){switch(e.tag){case 0:case 11:case 15:di(e),e.flags&2048&&va(9,e,e.return);break;case 3:di(e);break;case 12:di(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Ds(e)):di(e);break;default:di(e)}}function Ds(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Ut=a,nm(a,e)}tm(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:va(8,t,t.return),Ds(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,Ds(t));break;default:Ds(t)}e=e.sibling}}function nm(e,t){for(;Ut!==null;){var n=Ut;switch(n.tag){case 0:case 11:case 15:va(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:Kl(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,Ut=a;else e:for(n=e;Ut!==null;){a=Ut;var s=a.sibling,c=a.return;if(Qh(a),a===n){Ut=null;break e}if(s!==null){s.return=c,Ut=s;break e}Ut=c}}}var wk={getCacheForType:function(e){var t=qt(Bt),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return qt(Bt).controller.signal}},xk=typeof WeakMap=="function"?WeakMap:Map,Ge=0,at=null,Me=null,$e=0,Ye=0,Rr=null,ba=!1,Zo=!1,ld=!1,In=0,yt=0,ka=0,lo=0,id=0,Or=0,Yo=0,fi=null,br=null,sd=!1,As=0,am=0,Bs=1/0,Ns=null,ya=null,Pt=0,wa=null,el=null,Un=0,ud=0,cd=null,om=null,pi=0,dd=null;function zr(){return(Ge&2)!==0&&$e!==0?$e&-$e:V.T!==null?vd():_l()}function lm(){if(Or===0)if(($e&536870912)===0||Ve){var e=bn;bn<<=1,(bn&3932160)===0&&(bn=262144),Or=e}else Or=536870912;return e=_r.current,e!==null&&(e.flags|=32),Or}function kr(e,t,n){(e===at&&(Ye===2||Ye===9)||e.cancelPendingCommit!==null)&&(tl(e,0),xa(e,$e,Or,!1)),Yn(e,n),((Ge&2)===0||e!==at)&&(e===at&&((Ge&2)===0&&(lo|=n),yt===4&&xa(e,$e,Or,!1)),mn(e))}function im(e,t,n){if((Ge&6)!==0)throw Error(u(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||Pe(e,t),s=a?Sk(e,t):pd(e,t,!0),c=a;do{if(s===0){Zo&&!a&&xa(e,t,0,!1);break}else{if(n=e.current.alternate,c&&!Ek(n)){s=pd(e,t,!1),c=!1;continue}if(s===2){if(c=t,e.errorRecoveryDisabledLanes&c)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var g=e;s=fi;var w=g.current.memoizedState.isDehydrated;if(w&&(tl(g,p).flags|=256),p=pd(g,p,!1),p!==2){if(ld&&!w){g.errorRecoveryDisabledLanes|=c,lo|=c,s=4;break e}c=br,br=s,c!==null&&(br===null?br=c:br.push.apply(br,c))}s=p}if(c=!1,s!==2)continue}}if(s===1){tl(e,0),xa(e,t,0,!0);break}e:{switch(a=e,c=s,c){case 0:case 1:throw Error(u(345));case 4:if((t&4194048)!==t)break;case 6:xa(a,t,Or,!ba);break e;case 2:br=null;break;case 3:case 5:break;default:throw Error(u(329))}if((t&62914560)===t&&(s=As+300-Ot(),10<s)){if(xa(a,t,Or,!ba),xt(a,0,!0)!==0)break e;Un=t,a.timeoutHandle=Im(sm.bind(null,a,n,br,Ns,sd,t,Or,lo,Yo,ba,c,"Throttled",-0,0),s);break e}sm(a,n,br,Ns,sd,t,Or,lo,Yo,ba,c,null,-0,0)}}break}while(!0);mn(e)}function sm(e,t,n,a,s,c,p,g,w,j,U,K,z,M){if(e.timeoutHandle=-1,K=t.subtreeFlags,K&8192||(K&16785408)===16785408){K={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:rn},em(t,c,K);var de=(c&62914560)===c?As-Ot():(c&4194048)===c?am-Ot():0;if(de=oy(K,de),de!==null){Un=c,e.cancelPendingCommit=de(gm.bind(null,e,t,c,n,a,s,p,g,w,U,K,null,z,M)),xa(e,c,p,!j);return}}gm(e,t,c,n,a,s,p,g,w)}function Ek(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var s=n[a],c=s.getSnapshot;s=s.value;try{if(!Br(c(),s))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function xa(e,t,n,a){t&=~id,t&=~lo,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var s=t;0<s;){var c=31-tr(s),p=1<<c;a[c]=-1,s&=~p}n!==0&&ta(e,n,t)}function _s(){return(Ge&6)===0?(hi(0),!1):!0}function fd(){if(Me!==null){if(Ye===0)var e=Me.return;else e=Me,Nn=Ga=null,Ac(e),Wo=null,Xl=0,e=Me;for(;e!==null;)Mh(e.alternate,e),e=e.return;Me=null}}function tl(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,Uk(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),Un=0,fd(),at=e,Me=n=An(e.current,null),$e=t,Ye=0,Rr=null,ba=!1,Zo=Pe(e,t),ld=!1,Yo=Or=id=lo=ka=yt=0,br=fi=null,sd=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var s=31-tr(a),c=1<<s;t|=e[s],a&=~c}return In=t,Zi(),n}function um(e,t){_e=null,V.H=ai,t===Vo||t===ls?(t=Sp(),Ye=3):t===gc?(t=Sp(),Ye=4):Ye=t===Vc?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,Rr=t,Me===null&&(yt=1,ys(e,qr(t,e.current)))}function cm(){var e=_r.current;return e===null?!0:($e&4194048)===$e?on===null:($e&62914560)===$e||($e&536870912)!==0?e===on:!1}function dm(){var e=V.H;return V.H=ai,e===null?ai:e}function fm(){var e=V.A;return V.A=wk,e}function js(){yt=4,ba||($e&4194048)!==$e&&_r.current!==null||(Zo=!0),(ka&134217727)===0&&(lo&134217727)===0||at===null||xa(at,$e,Or,!1)}function pd(e,t,n){var a=Ge;Ge|=2;var s=dm(),c=fm();(at!==e||$e!==t)&&(Ns=null,tl(e,t)),t=!1;var p=yt;e:do try{if(Ye!==0&&Me!==null){var g=Me,w=Rr;switch(Ye){case 8:fd(),p=6;break e;case 3:case 2:case 9:case 6:_r.current===null&&(t=!0);var j=Ye;if(Ye=0,Rr=null,rl(e,g,w,j),n&&Zo){p=0;break e}break;default:j=Ye,Ye=0,Rr=null,rl(e,g,w,j)}}Ck(),p=yt;break}catch(U){um(e,U)}while(!0);return t&&e.shellSuspendCounter++,Nn=Ga=null,Ge=a,V.H=s,V.A=c,Me===null&&(at=null,$e=0,Zi()),p}function Ck(){for(;Me!==null;)pm(Me)}function Sk(e,t){var n=Ge;Ge|=2;var a=dm(),s=fm();at!==e||$e!==t?(Ns=null,Bs=Ot()+500,tl(e,t)):Zo=Pe(e,t);e:do try{if(Ye!==0&&Me!==null){t=Me;var c=Rr;t:switch(Ye){case 1:Ye=0,Rr=null,rl(e,t,c,1);break;case 2:case 9:if(Ep(c)){Ye=0,Rr=null,hm(t);break}t=function(){Ye!==2&&Ye!==9||at!==e||(Ye=7),mn(e)},c.then(t,t);break e;case 3:Ye=7;break e;case 4:Ye=5;break e;case 7:Ep(c)?(Ye=0,Rr=null,hm(t)):(Ye=0,Rr=null,rl(e,t,c,7));break;case 5:var p=null;switch(Me.tag){case 26:p=Me.memoizedState;case 5:case 27:var g=Me;if(p?tg(p):g.stateNode.complete){Ye=0,Rr=null;var w=g.sibling;if(w!==null)Me=w;else{var j=g.return;j!==null?(Me=j,Rs(j)):Me=null}break t}}Ye=0,Rr=null,rl(e,t,c,5);break;case 6:Ye=0,Rr=null,rl(e,t,c,6);break;case 8:fd(),yt=6;break e;default:throw Error(u(462))}}Fk();break}catch(U){um(e,U)}while(!0);return Nn=Ga=null,V.H=a,V.A=s,Ge=n,Me!==null?0:(at=null,$e=0,Zi(),yt)}function Fk(){for(;Me!==null&&!Zr();)pm(Me)}function pm(e){var t=Th(e.alternate,e,In);e.memoizedProps=e.pendingProps,t===null?Rs(e):Me=t}function hm(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=_h(n,t,t.pendingProps,t.type,void 0,$e);break;case 11:t=_h(n,t,t.pendingProps,t.type.render,t.ref,$e);break;case 5:Ac(t);default:Mh(n,t),t=Me=fp(t,In),t=Th(n,t,In)}e.memoizedProps=e.pendingProps,t===null?Rs(e):Me=t}function rl(e,t,n,a){Nn=Ga=null,Ac(t),Wo=null,Xl=0;var s=t.return;try{if(hk(e,s,t,n,$e)){yt=1,ys(e,qr(n,e.current)),Me=null;return}}catch(c){if(s!==null)throw Me=s,c;yt=1,ys(e,qr(n,e.current)),Me=null;return}t.flags&32768?(Ve||a===1?e=!0:Zo||($e&536870912)!==0?e=!1:(ba=e=!0,(a===2||a===9||a===3||a===6)&&(a=_r.current,a!==null&&a.tag===13&&(a.flags|=16384))),mm(t,e)):Rs(t)}function Rs(e){var t=e;do{if((t.flags&32768)!==0){mm(t,ba);return}e=t.return;var n=vk(t.alternate,t,In);if(n!==null){Me=n;return}if(t=t.sibling,t!==null){Me=t;return}Me=t=e}while(t!==null);yt===0&&(yt=5)}function mm(e,t){do{var n=bk(e.alternate,e);if(n!==null){n.flags&=32767,Me=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Me=e;return}Me=e=n}while(e!==null);yt=6,Me=null}function gm(e,t,n,a,s,c,p,g,w){e.cancelPendingCommit=null;do Os();while(Pt!==0);if((Ge&6)!==0)throw Error(u(327));if(t!==null){if(t===e.current)throw Error(u(177));if(c=t.lanes|t.childLanes,c|=tc,ea(e,n,c,p,g,w),e===at&&(Me=at=null,$e=0),el=t,wa=e,Un=n,ud=c,cd=s,om=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,Nk(cn,function(){return wm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=V.T,V.T=null,s=T.p,T.p=2,p=Ge,Ge|=4;try{kk(e,t,n)}finally{Ge=p,T.p=s,V.T=a}}Pt=1,vm(),bm(),km()}}function vm(){if(Pt===1){Pt=0;var e=wa,t=el,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=V.T,V.T=null;var a=T.p;T.p=2;var s=Ge;Ge|=4;try{Gh(t,e);var c=Ed,p=np(e.containerInfo),g=c.focusedElem,w=c.selectionRange;if(p!==g&&g&&g.ownerDocument&&rp(g.ownerDocument.documentElement,g)){if(w!==null&&Xu(g)){var j=w.start,U=w.end;if(U===void 0&&(U=j),"selectionStart"in g)g.selectionStart=j,g.selectionEnd=Math.min(U,g.value.length);else{var K=g.ownerDocument||document,z=K&&K.defaultView||window;if(z.getSelection){var M=z.getSelection(),de=g.textContent.length,Ee=Math.min(w.start,de),nt=w.end===void 0?Ee:Math.min(w.end,de);!M.extend&&Ee>nt&&(p=nt,nt=Ee,Ee=p);var B=tp(g,Ee),S=tp(g,nt);if(B&&S&&(M.rangeCount!==1||M.anchorNode!==B.node||M.anchorOffset!==B.offset||M.focusNode!==S.node||M.focusOffset!==S.offset)){var _=K.createRange();_.setStart(B.node,B.offset),M.removeAllRanges(),Ee>nt?(M.addRange(_),M.extend(S.node,S.offset)):(_.setEnd(S.node,S.offset),M.addRange(_))}}}}for(K=[],M=g;M=M.parentNode;)M.nodeType===1&&K.push({element:M,left:M.scrollLeft,top:M.scrollTop});for(typeof g.focus=="function"&&g.focus(),g=0;g<K.length;g++){var $=K[g];$.element.scrollLeft=$.left,$.element.scrollTop=$.top}}Ks=!!xd,Ed=xd=null}finally{Ge=s,T.p=a,V.T=n}}e.current=t,Pt=2}}function bm(){if(Pt===2){Pt=0;var e=wa,t=el,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=V.T,V.T=null;var a=T.p;T.p=2;var s=Ge;Ge|=4;try{Hh(e,t.alternate,t)}finally{Ge=s,T.p=a,V.T=n}}Pt=3}}function km(){if(Pt===4||Pt===3){Pt=0,it();var e=wa,t=el,n=Un,a=om;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?Pt=5:(Pt=0,el=wa=null,ym(e,e.pendingLanes));var s=e.pendingLanes;if(s===0&&(ya=null),Sr(n),t=t.stateNode,er&&typeof er.onCommitFiberRoot=="function")try{er.onCommitFiberRoot(Gn,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=V.T,s=T.p,T.p=2,V.T=null;try{for(var c=e.onRecoverableError,p=0;p<a.length;p++){var g=a[p];c(g.value,{componentStack:g.stack})}}finally{V.T=t,T.p=s}}(Un&3)!==0&&Os(),mn(e),s=e.pendingLanes,(n&261930)!==0&&(s&42)!==0?e===dd?pi++:(pi=0,dd=e):pi=0,hi(0)}}function ym(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Kl(t)))}function Os(){return vm(),bm(),km(),wm()}function wm(){if(Pt!==5)return!1;var e=wa,t=ud;ud=0;var n=Sr(Un),a=V.T,s=T.p;try{T.p=32>n?32:n,V.T=null,n=cd,cd=null;var c=wa,p=Un;if(Pt=0,el=wa=null,Un=0,(Ge&6)!==0)throw Error(u(331));var g=Ge;if(Ge|=4,rm(c.current),Yh(c,c.current,p,n),Ge=g,hi(0,!1),er&&typeof er.onPostCommitFiberRoot=="function")try{er.onPostCommitFiberRoot(Gn,c)}catch{}return!0}finally{T.p=s,V.T=a,ym(e,t)}}function xm(e,t,n){t=qr(n,t),t=qc(e.stateNode,t,2),e=ha(e,t,2),e!==null&&(Yn(e,2),mn(e))}function et(e,t,n){if(e.tag===3)xm(e,e,n);else for(;t!==null;){if(t.tag===3){xm(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(ya===null||!ya.has(a))){e=qr(n,e),n=Eh(2),a=ha(t,n,2),a!==null&&(Ch(n,a,t,e),Yn(a,2),mn(a));break}}t=t.return}}function hd(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new xk;var s=new Set;a.set(t,s)}else s=a.get(t),s===void 0&&(s=new Set,a.set(t,s));s.has(n)||(ld=!0,s.add(n),e=Dk.bind(null,e,t,n),t.then(e,e))}function Dk(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,at===e&&($e&n)===n&&(yt===4||yt===3&&($e&62914560)===$e&&300>Ot()-As?(Ge&2)===0&&tl(e,0):id|=n,Yo===$e&&(Yo=0)),mn(e)}function Em(e,t){t===0&&(t=Eo()),e=Ka(e,t),e!==null&&(Yn(e,t),mn(e))}function Ak(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),Em(e,n)}function Bk(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,s=e.memoizedState;s!==null&&(n=s.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(u(314))}a!==null&&a.delete(t),Em(e,n)}function Nk(e,t){return ze(e,t)}var zs=null,nl=null,md=!1,Ps=!1,gd=!1,Ea=0;function mn(e){e!==nl&&e.next===null&&(nl===null?zs=nl=e:nl=nl.next=e),Ps=!0,md||(md=!0,jk())}function hi(e,t){if(!gd&&Ps){gd=!0;do for(var n=!1,a=zs;a!==null;){if(e!==0){var s=a.pendingLanes;if(s===0)var c=0;else{var p=a.suspendedLanes,g=a.pingedLanes;c=(1<<31-tr(42|e)+1)-1,c&=s&~(p&~g),c=c&201326741?c&201326741|1:c?c|2:0}c!==0&&(n=!0,Dm(a,c))}else c=$e,c=xt(a,a===at?c:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(c&3)===0||Pe(a,c)||(n=!0,Dm(a,c));a=a.next}while(n);gd=!1}}function _k(){Cm()}function Cm(){Ps=md=!1;var e=0;Ea!==0&&Ik()&&(e=Ea);for(var t=Ot(),n=null,a=zs;a!==null;){var s=a.next,c=Sm(a,t);c===0?(a.next=null,n===null?zs=s:n.next=s,s===null&&(nl=n)):(n=a,(e!==0||(c&3)!==0)&&(Ps=!0)),a=s}Pt!==0&&Pt!==5||hi(e),Ea!==0&&(Ea=0)}function Sm(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,s=e.expirationTimes,c=e.pendingLanes&-62914561;0<c;){var p=31-tr(c),g=1<<p,w=s[p];w===-1?((g&n)===0||(g&a)!==0)&&(s[p]=$a(g,t)):w<=t&&(e.expiredLanes|=g),c&=~g}if(t=at,n=$e,n=xt(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(Ye===2||Ye===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&ft(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||Pe(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&ft(a),Sr(n)){case 2:case 8:n=wo;break;case 32:n=cn;break;case 268435456:n=Ma;break;default:n=cn}return a=Fm.bind(null,e),n=ze(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&ft(a),e.callbackPriority=2,e.callbackNode=null,2}function Fm(e,t){if(Pt!==0&&Pt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(Os()&&e.callbackNode!==n)return null;var a=$e;return a=xt(e,e===at?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(im(e,a,t),Sm(e,Ot()),e.callbackNode!=null&&e.callbackNode===n?Fm.bind(null,e):null)}function Dm(e,t){if(Os())return null;im(e,t,!0)}function jk(){$k(function(){(Ge&6)!==0?ze(Ii,_k):Cm()})}function vd(){if(Ea===0){var e=$o;e===0&&(e=Ua,Ua<<=1,(Ua&261888)===0&&(Ua=256)),Ea=e}return Ea}function Am(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:Bo(""+e)}function Bm(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function Rk(e,t,n,a,s){if(t==="submit"&&n&&n.stateNode===s){var c=Am((s[ht]||null).action),p=a.submitter;p&&(t=(t=p[ht]||null)?Am(t.formAction):p.getAttribute("formAction"),t!==null&&(c=t,p=null));var g=new Ct("action","action",null,a,s);e.push({event:g,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if(Ea!==0){var w=p?Bm(s,p):new FormData(s);Tc(n,{pending:!0,data:w,method:s.method,action:c},null,w)}}else typeof c=="function"&&(g.preventDefault(),w=p?Bm(s,p):new FormData(s),Tc(n,{pending:!0,data:w,method:s.method,action:c},c,w))},currentTarget:s}]})}}for(Ls=0;Ls<ec.length;Ls++)Ts=ec[Ls],Nm=Ts.toLowerCase(),_m=Ts[0].toUpperCase()+Ts.slice(1),an(Nm,"on"+_m);var Ts,Nm,_m,Ls;an(lp,"onAnimationEnd"),an(ip,"onAnimationIteration"),an(sp,"onAnimationStart"),an("dblclick","onDoubleClick"),an("focusin","onFocus"),an("focusout","onBlur"),an(Gb,"onTransitionRun"),an(Zb,"onTransitionStart"),an(Yb,"onTransitionCancel"),an(up,"onTransitionEnd"),en("onMouseEnter",["mouseout","mouseover"]),en("onMouseLeave",["mouseout","mouseover"]),en("onPointerEnter",["pointerout","pointerover"]),en("onPointerLeave",["pointerout","pointerover"]),wn("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),wn("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),wn("onBeforeInput",["compositionend","keypress","textInput","paste"]),wn("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),wn("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),wn("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var mi="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Ok=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(mi));function jm(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],s=a.event;a=a.listeners;e:{var c=void 0;if(t)for(var p=a.length-1;0<=p;p--){var g=a[p],w=g.instance,j=g.currentTarget;if(g=g.listener,w!==c&&s.isPropagationStopped())break e;c=g,s.currentTarget=j;try{c(s)}catch(U){Gi(U)}s.currentTarget=null,c=w}else for(p=0;p<a.length;p++){if(g=a[p],w=g.instance,j=g.currentTarget,g=g.listener,w!==c&&s.isPropagationStopped())break e;c=g,s.currentTarget=j;try{c(s)}catch(U){Gi(U)}s.currentTarget=null,c=w}}}}function Ie(e,t){var n=t[jl];n===void 0&&(n=t[jl]=new Set);var a=e+"__bubble";n.has(a)||(Rm(t,e,2,!1),n.add(a))}function bd(e,t,n){var a=0;t&&(a|=4),Rm(n,e,a,t)}var Ms="_reactListening"+Math.random().toString(36).slice(2);function kd(e){if(!e[Ms]){e[Ms]=!0,At.forEach(function(n){n!=="selectionchange"&&(Ok.has(n)||bd(n,!1,e),bd(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Ms]||(t[Ms]=!0,bd("selectionchange",!1,t))}}function Rm(e,t,n,a){switch(sg(t)){case 2:var s=sy;break;case 8:s=uy;break;default:s=Od}n=s.bind(null,t,n,e),s=void 0,!_o||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(s=!0),a?s!==void 0?e.addEventListener(t,n,{capture:!0,passive:s}):e.addEventListener(t,n,!0):s!==void 0?e.addEventListener(t,n,{passive:s}):e.addEventListener(t,n,!1)}function yd(e,t,n,a,s){var c=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var g=a.stateNode.containerInfo;if(g===s)break;if(p===4)for(p=a.return;p!==null;){var w=p.tag;if((w===3||w===4)&&p.stateNode.containerInfo===s)return;p=p.return}for(;g!==null;){if(p=aa(g),p===null)return;if(w=p.tag,w===5||w===6||w===26||w===27){a=c=p;continue e}g=g.parentNode}}a=a.return}Ml(function(){var j=c,U=No(n),K=[];e:{var z=cp.get(e);if(z!==void 0){var M=Ct,de=e;switch(e){case"keypress":if(Y(n)===0)break e;case"keydown":case"keyup":M=Bb;break;case"focusin":de="focus",M=Wu;break;case"focusout":de="blur",M=Wu;break;case"beforeblur":case"afterblur":M=Wu;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":M=If;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":M=vb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":M=jb;break;case lp:case ip:case sp:M=yb;break;case up:M=Ob;break;case"scroll":case"scrollend":M=Ar;break;case"wheel":M=Pb;break;case"copy":case"cut":case"paste":M=xb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":M=$f;break;case"toggle":case"beforetoggle":M=Lb}var Ee=(t&4)!==0,nt=!Ee&&(e==="scroll"||e==="scrollend"),B=Ee?z!==null?z+"Capture":null:z;Ee=[];for(var S=j,_;S!==null;){var $=S;if(_=$.stateNode,$=$.tag,$!==5&&$!==26&&$!==27||_===null||B===null||($=ia(S,B),$!=null&&Ee.push(gi(S,$,_))),nt)break;S=S.return}0<Ee.length&&(z=new M(z,de,null,n,U),K.push({event:z,listeners:Ee}))}}if((t&7)===0){e:{if(z=e==="mouseover"||e==="pointerover",M=e==="mouseout"||e==="pointerout",z&&n!==Et&&(de=n.relatedTarget||n.fromElement)&&(aa(de)||de[Fr]))break e;if((M||z)&&(z=U.window===U?U:(z=U.ownerDocument)?z.defaultView||z.parentWindow:window,M?(de=n.relatedTarget||n.toElement,M=j,de=de?aa(de):null,de!==null&&(nt=f(de),Ee=de.tag,de!==nt||Ee!==5&&Ee!==27&&Ee!==6)&&(de=null)):(M=null,de=j),M!==de)){if(Ee=If,$="onMouseLeave",B="onMouseEnter",S="mouse",(e==="pointerout"||e==="pointerover")&&(Ee=$f,$="onPointerLeave",B="onPointerEnter",S="pointer"),nt=M==null?z:Yr(M),_=de==null?z:Yr(de),z=new Ee($,S+"leave",M,n,U),z.target=nt,z.relatedTarget=_,$=null,aa(U)===j&&(Ee=new Ee(B,S+"enter",de,n,U),Ee.target=_,Ee.relatedTarget=nt,$=Ee),nt=$,M&&de)t:{for(Ee=zk,B=M,S=de,_=0,$=B;$;$=Ee($))_++;$=0;for(var ke=S;ke;ke=Ee(ke))$++;for(;0<_-$;)B=Ee(B),_--;for(;0<$-_;)S=Ee(S),$--;for(;_--;){if(B===S||S!==null&&B===S.alternate){Ee=B;break t}B=Ee(B),S=Ee(S)}Ee=null}else Ee=null;M!==null&&Om(K,z,M,Ee,!1),de!==null&&nt!==null&&Om(K,nt,de,Ee,!0)}}e:{if(z=j?Yr(j):window,M=z.nodeName&&z.nodeName.toLowerCase(),M==="select"||M==="input"&&z.type==="file")var Je=Xf;else if(Kf(z))if(Gf)Je=Kb;else{Je=Hb;var ve=Wb}else M=z.nodeName,!M||M.toLowerCase()!=="input"||z.type!=="checkbox"&&z.type!=="radio"?j&&Tl(j.elementType)&&(Je=Xf):Je=Qb;if(Je&&(Je=Je(e,j))){Jf(K,Je,n,U);break e}ve&&ve(e,z,j),e==="focusout"&&j&&z.type==="number"&&j.memoizedProps.value!=null&&tn(z,"number",z.value)}switch(ve=j?Yr(j):window,e){case"focusin":(Kf(ve)||ve.contentEditable==="true")&&(Oo=ve,Gu=j,Wl=null);break;case"focusout":Wl=Gu=Oo=null;break;case"mousedown":Zu=!0;break;case"contextmenu":case"mouseup":case"dragend":Zu=!1,ap(K,n,U);break;case"selectionchange":if(Xb)break;case"keydown":case"keyup":ap(K,n,U)}var Re;if(Qu)e:{switch(e){case"compositionstart":var qe="onCompositionStart";break e;case"compositionend":qe="onCompositionEnd";break e;case"compositionupdate":qe="onCompositionUpdate";break e}qe=void 0}else Ro?Hf(e,n)&&(qe="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(qe="onCompositionStart");qe&&(qf&&n.locale!=="ko"&&(Ro||qe!=="onCompositionStart"?qe==="onCompositionEnd"&&Ro&&(Re=Q()):(nn=U,jo="value"in nn?nn.value:nn.textContent,Ro=!0)),ve=Is(j,qe),0<ve.length&&(qe=new Uf(qe,e,null,n,U),K.push({event:qe,listeners:ve}),Re?qe.data=Re:(Re=Qf(n),Re!==null&&(qe.data=Re)))),(Re=Ib?Ub(e,n):$b(e,n))&&(qe=Is(j,"onBeforeInput"),0<qe.length&&(ve=new Uf("onBeforeInput","beforeinput",null,n,U),K.push({event:ve,listeners:qe}),ve.data=Re)),Rk(K,e,j,n,U)}jm(K,t)})}function gi(e,t,n){return{instance:e,listener:t,currentTarget:n}}function Is(e,t){for(var n=t+"Capture",a=[];e!==null;){var s=e,c=s.stateNode;if(s=s.tag,s!==5&&s!==26&&s!==27||c===null||(s=ia(e,n),s!=null&&a.unshift(gi(e,s,c)),s=ia(e,t),s!=null&&a.push(gi(e,s,c))),e.tag===3)return a;e=e.return}return[]}function zk(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Om(e,t,n,a,s){for(var c=t._reactName,p=[];n!==null&&n!==a;){var g=n,w=g.alternate,j=g.stateNode;if(g=g.tag,w!==null&&w===a)break;g!==5&&g!==26&&g!==27||j===null||(w=j,s?(j=ia(n,c),j!=null&&p.unshift(gi(n,j,w))):s||(j=ia(n,c),j!=null&&p.push(gi(n,j,w)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var Pk=/\r\n?/g,Tk=/\u0000|\uFFFD/g;function zm(e){return(typeof e=="string"?e:""+e).replace(Pk,`
`).replace(Tk,"")}function Pm(e,t){return t=zm(t),zm(e)===t}function rt(e,t,n,a,s,c){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||Cn(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&Cn(e,""+a);break;case"className":Fo(e,"class",a);break;case"tabIndex":Fo(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":Fo(e,n,a);break;case"style":Hi(e,a,c);break;case"data":if(t!=="object"){Fo(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=Bo(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof c=="function"&&(n==="formAction"?(t!=="input"&&rt(e,t,"name",s.name,s,null),rt(e,t,"formEncType",s.formEncType,s,null),rt(e,t,"formMethod",s.formMethod,s,null),rt(e,t,"formTarget",s.formTarget,s,null)):(rt(e,t,"encType",s.encType,s,null),rt(e,t,"method",s.method,s,null),rt(e,t,"target",s.target,s,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=Bo(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=rn);break;case"onScroll":a!=null&&Ie("scroll",e);break;case"onScrollEnd":a!=null&&Ie("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(s.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=Bo(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":Ie("beforetoggle",e),Ie("toggle",e),So(e,"popover",a);break;case"xlinkActuate":Ir(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":Ir(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":Ir(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":Ir(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":Ir(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":Ir(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":Ir(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":Ir(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":Ir(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":So(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=Ll.get(n)||n,So(e,n,a))}}function wd(e,t,n,a,s,c){switch(n){case"style":Hi(e,a,c);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(s.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"children":typeof a=="string"?Cn(e,a):(typeof a=="number"||typeof a=="bigint")&&Cn(e,""+a);break;case"onScroll":a!=null&&Ie("scroll",e);break;case"onScrollEnd":a!=null&&Ie("scrollend",e);break;case"onClick":a!=null&&(e.onclick=rn);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!hr.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(s=n.endsWith("Capture"),t=n.slice(2,s?n.length-7:void 0),c=e[ht]||null,c=c!=null?c[n]:null,typeof c=="function"&&e.removeEventListener(t,c,s),typeof a=="function")){typeof c!="function"&&c!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,s);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):So(e,n,a)}}}function Wt(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":Ie("error",e),Ie("load",e);var a=!1,s=!1,c;for(c in n)if(n.hasOwnProperty(c)){var p=n[c];if(p!=null)switch(c){case"src":a=!0;break;case"srcSet":s=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:rt(e,t,c,p,n,null)}}s&&rt(e,t,"srcSet",n.srcSet,n,null),a&&rt(e,t,"src",n.src,n,null);return;case"input":Ie("invalid",e);var g=c=p=s=null,w=null,j=null;for(a in n)if(n.hasOwnProperty(a)){var U=n[a];if(U!=null)switch(a){case"name":s=U;break;case"type":p=U;break;case"checked":w=U;break;case"defaultChecked":j=U;break;case"value":c=U;break;case"defaultValue":g=U;break;case"children":case"dangerouslySetInnerHTML":if(U!=null)throw Error(u(137,t));break;default:rt(e,t,a,U,n,null)}}Ao(e,c,g,w,j,p,s,!1);return;case"select":Ie("invalid",e),a=p=c=null;for(s in n)if(n.hasOwnProperty(s)&&(g=n[s],g!=null))switch(s){case"value":c=g;break;case"defaultValue":p=g;break;case"multiple":a=g;default:rt(e,t,s,g,n,null)}t=c,n=p,e.multiple=!!a,t!=null?En(e,!!a,t,!1):n!=null&&En(e,!!a,n,!0);return;case"textarea":Ie("invalid",e),c=s=a=null;for(p in n)if(n.hasOwnProperty(p)&&(g=n[p],g!=null))switch(p){case"value":a=g;break;case"defaultValue":s=g;break;case"children":c=g;break;case"dangerouslySetInnerHTML":if(g!=null)throw Error(u(91));break;default:rt(e,t,p,g,n,null)}Vi(e,a,s,c);return;case"option":for(w in n)if(n.hasOwnProperty(w)&&(a=n[w],a!=null))switch(w){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:rt(e,t,w,a,n,null)}return;case"dialog":Ie("beforetoggle",e),Ie("toggle",e),Ie("cancel",e),Ie("close",e);break;case"iframe":case"object":Ie("load",e);break;case"video":case"audio":for(a=0;a<mi.length;a++)Ie(mi[a],e);break;case"image":Ie("error",e),Ie("load",e);break;case"details":Ie("toggle",e);break;case"embed":case"source":case"link":Ie("error",e),Ie("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(j in n)if(n.hasOwnProperty(j)&&(a=n[j],a!=null))switch(j){case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:rt(e,t,j,a,n,null)}return;default:if(Tl(t)){for(U in n)n.hasOwnProperty(U)&&(a=n[U],a!==void 0&&wd(e,t,U,a,n,void 0));return}}for(g in n)n.hasOwnProperty(g)&&(a=n[g],a!=null&&rt(e,t,g,a,n,null))}function Lk(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var s=null,c=null,p=null,g=null,w=null,j=null,U=null;for(M in n){var K=n[M];if(n.hasOwnProperty(M)&&K!=null)switch(M){case"checked":break;case"value":break;case"defaultValue":w=K;default:a.hasOwnProperty(M)||rt(e,t,M,null,a,K)}}for(var z in a){var M=a[z];if(K=n[z],a.hasOwnProperty(z)&&(M!=null||K!=null))switch(z){case"type":c=M;break;case"name":s=M;break;case"checked":j=M;break;case"defaultChecked":U=M;break;case"value":p=M;break;case"defaultValue":g=M;break;case"children":case"dangerouslySetInnerHTML":if(M!=null)throw Error(u(137,t));break;default:M!==K&&rt(e,t,z,M,a,K)}}Pl(e,p,g,w,j,U,c,s);return;case"select":M=p=g=z=null;for(c in n)if(w=n[c],n.hasOwnProperty(c)&&w!=null)switch(c){case"value":break;case"multiple":M=w;default:a.hasOwnProperty(c)||rt(e,t,c,null,a,w)}for(s in a)if(c=a[s],w=n[s],a.hasOwnProperty(s)&&(c!=null||w!=null))switch(s){case"value":z=c;break;case"defaultValue":g=c;break;case"multiple":p=c;default:c!==w&&rt(e,t,s,c,a,w)}t=g,n=p,a=M,z!=null?En(e,!!n,z,!1):!!a!=!!n&&(t!=null?En(e,!!n,t,!0):En(e,!!n,n?[]:"",!1));return;case"textarea":M=z=null;for(g in n)if(s=n[g],n.hasOwnProperty(g)&&s!=null&&!a.hasOwnProperty(g))switch(g){case"value":break;case"children":break;default:rt(e,t,g,null,a,s)}for(p in a)if(s=a[p],c=n[p],a.hasOwnProperty(p)&&(s!=null||c!=null))switch(p){case"value":z=s;break;case"defaultValue":M=s;break;case"children":break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(u(91));break;default:s!==c&&rt(e,t,p,s,a,c)}qi(e,z,M);return;case"option":for(var de in n)if(z=n[de],n.hasOwnProperty(de)&&z!=null&&!a.hasOwnProperty(de))switch(de){case"selected":e.selected=!1;break;default:rt(e,t,de,null,a,z)}for(w in a)if(z=a[w],M=n[w],a.hasOwnProperty(w)&&z!==M&&(z!=null||M!=null))switch(w){case"selected":e.selected=z&&typeof z!="function"&&typeof z!="symbol";break;default:rt(e,t,w,z,a,M)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var Ee in n)z=n[Ee],n.hasOwnProperty(Ee)&&z!=null&&!a.hasOwnProperty(Ee)&&rt(e,t,Ee,null,a,z);for(j in a)if(z=a[j],M=n[j],a.hasOwnProperty(j)&&z!==M&&(z!=null||M!=null))switch(j){case"children":case"dangerouslySetInnerHTML":if(z!=null)throw Error(u(137,t));break;default:rt(e,t,j,z,a,M)}return;default:if(Tl(t)){for(var nt in n)z=n[nt],n.hasOwnProperty(nt)&&z!==void 0&&!a.hasOwnProperty(nt)&&wd(e,t,nt,void 0,a,z);for(U in a)z=a[U],M=n[U],!a.hasOwnProperty(U)||z===M||z===void 0&&M===void 0||wd(e,t,U,z,a,M);return}}for(var B in n)z=n[B],n.hasOwnProperty(B)&&z!=null&&!a.hasOwnProperty(B)&&rt(e,t,B,null,a,z);for(K in a)z=a[K],M=n[K],!a.hasOwnProperty(K)||z===M||z==null&&M==null||rt(e,t,K,z,a,M)}function Tm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function Mk(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var s=n[a],c=s.transferSize,p=s.initiatorType,g=s.duration;if(c&&g&&Tm(p)){for(p=0,g=s.responseEnd,a+=1;a<n.length;a++){var w=n[a],j=w.startTime;if(j>g)break;var U=w.transferSize,K=w.initiatorType;U&&Tm(K)&&(w=w.responseEnd,p+=U*(w<g?1:(g-j)/(w-j)))}if(--a,t+=8*(c+p)/(s.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var xd=null,Ed=null;function Us(e){return e.nodeType===9?e:e.ownerDocument}function Lm(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Mm(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Cd(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Sd=null;function Ik(){var e=window.event;return e&&e.type==="popstate"?e===Sd?!1:(Sd=e,!0):(Sd=null,!1)}var Im=typeof setTimeout=="function"?setTimeout:void 0,Uk=typeof clearTimeout=="function"?clearTimeout:void 0,Um=typeof Promise=="function"?Promise:void 0,$k=typeof queueMicrotask=="function"?queueMicrotask:typeof Um<"u"?function(e){return Um.resolve(null).then(e).catch(qk)}:Im;function qk(e){setTimeout(function(){throw e})}function Ca(e){return e==="head"}function $m(e,t){var n=t,a=0;do{var s=n.nextSibling;if(e.removeChild(n),s&&s.nodeType===8)if(n=s.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(s),il(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")vi(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,vi(n);for(var c=n.firstChild;c;){var p=c.nextSibling,g=c.nodeName;c[Mr]||g==="SCRIPT"||g==="STYLE"||g==="LINK"&&c.rel.toLowerCase()==="stylesheet"||n.removeChild(c),c=p}}else n==="body"&&vi(e.ownerDocument.body);n=s}while(n);il(t)}function qm(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function Fd(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":Fd(n),Ae(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function Vk(e,t,n,a){for(;e.nodeType===1;){var s=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[Mr])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(c=e.getAttribute("rel"),c==="stylesheet"&&e.hasAttribute("data-precedence")||c!==s.rel||e.getAttribute("href")!==(s.href==null||s.href===""?null:s.href)||e.getAttribute("crossorigin")!==(s.crossOrigin==null?null:s.crossOrigin)||e.getAttribute("title")!==(s.title==null?null:s.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(c=e.getAttribute("src"),(c!==(s.src==null?null:s.src)||e.getAttribute("type")!==(s.type==null?null:s.type)||e.getAttribute("crossorigin")!==(s.crossOrigin==null?null:s.crossOrigin))&&c&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var c=s.name==null?null:""+s.name;if(s.type==="hidden"&&e.getAttribute("name")===c)return e}else return e;if(e=Qr(e.nextSibling),e===null)break}return null}function Wk(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Qr(e.nextSibling),e===null))return null;return e}function Vm(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Qr(e.nextSibling),e===null))return null;return e}function Dd(e){return e.data==="$?"||e.data==="$~"}function Ad(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function Hk(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Qr(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Bd=null;function Wm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Qr(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function Hm(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function Qm(e,t,n){switch(t=Us(n),e){case"html":if(e=t.documentElement,!e)throw Error(u(452));return e;case"head":if(e=t.head,!e)throw Error(u(453));return e;case"body":if(e=t.body,!e)throw Error(u(454));return e;default:throw Error(u(451))}}function vi(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);Ae(e)}var Kr=new Map,Km=new Set;function $s(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var $n=T.d;T.d={f:Qk,r:Kk,D:Jk,C:Xk,L:Gk,m:Zk,X:ey,S:Yk,M:ty};function Qk(){var e=$n.f(),t=_s();return e||t}function Kk(e){var t=yn(e);t!==null&&t.tag===5&&t.type==="form"?uh(t):$n.r(e)}var al=typeof document>"u"?null:document;function Jm(e,t,n){var a=al;if(a&&typeof t=="string"&&t){var s=ar(t);s='link[rel="'+e+'"][href="'+s+'"]',typeof n=="string"&&(s+='[crossorigin="'+n+'"]'),Km.has(s)||(Km.add(s),e={rel:e,crossOrigin:n,href:t},a.querySelector(s)===null&&(t=a.createElement("link"),Wt(t,"link",e),gt(t),a.head.appendChild(t)))}}function Jk(e){$n.D(e),Jm("dns-prefetch",e,null)}function Xk(e,t){$n.C(e,t),Jm("preconnect",e,t)}function Gk(e,t,n){$n.L(e,t,n);var a=al;if(a&&e&&t){var s='link[rel="preload"][as="'+ar(t)+'"]';t==="image"&&n&&n.imageSrcSet?(s+='[imagesrcset="'+ar(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(s+='[imagesizes="'+ar(n.imageSizes)+'"]')):s+='[href="'+ar(e)+'"]';var c=s;switch(t){case"style":c=ol(e);break;case"script":c=ll(e)}Kr.has(c)||(e=k({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),Kr.set(c,e),a.querySelector(s)!==null||t==="style"&&a.querySelector(bi(c))||t==="script"&&a.querySelector(ki(c))||(t=a.createElement("link"),Wt(t,"link",e),gt(t),a.head.appendChild(t)))}}function Zk(e,t){$n.m(e,t);var n=al;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",s='link[rel="modulepreload"][as="'+ar(a)+'"][href="'+ar(e)+'"]',c=s;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":c=ll(e)}if(!Kr.has(c)&&(e=k({rel:"modulepreload",href:e},t),Kr.set(c,e),n.querySelector(s)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(ki(c)))return}a=n.createElement("link"),Wt(a,"link",e),gt(a),n.head.appendChild(a)}}}function Yk(e,t,n){$n.S(e,t,n);var a=al;if(a&&e){var s=pr(a).hoistableStyles,c=ol(e);t=t||"default";var p=s.get(c);if(!p){var g={loading:0,preload:null};if(p=a.querySelector(bi(c)))g.loading=5;else{e=k({rel:"stylesheet",href:e,"data-precedence":t},n),(n=Kr.get(c))&&Nd(e,n);var w=p=a.createElement("link");gt(w),Wt(w,"link",e),w._p=new Promise(function(j,U){w.onload=j,w.onerror=U}),w.addEventListener("load",function(){g.loading|=1}),w.addEventListener("error",function(){g.loading|=2}),g.loading|=4,qs(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:g},s.set(c,p)}}}function ey(e,t){$n.X(e,t);var n=al;if(n&&e){var a=pr(n).hoistableScripts,s=ll(e),c=a.get(s);c||(c=n.querySelector(ki(s)),c||(e=k({src:e,async:!0},t),(t=Kr.get(s))&&_d(e,t),c=n.createElement("script"),gt(c),Wt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(s,c))}}function ty(e,t){$n.M(e,t);var n=al;if(n&&e){var a=pr(n).hoistableScripts,s=ll(e),c=a.get(s);c||(c=n.querySelector(ki(s)),c||(e=k({src:e,async:!0,type:"module"},t),(t=Kr.get(s))&&_d(e,t),c=n.createElement("script"),gt(c),Wt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(s,c))}}function Xm(e,t,n,a){var s=(s=ee.current)?$s(s):null;if(!s)throw Error(u(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=ol(n.href),n=pr(s).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=ol(n.href);var c=pr(s).hoistableStyles,p=c.get(e);if(p||(s=s.ownerDocument||s,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},c.set(e,p),(c=s.querySelector(bi(e)))&&!c._p&&(p.instance=c,p.state.loading=5),Kr.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},Kr.set(e,n),c||ry(s,e,n,p.state))),t&&a===null)throw Error(u(528,""));return p}if(t&&a!==null)throw Error(u(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=ll(n),n=pr(s).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(u(444,e))}}function ol(e){return'href="'+ar(e)+'"'}function bi(e){return'link[rel="stylesheet"]['+e+"]"}function Gm(e){return k({},e,{"data-precedence":e.precedence,precedence:null})}function ry(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),Wt(t,"link",n),gt(t),e.head.appendChild(t))}function ll(e){return'[src="'+ar(e)+'"]'}function ki(e){return"script[async]"+e}function Zm(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+ar(n.href)+'"]');if(a)return t.instance=a,gt(a),a;var s=k({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),gt(a),Wt(a,"style",s),qs(a,n.precedence,e),t.instance=a;case"stylesheet":s=ol(n.href);var c=e.querySelector(bi(s));if(c)return t.state.loading|=4,t.instance=c,gt(c),c;a=Gm(n),(s=Kr.get(s))&&Nd(a,s),c=(e.ownerDocument||e).createElement("link"),gt(c);var p=c;return p._p=new Promise(function(g,w){p.onload=g,p.onerror=w}),Wt(c,"link",a),t.state.loading|=4,qs(c,n.precedence,e),t.instance=c;case"script":return c=ll(n.src),(s=e.querySelector(ki(c)))?(t.instance=s,gt(s),s):(a=n,(s=Kr.get(c))&&(a=k({},n),_d(a,s)),e=e.ownerDocument||e,s=e.createElement("script"),gt(s),Wt(s,"link",a),e.head.appendChild(s),t.instance=s);case"void":return null;default:throw Error(u(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,qs(a,n.precedence,e));return t.instance}function qs(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),s=a.length?a[a.length-1]:null,c=s,p=0;p<a.length;p++){var g=a[p];if(g.dataset.precedence===t)c=g;else if(c!==s)break}c?c.parentNode.insertBefore(e,c.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function Nd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function _d(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var Vs=null;function Ym(e,t,n){if(Vs===null){var a=new Map,s=Vs=new Map;s.set(n,a)}else s=Vs,a=s.get(n),a||(a=new Map,s.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),s=0;s<n.length;s++){var c=n[s];if(!(c[Mr]||c[pt]||e==="link"&&c.getAttribute("rel")==="stylesheet")&&c.namespaceURI!=="http://www.w3.org/2000/svg"){var p=c.getAttribute(t)||"";p=e+p;var g=a.get(p);g?g.push(c):a.set(p,[c])}}return a}function eg(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function ny(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function tg(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function ay(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var s=ol(a.href),c=t.querySelector(bi(s));if(c){t=c._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Ws.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=c,gt(c);return}c=t.ownerDocument||t,a=Gm(a),(s=Kr.get(s))&&Nd(a,s),c=c.createElement("link"),gt(c);var p=c;p._p=new Promise(function(g,w){p.onload=g,p.onerror=w}),Wt(c,"link",a),n.instance=c}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=Ws.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var jd=0;function oy(e,t){return e.stylesheets&&e.count===0&&Qs(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&Qs(e,e.stylesheets),e.unsuspend){var c=e.unsuspend;e.unsuspend=null,c()}},6e4+t);0<e.imgBytes&&jd===0&&(jd=62500*Mk());var s=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Qs(e,e.stylesheets),e.unsuspend)){var c=e.unsuspend;e.unsuspend=null,c()}},(e.imgBytes>jd?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(s)}}:null}function Ws(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Qs(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Hs=null;function Qs(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Hs=new Map,t.forEach(ly,e),Hs=null,Ws.call(e))}function ly(e,t){if(!(t.state.loading&4)){var n=Hs.get(e);if(n)var a=n.get(null);else{n=new Map,Hs.set(e,n);for(var s=e.querySelectorAll("link[data-precedence],style[data-precedence]"),c=0;c<s.length;c++){var p=s[c];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}s=t.instance,p=s.getAttribute("data-precedence"),c=n.get(p)||a,c===a&&n.set(null,s),n.set(p,s),this.count++,a=Ws.bind(this),s.addEventListener("load",a),s.addEventListener("error",a),c?c.parentNode.insertBefore(s,c.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(s,e.firstChild)),t.state.loading|=4}}var yi={$$typeof:H,Provider:null,Consumer:null,_currentValue:ye,_currentValue2:ye,_threadCount:0};function iy(e,t,n,a,s,c,p,g,w){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=fr(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=fr(0),this.hiddenUpdates=fr(null),this.identifierPrefix=a,this.onUncaughtError=s,this.onCaughtError=c,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=w,this.incompleteTransitions=new Map}function rg(e,t,n,a,s,c,p,g,w,j,U,K){return e=new iy(e,t,n,p,w,j,U,K,g),t=1,c===!0&&(t|=24),c=Nr(3,null,null,t),e.current=c,c.stateNode=e,t=pc(),t.refCount++,e.pooledCache=t,t.refCount++,c.memoizedState={element:a,isDehydrated:n,cache:t},vc(c),e}function ng(e){return e?(e=To,e):To}function ag(e,t,n,a,s,c){s=ng(s),a.context===null?a.context=s:a.pendingContext=s,a=pa(t),a.payload={element:n},c=c===void 0?null:c,c!==null&&(a.callback=c),n=ha(e,a,t),n!==null&&(kr(n,e,t),Zl(n,e,t))}function og(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function Rd(e,t){og(e,t),(e=e.alternate)&&og(e,t)}function lg(e){if(e.tag===13||e.tag===31){var t=Ka(e,67108864);t!==null&&kr(t,e,67108864),Rd(e,67108864)}}function ig(e){if(e.tag===13||e.tag===31){var t=zr();t=ra(t);var n=Ka(e,t);n!==null&&kr(n,e,t),Rd(e,t)}}var Ks=!0;function sy(e,t,n,a){var s=V.T;V.T=null;var c=T.p;try{T.p=2,Od(e,t,n,a)}finally{T.p=c,V.T=s}}function uy(e,t,n,a){var s=V.T;V.T=null;var c=T.p;try{T.p=8,Od(e,t,n,a)}finally{T.p=c,V.T=s}}function Od(e,t,n,a){if(Ks){var s=zd(a);if(s===null)yd(e,t,a,Js,n),ug(e,a);else if(dy(s,e,t,n,a))a.stopPropagation();else if(ug(e,a),t&4&&-1<cy.indexOf(e)){for(;s!==null;){var c=yn(s);if(c!==null)switch(c.tag){case 3:if(c=c.stateNode,c.current.memoizedState.isDehydrated){var p=Lr(c.pendingLanes);if(p!==0){var g=c;for(g.pendingLanes|=2,g.entangledLanes|=2;p;){var w=1<<31-tr(p);g.entanglements[1]|=w,p&=~w}mn(c),(Ge&6)===0&&(Bs=Ot()+500,hi(0))}}break;case 31:case 13:g=Ka(c,2),g!==null&&kr(g,c,2),_s(),Rd(c,2)}if(c=zd(a),c===null&&yd(e,t,a,Js,n),c===s)break;s=c}s!==null&&a.stopPropagation()}else yd(e,t,a,null,n)}}function zd(e){return e=No(e),Pd(e)}var Js=null;function Pd(e){if(Js=null,e=aa(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=b(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Js=e,null}function sg(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(Al()){case Ii:return 2;case wo:return 8;case cn:case Ui:return 32;case Ma:return 268435456;default:return 32}default:return 32}}var Td=!1,Sa=null,Fa=null,Da=null,wi=new Map,xi=new Map,Aa=[],cy="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function ug(e,t){switch(e){case"focusin":case"focusout":Sa=null;break;case"dragenter":case"dragleave":Fa=null;break;case"mouseover":case"mouseout":Da=null;break;case"pointerover":case"pointerout":wi.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":xi.delete(t.pointerId)}}function Ei(e,t,n,a,s,c){return e===null||e.nativeEvent!==c?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:c,targetContainers:[s]},t!==null&&(t=yn(t),t!==null&&lg(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,s!==null&&t.indexOf(s)===-1&&t.push(s),e)}function dy(e,t,n,a,s){switch(t){case"focusin":return Sa=Ei(Sa,e,t,n,a,s),!0;case"dragenter":return Fa=Ei(Fa,e,t,n,a,s),!0;case"mouseover":return Da=Ei(Da,e,t,n,a,s),!0;case"pointerover":var c=s.pointerId;return wi.set(c,Ei(wi.get(c)||null,e,t,n,a,s)),!0;case"gotpointercapture":return c=s.pointerId,xi.set(c,Ei(xi.get(c)||null,e,t,n,a,s)),!0}return!1}function cg(e){var t=aa(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,kn(e.priority,function(){ig(n)});return}}else if(t===31){if(t=b(n),t!==null){e.blockedOn=t,kn(e.priority,function(){ig(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Xs(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=zd(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);Et=a,n.target.dispatchEvent(a),Et=null}else return t=yn(n),t!==null&&lg(t),e.blockedOn=n,!1;t.shift()}return!0}function dg(e,t,n){Xs(e)&&n.delete(t)}function fy(){Td=!1,Sa!==null&&Xs(Sa)&&(Sa=null),Fa!==null&&Xs(Fa)&&(Fa=null),Da!==null&&Xs(Da)&&(Da=null),wi.forEach(dg),xi.forEach(dg)}function Gs(e,t){e.blockedOn===t&&(e.blockedOn=null,Td||(Td=!0,o.unstable_scheduleCallback(o.unstable_NormalPriority,fy)))}var Zs=null;function fg(e){Zs!==e&&(Zs=e,o.unstable_scheduleCallback(o.unstable_NormalPriority,function(){Zs===e&&(Zs=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],s=e[t+2];if(typeof a!="function"){if(Pd(a||n)===null)continue;break}var c=yn(n);c!==null&&(e.splice(t,3),t-=3,Tc(c,{pending:!0,data:s,method:n.method,action:a},a,s))}}))}function il(e){function t(w){return Gs(w,e)}Sa!==null&&Gs(Sa,e),Fa!==null&&Gs(Fa,e),Da!==null&&Gs(Da,e),wi.forEach(t),xi.forEach(t);for(var n=0;n<Aa.length;n++){var a=Aa[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<Aa.length&&(n=Aa[0],n.blockedOn===null);)cg(n),n.blockedOn===null&&Aa.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var s=n[a],c=n[a+1],p=s[ht]||null;if(typeof c=="function")p||fg(n);else if(p){var g=null;if(c&&c.hasAttribute("formAction")){if(s=c,p=c[ht]||null)g=p.formAction;else if(Pd(s)!==null)continue}else g=p.action;typeof g=="function"?n[a+1]=g:(n.splice(a,3),a-=3),fg(n)}}}function pg(){function e(c){c.canIntercept&&c.info==="react-transition"&&c.intercept({handler:function(){return new Promise(function(p){return s=p})},focusReset:"manual",scroll:"manual"})}function t(){s!==null&&(s(),s=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var c=navigation.currentEntry;c&&c.url!=null&&navigation.navigate(c.url,{state:c.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,s=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),s!==null&&(s(),s=null)}}}function Ld(e){this._internalRoot=e}Ys.prototype.render=Ld.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(u(409));var n=t.current,a=zr();ag(n,a,e,t,null,null)},Ys.prototype.unmount=Ld.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;ag(e.current,2,null,e,null,null),_s(),t[Fr]=null}};function Ys(e){this._internalRoot=e}Ys.prototype.unstable_scheduleHydration=function(e){if(e){var t=_l();e={blockedOn:null,target:e,priority:t};for(var n=0;n<Aa.length&&t!==0&&t<Aa[n].priority;n++);Aa.splice(n,0,e),n===0&&cg(e)}};var hg=l.version;if(hg!=="19.2.4")throw Error(u(527,hg,"19.2.4"));T.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(u(188)):(e=Object.keys(e).join(","),Error(u(268,e)));return e=m(t),e=e!==null?y(e):null,e=e===null?null:e.stateNode,e};var py={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:V,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Ci=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Ci.isDisabled&&Ci.supportsFiber))try{Gn=Ci.inject(py),er=Ci}catch{}var Ci;r.createRoot=function(e,t){if(!d(e))throw Error(u(299));var n=!1,a="",s=kh,c=yh,p=wh;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(s=t.onUncaughtError),t.onCaughtError!==void 0&&(c=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=rg(e,1,!1,null,null,n,a,null,s,c,p,pg),e[Fr]=t.current,kd(e),new Ld(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(u(299));var a=!1,s="",c=kh,p=yh,g=wh,w=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(s=n.identifierPrefix),n.onUncaughtError!==void 0&&(c=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(g=n.onRecoverableError),n.formState!==void 0&&(w=n.formState)),t=rg(e,1,!0,t,n??null,a,s,w,c,p,g,pg),t.context=ng(null),n=t.current,a=zr(),a=ra(a),s=pa(a),s.callback=null,ha(n,s,a),n=a,t.current.lanes=n,Yn(t,n),mn(t),e[Fr]=t.current,kd(e),new Ys(t)},r.version="19.2.4"}),ew=vn((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Yy()}),tw=vn(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.fragment");function i(u,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var b in d)b!=="key"&&(f[b]=d[b])}else f=d;return d=f.ref,{$$typeof:o,type:u,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=l,r.jsx=i,r.jsxs=i}),vt=vn((r,o)=>{o.exports=tw()}),Yt=ce(je(),1),rw=ce(ew(),1),R0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],O0=ce(je(),1),Cf=(0,O0.createContext)(null);function Bu(){let r=(0,O0.useContext)(Cf);if(!r)throw new Error("未取得灯塔盘点身份");return r}var nw=ce(je(),1),Sf=(0,nw.createContext)(null),sr=ce(je(),1),aw=ce(je(),1);function Cg(r,o){if(typeof r=="function")return r(o);r!=null&&(r.current=o)}function Nu(...r){return o=>{let l=!1,i=r.map(u=>{let d=Cg(u,o);return!l&&typeof d=="function"&&(l=!0),d});if(l)return()=>{for(let u=0;u<i.length;u++){let d=i[u];typeof d=="function"?d():Cg(r[u],null)}}}}function ko(...r){return aw.useCallback(Nu(...r),r)}var Sg=ce(vt(),1),ow=Symbol.for("react.lazy"),bu=sr[" use ".trim().toString()];function lw(r){return typeof r=="object"&&r!==null&&"then"in r}function z0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===ow&&"_payload"in r&&lw(r._payload)}function iw(r){let o=sw(r),l=sr.forwardRef((i,u)=>{let{children:d,...f}=i;z0(d)&&typeof bu=="function"&&(d=bu(d._payload));let h=sr.Children.toArray(d),b=h.find(cw);if(b){let v=b.props.children,m=h.map(y=>y===b?sr.Children.count(v)>1?sr.Children.only(null):sr.isValidElement(v)?v.props.children:null:y);return(0,Sg.jsx)(o,{...f,ref:u,children:sr.isValidElement(v)?sr.cloneElement(v,void 0,m):null})}return(0,Sg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}var P0=iw("Slot");function sw(r){let o=sr.forwardRef((l,i)=>{let{children:u,...d}=l;if(z0(u)&&typeof bu=="function"&&(u=bu(u._payload)),sr.isValidElement(u)){let f=fw(u),h=dw(d,u.props);return u.type!==sr.Fragment&&(h.ref=i?Nu(i,f):f),sr.cloneElement(u,h)}return sr.Children.count(u)>1?sr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var uw=Symbol("radix.slottable");function cw(r){return sr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===uw}function dw(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function fw(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}function T0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=T0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function pw(){for(var r,o,l=0,i="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=T0(r))&&(i&&(i+=" "),i+=o);return i}var Fg=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,Dg=pw,L0=(r,o)=>l=>{var i;if((o==null?void 0:o.variants)==null)return Dg(r,l==null?void 0:l.class,l==null?void 0:l.className);let{variants:u,defaultVariants:d}=o,f=Object.keys(u).map(v=>{let m=l==null?void 0:l[v],y=d==null?void 0:d[v];if(m===null)return null;let k=Fg(m)||Fg(y);return u[v][k]}),h=l&&Object.entries(l).reduce((v,m)=>{let[y,k]=m;return k===void 0||(v[y]=k),v},{}),b=o==null||(i=o.compoundVariants)===null||i===void 0?void 0:i.reduce((v,m)=>{let{class:y,className:k,...N}=m;return Object.entries(N).every(I=>{let[x,J]=I;return Array.isArray(J)?J.includes({...d,...h}[x]):{...d,...h}[x]===J})?[...v,y,k]:v},[]);return Dg(r,f,b,l==null?void 0:l.class,l==null?void 0:l.className)};function M0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=M0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function hw(){for(var r,o,l=0,i="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=M0(r))&&(i&&(i+=" "),i+=o);return i}var mw=(r,o)=>{let l=new Array(r.length+o.length);for(let i=0;i<r.length;i++)l[i]=r[i];for(let i=0;i<o.length;i++)l[r.length+i]=o[i];return l},gw=(r,o)=>({classGroupId:r,validator:o}),I0=(r=new Map,o=null,l)=>({nextPart:r,validators:o,classGroupId:l}),Ag=[],vw="arbitrary..",bw=r=>{let o=yw(r),{conflictingClassGroups:l,conflictingClassGroupModifiers:i}=r;return{getClassGroupId:u=>{if(u.startsWith("[")&&u.endsWith("]"))return kw(u);let d=u.split("-"),f=d[0]===""&&d.length>1?1:0;return U0(d,f,o)},getConflictingClassGroupIds:(u,d)=>{if(d){let f=i[u],h=l[u];return f?h?mw(h,f):f:h||Ag}return l[u]||Ag}}},U0=(r,o,l)=>{if(r.length-o===0)return l.classGroupId;let i=r[o],u=l.nextPart.get(i);if(u){let b=U0(r,o+1,u);if(b)return b}let d=l.validators;if(d===null)return;let f=o===0?r.join("-"):r.slice(o).join("-"),h=d.length;for(let b=0;b<h;b++){let v=d[b];if(v.validator(f))return v.classGroupId}},kw=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let o=r.slice(1,-1),l=o.indexOf(":"),i=o.slice(0,l);return i?vw+i:void 0})(),yw=r=>{let{theme:o,classGroups:l}=r;return ww(l,o)},ww=(r,o)=>{let l=I0();for(let i in r){let u=r[i];Ff(u,l,i,o)}return l},Ff=(r,o,l,i)=>{let u=r.length;for(let d=0;d<u;d++){let f=r[d];xw(f,o,l,i)}},xw=(r,o,l,i)=>{if(typeof r=="string"){Ew(r,o,l);return}if(typeof r=="function"){Cw(r,o,l,i);return}Sw(r,o,l,i)},Ew=(r,o,l)=>{let i=r===""?o:$0(o,r);i.classGroupId=l},Cw=(r,o,l,i)=>{if(Fw(r)){Ff(r(i),o,l,i);return}o.validators===null&&(o.validators=[]),o.validators.push(gw(l,r))},Sw=(r,o,l,i)=>{let u=Object.entries(r),d=u.length;for(let f=0;f<d;f++){let[h,b]=u[f];Ff(b,$0(o,h),l,i)}},$0=(r,o)=>{let l=r,i=o.split("-"),u=i.length;for(let d=0;d<u;d++){let f=i[d],h=l.nextPart.get(f);h||(h=I0(),l.nextPart.set(f,h)),l=h}return l},Fw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,Dw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let o=0,l=Object.create(null),i=Object.create(null),u=(d,f)=>{l[d]=f,o++,o>r&&(o=0,i=l,l=Object.create(null))};return{get(d){let f=l[d];if(f!==void 0)return f;if((f=i[d])!==void 0)return u(d,f),f},set(d,f){d in l?l[d]=f:u(d,f)}}},Aw=[],Bg=(r,o,l,i,u)=>({modifiers:r,hasImportantModifier:o,baseClassName:l,maybePostfixModifierPosition:i,isExternal:u}),Bw=r=>{let{prefix:o,experimentalParseClassName:l}=r,i=u=>{let d=[],f=0,h=0,b=0,v,m=u.length;for(let x=0;x<m;x++){let J=u[x];if(f===0&&h===0){if(J===":"){d.push(u.slice(b,x)),b=x+1;continue}if(J==="/"){v=x;continue}}J==="["?f++:J==="]"?f--:J==="("?h++:J===")"&&h--}let y=d.length===0?u:u.slice(b),k=y,N=!1;y.endsWith("!")?(k=y.slice(0,-1),N=!0):y.startsWith("!")&&(k=y.slice(1),N=!0);let I=v&&v>b?v-b:void 0;return Bg(d,N,k,I)};if(o){let u=o+":",d=i;i=f=>f.startsWith(u)?d(f.slice(u.length)):Bg(Aw,!1,f,void 0,!0)}if(l){let u=i;i=d=>l({className:d,parseClassName:u})}return i},Nw=r=>{let o=new Map;return r.orderSensitiveModifiers.forEach((l,i)=>{o.set(l,1e6+i)}),l=>{let i=[],u=[];for(let d=0;d<l.length;d++){let f=l[d],h=f[0]==="[",b=o.has(f);h||b?(u.length>0&&(u.sort(),i.push(...u),u=[]),i.push(f)):u.push(f)}return u.length>0&&(u.sort(),i.push(...u)),i}},_w=r=>({cache:Dw(r.cacheSize),parseClassName:Bw(r),sortModifiers:Nw(r),...bw(r)}),jw=/\s+/,Rw=(r,o)=>{let{parseClassName:l,getClassGroupId:i,getConflictingClassGroupIds:u,sortModifiers:d}=o,f=[],h=r.trim().split(jw),b="";for(let v=h.length-1;v>=0;v-=1){let m=h[v],{isExternal:y,modifiers:k,hasImportantModifier:N,baseClassName:I,maybePostfixModifierPosition:x}=l(m);if(y){b=m+(b.length>0?" "+b:b);continue}let J=!!x,A=i(J?I.substring(0,x):I);if(!A){if(!J){b=m+(b.length>0?" "+b:b);continue}if(A=i(I),!A){b=m+(b.length>0?" "+b:b);continue}J=!1}let R=k.length===0?"":k.length===1?k[0]:d(k).join(":"),O=N?R+"!":R,H=O+A;if(f.indexOf(H)>-1)continue;f.push(H);let D=u(A,J);for(let se=0;se<D.length;++se){let ie=D[se];f.push(O+ie)}b=m+(b.length>0?" "+b:b)}return b},Ow=(...r)=>{let o=0,l,i,u="";for(;o<r.length;)(l=r[o++])&&(i=q0(l))&&(u&&(u+=" "),u+=i);return u},q0=r=>{if(typeof r=="string")return r;let o,l="";for(let i=0;i<r.length;i++)r[i]&&(o=q0(r[i]))&&(l&&(l+=" "),l+=o);return l},zw=(r,...o)=>{let l,i,u,d,f=b=>{let v=o.reduce((m,y)=>y(m),r());return l=_w(v),i=l.cache.get,u=l.cache.set,d=h,h(b)},h=b=>{let v=i(b);if(v)return v;let m=Rw(b,l);return u(b,m),m};return d=f,(...b)=>d(Ow(...b))},Pw=[],Tt=r=>{let o=l=>l[r]||Pw;return o.isThemeGetter=!0,o},V0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,W0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Tw=/^\d+\/\d+$/,Lw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Mw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Iw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,Uw=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,$w=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,cl=r=>Tw.test(r),Le=r=>!!r&&!Number.isNaN(Number(r)),_a=r=>!!r&&Number.isInteger(Number(r)),Id=r=>r.endsWith("%")&&Le(r.slice(0,-1)),qn=r=>Lw.test(r),qw=()=>!0,Vw=r=>Mw.test(r)&&!Iw.test(r),H0=()=>!1,Ww=r=>Uw.test(r),Hw=r=>$w.test(r),Qw=r=>!he(r)&&!me(r),Kw=r=>wl(r,J0,H0),he=r=>V0.test(r),io=r=>wl(r,X0,Vw),Ud=r=>wl(r,Yw,Le),Ng=r=>wl(r,Q0,H0),Jw=r=>wl(r,K0,Hw),eu=r=>wl(r,G0,Ww),me=r=>W0.test(r),Si=r=>xl(r,X0),Xw=r=>xl(r,e1),_g=r=>xl(r,Q0),Gw=r=>xl(r,J0),Zw=r=>xl(r,K0),tu=r=>xl(r,G0,!0),wl=(r,o,l)=>{let i=V0.exec(r);return i?i[1]?o(i[1]):l(i[2]):!1},xl=(r,o,l=!1)=>{let i=W0.exec(r);return i?i[1]?o(i[1]):l:!1},Q0=r=>r==="position"||r==="percentage",K0=r=>r==="image"||r==="url",J0=r=>r==="length"||r==="size"||r==="bg-size",X0=r=>r==="length",Yw=r=>r==="number",e1=r=>r==="family-name",G0=r=>r==="shadow",t1=()=>{let r=Tt("color"),o=Tt("font"),l=Tt("text"),i=Tt("font-weight"),u=Tt("tracking"),d=Tt("leading"),f=Tt("breakpoint"),h=Tt("container"),b=Tt("spacing"),v=Tt("radius"),m=Tt("shadow"),y=Tt("inset-shadow"),k=Tt("text-shadow"),N=Tt("drop-shadow"),I=Tt("blur"),x=Tt("perspective"),J=Tt("aspect"),A=Tt("ease"),R=Tt("animate"),O=()=>["auto","avoid","all","avoid-page","page","left","right","column"],H=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],D=()=>[...H(),me,he],se=()=>["auto","hidden","clip","visible","scroll"],ie=()=>["auto","contain","none"],X=()=>[me,he,b],we=()=>[cl,"full","auto",...X()],fe=()=>[_a,"none","subgrid",me,he],ge=()=>["auto",{span:["full",_a,me,he]},_a,me,he],De=()=>[_a,"auto",me,he],Z=()=>["auto","min","max","fr",me,he],pe=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],Se=()=>["start","end","center","stretch","center-safe","end-safe"],q=()=>["auto",...X()],V=()=>[cl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...X()],T=()=>[r,me,he],ye=()=>[...H(),_g,Ng,{position:[me,he]}],Ce=()=>["no-repeat",{repeat:["","x","y","space","round"]}],G=()=>["auto","cover","contain",Gw,Kw,{size:[me,he]}],E=()=>[Id,Si,io],L=()=>["","none","full",v,me,he],W=()=>["",Le,Si,io],te=()=>["solid","dashed","dotted","double"],ne=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],ee=()=>[Le,Id,_g,Ng],xe=()=>["","none",I,me,he],He=()=>["none",Le,me,he],Ue=()=>["none",Le,me,he],Be=()=>[Le,me,he],Ne=()=>[cl,"full",...X()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[qn],breakpoint:[qn],color:[qw],container:[qn],"drop-shadow":[qn],ease:["in","out","in-out"],font:[Qw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[qn],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[qn],shadow:[qn],spacing:["px",Le],text:[qn],"text-shadow":[qn],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",cl,he,me,J]}],container:["container"],columns:[{columns:[Le,he,me,h]}],"break-after":[{"break-after":O()}],"break-before":[{"break-before":O()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:D()}],overflow:[{overflow:se()}],"overflow-x":[{"overflow-x":se()}],"overflow-y":[{"overflow-y":se()}],overscroll:[{overscroll:ie()}],"overscroll-x":[{"overscroll-x":ie()}],"overscroll-y":[{"overscroll-y":ie()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:we()}],"inset-x":[{"inset-x":we()}],"inset-y":[{"inset-y":we()}],start:[{start:we()}],end:[{end:we()}],top:[{top:we()}],right:[{right:we()}],bottom:[{bottom:we()}],left:[{left:we()}],visibility:["visible","invisible","collapse"],z:[{z:[_a,"auto",me,he]}],basis:[{basis:[cl,"full","auto",h,...X()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[Le,cl,"auto","initial","none",he]}],grow:[{grow:["",Le,me,he]}],shrink:[{shrink:["",Le,me,he]}],order:[{order:[_a,"first","last","none",me,he]}],"grid-cols":[{"grid-cols":fe()}],"col-start-end":[{col:ge()}],"col-start":[{"col-start":De()}],"col-end":[{"col-end":De()}],"grid-rows":[{"grid-rows":fe()}],"row-start-end":[{row:ge()}],"row-start":[{"row-start":De()}],"row-end":[{"row-end":De()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":Z()}],"auto-rows":[{"auto-rows":Z()}],gap:[{gap:X()}],"gap-x":[{"gap-x":X()}],"gap-y":[{"gap-y":X()}],"justify-content":[{justify:[...pe(),"normal"]}],"justify-items":[{"justify-items":[...Se(),"normal"]}],"justify-self":[{"justify-self":["auto",...Se()]}],"align-content":[{content:["normal",...pe()]}],"align-items":[{items:[...Se(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...Se(),{baseline:["","last"]}]}],"place-content":[{"place-content":pe()}],"place-items":[{"place-items":[...Se(),"baseline"]}],"place-self":[{"place-self":["auto",...Se()]}],p:[{p:X()}],px:[{px:X()}],py:[{py:X()}],ps:[{ps:X()}],pe:[{pe:X()}],pt:[{pt:X()}],pr:[{pr:X()}],pb:[{pb:X()}],pl:[{pl:X()}],m:[{m:q()}],mx:[{mx:q()}],my:[{my:q()}],ms:[{ms:q()}],me:[{me:q()}],mt:[{mt:q()}],mr:[{mr:q()}],mb:[{mb:q()}],ml:[{ml:q()}],"space-x":[{"space-x":X()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":X()}],"space-y-reverse":["space-y-reverse"],size:[{size:V()}],w:[{w:[h,"screen",...V()]}],"min-w":[{"min-w":[h,"screen","none",...V()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...V()]}],h:[{h:["screen","lh",...V()]}],"min-h":[{"min-h":["screen","lh","none",...V()]}],"max-h":[{"max-h":["screen","lh",...V()]}],"font-size":[{text:["base",l,Si,io]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[i,me,Ud]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Id,he]}],"font-family":[{font:[Xw,he,o]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[u,me,he]}],"line-clamp":[{"line-clamp":[Le,"none",me,Ud]}],leading:[{leading:[d,...X()]}],"list-image":[{"list-image":["none",me,he]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",me,he]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:T()}],"text-color":[{text:T()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...te(),"wavy"]}],"text-decoration-thickness":[{decoration:[Le,"from-font","auto",me,io]}],"text-decoration-color":[{decoration:T()}],"underline-offset":[{"underline-offset":[Le,"auto",me,he]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:X()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",me,he]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",me,he]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ye()}],"bg-repeat":[{bg:Ce()}],"bg-size":[{bg:G()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},_a,me,he],radial:["",me,he],conic:[_a,me,he]},Zw,Jw]}],"bg-color":[{bg:T()}],"gradient-from-pos":[{from:E()}],"gradient-via-pos":[{via:E()}],"gradient-to-pos":[{to:E()}],"gradient-from":[{from:T()}],"gradient-via":[{via:T()}],"gradient-to":[{to:T()}],rounded:[{rounded:L()}],"rounded-s":[{"rounded-s":L()}],"rounded-e":[{"rounded-e":L()}],"rounded-t":[{"rounded-t":L()}],"rounded-r":[{"rounded-r":L()}],"rounded-b":[{"rounded-b":L()}],"rounded-l":[{"rounded-l":L()}],"rounded-ss":[{"rounded-ss":L()}],"rounded-se":[{"rounded-se":L()}],"rounded-ee":[{"rounded-ee":L()}],"rounded-es":[{"rounded-es":L()}],"rounded-tl":[{"rounded-tl":L()}],"rounded-tr":[{"rounded-tr":L()}],"rounded-br":[{"rounded-br":L()}],"rounded-bl":[{"rounded-bl":L()}],"border-w":[{border:W()}],"border-w-x":[{"border-x":W()}],"border-w-y":[{"border-y":W()}],"border-w-s":[{"border-s":W()}],"border-w-e":[{"border-e":W()}],"border-w-t":[{"border-t":W()}],"border-w-r":[{"border-r":W()}],"border-w-b":[{"border-b":W()}],"border-w-l":[{"border-l":W()}],"divide-x":[{"divide-x":W()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":W()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...te(),"hidden","none"]}],"divide-style":[{divide:[...te(),"hidden","none"]}],"border-color":[{border:T()}],"border-color-x":[{"border-x":T()}],"border-color-y":[{"border-y":T()}],"border-color-s":[{"border-s":T()}],"border-color-e":[{"border-e":T()}],"border-color-t":[{"border-t":T()}],"border-color-r":[{"border-r":T()}],"border-color-b":[{"border-b":T()}],"border-color-l":[{"border-l":T()}],"divide-color":[{divide:T()}],"outline-style":[{outline:[...te(),"none","hidden"]}],"outline-offset":[{"outline-offset":[Le,me,he]}],"outline-w":[{outline:["",Le,Si,io]}],"outline-color":[{outline:T()}],shadow:[{shadow:["","none",m,tu,eu]}],"shadow-color":[{shadow:T()}],"inset-shadow":[{"inset-shadow":["none",y,tu,eu]}],"inset-shadow-color":[{"inset-shadow":T()}],"ring-w":[{ring:W()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:T()}],"ring-offset-w":[{"ring-offset":[Le,io]}],"ring-offset-color":[{"ring-offset":T()}],"inset-ring-w":[{"inset-ring":W()}],"inset-ring-color":[{"inset-ring":T()}],"text-shadow":[{"text-shadow":["none",k,tu,eu]}],"text-shadow-color":[{"text-shadow":T()}],opacity:[{opacity:[Le,me,he]}],"mix-blend":[{"mix-blend":[...ne(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":ne()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[Le]}],"mask-image-linear-from-pos":[{"mask-linear-from":ee()}],"mask-image-linear-to-pos":[{"mask-linear-to":ee()}],"mask-image-linear-from-color":[{"mask-linear-from":T()}],"mask-image-linear-to-color":[{"mask-linear-to":T()}],"mask-image-t-from-pos":[{"mask-t-from":ee()}],"mask-image-t-to-pos":[{"mask-t-to":ee()}],"mask-image-t-from-color":[{"mask-t-from":T()}],"mask-image-t-to-color":[{"mask-t-to":T()}],"mask-image-r-from-pos":[{"mask-r-from":ee()}],"mask-image-r-to-pos":[{"mask-r-to":ee()}],"mask-image-r-from-color":[{"mask-r-from":T()}],"mask-image-r-to-color":[{"mask-r-to":T()}],"mask-image-b-from-pos":[{"mask-b-from":ee()}],"mask-image-b-to-pos":[{"mask-b-to":ee()}],"mask-image-b-from-color":[{"mask-b-from":T()}],"mask-image-b-to-color":[{"mask-b-to":T()}],"mask-image-l-from-pos":[{"mask-l-from":ee()}],"mask-image-l-to-pos":[{"mask-l-to":ee()}],"mask-image-l-from-color":[{"mask-l-from":T()}],"mask-image-l-to-color":[{"mask-l-to":T()}],"mask-image-x-from-pos":[{"mask-x-from":ee()}],"mask-image-x-to-pos":[{"mask-x-to":ee()}],"mask-image-x-from-color":[{"mask-x-from":T()}],"mask-image-x-to-color":[{"mask-x-to":T()}],"mask-image-y-from-pos":[{"mask-y-from":ee()}],"mask-image-y-to-pos":[{"mask-y-to":ee()}],"mask-image-y-from-color":[{"mask-y-from":T()}],"mask-image-y-to-color":[{"mask-y-to":T()}],"mask-image-radial":[{"mask-radial":[me,he]}],"mask-image-radial-from-pos":[{"mask-radial-from":ee()}],"mask-image-radial-to-pos":[{"mask-radial-to":ee()}],"mask-image-radial-from-color":[{"mask-radial-from":T()}],"mask-image-radial-to-color":[{"mask-radial-to":T()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":H()}],"mask-image-conic-pos":[{"mask-conic":[Le]}],"mask-image-conic-from-pos":[{"mask-conic-from":ee()}],"mask-image-conic-to-pos":[{"mask-conic-to":ee()}],"mask-image-conic-from-color":[{"mask-conic-from":T()}],"mask-image-conic-to-color":[{"mask-conic-to":T()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ye()}],"mask-repeat":[{mask:Ce()}],"mask-size":[{mask:G()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",me,he]}],filter:[{filter:["","none",me,he]}],blur:[{blur:xe()}],brightness:[{brightness:[Le,me,he]}],contrast:[{contrast:[Le,me,he]}],"drop-shadow":[{"drop-shadow":["","none",N,tu,eu]}],"drop-shadow-color":[{"drop-shadow":T()}],grayscale:[{grayscale:["",Le,me,he]}],"hue-rotate":[{"hue-rotate":[Le,me,he]}],invert:[{invert:["",Le,me,he]}],saturate:[{saturate:[Le,me,he]}],sepia:[{sepia:["",Le,me,he]}],"backdrop-filter":[{"backdrop-filter":["","none",me,he]}],"backdrop-blur":[{"backdrop-blur":xe()}],"backdrop-brightness":[{"backdrop-brightness":[Le,me,he]}],"backdrop-contrast":[{"backdrop-contrast":[Le,me,he]}],"backdrop-grayscale":[{"backdrop-grayscale":["",Le,me,he]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[Le,me,he]}],"backdrop-invert":[{"backdrop-invert":["",Le,me,he]}],"backdrop-opacity":[{"backdrop-opacity":[Le,me,he]}],"backdrop-saturate":[{"backdrop-saturate":[Le,me,he]}],"backdrop-sepia":[{"backdrop-sepia":["",Le,me,he]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":X()}],"border-spacing-x":[{"border-spacing-x":X()}],"border-spacing-y":[{"border-spacing-y":X()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",me,he]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[Le,"initial",me,he]}],ease:[{ease:["linear","initial",A,me,he]}],delay:[{delay:[Le,me,he]}],animate:[{animate:["none",R,me,he]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[x,me,he]}],"perspective-origin":[{"perspective-origin":D()}],rotate:[{rotate:He()}],"rotate-x":[{"rotate-x":He()}],"rotate-y":[{"rotate-y":He()}],"rotate-z":[{"rotate-z":He()}],scale:[{scale:Ue()}],"scale-x":[{"scale-x":Ue()}],"scale-y":[{"scale-y":Ue()}],"scale-z":[{"scale-z":Ue()}],"scale-3d":["scale-3d"],skew:[{skew:Be()}],"skew-x":[{"skew-x":Be()}],"skew-y":[{"skew-y":Be()}],transform:[{transform:[me,he,"","none","gpu","cpu"]}],"transform-origin":[{origin:D()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Ne()}],"translate-x":[{"translate-x":Ne()}],"translate-y":[{"translate-y":Ne()}],"translate-z":[{"translate-z":Ne()}],"translate-none":["translate-none"],accent:[{accent:T()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:T()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",me,he]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":X()}],"scroll-mx":[{"scroll-mx":X()}],"scroll-my":[{"scroll-my":X()}],"scroll-ms":[{"scroll-ms":X()}],"scroll-me":[{"scroll-me":X()}],"scroll-mt":[{"scroll-mt":X()}],"scroll-mr":[{"scroll-mr":X()}],"scroll-mb":[{"scroll-mb":X()}],"scroll-ml":[{"scroll-ml":X()}],"scroll-p":[{"scroll-p":X()}],"scroll-px":[{"scroll-px":X()}],"scroll-py":[{"scroll-py":X()}],"scroll-ps":[{"scroll-ps":X()}],"scroll-pe":[{"scroll-pe":X()}],"scroll-pt":[{"scroll-pt":X()}],"scroll-pr":[{"scroll-pr":X()}],"scroll-pb":[{"scroll-pb":X()}],"scroll-pl":[{"scroll-pl":X()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",me,he]}],fill:[{fill:["none",...T()]}],"stroke-w":[{stroke:[Le,Si,io,Ud]}],stroke:[{stroke:["none",...T()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},r1=zw(t1);function ur(...r){return r1(hw(r))}var n1=ce(vt(),1),a1=L0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Te({className:r,variant:o,size:l,asChild:i=!1,...u}){return(0,n1.jsx)(i?P0:"button",{"data-slot":"button",className:ur(a1({variant:o,size:l,className:r})),...u})}var o1=ce(vt(),1);function kl({className:r,type:o,...l}){return(0,o1.jsx)("input",{type:o,"data-slot":"input",className:ur("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...l})}function Z0(r,o){return function(){return r.apply(o,arguments)}}var{toString:l1}=Object.prototype,{getPrototypeOf:yl}=Object,{iterator:Pi,toStringTag:Y0}=Symbol,ku=(({hasOwnProperty:r})=>(o,l)=>r.call(o,l))(Object.prototype),ji=(r,o)=>{let l=r,i=[];for(;l!=null&&l!==Object.prototype;){if(i.indexOf(l)!==-1)return!1;if(i.push(l),ku(l,o))return!0;l=yl(l)}return!1},i1=(r,o)=>r!=null&&ji(r,o)?r[o]:void 0,Df=(r=>o=>{let l=l1.call(o);return r[l]||(r[l]=l.slice(8,-1).toLowerCase())})(Object.create(null)),Gr=r=>(r=r.toLowerCase(),o=>Df(o)===r),_u=r=>o=>typeof o===r,{isArray:ho}=Array,mo=_u("undefined");function El(r){return r!==null&&!mo(r)&&r.constructor!==null&&!mo(r.constructor)&&Er(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var ev=Gr("ArrayBuffer");function s1(r){let o;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?o=ArrayBuffer.isView(r):o=r&&r.buffer&&ev(r.buffer),o}var u1=_u("string"),Er=_u("function"),tv=_u("number"),Cl=r=>r!==null&&typeof r=="object",c1=r=>r===!0||r===!1,uu=r=>{if(!Cl(r))return!1;let o=yl(r);return(o===null||o===Object.prototype||yl(o)===null)&&!ji(r,Y0)&&!ji(r,Pi)},d1=r=>{if(!Cl(r)||El(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},f1=Gr("Date"),p1=Gr("File"),h1=r=>!!(r&&typeof r.uri<"u"),m1=r=>r&&typeof r.getParts<"u",g1=Gr("Blob"),v1=Gr("FileList"),b1=Gr("Set"),k1=r=>Cl(r)&&Er(r.pipe);function y1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var jg=y1(),Rg=typeof jg.FormData<"u"?jg.FormData:void 0,w1=r=>{if(!r)return!1;if(Rg&&r instanceof Rg)return!0;let o=yl(r);if(!o||o===Object.prototype||!Er(r.append))return!1;let l=Df(r);return l==="formdata"||l==="object"&&Er(r.toString)&&r.toString()==="[object FormData]"},x1=Gr("URLSearchParams"),[E1,C1,S1,F1]=["ReadableStream","Request","Response","Headers"].map(Gr),D1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Ti(r,o,{allOwnKeys:l=!1}={}){if(r===null||typeof r>"u")return;let i,u;if(typeof r!="object"&&(r=[r]),ho(r))for(i=0,u=r.length;i<u;i++)o.call(null,r[i],i,r);else{if(El(r))return;let d=l?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(i=0;i<f;i++)h=d[i],o.call(null,r[h],h,r)}}function rv(r,o){if(El(r))return null;o=o.toLowerCase();let l=Object.keys(r),i=l.length,u;for(;i-- >0;)if(u=l[i],o===u.toLowerCase())return u;return null}var uo=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,nv=r=>!mo(r)&&r!==uo;function df(...r){let{caseless:o,skipUndefined:l}=nv(this)&&this||{},i={},u=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=o&&typeof f=="string"&&rv(i,f)||f,b=ku(i,h)?i[h]:void 0;uu(b)&&uu(d)?i[h]=df(b,d):uu(d)?i[h]=df({},d):ho(d)?i[h]=d.slice():(!l||!mo(d))&&(i[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||El(h)||(Ti(h,u),typeof h!="object"||ho(h)))continue;let b=Object.getOwnPropertySymbols(h);for(let v=0;v<b.length;v++){let m=b[v];M1.call(h,m)&&u(h[m],m)}}return i}var A1=(r,o,l,{allOwnKeys:i}={})=>(Ti(o,(u,d)=>{l&&Er(u)?Object.defineProperty(r,d,{__proto__:null,value:Z0(u,l),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:u,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:i}),r),B1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),N1=(r,o,l,i)=>{r.prototype=Object.create(o.prototype,i),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:o.prototype}),l&&Object.assign(r.prototype,l)},_1=(r,o,l,i)=>{let u,d,f,h={};if(o=o||{},r==null)return o;do{for(u=Object.getOwnPropertyNames(r),d=u.length;d-- >0;)f=u[d],(!i||i(f,r,o))&&!h[f]&&(o[f]=r[f],h[f]=!0);r=l!==!1&&yl(r)}while(r&&(!l||l(r,o))&&r!==Object.prototype);return o},j1=(r,o,l)=>{r=String(r),(l===void 0||l>r.length)&&(l=r.length),l-=o.length;let i=r.indexOf(o,l);return i!==-1&&i===l},R1=r=>{if(!r)return null;if(ho(r))return r;let o=r.length;if(!tv(o))return null;let l=new Array(o);for(;o-- >0;)l[o]=r[o];return l},O1=(r=>o=>r&&o instanceof r)(typeof Uint8Array<"u"&&yl(Uint8Array)),z1=(r,o)=>{let l=(r&&r[Pi]).call(r),i;for(;(i=l.next())&&!i.done;){let u=i.value;o.call(r,u[0],u[1])}},P1=(r,o)=>{let l,i=[];for(;(l=r.exec(o))!==null;)i.push(l);return i},T1=Gr("HTMLFormElement"),L1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(o,l,i){return l.toUpperCase()+i}),{propertyIsEnumerable:M1}=Object.prototype,I1=Gr("RegExp"),av=(r,o)=>{let l=Object.getOwnPropertyDescriptors(r),i={};Ti(l,(u,d)=>{let f;(f=o(u,d,r))!==!1&&(i[d]=f||u)}),Object.defineProperties(r,i)},U1=r=>{av(r,(o,l)=>{if(Er(r)&&["arguments","caller","callee"].includes(l))return!1;let i=r[l];if(Er(i)){if(o.enumerable=!1,"writable"in o){o.writable=!1;return}o.set||(o.set=()=>{throw Error("Can not rewrite read-only method '"+l+"'")})}})},$1=(r,o)=>{let l={},i=u=>{u.forEach(d=>{l[d]=!0})};return ho(r)?i(r):i(String(r).split(o)),l},q1=()=>{},V1=(r,o)=>r!=null&&Number.isFinite(r=+r)?r:o;function W1(r){return!!(r&&Er(r.append)&&r[Y0]==="FormData"&&r[Pi])}var H1=r=>{let o=new WeakSet,l=i=>{if(Cl(i)){if(o.has(i))return;if(El(i))return i;if(!("toJSON"in i)){o.add(i);let u;if(b1(i)){u=[];for(let d of i){let f=l(d);!mo(f)&&u.push(f)}}else u=ho(i)?[]:{},Ti(i,(d,f)=>{let h=l(d);!mo(h)&&(u[f]=h)});return o.delete(i),u}}return i};return l(r)},Q1=Gr("AsyncFunction"),K1=r=>r&&(Cl(r)||Er(r))&&Er(r.then)&&Er(r.catch),ov=((r,o)=>r?setImmediate:o?((l,i)=>(uo.addEventListener("message",({source:u,data:d})=>{u===uo&&d===l&&i.length&&i.shift()()},!1),u=>{i.push(u),uo.postMessage(l,"*")}))(`axios@${Math.random()}`,[]):l=>setTimeout(l))(typeof setImmediate=="function",Er(uo.postMessage)),J1=typeof queueMicrotask<"u"?queueMicrotask.bind(uo):typeof process<"u"&&process.nextTick||ov,lv=r=>r!=null&&Er(r[Pi]),X1=r=>r!=null&&ji(r,Pi)&&lv(r),F={isArray:ho,isArrayBuffer:ev,isBuffer:El,isFormData:w1,isArrayBufferView:s1,isString:u1,isNumber:tv,isBoolean:c1,isObject:Cl,isPlainObject:uu,isEmptyObject:d1,isReadableStream:E1,isRequest:C1,isResponse:S1,isHeaders:F1,isUndefined:mo,isDate:f1,isFile:p1,isReactNativeBlob:h1,isReactNative:m1,isBlob:g1,isRegExp:I1,isFunction:Er,isStream:k1,isURLSearchParams:x1,isTypedArray:O1,isFileList:v1,forEach:Ti,merge:df,extend:A1,trim:D1,stripBOM:B1,inherits:N1,toFlatObject:_1,kindOf:Df,kindOfTest:Gr,endsWith:j1,toArray:R1,forEachEntry:z1,matchAll:P1,isHTMLForm:T1,hasOwnProperty:ku,hasOwnProp:ku,hasOwnInPrototypeChain:ji,getSafeProp:i1,reduceDescriptors:av,freezeMethods:U1,toObjectSet:$1,toCamelCase:L1,noop:q1,toFiniteNumber:V1,findKey:rv,global:uo,isContextDefined:nv,isSpecCompliantForm:W1,toJSONObject:H1,isAsyncFn:Q1,isThenable:K1,setImmediate:ov,asap:J1,isIterable:lv,isSafeIterable:X1},G1=F.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),Z1=r=>{let o={},l,i,u;return r&&r.split(`
`).forEach(function(d){u=d.indexOf(":"),l=d.substring(0,u).trim().toLowerCase(),i=d.substring(u+1).trim();let f=F.hasOwnProp(o,l);!l||f&&F.hasOwnProp(G1,l)||(l==="set-cookie"?f?o[l].push(i):o[l]=[i]:o[l]=f?o[l]+", "+i:i)}),o};function Y1(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}var e5=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),t5=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Af(r,o){return F.isArray(r)?r.map(l=>Af(l,o)):Y1(String(r).replace(o,""))}var r5=r=>Af(r,e5),n5=r=>Af(r,t5);function iv(r){let o=Object.create(null);return F.forEach(r.toJSON(),(l,i)=>{o[i]=n5(l)}),o}var Og=Symbol("internals");function Fi(r){return r&&String(r).trim().toLowerCase()}function cu(r){return r===!1||r==null?r:F.isArray(r)?r.map(cu):r5(String(r))}function a5(r){let o=Object.create(null),l=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,i;for(;i=l.exec(r);)o[i[1]]=i[2];return o}var o5=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function $d(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}function l5(r){let o=r.length-1;if(o<1||r.charCodeAt(0)!==34||r.charCodeAt(o)!==34)return r;let l="";for(let i=1;i<o;i++){let u=r.charCodeAt(i);if(u===34||u===92&&(i+=1,i>=o))return r;l+=r[i]}return l}function i5(r){let o=Object.create(null),l=String(r),i=0,u=!1,d=!1;function f(h){let b=$d(l.slice(i,h)),v=b.indexOf("=");if(v<1)return;let m=$d(b.slice(0,v));if(!o5.test(m))return;let y=m.toLowerCase();if(y==="__proto__"||y==="constructor"||y==="prototype")return;let k=$d(b.slice(v+1));o[y]=l5(k)}for(let h=0;h<l.length;h++){let b=l.charCodeAt(h);u?d?d=!1:b===92?d=!0:b===34&&(u=!1):b===34?u=!0:(b===44||b===59)&&(f(h),i=h+1)}return f(l.length),o}var s5=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function qd(r,o,l,i,u){if(F.isFunction(i))return i.call(this,o,l);if(u&&(o=l),!!F.isString(o)){if(F.isString(i))return o.indexOf(i)!==-1;if(F.isRegExp(i))return i.test(o)}}function u5(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(o,l,i)=>l.toUpperCase()+i)}function c5(r,o){let l=F.toCamelCase(" "+o);["get","set","has"].forEach(i=>{Object.defineProperty(r,i+l,{__proto__:null,value:function(u,d,f){return this[i].call(this,o,u,d,f)},configurable:!0})})}var ju=class{constructor(r){r&&this.set(r)}set(r,o,l){let i=this;function u(f,h,b){let v=Fi(h);if(!v)return;let m=F.findKey(i,v);(!m||i[m]===void 0||b===!0||b===void 0&&i[m]!==!1)&&(i[m||h]=cu(f))}let d=(f,h)=>F.forEach(f,(b,v)=>u(b,v,h));if(F.isPlainObject(r)||r instanceof this.constructor)d(r,o);else if(F.isString(r)&&(r=r.trim())&&!s5(r))d(Z1(r),o);else if(F.isObject(r)&&F.isSafeIterable(r)){let f=Object.create(null),h,b;for(let v of r){if(!F.isArray(v))throw new TypeError("Object iterator must return a key-value pair");b=v[0],F.hasOwnProp(f,b)?(h=f[b],f[b]=F.isArray(h)?[...h,v[1]]:[h,v[1]]):f[b]=v[1]}d(f,o)}else r!=null&&u(o,r,l);return this}get(r,o){if(r=Fi(r),r){let l=F.findKey(this,r);if(l){let i=this[l];if(!o)return i;if(o===!0)return a5(i);if(F.isFunction(o))return o.call(this,i,l);if(F.isRegExp(o))return o.exec(i);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,o){if(r=Fi(r),r){let l=F.findKey(this,r);return!!(l&&this[l]!==void 0&&(!o||qd(this,this[l],l,o)))}return!1}delete(r,o){let l=this,i=!1;function u(d){if(d=Fi(d),d){let f=F.findKey(l,d);f&&(!o||qd(l,l[f],f,o))&&(delete l[f],i=!0)}}return F.isArray(r)?r.forEach(u):u(r),i}clear(r){let o=Object.keys(this),l=o.length,i=!1;for(;l--;){let u=o[l];(!r||qd(this,this[u],u,r,!0))&&(delete this[u],i=!0)}return i}normalize(r){let o=this,l={};return F.forEach(this,(i,u)=>{let d=F.findKey(l,u);if(d){o[d]=cu(i),delete o[u];return}let f=r?u5(u):String(u).trim();f!==u&&delete o[u],o[f]=cu(i),l[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let o=Object.create(null);return F.forEach(this,(l,i)=>{l!=null&&l!==!1&&(o[i]=r&&F.isArray(l)?l.join(", "):l)}),o}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,o])=>r+": "+o).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return F.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return i5(r)}static concat(r,...o){let l=new this(r);return o.forEach(i=>l.set(i)),l}static accessor(r){let o=(this[Og]=this[Og]={accessors:{}}).accessors,l=this.prototype;function i(u){let d=Fi(u);o[d]||(c5(l,u),o[d]=!0)}return F.isArray(r)?r.forEach(i):i(r),this}};ju.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);F.reduceDescriptors(ju.prototype,({value:r},o)=>{let l=o[0].toUpperCase()+o.slice(1);return{get:()=>r,set(i){this[l]=i}}});F.freezeMethods(ju);var Tr=ju,yu="[REDACTED ****]";function d5(r){if(F.hasOwnProp(r,"toJSON"))return!0;let o=Object.getPrototypeOf(r);for(;o&&o!==Object.prototype;){if(F.hasOwnProp(o,"toJSON"))return!0;o=Object.getPrototypeOf(o)}return!1}function f5(r,o){let l=new Set(o.map(d=>String(d).toLowerCase())),i=[],u=d=>{if(d===null||typeof d!="object"||F.isBuffer(d))return d;if(i.indexOf(d)!==-1)return;d instanceof Tr&&(d=d.toJSON()),i.push(d);let f;if(F.isArray(d))f=[],d.forEach((h,b)=>{let v=u(h);F.isUndefined(v)||(f[b]=v)});else{if(!F.isPlainObject(d)&&d5(d))return i.pop(),d;f=Object.create(null);for(let[h,b]of Object.entries(d)){let v=l.has(h.toLowerCase())?yu:u(b);F.isUndefined(v)||(f[h]=v)}}return i.pop(),f};return u(r)}function zg(r){try{return String(r)}catch{return""}}function p5(r){return r.errors.map(o=>{try{return o&&o.message?zg(o.message):zg(o)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var cr=class sv extends Error{static from(o,l,i,u,d,f){let h=o.message;!h&&F.isArray(o.errors)&&o.errors.length&&(h=p5(o));let b=new sv(h,l||o.code,i,u,d);return Object.defineProperty(b,"cause",{__proto__:null,value:o,writable:!0,enumerable:!1,configurable:!0}),b.name=o.name,o.status!=null&&b.status==null&&(b.status=o.status),f&&Object.assign(b,f),b}constructor(o,l,i,u,d){super(o),Object.defineProperty(this,"message",{__proto__:null,value:o,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,l&&(this.code=l),i&&(this.config=i),u&&(this.request=u),d&&(this.response=d,this.status=d.status)}toJSON(){let o=this.config,l=o&&F.hasOwnProp(o,"redact")?o.redact:void 0,i=F.isArray(l)&&l.length>0?f5(o,l):F.toJSONObject(o);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:i,code:this.code,status:this.status}}};cr.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";cr.ERR_BAD_OPTION="ERR_BAD_OPTION";cr.ECONNABORTED="ECONNABORTED";cr.ETIMEDOUT="ETIMEDOUT";cr.ECONNREFUSED="ECONNREFUSED";cr.ERR_NETWORK="ERR_NETWORK";cr.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";cr.ERR_DEPRECATED="ERR_DEPRECATED";cr.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";cr.ERR_BAD_REQUEST="ERR_BAD_REQUEST";cr.ERR_CANCELED="ERR_CANCELED";cr.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";cr.ERR_INVALID_URL="ERR_INVALID_URL";cr.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var be=cr,h5=null,uv=100;function ff(r){return F.isPlainObject(r)||F.isArray(r)}function cv(r){return F.endsWith(r,"[]")?r.slice(0,-2):r}function Vd(r,o,l){return r?r.concat(o).map(function(i,u){return i=cv(i),!l&&u?"["+i+"]":i}).join(l?".":""):o}function m5(r){return F.isArray(r)&&!r.some(ff)}var g5=F.toFlatObject(F,{},null,function(r){return/^is[A-Z]/.test(r)});function v5(r,o,l){if(!F.isObject(r))throw new TypeError("target must be an object");o=o||new FormData,l=F.toFlatObject(l,{metaTokens:!0,dots:!1,indexes:!1},!1,function(A,R){return!F.isUndefined(R[A])});let i=l.metaTokens,u=l.visitor||I,d=l.dots,f=l.indexes,h=l.Blob||typeof Blob<"u"&&Blob,b=l.maxDepth===void 0?uv:l.maxDepth,v=h&&F.isSpecCompliantForm(o),m=[];if(!F.isFunction(u))throw new TypeError("visitor must be a function");function y(A){if(A===null)return"";if(F.isDate(A))return A.toISOString();if(F.isBoolean(A))return A.toString();if(!v&&F.isBlob(A))throw new be("Blob is not supported. Use a Buffer instead.");if(F.isArrayBuffer(A)||F.isTypedArray(A)){if(v&&typeof h=="function")return new h([A]);throw new be("Blob is not supported. Use a Buffer instead.",be.ERR_NOT_SUPPORT)}return A}function k(A){if(A>b)throw new be("Object is too deeply nested ("+A+" levels). Max depth: "+b,be.ERR_FORM_DATA_DEPTH_EXCEEDED)}function N(A,R){if(b===1/0)return JSON.stringify(A);let O=[];return JSON.stringify(A,function(H,D){if(!F.isObject(D))return D;for(;O.length&&O[O.length-1]!==this;)O.pop();return O.push(D),k(R+O.length-1),D})}function I(A,R,O){let H=A;if(F.isReactNative(o)&&F.isReactNativeBlob(A))return o.append(Vd(O,R,d),y(A)),!1;if(A&&!O&&typeof A=="object"){if(F.endsWith(R,"{}"))R=i?R:R.slice(0,-2),A=N(A,1);else if(F.isArray(A)&&m5(A)||(F.isFileList(A)||F.endsWith(R,"[]"))&&(H=F.toArray(A)))return R=cv(R),H.forEach(function(D,se){!(F.isUndefined(D)||D===null)&&o.append(f===!0?Vd([R],se,d):f===null?R:R+"[]",y(D))}),!1}return ff(A)?!0:(o.append(Vd(O,R,d),y(A)),!1)}let x=Object.assign(g5,{defaultVisitor:I,convertValue:y,isVisitable:ff});function J(A,R,O=0){if(!F.isUndefined(A)){if(k(O),m.indexOf(A)!==-1)throw new Error("Circular reference detected in "+R.join("."));m.push(A),F.forEach(A,function(H,D){(!(F.isUndefined(H)||H===null)&&u.call(o,H,F.isString(D)?D.trim():D,R,x))===!0&&J(H,R?R.concat(D):[D],O+1)}),m.pop()}}if(!F.isObject(r))throw new TypeError("data must be an object");return J(r),o}var Ru=v5;function Pg(r){let o={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(l){return o[l]})}function dv(r,o){this._pairs=[],r&&Ru(r,this,o)}var fv=dv.prototype;fv.append=function(r,o){this._pairs.push([r,o])};fv.toString=function(r){let o=r?l=>r.call(this,l,Pg):Pg;return this._pairs.map(function(l){return o(l[0])+"="+o(l[1])},"").join("&")};var pv=dv;function b5(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function hv(r,o,l){if(!o)return r;r=r||"";let i=F.isFunction(l)?{serialize:l}:l,u=F.getSafeProp(i,"encode")||b5,d=F.getSafeProp(i,"serialize"),f;if(d?f=d(o,i):f=F.isURLSearchParams(o)?o.toString():new pv(o,i).toString(u),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var k5=class{constructor(){this.handlers=[]}use(r,o,l){return this.handlers.push({fulfilled:r,rejected:o,synchronous:l?l.synchronous:!1,runWhen:l?l.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){F.forEach(this.handlers,function(o){o!==null&&r(o)})}},Tg=k5,Bf={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},y5=typeof URLSearchParams<"u"?URLSearchParams:pv,w5=typeof FormData<"u"?FormData:null,x5=typeof Blob<"u"?Blob:null,E5={isBrowser:!0,classes:{URLSearchParams:y5,FormData:w5,Blob:x5},protocols:["http","https","file","blob","url","data"]},mv={};xy(mv,{hasBrowserEnv:()=>Nf,hasStandardBrowserEnv:()=>C5,hasStandardBrowserWebWorkerEnv:()=>S5,navigator:()=>pf,origin:()=>F5});var Nf=typeof window<"u"&&typeof document<"u",pf=typeof navigator=="object"&&navigator||void 0,C5=Nf&&(!pf||["ReactNative","NativeScript","NS"].indexOf(pf.product)<0),S5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",F5=Nf&&window.location.href||"http://localhost",Qt={...mv,...E5};function D5(r,o){return Ru(r,new Qt.classes.URLSearchParams,{visitor:function(l,i,u,d){return Qt.isNode&&F.isBuffer(l)?(this.append(i,l.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...o})}var Lg=uv;function gv(r){if(r>Lg)throw new be("FormData field is too deeply nested ("+r+" levels). Max depth: "+Lg,be.ERR_FORM_DATA_DEPTH_EXCEEDED)}function A5(r){let o=[],l=/[^.[\]]+|\[([^.[\]]*)]/g,i;for(;(i=l.exec(r))!==null;)gv(o.length),o.push(i[0]==="[]"?"":i[1]||i[0]);return o}function B5(r){let o={},l=Object.keys(r),i,u=l.length,d;for(i=0;i<u;i++)d=l[i],o[d]=r[d];return o}function N5(r){function o(l,i,u,d){gv(d);let f=l[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),b=d>=l.length;return f=!f&&F.isArray(u)?u.length:f,b?(F.hasOwnProp(u,f)?u[f]=F.isArray(u[f])?u[f].concat(i):[u[f],i]:u[f]=i,!h):((!F.hasOwnProp(u,f)||!F.isObject(u[f]))&&(u[f]=[]),o(l,i,u[f],d)&&F.isArray(u[f])&&(u[f]=B5(u[f])),!h)}if(F.isFormData(r)&&F.isFunction(r.entries)){let l={};return F.forEachEntry(r,(i,u)=>{o(A5(i),u,l,0)}),l}return null}var vv=N5,dl=(r,o)=>r!=null&&F.hasOwnProp(r,o)?r[o]:void 0;function _5(r,o,l){if(F.isString(r))try{return(o||JSON.parse)(r),F.trim(r)}catch(i){if(i.name!=="SyntaxError")throw i}return(l||JSON.stringify)(r)}var _f={transitional:Bf,adapter:["xhr","http","fetch"],transformRequest:[function(r,o){let l=o.getContentType()||"",i=l.indexOf("application/json")>-1,u=F.isObject(r);if(u&&F.isHTMLForm(r)&&(r=new FormData(r)),F.isFormData(r))return i?JSON.stringify(vv(r)):r;if(F.isArrayBuffer(r)||F.isBuffer(r)||F.isStream(r)||F.isFile(r)||F.isBlob(r)||F.isReadableStream(r))return r;if(F.isArrayBufferView(r))return r.buffer;if(F.isURLSearchParams(r))return o.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(u){let f=dl(this,"formSerializer");if(l.indexOf("application/x-www-form-urlencoded")>-1)return D5(r,f).toString();if((d=F.isFileList(r))||l.indexOf("multipart/form-data")>-1){let h=dl(this,"env"),b=h&&h.FormData;return Ru(d?{"files[]":r}:r,b&&new b,f)}}return u||i?(o.setContentType("application/json",!1),_5(r)):r}],transformResponse:[function(r){let o=dl(this,"transitional")||_f.transitional,l=o&&o.forcedJSONParsing,i=dl(this,"responseType"),u=i==="json";if(F.isResponse(r)||F.isReadableStream(r))return r;if(r&&F.isString(r)&&(l&&!i||u)){let d=!(o&&o.silentJSONParsing)&&u;try{return JSON.parse(r,dl(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?be.from(f,be.ERR_BAD_RESPONSE,this,null,dl(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Qt.classes.FormData,Blob:Qt.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};F.forEach(["delete","get","head","post","put","patch","query"],r=>{_f.headers[r]={}});var jf=_f;function Wd(r,o){let l=this||jf,i=o||l,u=Tr.from(i.headers),d=i.data;return F.forEach(r,function(f){d=f.call(l,d,u.normalize(),o?o.status:void 0)}),u.normalize(),d}function bv(r){return!!(r&&r.__CANCEL__)}var j5=class extends be{constructor(r,o,l){super(r??"canceled",be.ERR_CANCELED,o,l),this.name="CanceledError",this.__CANCEL__=!0}},Li=j5;function kv(r,o,l){let i=l.config.validateStatus;!l.status||!i||i(l.status)?r(l):o(new be("Request failed with status code "+l.status,l.status>=400&&l.status<500?be.ERR_BAD_REQUEST:be.ERR_BAD_RESPONSE,l.config,l.request,l))}function R5(r){let o=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return o&&o[1]||""}function O5(r,o){r=r||10;let l=new Array(r),i=new Array(r),u=0,d=0,f;return o=o!==void 0?o:1e3,function(h){let b=Date.now(),v=i[d];f||(f=b),l[u]=h,i[u]=b;let m=d,y=0;for(;m!==u;)y+=l[m++],m=m%r;if(u=(u+1)%r,u===d&&(d=(d+1)%r),b-f<o)return;let k=v&&b-v;return k?Math.round(y*1e3/k):void 0}}var z5=O5;function P5(r,o){let l=0,i=1e3/o,u,d,f=(h,b=Date.now())=>{l=b,u=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let b=Date.now(),v=b-l;v>=i?f(h,b):(u=h,d||(d=setTimeout(()=>{d=null,f(u)},i-v)))},()=>u&&f(u)]}var T5=P5,wu=(r,o,l=3)=>{let i=0,u=z5(50,250);return T5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,b=Math.max(0,h!=null?Math.min(f,h):f),v=Math.max(0,b-i),m=u(v);i=Math.max(i,b);let y={loaded:b,total:h,progress:h?b/h:void 0,bytes:v,rate:m||void 0,estimated:m&&h?(h-b)/m:void 0,event:d,lengthComputable:h!=null,[o?"download":"upload"]:!0};r(y)},l)},Mg=(r,o)=>{let l=r!=null;return[i=>o[0]({lengthComputable:l,total:r,loaded:i}),o[1]]},Ig=(r,o=F.asap)=>(...l)=>o(()=>r(...l)),L5=Qt.hasStandardBrowserEnv?((r,o)=>l=>(l=new URL(l,Qt.origin),r.protocol===l.protocol&&r.host===l.host&&(o||r.port===l.port)))(new URL(Qt.origin),Qt.navigator&&/(msie|trident)/i.test(Qt.navigator.userAgent)):()=>!0,M5=Qt.hasStandardBrowserEnv?{write(r,o,l,i,u,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(o)}`];F.isNumber(l)&&h.push(`expires=${new Date(l).toUTCString()}`),F.isString(i)&&h.push(`path=${i}`),F.isString(u)&&h.push(`domain=${u}`),d===!0&&h.push("secure"),F.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let o=document.cookie.split(";");for(let l=0;l<o.length;l++){let i=o[l].replace(/^\s+/,""),u=i.indexOf("=");if(u!==-1&&i.slice(0,u)===r)try{return decodeURIComponent(i.slice(u+1))}catch{return i.slice(u+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function I5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function U5(r,o){if(!o)return r;let l=r.length;for(;l>0&&r.charCodeAt(l-1)===47;)l--;return r.slice(0,l)+"/"+o.replace(/^\/+/,"")}var $5=/^https?:(?!\/\/)/i,q5=/[\t\n\r]/g;function V5(r){let o=0;for(;o<r.length&&r.charCodeAt(o)<=32;)o++;return r.slice(o)}function W5(r){return V5(r).replace(q5,"")}function H5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(o,l,i="")=>`${l}${i}${yu}`)}function Q5(r){let o=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${yu}@`),l=o.indexOf("#"),i=(l===-1?o:o.slice(0,l)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${yu}`);return l===-1?i:`${i}#${H5(o.slice(l+1))}`}function Ug(r,o){if(typeof r=="string"){let l=W5(r);if($5.test(l))throw new be(`Invalid URL ${JSON.stringify(Q5(l))}: missing "//" after protocol`,be.ERR_INVALID_URL,o)}}function yv(r,o,l,i){Ug(o,i);let u=!I5(o);return r&&(u||l===!1)?(Ug(r,i),U5(r,o)):o}var $g=r=>r instanceof Tr?{...r}:r,K5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(o=>Object.getOwnPropertyDescriptor(r,o).enumerable)):Object.keys(r);function go(r,o){r=r||{},o=o||{};let l=Object.create(null);Object.defineProperty(l,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function i(m,y,k,N){return F.isPlainObject(m)&&F.isPlainObject(y)?F.merge.call({caseless:N},m,y):F.isPlainObject(y)?F.merge({},y):F.isArray(y)?y.slice():y}function u(m,y,k,N){if(F.isUndefined(y)){if(!F.isUndefined(m))return i(void 0,m,k,N)}else return i(m,y,k,N)}function d(m,y){if(!F.isUndefined(y))return i(void 0,y)}function f(m,y){if(F.isUndefined(y)){if(!F.isUndefined(m))return i(void 0,m)}else return i(void 0,y)}function h(m){let y=F.hasOwnProp(o,"transitional")?o.transitional:void 0;if(!F.isUndefined(y))if(F.isPlainObject(y)){if(F.hasOwnProp(y,m))return y[m]}else return;let k=F.hasOwnProp(r,"transitional")?r.transitional:void 0;if(F.isPlainObject(k)&&F.hasOwnProp(k,m))return k[m]}function b(m,y,k){if(F.hasOwnProp(o,k))return i(m,y);if(F.hasOwnProp(r,k))return i(void 0,m)}let v={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:b,headers:(m,y,k)=>u($g(m),$g(y),k,!0)};return F.forEach(K5({...r,...o}),function(m){if(m==="__proto__"||m==="constructor"||m==="prototype")return;let y=F.hasOwnProp(v,m)?v[m]:u,k=F.hasOwnProp(r,m)?r[m]:void 0,N=F.hasOwnProp(o,m)?o[m]:void 0,I=y(k,N,m);F.isUndefined(I)&&y!==b||(l[m]=I)}),F.hasOwnProp(o,"validateStatus")&&F.isUndefined(o.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(F.hasOwnProp(r,"validateStatus")?l.validateStatus=i(void 0,r.validateStatus):delete l.validateStatus),l}var J5=["content-type","content-length"];function X5(r,o,l){if(l!=="content-only"){r.set(o);return}Object.entries(o||{}).forEach(([i,u])=>{J5.includes(i.toLowerCase())&&r.set(i,u)})}var G5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16)));function Z5(r){let o=go({},r),l=k=>F.hasOwnProp(o,k)?o[k]:void 0,i=l("data"),u=l("withXSRFToken"),d=l("xsrfHeaderName"),f=l("xsrfCookieName"),h=l("headers"),b=l("auth"),v=l("baseURL"),m=l("allowAbsoluteUrls"),y=l("url");if(o.headers=h=Tr.from(h),o.url=hv(yv(v,y,m,o),l("params"),l("paramsSerializer")),b){let k=F.getSafeProp(b,"username")||"",N=F.getSafeProp(b,"password")||"";try{h.set("Authorization","Basic "+btoa(k+":"+(N?G5(N):"")))}catch(I){throw be.from(I,be.ERR_BAD_OPTION_VALUE,r)}}if(F.isFormData(i)&&(Qt.hasStandardBrowserEnv||Qt.hasStandardBrowserWebWorkerEnv||F.isReactNative(i)?h.setContentType(void 0):F.isFunction(i.getHeaders)&&X5(h,i.getHeaders(),l("formDataHeaderPolicy"))),Qt.hasStandardBrowserEnv&&(F.isFunction(u)&&(u=u(o)),u===!0||u==null&&L5(o.url))){let k=d&&f&&M5.read(f);k&&h.set(d,k)}return o}var wv=Z5,Y5=typeof XMLHttpRequest<"u",e2=Y5&&function(r){return new Promise(function(o,l){let i=wv(r),u=i.data,d=Tr.from(i.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:b}=i,v,m,y,k,N;function I(){k&&k(),N&&N(),i.cancelToken&&i.cancelToken.unsubscribe(v),i.signal&&i.signal.removeEventListener("abort",v)}let x=new XMLHttpRequest;x.open(i.method.toUpperCase(),i.url,!0),x.timeout=i.timeout;function J(){if(!x)return;let R=Tr.from("getAllResponseHeaders"in x&&x.getAllResponseHeaders()),O={data:!f||f==="text"||f==="json"?x.responseText:x.response,status:x.status,statusText:x.statusText,headers:R,config:r,request:x};kv(function(H){o(H),I()},function(H){l(H),I()},O),x=null}"onloadend"in x?x.onloadend=J:x.onreadystatechange=function(){!x||x.readyState!==4||x.status===0&&!(x.responseURL&&x.responseURL.startsWith("file:"))||setTimeout(J)},x.onabort=function(){x&&(l(new be("Request aborted",be.ECONNABORTED,r,x)),I(),x=null)},x.onerror=function(R){let O=R&&R.message?R.message:"Network Error",H=new be(O,be.ERR_NETWORK,r,x);H.event=R||null,l(H),I(),x=null},x.ontimeout=function(){let R=i.timeout?"timeout of "+i.timeout+"ms exceeded":"timeout exceeded",O=i.transitional||Bf;i.timeoutErrorMessage&&(R=i.timeoutErrorMessage),l(new be(R,O.clarifyTimeoutError?be.ETIMEDOUT:be.ECONNABORTED,r,x)),I(),x=null},u===void 0&&d.setContentType(null),"setRequestHeader"in x&&F.forEach(iv(d),function(R,O){x.setRequestHeader(O,R)}),F.isUndefined(i.withCredentials)||(x.withCredentials=!!i.withCredentials),f&&f!=="json"&&(x.responseType=i.responseType),b&&([y,N]=wu(b,!0),x.addEventListener("progress",y)),h&&x.upload&&([m,k]=wu(h),x.upload.addEventListener("progress",m),x.upload.addEventListener("loadend",k)),(i.cancelToken||i.signal)&&(v=R=>{x&&(l(!R||R.type?new Li(null,r,x):R),x.abort(),I(),x=null)},i.cancelToken&&i.cancelToken.subscribe(v),i.signal&&(i.signal.aborted?v():i.signal.addEventListener("abort",v)));let A=R5(i.url);if(A&&!Qt.protocols.includes(A)){l(new be("Unsupported protocol "+A+":",be.ERR_BAD_REQUEST,r)),I();return}x.send(u||null)})},t2=(r,o)=>{if(r=r?r.filter(Boolean):[],!o&&!r.length)return;let l=new AbortController,i=!1,u=function(b){if(!i){i=!0,f();let v=b instanceof Error?b:this.reason;l.abort(v instanceof be?v:new Li(v instanceof Error?v.message:v))}},d=o&&setTimeout(()=>{d=null,u(new be(`timeout of ${o}ms exceeded`,be.ETIMEDOUT))},o),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(b=>{b.unsubscribe?b.unsubscribe(u):b.removeEventListener("abort",u)}),r=null)};r.forEach(b=>{if(!i){if(b.aborted){u.call(b);return}b.addEventListener("abort",u,{once:!0})}});let{signal:h}=l;return h.unsubscribe=()=>F.asap(f),h},r2=t2,n2=function*(r,o){let l=r.byteLength;if(l<o){yield r;return}let i=0,u;for(;i<l;)u=i+o,yield r.slice(i,u),i=u},a2=async function*(r,o){for await(let l of o2(r))yield*n2(l,o)},o2=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let o=r.getReader();try{for(;;){let{done:l,value:i}=await o.read();if(l)break;yield i}}finally{await o.cancel()}},qg=(r,o,l,i)=>{let u=a2(r,o),d=0,f,h=b=>{f||(f=!0,i&&i(b))};return new ReadableStream({async pull(b){try{let{done:v,value:m}=await u.next();if(v){h(),b.close();return}let y=m.byteLength;if(l){let k=d+=y;l(k)}b.enqueue(new Uint8Array(m))}catch(v){throw h(v),v}},cancel(b){return h(b),u.return()}},{highWaterMark:2})},Vg=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,xv=(r,o,l)=>o+2<l&&Vg(r.charCodeAt(o+1))&&Vg(r.charCodeAt(o+2)),Wg=r=>r<=57?r-48:(r&223)-55,l2=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,i2=r=>r===9||r===10||r===12||r===13||r===32,s2=r=>{let o=Math.floor(r/4),l=r%4;return o*3+(l===2?1:l===3?2:0)},u2=r=>{let o=r.length,l=0;return o>0&&r.charCodeAt(o-1)===61&&(l++,o>1&&r.charCodeAt(o-2)===61&&l++),Math.floor((o-l)*3/4)},c2=r=>{let o=r.length,l=0,i=0,u=!1;for(let d=0;d<o;d++){let f=r.charCodeAt(d);if(f===37&&xv(r,d,o)&&(f=Wg(r.charCodeAt(d+1))*16+Wg(r.charCodeAt(d+2)),d+=2),!i2(f)){if(f===61){i++;continue}if(!l2(f)||i>0){u=!0;continue}l++}}return u||i>2||i>0&&(l+i)%4!==0||l%4===1?u2(r):s2(l)},d2=(r,o)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let l=r.indexOf(",");if(l<0)return 0;let i=r.slice(5,l),u=r.slice(l+1);if(/;base64/i.test(i))return o(u);let d=0;for(let f=0,h=u.length;f<h;f++){let b=u.charCodeAt(f);if(b===37&&xv(u,f,h))d+=1,f+=2;else if(b<128)d+=1;else if(b<2048)d+=2;else if(b>=55296&&b<=56319&&f+1<h){let v=u.charCodeAt(f+1);v>=56320&&v<=57343?(d+=4,f++):d+=3}else d+=3}return d};function f2(r){let o=typeof r=="string"?r.indexOf("#"):-1;return d2(o===-1?r:r.slice(0,o),c2)}var Rf="1.19.0",Hg=64*1024,{isFunction:ru}=F,p2=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16))),Qg=r=>{if(!F.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},Kg=(r,...o)=>{try{return!!r(...o)}catch{return!1}},h2=r=>{let o=r.indexOf("://"),l=r;return o!==-1&&(l=l.slice(o+3)),l.includes("@")||l.includes(":")},m2=r=>{let o=F.global!==void 0&&F.global!==null?F.global:globalThis,{ReadableStream:l,TextEncoder:i}=o;r=F.merge.call({skipUndefined:!0},{Request:o.Request,Response:o.Response},r);let{fetch:u,Request:d,Response:f}=r,h=u?ru(u):typeof fetch=="function",b=ru(d),v=ru(f);if(!h)return!1;let m=h&&ru(l),y=h&&(typeof i=="function"?(A=>R=>A.encode(R))(new i):async A=>new Uint8Array(await new d(A).arrayBuffer())),k=b&&m&&Kg(()=>{let A=!1,R=new d(Qt.origin,{body:new l,method:"POST",get duplex(){return A=!0,"half"}}),O=R.headers.has("Content-Type");return R.body!=null&&R.body.cancel(),A&&!O}),N=v&&m&&Kg(()=>F.isReadableStream(new f("").body)),I={stream:N&&(A=>A.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(A=>{!I[A]&&(I[A]=(R,O)=>{let H=R&&R[A];if(H)return H.call(R);throw new be(`Response type '${A}' is not supported`,be.ERR_NOT_SUPPORT,O)})});let x=async A=>{if(A==null)return 0;if(F.isBlob(A))return A.size;if(F.isSpecCompliantForm(A))return(await new d(Qt.origin,{method:"POST",body:A}).arrayBuffer()).byteLength;if(F.isArrayBufferView(A)||F.isArrayBuffer(A))return A.byteLength;if(F.isURLSearchParams(A)&&(A=A+""),F.isString(A))return(await y(A)).byteLength},J=async(A,R)=>F.toFiniteNumber(A.getContentLength())??x(R);return async A=>{let{url:R,method:O,data:H,signal:D,cancelToken:se,timeout:ie,onDownloadProgress:X,onUploadProgress:we,responseType:fe,headers:ge,withCredentials:De="same-origin",fetchOptions:Z,maxContentLength:pe,maxBodyLength:Se}=wv(A),q=F.isNumber(pe)&&pe>-1,V=F.isNumber(Se)&&Se>-1,T=ne=>F.hasOwnProp(A,ne)?A[ne]:void 0,ye=u||fetch;fe=fe?(fe+"").toLowerCase():"text";let Ce=r2([D,se&&se.toAbortSignal()],ie),G=null,E=Ce&&Ce.unsubscribe&&(()=>{Ce.unsubscribe()}),L,W=null,te=()=>new be("Request body larger than maxBodyLength limit",be.ERR_BAD_REQUEST,A,G);try{let ne,ee=T("auth");if(ee){let re=F.getSafeProp(ee,"username")||"",Ke=F.getSafeProp(ee,"password")||"";ne={username:re,password:Ke}}if(h2(R)){let re=new URL(R,Qt.origin);if(!ne&&(re.username||re.password)){let Ke=Qg(re.username),lt=Qg(re.password);ne={username:Ke,password:lt}}(re.username||re.password)&&(re.username="",re.password="",R=re.href)}if(ne&&(ge.delete("authorization"),ge.set("Authorization","Basic "+btoa(p2((ne.username||"")+":"+(ne.password||""))))),q&&typeof R=="string"&&R.startsWith("data:")&&f2(R)>pe)throw new be("maxContentLength size of "+pe+" exceeded",be.ERR_BAD_RESPONSE,A,G);if(V&&O!=="get"&&O!=="head"){let re=await x(H);if(typeof re=="number"&&isFinite(re)&&(L=re,re>Se))throw te()}let xe=V&&(F.isReadableStream(H)||F.isStream(H)),He=(re,Ke,lt)=>qg(re,Hg,Oe=>{if(V&&Oe>Se)throw W=te();Ke&&Ke(Oe)},lt);if(k&&O!=="get"&&O!=="head"&&(we||xe)){if(L=L??await J(ge,H),L!==0||xe){let re=new d(R,{method:"POST",body:H,duplex:"half"}),Ke;if(F.isFormData(H)&&(Ke=re.headers.get("content-type"))&&ge.setContentType(Ke),re.body){let[lt,Oe]=we&&Mg(L,wu(Ig(we)))||[];H=He(re.body,lt,Oe)}}}else if(xe&&!b&&m&&O!=="get"&&O!=="head")H=He(H);else if(xe&&b&&!k&&O!=="get"&&O!=="head")throw new be("Stream request bodies are not supported by the current fetch implementation",be.ERR_NOT_SUPPORT,A,G);F.isString(De)||(De=De?"include":"omit");let Ue=b&&"credentials"in d.prototype;if(F.isFormData(H)){let re=ge.getContentType();re&&/^multipart\/form-data/i.test(re)&&!/boundary=/i.test(re)&&ge.delete("content-type")}ge.set("User-Agent","axios/"+Rf,!1);let Be={...Z,signal:Ce,method:O.toUpperCase(),headers:iv(ge.normalize()),body:H,duplex:"half",credentials:Ue?De:void 0};G=b&&new d(R,Be);let Ne=await(b?ye(G,Z):ye(R,Be)),wt=Tr.from(Ne.headers);if(q){let re=F.toFiniteNumber(wt.getContentLength());if(re!=null&&re>pe)throw new be("maxContentLength size of "+pe+" exceeded",be.ERR_BAD_RESPONSE,A,G)}let bt=N&&(fe==="stream"||fe==="response");if(N&&Ne.body&&(X||q||bt&&E)){let re={};["status","statusText","headers"].forEach(ft=>{re[ft]=Ne[ft]});let Ke=F.toFiniteNumber(wt.getContentLength()),[lt,Oe]=X&&Mg(Ke,wu(Ig(X),!0))||[],Mt=0,ze=ft=>{if(q&&(Mt=ft,Mt>pe))throw new be("maxContentLength size of "+pe+" exceeded",be.ERR_BAD_RESPONSE,A,G);lt&&lt(ft)};Ne=new f(qg(Ne.body,Hg,ze,()=>{Oe&&Oe(),E&&E()}),re)}fe=fe||"text";let Qe=await I[F.findKey(I,fe)||"text"](Ne,A);if(q&&!N&&!bt){let re;if(Qe!=null&&(typeof Qe.byteLength=="number"?re=Qe.byteLength:typeof Qe.size=="number"?re=Qe.size:typeof Qe=="string"&&(re=typeof i=="function"?new i().encode(Qe).byteLength:Qe.length)),typeof re=="number"&&re>pe)throw new be("maxContentLength size of "+pe+" exceeded",be.ERR_BAD_RESPONSE,A,G)}return!bt&&E&&E(),await new Promise((re,Ke)=>{kv(re,Ke,{data:Qe,headers:Tr.from(Ne.headers),status:Ne.status,statusText:Ne.statusText,config:A,request:G})})}catch(ne){if(E&&E(),Ce&&Ce.aborted&&Ce.reason instanceof be){let ee=Ce.reason;throw ee.config=A,G&&(ee.request=G),ne!==ee&&Object.defineProperty(ee,"cause",{__proto__:null,value:ne,writable:!0,enumerable:!1,configurable:!0}),ee}if(W)throw G&&!W.request&&(W.request=G),W;if(ne instanceof be)throw G&&!ne.request&&(ne.request=G),ne;if(ne&&ne.name==="TypeError"&&/Load failed|fetch/i.test(ne.message)){let ee=new be("Network Error",be.ERR_NETWORK,A,G,ne&&ne.response);throw Object.defineProperty(ee,"cause",{__proto__:null,value:ne.cause||ne,writable:!0,enumerable:!1,configurable:!0}),ee}throw be.from(ne,ne&&ne.code,A,G,ne&&ne.response)}}},g2=new Map,Ev=r=>{let o=r&&r.env||{},{fetch:l,Request:i,Response:u}=o,d=[i,u,l],f=d.length,h=f,b,v,m=g2;for(;h--;)b=d[h],v=m.get(b),v===void 0&&m.set(b,v=h?new Map:m2(o)),m=v;return v};Ev();var Of={http:h5,xhr:e2,fetch:{get:Ev}};F.forEach(Of,(r,o)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:o})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:o})}});var Jg=r=>`- ${r}`,v2=r=>F.isFunction(r)||r===null||r===!1;function b2(r,o){r=F.isArray(r)?r:[r];let{length:l}=r,i,u,d={};for(let f=0;f<l;f++){i=r[f];let h;if(u=i,!v2(i)&&(u=Of[(h=String(i)).toLowerCase()],u===void 0))throw new be(`Unknown adapter '${h}'`);if(u&&(F.isFunction(u)||(u=u.get(o))))break;d[h||"#"+f]=u}if(!u){let f=Object.entries(d).map(([b,v])=>`adapter ${b} `+(v===!1?"is not supported by the environment":"is not available in the build")),h=l?f.length>1?`since :
`+f.map(Jg).join(`
`):" "+Jg(f[0]):"as no adapter specified";throw new be("There is no suitable adapter to dispatch the request "+h,be.ERR_NOT_SUPPORT)}return u}var Cv={getAdapter:b2,adapters:Of};function Hd(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new Li(null,r)}function Qd(r){return Hd(r),r.headers=Tr.from(r.headers),r.data=Wd.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),Cv.getAdapter(r.adapter||jf.adapter,r)(r).then(function(o){Hd(r),r.response=o;try{o.data=Wd.call(r,r.transformResponse,o)}finally{delete r.response}return o.headers=Tr.from(o.headers),o},function(o){if(!bv(o)&&(Hd(r),o&&o.response)){r.response=o.response;try{o.response.data=Wd.call(r,r.transformResponse,o.response)}finally{delete r.response}o.response.headers=Tr.from(o.response.headers)}return Promise.reject(o)})}var Ou={};["object","boolean","number","function","string","symbol"].forEach((r,o)=>{Ou[r]=function(l){return typeof l===r||"a"+(o<1?"n ":" ")+r}});var Xg={};Ou.transitional=function(r,o,l){function i(u,d){return"[Axios v"+Rf+"] Transitional option '"+u+"'"+d+(l?". "+l:"")}return(u,d,f)=>{if(r===!1)throw new be(i(d," has been removed"+(o?" in "+o:"")),be.ERR_DEPRECATED);return o&&!Xg[d]&&(Xg[d]=!0,console.warn(i(d," has been deprecated since v"+o+" and will be removed in the near future"))),r?r(u,d,f):!0}};Ou.spelling=function(r){return(o,l)=>(console.warn(`${l} is likely a misspelling of ${r}`),!0)};function k2(r,o,l){if(typeof r!="object"||r===null)throw new be("options must be an object",be.ERR_BAD_OPTION_VALUE);let i=Object.keys(r),u=i.length;for(;u-- >0;){let d=i[u],f=Object.prototype.hasOwnProperty.call(o,d)?o[d]:void 0;if(f){let h=r[d],b=h===void 0||f(h,d,r);if(b!==!0)throw new be("option "+d+" must be "+b,be.ERR_BAD_OPTION_VALUE);continue}if(l!==!0)throw new be("Unknown option "+d,be.ERR_BAD_OPTION)}}var du={assertOptions:k2,validators:Ou},Xt=du.validators,xu=class{constructor(r){this.defaults=r||{},this.interceptors={request:new Tg,response:new Tg}}async request(r,o){try{return await this._request(r,o)}catch(l){if(l instanceof Error){let i={};Error.captureStackTrace?Error.captureStackTrace(i):i=new Error;let u=(()=>{if(!i.stack)return"";let d=i.stack.indexOf(`
`);return d===-1?"":i.stack.slice(d+1)})();try{if(!l.stack)l.stack=u;else if(u){let d=u.indexOf(`
`),f=d===-1?-1:u.indexOf(`
`,d+1),h=f===-1?"":u.slice(f+1);String(l.stack).endsWith(h)||(l.stack+=`
`+u)}}catch{}}throw l}}_request(r,o){typeof r=="string"?(o=o||{},o.url=r):o=r||{},o=go(this.defaults,o);let{transitional:l,paramsSerializer:i,headers:u}=o;l!==void 0&&du.assertOptions(l,{silentJSONParsing:Xt.transitional(Xt.boolean),forcedJSONParsing:Xt.transitional(Xt.boolean),clarifyTimeoutError:Xt.transitional(Xt.boolean),legacyInterceptorReqResOrdering:Xt.transitional(Xt.boolean),advertiseZstdAcceptEncoding:Xt.transitional(Xt.boolean),validateStatusUndefinedResolves:Xt.transitional(Xt.boolean)},!1),i!=null&&(F.isFunction(i)?o.paramsSerializer={serialize:i}:du.assertOptions(i,{encode:Xt.function,serialize:Xt.function},!0)),o.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?o.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:o.allowAbsoluteUrls=!0),du.assertOptions(o,{baseUrl:Xt.spelling("baseURL"),withXsrfToken:Xt.spelling("withXSRFToken")},!0),o.method=(o.method||this.defaults.method||"get").toLowerCase();let d=u&&F.merge(u.common,u[o.method]);u&&F.forEach(["delete","get","head","post","put","patch","query","common"],N=>{delete u[N]}),o.headers=Tr.concat(d,u);let f=[],h=!0;this.interceptors.request.forEach(function(N){if(typeof N.runWhen=="function"&&N.runWhen(o)===!1)return;h=h&&N.synchronous;let I=o.transitional||Bf;I&&I.legacyInterceptorReqResOrdering?f.unshift(N.fulfilled,N.rejected):f.push(N.fulfilled,N.rejected)});let b=[];this.interceptors.response.forEach(function(N){b.push(N.fulfilled,N.rejected)});let v,m=0,y;if(!h){let N=[Qd.bind(this),void 0];for(N.unshift(...f),N.push(...b),y=N.length,v=Promise.resolve(o);m<y;)v=v.then(N[m++],N[m++]);return v}y=f.length;let k=o;for(;m<y;){let N=f[m++],I=f[m++];try{k=N?N(k):k}catch(x){if(!I){v=Promise.reject(x);break}try{let J=I.call(this,x);F.isThenable(J)&&(v=Promise.resolve(J).then(()=>Qd.call(this,k)))}catch(J){v=Promise.reject(J)}break}}if(!v)try{v=Qd.call(this,k)}catch(N){v=Promise.reject(N)}for(m=0,y=b.length;m<y;)v=v.then(b[m++],b[m++]);return v}getUri(r){r=go(this.defaults,r);let o=yv(r.baseURL,r.url,r.allowAbsoluteUrls,r);return hv(o,r.params,r.paramsSerializer)}};F.forEach(["delete","get","head","options"],function(r){xu.prototype[r]=function(o,l){return this.request(go(l||{},{method:r,url:o,data:l&&F.hasOwnProp(l,"data")?l.data:void 0}))}});F.forEach(["post","put","patch","query"],function(r){function o(l){return function(i,u,d){return this.request(go(d||{},{method:r,headers:l?{"Content-Type":"multipart/form-data"}:{},url:i,data:u}))}}xu.prototype[r]=o(),r!=="query"&&(xu.prototype[r+"Form"]=o(!0))});var fu=xu,y2=class Sv{constructor(o){if(typeof o!="function")throw new TypeError("executor must be a function.");let l;this.promise=new Promise(function(u){l=u});let i=this;this.promise.then(u=>{if(!i._listeners)return;let d=i._listeners.length;for(;d-- >0;)i._listeners[d](u);i._listeners=null}),this.promise.then=u=>{let d,f=new Promise(h=>{i.subscribe(h),d=h}).then(u);return f.cancel=function(){i.unsubscribe(d)},f},o(function(u,d,f){i.reason||(i.reason=new Li(u,d,f),l(i.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(o){if(this.reason){o(this.reason);return}this._listeners?this._listeners.push(o):this._listeners=[o]}unsubscribe(o){if(!this._listeners)return;let l=this._listeners.indexOf(o);l!==-1&&this._listeners.splice(l,1)}toAbortSignal(){let o=new AbortController,l=i=>{o.abort(i)};return this.subscribe(l),o.signal.unsubscribe=()=>this.unsubscribe(l),o.signal}static source(){let o;return{token:new Sv(function(l){o=l}),cancel:o}}},w2=y2;function x2(r){return function(o){return r.apply(null,o)}}function E2(r){return F.isObject(r)&&r.isAxiosError===!0}var hf={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(hf).forEach(([r,o])=>{hf[o]=r});var C2=hf;function Fv(r){let o=new fu(r),l=Z0(fu.prototype.request,o);return F.extend(l,fu.prototype,o,{allOwnKeys:!0}),F.extend(l,o,null,{allOwnKeys:!0}),l.create=function(i){return Fv(go(r,i))},l}var Rt=Fv(jf);Rt.Axios=fu;Rt.CanceledError=Li;Rt.CancelToken=w2;Rt.isCancel=bv;Rt.VERSION=Rf;Rt.toFormData=Ru;Rt.AxiosError=be;Rt.Cancel=Rt.CanceledError;Rt.all=function(r){return Promise.all(r)};Rt.spread=x2;Rt.isAxiosError=E2;Rt.mergeConfig=go;Rt.AxiosHeaders=Tr;Rt.formToJSON=r=>vv(F.isHTMLForm(r)?new FormData(r):r);Rt.getAdapter=Cv.getAdapter;Rt.HttpStatusCode=C2;Rt.default=Rt;var Dv=Rt,{Axios:a7,AxiosError:o7,CanceledError:l7,isCancel:i7,CancelToken:s7,VERSION:u7,all:c7,Cancel:d7,isAxiosError:f7,spread:p7,toFormData:h7,AxiosHeaders:m7,HttpStatusCode:g7,formToJSON:v7,getAdapter:b7,mergeConfig:k7,create:y7}=Dv,Xr=Dv.create({baseURL:"/",withCredentials:!0,timeout:2e4});Xr.interceptors.request.use(r=>{let o=new URL(r.url??"",window.location.origin);if(o.origin!==window.location.origin||!o.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});Xr.interceptors.response.use(r=>r,r=>{var o,l,i,u;return(((o=r==null?void 0:r.response)==null?void 0:o.status)===401||((l=r==null?void 0:r.response)==null?void 0:l.status)===403&&((i=r==null?void 0:r.config)==null?void 0:i.method)==="get")&&(String((u=r==null?void 0:r.config)==null?void 0:u.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function fo(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let o=Array.from(r,l=>l.toString(16).padStart(2,"0")).join("");return[o.slice(0,8),o.slice(8,12),o.slice(12,16),o.slice(16,20),o.slice(20)].join("-")}function vo(r,o,l){return!r.effectiveAuthorization||r.stocktakeReadOnly&&o!=="read"&&o!=="export"?!1:l?zy(r,{module:"stocktake",action:o,building:l.building,specialty:l.specialty}).allowed:Ly(r,{module:"stocktake",action:o})}function co(r,o,l){return vo(r,o)&&l.every(i=>vo(r,o,i.inventory))}function Av(r,o){if(!(o!=null&&o.latestBulk))return!1;let l=o.latestBulk.recordIds;if(!l)return co(r,"delete",o.lines);if(l.length!==o.latestBulk.count||new Set(l).size!==l.length)return!1;let i=l.map(u=>o.lines.find(d=>d.inventory.recordId===u));return i.every(u=>!!u)&&co(r,"delete",i)}var ae=ce(je(),1),Gg=ce(je()),S2=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),F2=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(o,l,i)=>i?i.toUpperCase():l.toLowerCase()),Zg=r=>{let o=F2(r);return o.charAt(0).toUpperCase()+o.slice(1)},Bv=(...r)=>r.filter((o,l,i)=>!!o&&o.trim()!==""&&i.indexOf(o)===l).join(" ").trim(),D2=r=>{for(let o in r)if(o.startsWith("aria-")||o==="role"||o==="title")return!0},Kd=ce(je()),A2={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},B2=(0,Kd.forwardRef)(({color:r="currentColor",size:o=24,strokeWidth:l=2,absoluteStrokeWidth:i,className:u="",children:d,iconNode:f,...h},b)=>(0,Kd.createElement)("svg",{ref:b,...A2,width:o,height:o,stroke:r,strokeWidth:i?Number(l)*24/Number(o):l,className:Bv("lucide",u),...!d&&!D2(h)&&{"aria-hidden":"true"},...h},[...f.map(([v,m])=>(0,Kd.createElement)(v,m)),...Array.isArray(d)?d:[d]])),dr=(r,o)=>{let l=(0,Gg.forwardRef)(({className:i,...u},d)=>(0,Gg.createElement)(B2,{ref:d,iconNode:o,className:Bv(`lucide-${S2(Zg(r))}`,`lucide-${r}`,i),...u}));return l.displayName=Zg(r),l},N2=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],_2=dr("arrow-left",N2),j2=[["path",{d:"M10.268 21a2 2 0 0 0 3.464 0",key:"vwvbt9"}],["path",{d:"M22 8c0-2.3-.8-4.3-2-6",key:"5bb3ad"}],["path",{d:"M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326",key:"11g9vi"}],["path",{d:"M4 2C2.8 3.7 2 5.7 2 8",key:"tap9e0"}]],R2=dr("bell-ring",j2),O2=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],z2=dr("camera",O2),P2=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Nv=dr("chevron-left",P2),T2=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],_v=dr("chevron-right",T2),L2=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],mf=dr("clipboard-check",L2),M2=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],I2=dr("download",M2),U2=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],$2=dr("image-off",U2),q2=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],V2=dr("images",q2),W2=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],H2=dr("list-restart",W2),Q2=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Ra=dr("loader-circle",Q2),K2=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],J2=dr("refresh-cw",K2),X2=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],G2=dr("rotate-cw",X2),Z2=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Y2=dr("search",Z2),ex=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],jv=dr("x",ex),Sl=ce(je(),1),Fl=ce(vt(),1),Rv=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:ur("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...o}));Rv.displayName="Card";var Ov=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:ur("flex flex-col space-y-1.5 p-6",r),...o}));Ov.displayName="CardHeader";var tx=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:ur("text-2xl font-semibold leading-none tracking-tight",r),...o}));tx.displayName="CardTitle";var rx=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:ur("text-sm text-muted-foreground",r),...o}));rx.displayName="CardDescription";var nx=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:ur("p-6 pt-0",r),...o}));nx.displayName="CardContent";var ax=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:ur("flex items-center p-6 pt-0",r),...o}));ax.displayName="CardFooter";var ox=ce(vt(),1),lx=L0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Bi({className:r,variant:o,color:l,asChild:i=!1,...u}){return(0,ox.jsx)(i?P0:"span",{"data-slot":"badge",className:ur(lx({variant:o,color:l}),r),...u})}var pu=ce(je(),1),ix=ce(Au(),1),Dt=ce(je(),1);function Pa(r,o,{checkForDefaultPrevented:l=!0}={}){return function(i){if(r==null||r(i),l===!1||!i.defaultPrevented)return o==null?void 0:o(i)}}var Kn=ce(je(),1),zv=ce(vt(),1);function sx(r,o){let l=Kn.createContext(o),i=d=>{let{children:f,...h}=d,b=Kn.useMemo(()=>h,Object.values(h));return(0,zv.jsx)(l.Provider,{value:b,children:f})};i.displayName=r+"Provider";function u(d){let f=Kn.useContext(l);if(f)return f;if(o!==void 0)return o;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[i,u]}function ux(r,o=[]){let l=[];function i(d,f){let h=Kn.createContext(f),b=l.length;l=[...l,f];let v=y=>{var A;let{scope:k,children:N,...I}=y,x=((A=k==null?void 0:k[r])==null?void 0:A[b])||h,J=Kn.useMemo(()=>I,Object.values(I));return(0,zv.jsx)(x.Provider,{value:J,children:N})};v.displayName=d+"Provider";function m(y,k){var x;let N=((x=k==null?void 0:k[r])==null?void 0:x[b])||h,I=Kn.useContext(N);if(I)return I;if(f!==void 0)return f;throw new Error(`\`${y}\` must be used within \`${d}\``)}return[v,m]}let u=()=>{let d=l.map(f=>Kn.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return Kn.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return u.scopeName=r,[i,cx(u,...o)]}function cx(...r){let o=r[0];if(r.length===1)return o;let l=()=>{let i=r.map(u=>({useScope:u(),scopeName:u.scopeName}));return function(u){let d=i.reduce((f,{useScope:h,scopeName:b})=>{let v=h(u)[`__scope${b}`];return{...f,...v}},{});return Kn.useMemo(()=>({[`__scope${o.scopeName}`]:d}),[d])}};return l.scopeName=o.scopeName,l}var Pv=ce(je(),1),dx=ce(je(),1),Ri=globalThis!=null&&globalThis.document?dx.useLayoutEffect:()=>{},fx=Pv[" useId ".trim().toString()]||(()=>{}),px=0;function Jd(r){let[o,l]=Pv.useState(fx());return Ri(()=>{l(i=>i??String(px++))},[r]),r||(o?`radix-${o}`:"")}var za=ce(je(),1);ce(je(),1);var hx=za[" useInsertionEffect ".trim().toString()]||Ri;function mx({prop:r,defaultProp:o,onChange:l=()=>{},caller:i}){let[u,d,f]=gx({defaultProp:o,onChange:l}),h=r!==void 0,b=h?r:u;{let m=za.useRef(r!==void 0);za.useEffect(()=>{let y=m.current;y!==h&&console.warn(`${i} is changing from ${y?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),m.current=h},[h,i])}let v=za.useCallback(m=>{var y;if(h){let k=vx(m)?m(r):m;k!==r&&((y=f.current)==null||y.call(f,k))}else d(m)},[h,r,d,f]);return[b,v]}function gx({defaultProp:r,onChange:o}){let[l,i]=za.useState(r),u=za.useRef(l),d=za.useRef(o);return hx(()=>{d.current=o},[o]),za.useEffect(()=>{var f;u.current!==l&&((f=d.current)==null||f.call(d,l),u.current=l)},[l,u]),[l,i,d]}function vx(r){return typeof r=="function"}var Ht=ce(je(),1),bx=ce(je(),1),kx=ce(Au(),1),wr=ce(je(),1),Yg=ce(vt(),1);function yx(r){let o=wx(r),l=wr.forwardRef((i,u)=>{let{children:d,...f}=i,h=wr.Children.toArray(d),b=h.find(Ex);if(b){let v=b.props.children,m=h.map(y=>y===b?wr.Children.count(v)>1?wr.Children.only(null):wr.isValidElement(v)?v.props.children:null:y);return(0,Yg.jsx)(o,{...f,ref:u,children:wr.isValidElement(v)?wr.cloneElement(v,void 0,m):null})}return(0,Yg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function wx(r){let o=wr.forwardRef((l,i)=>{let{children:u,...d}=l;if(wr.isValidElement(u)){let f=Sx(u),h=Cx(d,u.props);return u.type!==wr.Fragment&&(h.ref=i?Nu(i,f):f),wr.cloneElement(u,h)}return wr.Children.count(u)>1?wr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var xx=Symbol("radix.slottable");function Ex(r){return wr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===xx}function Cx(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function Sx(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var Fx=ce(vt(),1),Dx=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],Xn=Dx.reduce((r,o)=>{let l=yx(`Primitive.${o}`),i=bx.forwardRef((u,d)=>{let{asChild:f,...h}=u,b=f?l:o;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,Fx.jsx)(b,{...h,ref:d})});return i.displayName=`Primitive.${o}`,{...r,[o]:i}},{});function Ax(r,o){r&&kx.flushSync(()=>r.dispatchEvent(o))}var Xd=ce(je(),1);function Oi(r){let o=Xd.useRef(r);return Xd.useEffect(()=>{o.current=r}),Xd.useMemo(()=>(...l)=>{var i;return(i=o.current)==null?void 0:i.call(o,...l)},[])}var Bx=ce(je(),1);function Nx(r,o=globalThis==null?void 0:globalThis.document){let l=Oi(r);Bx.useEffect(()=>{let i=u=>{u.key==="Escape"&&l(u)};return o.addEventListener("keydown",i,{capture:!0}),()=>o.removeEventListener("keydown",i,{capture:!0})},[l,o])}var Tv=ce(vt(),1),_x="DismissableLayer",gf="dismissableLayer.update",jx="dismissableLayer.pointerDownOutside",Rx="dismissableLayer.focusOutside",e0,Lv=Ht.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Mv=Ht.forwardRef((r,o)=>{let{disableOutsidePointerEvents:l=!1,onEscapeKeyDown:i,onPointerDownOutside:u,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...b}=r,v=Ht.useContext(Lv),[m,y]=Ht.useState(null),k=(m==null?void 0:m.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,N]=Ht.useState({}),I=ko(o,ie=>y(ie)),x=Array.from(v.layers),[J]=[...v.layersWithOutsidePointerEventsDisabled].slice(-1),A=x.indexOf(J),R=m?x.indexOf(m):-1,O=v.layersWithOutsidePointerEventsDisabled.size>0,H=R>=A,D=Px(ie=>{let X=ie.target,we=[...v.branches].some(fe=>fe.contains(X));!H||we||(u==null||u(ie),f==null||f(ie),ie.defaultPrevented||(h==null||h()))},k),se=Tx(ie=>{let X=ie.target;[...v.branches].some(we=>we.contains(X))||(d==null||d(ie),f==null||f(ie),ie.defaultPrevented||(h==null||h()))},k);return Nx(ie=>{R===v.layers.size-1&&(i==null||i(ie),!ie.defaultPrevented&&h&&(ie.preventDefault(),h()))},k),Ht.useEffect(()=>{if(m)return l&&(v.layersWithOutsidePointerEventsDisabled.size===0&&(e0=k.body.style.pointerEvents,k.body.style.pointerEvents="none"),v.layersWithOutsidePointerEventsDisabled.add(m)),v.layers.add(m),t0(),()=>{l&&v.layersWithOutsidePointerEventsDisabled.size===1&&(k.body.style.pointerEvents=e0)}},[m,k,l,v]),Ht.useEffect(()=>()=>{m&&(v.layers.delete(m),v.layersWithOutsidePointerEventsDisabled.delete(m),t0())},[m,v]),Ht.useEffect(()=>{let ie=()=>N({});return document.addEventListener(gf,ie),()=>document.removeEventListener(gf,ie)},[]),(0,Tv.jsx)(Xn.div,{...b,ref:I,style:{pointerEvents:O?H?"auto":"none":void 0,...r.style},onFocusCapture:Pa(r.onFocusCapture,se.onFocusCapture),onBlurCapture:Pa(r.onBlurCapture,se.onBlurCapture),onPointerDownCapture:Pa(r.onPointerDownCapture,D.onPointerDownCapture)})});Mv.displayName=_x;var Ox="DismissableLayerBranch",zx=Ht.forwardRef((r,o)=>{let l=Ht.useContext(Lv),i=Ht.useRef(null),u=ko(o,i);return Ht.useEffect(()=>{let d=i.current;if(d)return l.branches.add(d),()=>{l.branches.delete(d)}},[l.branches]),(0,Tv.jsx)(Xn.div,{...r,ref:u})});zx.displayName=Ox;function Px(r,o=globalThis==null?void 0:globalThis.document){let l=Oi(r),i=Ht.useRef(!1),u=Ht.useRef(()=>{});return Ht.useEffect(()=>{let d=h=>{if(h.target&&!i.current){let b=function(){Iv(jx,l,v,{discrete:!0})},v={originalEvent:h};h.pointerType==="touch"?(o.removeEventListener("click",u.current),u.current=b,o.addEventListener("click",u.current,{once:!0})):b()}else o.removeEventListener("click",u.current);i.current=!1},f=window.setTimeout(()=>{o.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),o.removeEventListener("pointerdown",d),o.removeEventListener("click",u.current)}},[o,l]),{onPointerDownCapture:()=>i.current=!0}}function Tx(r,o=globalThis==null?void 0:globalThis.document){let l=Oi(r),i=Ht.useRef(!1);return Ht.useEffect(()=>{let u=d=>{d.target&&!i.current&&Iv(Rx,l,{originalEvent:d},{discrete:!1})};return o.addEventListener("focusin",u),()=>o.removeEventListener("focusin",u)},[o,l]),{onFocusCapture:()=>i.current=!0,onBlurCapture:()=>i.current=!1}}function t0(){let r=new CustomEvent(gf);document.dispatchEvent(r)}function Iv(r,o,l,{discrete:i}){let u=l.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:l});o&&u.addEventListener(r,o,{once:!0}),i?Ax(u,d):u.dispatchEvent(d)}var so=ce(je(),1),Lx=ce(vt(),1),Gd="focusScope.autoFocusOnMount",Zd="focusScope.autoFocusOnUnmount",r0={bubbles:!1,cancelable:!0},Mx="FocusScope",Uv=so.forwardRef((r,o)=>{let{loop:l=!1,trapped:i=!1,onMountAutoFocus:u,onUnmountAutoFocus:d,...f}=r,[h,b]=so.useState(null),v=Oi(u),m=Oi(d),y=so.useRef(null),k=ko(o,x=>b(x)),N=so.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;so.useEffect(()=>{if(i){let x=function(O){if(N.paused||!h)return;let H=O.target;h.contains(H)?y.current=H:ja(y.current,{select:!0})},J=function(O){if(N.paused||!h)return;let H=O.relatedTarget;H!==null&&(h.contains(H)||ja(y.current,{select:!0}))},A=function(O){if(document.activeElement===document.body)for(let H of O)H.removedNodes.length>0&&ja(h)};document.addEventListener("focusin",x),document.addEventListener("focusout",J);let R=new MutationObserver(A);return h&&R.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",x),document.removeEventListener("focusout",J),R.disconnect()}}},[i,h,N.paused]),so.useEffect(()=>{if(h){a0.add(N);let x=document.activeElement;if(!h.contains(x)){let J=new CustomEvent(Gd,r0);h.addEventListener(Gd,v),h.dispatchEvent(J),J.defaultPrevented||(Ix(Wx($v(h)),{select:!0}),document.activeElement===x&&ja(h))}return()=>{h.removeEventListener(Gd,v),setTimeout(()=>{let J=new CustomEvent(Zd,r0);h.addEventListener(Zd,m),h.dispatchEvent(J),J.defaultPrevented||ja(x??document.body,{select:!0}),h.removeEventListener(Zd,m),a0.remove(N)},0)}}},[h,v,m,N]);let I=so.useCallback(x=>{if(!l&&!i||N.paused)return;let J=x.key==="Tab"&&!x.altKey&&!x.ctrlKey&&!x.metaKey,A=document.activeElement;if(J&&A){let R=x.currentTarget,[O,H]=Ux(R);O&&H?!x.shiftKey&&A===H?(x.preventDefault(),l&&ja(O,{select:!0})):x.shiftKey&&A===O&&(x.preventDefault(),l&&ja(H,{select:!0})):A===R&&x.preventDefault()}},[l,i,N.paused]);return(0,Lx.jsx)(Xn.div,{tabIndex:-1,...f,ref:k,onKeyDown:I})});Uv.displayName=Mx;function Ix(r,{select:o=!1}={}){let l=document.activeElement;for(let i of r)if(ja(i,{select:o}),document.activeElement!==l)return}function Ux(r){let o=$v(r),l=n0(o,r),i=n0(o.reverse(),r);return[l,i]}function $v(r){let o=[],l=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:i=>{let u=i.tagName==="INPUT"&&i.type==="hidden";return i.disabled||i.hidden||u?NodeFilter.FILTER_SKIP:i.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;l.nextNode();)o.push(l.currentNode);return o}function n0(r,o){for(let l of r)if(!$x(l,{upTo:o}))return l}function $x(r,{upTo:o}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(o!==void 0&&r===o)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function qx(r){return r instanceof HTMLInputElement&&"select"in r}function ja(r,{select:o=!1}={}){if(r&&r.focus){let l=document.activeElement;r.focus({preventScroll:!0}),r!==l&&qx(r)&&o&&r.select()}}var a0=Vx();function Vx(){let r=[];return{add(o){let l=r[0];o!==l&&(l==null||l.pause()),r=o0(r,o),r.unshift(o)},remove(o){var l;r=o0(r,o),(l=r[0])==null||l.resume()}}}function o0(r,o){let l=[...r],i=l.indexOf(o);return i!==-1&&l.splice(i,1),l}function Wx(r){return r.filter(o=>o.tagName!=="A")}var l0=ce(je(),1),Hx=ce(Au(),1),Qx=ce(vt(),1),Kx="Portal",qv=l0.forwardRef((r,o)=>{var h;let{container:l,...i}=r,[u,d]=l0.useState(!1);Ri(()=>d(!0),[]);let f=l||u&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?Hx.default.createPortal((0,Qx.jsx)(Xn.div,{...i,ref:o}),f):null});qv.displayName=Kx;var Oa=ce(je(),1),Jx=ce(je(),1);function Xx(r,o){return Jx.useReducer((l,i)=>o[l][i]??l,r)}var zu=r=>{let{present:o,children:l}=r,i=Gx(o),u=typeof l=="function"?l({present:i.isPresent}):Oa.Children.only(l),d=ko(i.ref,Zx(u));return typeof l=="function"||i.isPresent?Oa.cloneElement(u,{ref:d}):null};zu.displayName="Presence";function Gx(r){let[o,l]=Oa.useState(),i=Oa.useRef(null),u=Oa.useRef(r),d=Oa.useRef("none"),f=r?"mounted":"unmounted",[h,b]=Xx(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Oa.useEffect(()=>{let v=nu(i.current);d.current=h==="mounted"?v:"none"},[h]),Ri(()=>{let v=i.current,m=u.current;if(m!==r){let y=d.current,k=nu(v);r?b("MOUNT"):k==="none"||(v==null?void 0:v.display)==="none"?b("UNMOUNT"):b(m&&y!==k?"ANIMATION_OUT":"UNMOUNT"),u.current=r}},[r,b]),Ri(()=>{if(o){let v,m=o.ownerDocument.defaultView??window,y=N=>{let I=nu(i.current).includes(CSS.escape(N.animationName));if(N.target===o&&I&&(b("ANIMATION_END"),!u.current)){let x=o.style.animationFillMode;o.style.animationFillMode="forwards",v=m.setTimeout(()=>{o.style.animationFillMode==="forwards"&&(o.style.animationFillMode=x)})}},k=N=>{N.target===o&&(d.current=nu(i.current))};return o.addEventListener("animationstart",k),o.addEventListener("animationcancel",y),o.addEventListener("animationend",y),()=>{m.clearTimeout(v),o.removeEventListener("animationstart",k),o.removeEventListener("animationcancel",y),o.removeEventListener("animationend",y)}}else b("ANIMATION_END")},[o,b]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:Oa.useCallback(v=>{i.current=v?getComputedStyle(v):null,l(v)},[])}}function nu(r){return(r==null?void 0:r.animationName)||"none"}function Zx(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var Yx=ce(je(),1),Yd=0;function e6(){Yx.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??i0()),document.body.insertAdjacentElement("beforeend",r[1]??i0()),Yd++,()=>{Yd===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(o=>o.remove()),Yd--}},[])}function i0(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var gn=function(){return gn=Object.assign||function(r){for(var o,l=1,i=arguments.length;l<i;l++){o=arguments[l];for(var u in o)Object.prototype.hasOwnProperty.call(o,u)&&(r[u]=o[u])}return r},gn.apply(this,arguments)};function Vv(r,o){var l={};for(var i in r)Object.prototype.hasOwnProperty.call(r,i)&&o.indexOf(i)<0&&(l[i]=r[i]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var u=0,i=Object.getOwnPropertySymbols(r);u<i.length;u++)o.indexOf(i[u])<0&&Object.prototype.propertyIsEnumerable.call(r,i[u])&&(l[i[u]]=r[i[u]]);return l}function t6(r,o,l){for(var i=0,u=o.length,d;i<u;i++)(d||!(i in o))&&(d||(d=Array.prototype.slice.call(o,0,i)),d[i]=o[i]);return r.concat(d||Array.prototype.slice.call(o))}var s0=ce(je()),Vn=ce(je()),hu="right-scroll-bar-position",mu="width-before-scroll-bar",r6="with-scroll-bars-hidden",n6="--removed-body-scroll-bar-size";function ef(r,o){return typeof r=="function"?r(o):r&&(r.current=o),r}var a6=ce(je());function o6(r,o){var l=(0,a6.useState)(function(){return{value:r,callback:o,facade:{get current(){return l.value},set current(i){var u=l.value;u!==i&&(l.value=i,l.callback(i,u))}}}})[0];return l.callback=o,l.facade}var u0=ce(je()),l6=typeof window<"u"?u0.useLayoutEffect:u0.useEffect,c0=new WeakMap;function i6(r,o){var l=o6(null,function(i){return r.forEach(function(u){return ef(u,i)})});return l6(function(){var i=c0.get(l);if(i){var u=new Set(i),d=new Set(r),f=l.current;u.forEach(function(h){d.has(h)||ef(h,null)}),d.forEach(function(h){u.has(h)||ef(h,f)})}c0.set(l,r)},[r]),l}function s6(r){return r}function u6(r,o){o===void 0&&(o=s6);var l=[],i=!1,u={read:function(){if(i)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return l.length?l[l.length-1]:r},useMedium:function(d){var f=o(d,i);return l.push(f),function(){l=l.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(i=!0;l.length;){var f=l;l=[],f.forEach(d)}l={push:function(h){return d(h)},filter:function(){return l}}},assignMedium:function(d){i=!0;var f=[];if(l.length){var h=l;l=[],h.forEach(d),f=l}var b=function(){var m=f;f=[],m.forEach(d)},v=function(){return Promise.resolve().then(b)};v(),l={push:function(m){f.push(m),v()},filter:function(m){return f=f.filter(m),l}}}};return u}function c6(r){r===void 0&&(r={});var o=u6(null);return o.options=gn({async:!0,ssr:!1},r),o}var d6=ce(je()),Wv=function(r){var o=r.sideCar,l=Vv(r,["sideCar"]);if(!o)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var i=o.read();if(!i)throw new Error("Sidecar medium not found");return d6.createElement(i,gn({},l))};Wv.isSideCarExport=!0;function f6(r,o){return r.useMedium(o),Wv}var Hv=c6(),tf=function(){},Pu=Vn.forwardRef(function(r,o){var l=Vn.useRef(null),i=Vn.useState({onScrollCapture:tf,onWheelCapture:tf,onTouchMoveCapture:tf}),u=i[0],d=i[1],f=r.forwardProps,h=r.children,b=r.className,v=r.removeScrollBar,m=r.enabled,y=r.shards,k=r.sideCar,N=r.noRelative,I=r.noIsolation,x=r.inert,J=r.allowPinchZoom,A=r.as,R=A===void 0?"div":A,O=r.gapMode,H=Vv(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),D=k,se=i6([l,o]),ie=gn(gn({},H),u);return Vn.createElement(Vn.Fragment,null,m&&Vn.createElement(D,{sideCar:Hv,removeScrollBar:v,shards:y,noRelative:N,noIsolation:I,inert:x,setCallbacks:d,allowPinchZoom:!!J,lockRef:l,gapMode:O}),f?Vn.cloneElement(Vn.Children.only(h),gn(gn({},ie),{ref:se})):Vn.createElement(R,gn({},ie,{className:b,ref:se}),h))});Pu.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};Pu.classNames={fullWidth:mu,zeroRight:hu};var Lt=ce(je()),vf=ce(je()),p6=ce(je()),h6=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function m6(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var o=h6();return o&&r.setAttribute("nonce",o),r}function g6(r,o){r.styleSheet?r.styleSheet.cssText=o:r.appendChild(document.createTextNode(o))}function v6(r){var o=document.head||document.getElementsByTagName("head")[0];o.appendChild(r)}var b6=function(){var r=0,o=null;return{add:function(l){r==0&&(o=m6())&&(g6(o,l),v6(o)),r++},remove:function(){r--,!r&&o&&(o.parentNode&&o.parentNode.removeChild(o),o=null)}}},k6=function(){var r=b6();return function(o,l){p6.useEffect(function(){return r.add(o),function(){r.remove()}},[o&&l])}},Qv=function(){var r=k6(),o=function(l){var i=l.styles,u=l.dynamic;return r(i,u),null};return o},y6={left:0,top:0,right:0,gap:0},rf=function(r){return parseInt(r||"",10)||0},w6=function(r){var o=window.getComputedStyle(document.body),l=o[r==="padding"?"paddingLeft":"marginLeft"],i=o[r==="padding"?"paddingTop":"marginTop"],u=o[r==="padding"?"paddingRight":"marginRight"];return[rf(l),rf(i),rf(u)]},x6=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return y6;var o=w6(r),l=document.documentElement.clientWidth,i=window.innerWidth;return{left:o[0],top:o[1],right:o[2],gap:Math.max(0,i-l+o[2]-o[0])}},E6=Qv(),bl="data-scroll-locked",C6=function(r,o,l,i){var u=r.left,d=r.top,f=r.right,h=r.gap;return l===void 0&&(l="margin"),`
  .`.concat(r6,` {
   overflow: hidden `).concat(i,`;
   padding-right: `).concat(h,"px ").concat(i,`;
  }
  body[`).concat(bl,`] {
    overflow: hidden `).concat(i,`;
    overscroll-behavior: contain;
    `).concat([o&&"position: relative ".concat(i,";"),l==="margin"&&`
    padding-left: `.concat(u,`px;
    padding-top: `).concat(d,`px;
    padding-right: `).concat(f,`px;
    margin-left:0;
    margin-top:0;
    margin-right: `).concat(h,"px ").concat(i,`;
    `),l==="padding"&&"padding-right: ".concat(h,"px ").concat(i,";")].filter(Boolean).join(""),`
  }
  
  .`).concat(hu,` {
    right: `).concat(h,"px ").concat(i,`;
  }
  
  .`).concat(mu,` {
    margin-right: `).concat(h,"px ").concat(i,`;
  }
  
  .`).concat(hu," .").concat(hu,` {
    right: 0 `).concat(i,`;
  }
  
  .`).concat(mu," .").concat(mu,` {
    margin-right: 0 `).concat(i,`;
  }
  
  body[`).concat(bl,`] {
    `).concat(n6,": ").concat(h,`px;
  }
`)},d0=function(){var r=parseInt(document.body.getAttribute(bl)||"0",10);return isFinite(r)?r:0},S6=function(){vf.useEffect(function(){return document.body.setAttribute(bl,(d0()+1).toString()),function(){var r=d0()-1;r<=0?document.body.removeAttribute(bl):document.body.setAttribute(bl,r.toString())}},[])},F6=function(r){var o=r.noRelative,l=r.noImportant,i=r.gapMode,u=i===void 0?"margin":i;S6();var d=vf.useMemo(function(){return x6(u)},[u]);return vf.createElement(E6,{styles:C6(d,!o,u,l?"":"!important")})},bf=!1;if(typeof window<"u")try{Di=Object.defineProperty({},"passive",{get:function(){return bf=!0,!0}}),window.addEventListener("test",Di,Di),window.removeEventListener("test",Di,Di)}catch{bf=!1}var Di,fl=bf?{passive:!1}:!1,D6=function(r){return r.tagName==="TEXTAREA"},Kv=function(r,o){if(!(r instanceof Element))return!1;var l=window.getComputedStyle(r);return l[o]!=="hidden"&&!(l.overflowY===l.overflowX&&!D6(r)&&l[o]==="visible")},A6=function(r){return Kv(r,"overflowY")},B6=function(r){return Kv(r,"overflowX")},f0=function(r,o){var l=o.ownerDocument,i=o;do{typeof ShadowRoot<"u"&&i instanceof ShadowRoot&&(i=i.host);var u=Jv(r,i);if(u){var d=Xv(r,i),f=d[1],h=d[2];if(f>h)return!0}i=i.parentNode}while(i&&i!==l.body);return!1},N6=function(r){var o=r.scrollTop,l=r.scrollHeight,i=r.clientHeight;return[o,l,i]},_6=function(r){var o=r.scrollLeft,l=r.scrollWidth,i=r.clientWidth;return[o,l,i]},Jv=function(r,o){return r==="v"?A6(o):B6(o)},Xv=function(r,o){return r==="v"?N6(o):_6(o)},j6=function(r,o){return r==="h"&&o==="rtl"?-1:1},R6=function(r,o,l,i,u){var d=j6(r,window.getComputedStyle(o).direction),f=d*i,h=l.target,b=o.contains(h),v=!1,m=f>0,y=0,k=0;do{if(!h)break;var N=Xv(r,h),I=N[0],x=N[1],J=N[2],A=x-J-d*I;(I||A)&&Jv(r,h)&&(y+=A,k+=I);var R=h.parentNode;h=R&&R.nodeType===Node.DOCUMENT_FRAGMENT_NODE?R.host:R}while(!b&&h!==document.body||b&&(o.contains(h)||o===h));return(m&&Math.abs(y)<1||!m&&Math.abs(k)<1)&&(v=!0),v},au=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},p0=function(r){return[r.deltaX,r.deltaY]},h0=function(r){return r&&"current"in r?r.current:r},O6=function(r,o){return r[0]===o[0]&&r[1]===o[1]},z6=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},P6=0,pl=[];function T6(r){var o=Lt.useRef([]),l=Lt.useRef([0,0]),i=Lt.useRef(),u=Lt.useState(P6++)[0],d=Lt.useState(Qv)[0],f=Lt.useRef(r);Lt.useEffect(function(){f.current=r},[r]),Lt.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(u));var x=t6([r.lockRef.current],(r.shards||[]).map(h0)).filter(Boolean);return x.forEach(function(J){return J.classList.add("allow-interactivity-".concat(u))}),function(){document.body.classList.remove("block-interactivity-".concat(u)),x.forEach(function(J){return J.classList.remove("allow-interactivity-".concat(u))})}}},[r.inert,r.lockRef.current,r.shards]);var h=Lt.useCallback(function(x,J){if("touches"in x&&x.touches.length===2||x.type==="wheel"&&x.ctrlKey)return!f.current.allowPinchZoom;var A=au(x),R=l.current,O="deltaX"in x?x.deltaX:R[0]-A[0],H="deltaY"in x?x.deltaY:R[1]-A[1],D,se=x.target,ie=Math.abs(O)>Math.abs(H)?"h":"v";if("touches"in x&&ie==="h"&&se.type==="range")return!1;var X=window.getSelection(),we=X&&X.anchorNode,fe=we?we===se||we.contains(se):!1;if(fe)return!1;var ge=f0(ie,se);if(!ge)return!0;if(ge?D=ie:(D=ie==="v"?"h":"v",ge=f0(ie,se)),!ge)return!1;if(!i.current&&"changedTouches"in x&&(O||H)&&(i.current=D),!D)return!0;var De=i.current||D;return R6(De,J,x,De==="h"?O:H)},[]),b=Lt.useCallback(function(x){var J=x;if(!(!pl.length||pl[pl.length-1]!==d)){var A="deltaY"in J?p0(J):au(J),R=o.current.filter(function(D){return D.name===J.type&&(D.target===J.target||J.target===D.shadowParent)&&O6(D.delta,A)})[0];if(R&&R.should){J.cancelable&&J.preventDefault();return}if(!R){var O=(f.current.shards||[]).map(h0).filter(Boolean).filter(function(D){return D.contains(J.target)}),H=O.length>0?h(J,O[0]):!f.current.noIsolation;H&&J.cancelable&&J.preventDefault()}}},[]),v=Lt.useCallback(function(x,J,A,R){var O={name:x,delta:J,target:A,should:R,shadowParent:L6(A)};o.current.push(O),setTimeout(function(){o.current=o.current.filter(function(H){return H!==O})},1)},[]),m=Lt.useCallback(function(x){l.current=au(x),i.current=void 0},[]),y=Lt.useCallback(function(x){v(x.type,p0(x),x.target,h(x,r.lockRef.current))},[]),k=Lt.useCallback(function(x){v(x.type,au(x),x.target,h(x,r.lockRef.current))},[]);Lt.useEffect(function(){return pl.push(d),r.setCallbacks({onScrollCapture:y,onWheelCapture:y,onTouchMoveCapture:k}),document.addEventListener("wheel",b,fl),document.addEventListener("touchmove",b,fl),document.addEventListener("touchstart",m,fl),function(){pl=pl.filter(function(x){return x!==d}),document.removeEventListener("wheel",b,fl),document.removeEventListener("touchmove",b,fl),document.removeEventListener("touchstart",m,fl)}},[]);var N=r.removeScrollBar,I=r.inert;return Lt.createElement(Lt.Fragment,null,I?Lt.createElement(d,{styles:z6(u)}):null,N?Lt.createElement(F6,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function L6(r){for(var o=null;r!==null;)r instanceof ShadowRoot&&(o=r.host,r=r.host),r=r.parentNode;return o}var M6=f6(Hv,T6),Gv=s0.forwardRef(function(r,o){return s0.createElement(Pu,gn({},r,{ref:o,sideCar:M6}))});Gv.classNames=Pu.classNames;var I6=Gv,U6=function(r){if(typeof document>"u")return null;var o=Array.isArray(r)?r[0]:r;return o.ownerDocument.body},hl=new WeakMap,ou=new WeakMap,lu={},nf=0,Zv=function(r){return r&&(r.host||Zv(r.parentNode))},$6=function(r,o){return o.map(function(l){if(r.contains(l))return l;var i=Zv(l);return i&&r.contains(i)?i:(console.error("aria-hidden",l,"in not contained inside",r,". Doing nothing"),null)}).filter(function(l){return!!l})},q6=function(r,o,l,i){var u=$6(o,Array.isArray(r)?r:[r]);lu[l]||(lu[l]=new WeakMap);var d=lu[l],f=[],h=new Set,b=new Set(u),v=function(y){!y||h.has(y)||(h.add(y),v(y.parentNode))};u.forEach(v);var m=function(y){!y||b.has(y)||Array.prototype.forEach.call(y.children,function(k){if(h.has(k))m(k);else try{var N=k.getAttribute(i),I=N!==null&&N!=="false",x=(hl.get(k)||0)+1,J=(d.get(k)||0)+1;hl.set(k,x),d.set(k,J),f.push(k),x===1&&I&&ou.set(k,!0),J===1&&k.setAttribute(l,"true"),I||k.setAttribute(i,"true")}catch(A){console.error("aria-hidden: cannot operate on ",k,A)}})};return m(o),h.clear(),nf++,function(){f.forEach(function(y){var k=hl.get(y)-1,N=d.get(y)-1;hl.set(y,k),d.set(y,N),k||(ou.has(y)||y.removeAttribute(i),ou.delete(y)),N||y.removeAttribute(l)}),nf--,nf||(hl=new WeakMap,hl=new WeakMap,ou=new WeakMap,lu={})}},V6=function(r,o,l){l===void 0&&(l="data-aria-hidden");var i=Array.from(Array.isArray(r)?r:[r]),u=o||U6(r);return u?(i.push.apply(i,Array.from(u.querySelectorAll("[aria-live], script"))),q6(i,u,l,"aria-hidden")):function(){return null}},xr=ce(je(),1),m0=ce(vt(),1);function W6(r){let o=H6(r),l=xr.forwardRef((i,u)=>{let{children:d,...f}=i,h=xr.Children.toArray(d),b=h.find(K6);if(b){let v=b.props.children,m=h.map(y=>y===b?xr.Children.count(v)>1?xr.Children.only(null):xr.isValidElement(v)?v.props.children:null:y);return(0,m0.jsx)(o,{...f,ref:u,children:xr.isValidElement(v)?xr.cloneElement(v,void 0,m):null})}return(0,m0.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function H6(r){let o=xr.forwardRef((l,i)=>{let{children:u,...d}=l;if(xr.isValidElement(u)){let f=X6(u),h=J6(d,u.props);return u.type!==xr.Fragment&&(h.ref=i?Nu(i,f):f),xr.cloneElement(u,h)}return xr.Children.count(u)>1?xr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var Q6=Symbol("radix.slottable");function K6(r){return xr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===Q6}function J6(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function X6(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var dt=ce(vt(),1),Tu="Dialog",[Yv]=ux(Tu),[G6,un]=Yv(Tu),eb=r=>{let{__scopeDialog:o,children:l,open:i,defaultOpen:u,onOpenChange:d,modal:f=!0}=r,h=Dt.useRef(null),b=Dt.useRef(null),[v,m]=mx({prop:i,defaultProp:u??!1,onChange:d,caller:Tu});return(0,dt.jsx)(G6,{scope:o,triggerRef:h,contentRef:b,contentId:Jd(),titleId:Jd(),descriptionId:Jd(),open:v,onOpenChange:m,onOpenToggle:Dt.useCallback(()=>m(y=>!y),[m]),modal:f,children:l})};eb.displayName=Tu;var tb="DialogTrigger",Z6=Dt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(tb,l),d=ko(o,u.triggerRef);return(0,dt.jsx)(Xn.button,{type:"button","aria-haspopup":"dialog","aria-expanded":u.open,"aria-controls":u.contentId,"data-state":Tf(u.open),...i,ref:d,onClick:Pa(r.onClick,u.onOpenToggle)})});Z6.displayName=tb;var zf="DialogPortal",[Y6,rb]=Yv(zf,{forceMount:void 0}),nb=r=>{let{__scopeDialog:o,forceMount:l,children:i,container:u}=r,d=un(zf,o);return(0,dt.jsx)(Y6,{scope:o,forceMount:l,children:Dt.Children.map(i,f=>(0,dt.jsx)(zu,{present:l||d.open,children:(0,dt.jsx)(qv,{asChild:!0,container:u,children:f})}))})};nb.displayName=zf;var Eu="DialogOverlay",ab=Dt.forwardRef((r,o)=>{let l=rb(Eu,r.__scopeDialog),{forceMount:i=l.forceMount,...u}=r,d=un(Eu,r.__scopeDialog);return d.modal?(0,dt.jsx)(zu,{present:i||d.open,children:(0,dt.jsx)(tE,{...u,ref:o})}):null});ab.displayName=Eu;var eE=W6("DialogOverlay.RemoveScroll"),tE=Dt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(Eu,l);return(0,dt.jsx)(I6,{as:eE,allowPinchZoom:!0,shards:[u.contentRef],children:(0,dt.jsx)(Xn.div,{"data-state":Tf(u.open),...i,ref:o,style:{pointerEvents:"auto",...i.style}})})}),bo="DialogContent",ob=Dt.forwardRef((r,o)=>{let l=rb(bo,r.__scopeDialog),{forceMount:i=l.forceMount,...u}=r,d=un(bo,r.__scopeDialog);return(0,dt.jsx)(zu,{present:i||d.open,children:d.modal?(0,dt.jsx)(rE,{...u,ref:o}):(0,dt.jsx)(nE,{...u,ref:o})})});ob.displayName=bo;var rE=Dt.forwardRef((r,o)=>{let l=un(bo,r.__scopeDialog),i=Dt.useRef(null),u=ko(o,l.contentRef,i);return Dt.useEffect(()=>{let d=i.current;if(d)return V6(d)},[]),(0,dt.jsx)(lb,{...r,ref:u,trapFocus:l.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:Pa(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=l.triggerRef.current)==null||f.focus()}),onPointerDownOutside:Pa(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:Pa(r.onFocusOutside,d=>d.preventDefault())})}),nE=Dt.forwardRef((r,o)=>{let l=un(bo,r.__scopeDialog),i=Dt.useRef(!1),u=Dt.useRef(!1);return(0,dt.jsx)(lb,{...r,ref:o,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(i.current||((h=l.triggerRef.current)==null||h.focus()),d.preventDefault()),i.current=!1,u.current=!1},onInteractOutside:d=>{var h,b;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(i.current=!0,d.detail.originalEvent.type==="pointerdown"&&(u.current=!0));let f=d.target;(b=l.triggerRef.current)!=null&&b.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&u.current&&d.preventDefault()}})}),lb=Dt.forwardRef((r,o)=>{let{__scopeDialog:l,trapFocus:i,onOpenAutoFocus:u,onCloseAutoFocus:d,...f}=r,h=un(bo,l),b=Dt.useRef(null),v=ko(o,b);return e6(),(0,dt.jsxs)(dt.Fragment,{children:[(0,dt.jsx)(Uv,{asChild:!0,loop:!0,trapped:i,onMountAutoFocus:u,onUnmountAutoFocus:d,children:(0,dt.jsx)(Mv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":Tf(h.open),...f,ref:v,onDismiss:()=>h.onOpenChange(!1)})}),(0,dt.jsxs)(dt.Fragment,{children:[(0,dt.jsx)(aE,{titleId:h.titleId}),(0,dt.jsx)(lE,{contentRef:b,descriptionId:h.descriptionId})]})]})}),Pf="DialogTitle",ib=Dt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(Pf,l);return(0,dt.jsx)(Xn.h2,{id:u.titleId,...i,ref:o})});ib.displayName=Pf;var sb="DialogDescription",ub=Dt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(sb,l);return(0,dt.jsx)(Xn.p,{id:u.descriptionId,...i,ref:o})});ub.displayName=sb;var cb="DialogClose",db=Dt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(cb,l);return(0,dt.jsx)(Xn.button,{type:"button",...i,ref:o,onClick:Pa(r.onClick,()=>u.onOpenChange(!1))})});db.displayName=cb;function Tf(r){return r?"open":"closed"}var fb="DialogTitleWarning",[w7,pb]=sx(fb,{contentName:bo,titleName:Pf,docsSlug:"dialog"}),aE=({titleId:r})=>{let o=pb(fb),l=`\`${o.contentName}\` requires a \`${o.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${o.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${o.docsSlug}`;return Dt.useEffect(()=>{r&&(document.getElementById(r)||console.error(l))},[l,r]),null},oE="DialogDescriptionWarning",lE=({contentRef:r,descriptionId:o})=>{let l=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${pb(oE).contentName}}.`;return Dt.useEffect(()=>{var u;let i=(u=r.current)==null?void 0:u.getAttribute("aria-describedby");o&&i&&(document.getElementById(o)||console.warn(l))},[l,r,o]),null},iE=eb,sE=nb,uE=ab,cE=ob,dE=ib,fE=ub,pE=db,Pr=ce(vt(),1);function Lu({...r}){return(0,Pr.jsx)(iE,{"data-slot":"dialog",...r})}function hE({...r}){let o=pu.useContext(Sf);return o?(0,Pr.jsx)(sE,{"data-slot":"dialog-portal",container:o,...r}):null}function mE({children:r}){let o=pu.useContext(Sf),[l,i]=pu.useState(!1);return pu.useEffect(()=>i(!0),[]),l&&o?(0,ix.createPortal)(r,o):null}function gE({className:r,...o}){return(0,Pr.jsx)(uE,{"data-slot":"dialog-overlay",className:ur("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...o})}function Mu({className:r,children:o,showCloseButton:l=!0,singleContainer:i=!1,...u}){return(0,Pr.jsxs)(i?mE:hE,{"data-slot":"dialog-portal",children:[(0,Pr.jsx)(gE,{}),(0,Pr.jsxs)(cE,{"data-slot":"dialog-content",className:ur("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...u,children:[o,l&&(0,Pr.jsxs)(pE,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Pr.jsx)(jv,{}),(0,Pr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function vE({className:r,...o}){return(0,Pr.jsx)("div",{"data-slot":"dialog-header",className:ur("flex flex-col gap-2 text-center sm:text-left",r),...o})}function Lf({className:r,...o}){return(0,Pr.jsx)("div",{"data-slot":"dialog-footer",className:ur("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...o})}function Iu({className:r,...o}){return(0,Pr.jsx)(dE,{"data-slot":"dialog-title",className:ur("text-lg leading-none font-semibold",r),...o})}function Uu({className:r,...o}){return(0,Pr.jsx)(fE,{"data-slot":"dialog-description",className:ur("text-muted-foreground text-sm",r),...o})}var ml=ce(vt(),1);function bE({title:r,updatedAt:o,actions:l}){return(0,ml.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,ml.jsxs)("div",{className:"flex items-center gap-3",children:[(0,ml.jsx)(mf,{"aria-hidden":"true",className:"size-7"}),(0,ml.jsxs)("div",{children:[(0,ml.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,ml.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",o]})]})]}),l]})}var Dl="/api/inventory-management/stocktake";function g0(r,o,l){let i=new URLSearchParams({...r,id:o,variant:l,browse:"1"});return`${Dl}/photo?${i}`}async function kE(r,o,l,i,u){let d=new FormData;for(let[h,b]of Object.entries({...r,source:l,clientMutationId:i}))d.append(h,b);d.append("file",o);let{data:f}=await Xr({url:`${Dl}/photo`,method:"POST",data:d,timeout:9e4,signal:u});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==l||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function Mi(r,o){return(await Xr({url:`${Dl}/${r}`,method:"GET",params:o,timeout:2e4})).data}async function yo(r,o,l=2e4){return(await Xr({url:`${Dl}/${r}`,method:"POST",data:o,timeout:l})).data}async function yE(r){let o=await Xr({url:`${Dl}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(o.data))throw new Error("盘点人员搜索返回格式无效");return o.data}var iu=r=>Mi("overview",{month:r,browse:"1"});async function wE(r,o,l,i,u=!1){let{data:d}=await Xr.get(`${Dl}/pending-quantities`,{params:{month:r,building:o,scope:l,browse:"1",...u&&{refresh:"1"}},signal:i,timeout:3e4});if(!Array.isArray(d==null?void 0:d.rows)||!Number.isSafeInteger(d.unavailable))throw new Error("台账数据暂未读到");return d}var xE=(r,o,l)=>Mi("export",{month:r,building:o,scope:l});async function Cu(r,o,l="sample"){let i=await Mi("sheet",{browse:"1",month:r,building:o,scope:l});if(i===""||i===null)return null;if(!i||typeof i!="object"||!Array.isArray(i.lines))throw new Error("盘点清单返回格式异常，请重试");if(i.month!==r||i.building!==o||(i.scope??"sample")!==l)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return i.scope?i:{...i,scope:l}}var EE=r=>yo("generate",r);function CE(r){let o=r;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||(o==null?void 0:o.name)==="TimeoutError"}async function SE(r){let o=await yo("notify",r),l=["sent","completed","missing","pending","review","unavailable"];if(!Array.isArray(o==null?void 0:o.results)||o.results.some(i=>!i||typeof i.building!="string"||!l.includes(i.status)||!Number.isSafeInteger(i.sent)||i.sent<0))throw new Error("通知结果返回格式异常，请重试");return o}var Mf=r=>Mi("bulk-status",{id:r.id,month:r.month,building:r.building});async function hb(r,o){let l=Date.now()+12e4;for(;;){if(o==null||o(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let i=await Cu(r.month,r.building,"review");if(!i)throw new Error("批量确认结果读取失败，请重新查询");return i}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=l)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(i=>setTimeout(i,2e3));try{r=await Mf(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function FE(r,o){let l;try{l=await yo("bulk-confirm",r)}catch(i){try{l=await Mf({...r,id:r.clientMutationId})}catch{throw i}}return"lines"in l&&Array.isArray(l.lines)?l:hb(l,o)}var DE=r=>yo("bulk-undo",r),AE=(r,o,l)=>Mi("sync-status",{month:r,building:o,scope:l}),BE=r=>yo("retry-sync",r);async function NE(r,o){var l,i;try{return await yo(r,o,35e3)}catch(u){let d=u;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((l=d==null?void 0:d.response)==null?void 0:l.status)||0))throw u;let f=await Cu(o.month,o.building,o.scope).catch(()=>null),h=f==null?void 0:f.lines.find(b=>b.inventory.recordId===o.recordId);if(f&&(h==null?void 0:h.version)===o.expectedVersion+1&&((i=h.sync)==null?void 0:i.clientMutationId)===o.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw u}}var _E=r=>yo("complete",r);function jE(r){var o;return JSON.stringify([r.accountId||r.principalFingerprint||"",((o=r.impersonation)==null?void 0:o.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var RE="inventory-stocktake-drafts:v1:";function OE(r){let o=2166136261;for(let l=0;l<r.length;l++)o=Math.imul(o^r.charCodeAt(l),16777619);return(o>>>0).toString(16)}function Jn(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function af(r){return!Jn(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!Jn(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||Jn(r.retry)&&typeof r.retry.signature=="string"&&Jn(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function v0(r,o){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!o.retry)return!0;try{let[l,i]=JSON.parse(o.retry.signature),{clientMutationId:u,...d}=o.retry.request;return["draft","confirm","refresh-line"].includes(l)&&JSON.stringify(i)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function b0(r,o){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(r)||!Jn(o))return!1;if(o.retry!==null){if(!Jn(o.retry)||!Jn(o.retry.request)||typeof o.retry.signature!="string")return!1;let{clientMutationId:l,...i}=o.retry.request;if(typeof l!="string"||!l||!Number.isSafeInteger(i.expectedVersion)||!Array.isArray(i.lines)||!i.lines.length||i.scope!=="review"||r!==`bulk:review:${i.month}:${i.building}`||JSON.stringify(i)!==o.retry.signature)return!1}return o.accepted!==null&&(!Jn(o.accepted)||typeof o.accepted.id!="string"||!o.accepted.id||r!==`bulk:review:${o.accepted.month}:${o.accepted.building}`||!["queued","running","success","error"].includes(o.accepted.status))?!1:!!(o.retry||o.accepted)}var ir=class extends Map{constructor(r,o){var i;super(),Na(this,"errors",new Map),Na(this,"blocked",new Map),Na(this,"tasks",new Map),Na(this,"owner"),Na(this,"permission"),Na(this,"prefix"),Na(this,"storage"),Na(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((i=r.impersonation)==null?void 0:i.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let l=RE+encodeURIComponent(this.owner)+":";this.prefix=l+OE(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let u=0;u<this.storage.length;u++){let d=this.storage.key(u);if(d!=null&&d.startsWith(l))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!Jn(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&b0(f.key,f.value))this.tasks.set(f.key,f.value);else if(af(f.value)&&v0(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,o){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let l=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:o});if(l.length>2e6)throw new Error("too large");let i=this.prefix+encodeURIComponent(r);if(this.storage.setItem(i,l),this.storage.getItem(i)!==l)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,o){return!af(o)||!v0(r,o)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,o),super.set(r,o),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let o=this.blocked.get(r);if(!(o!=null&&o.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return o.every(l=>{let i=JSON.parse(this.storage.getItem(l)||"null");return(i==null?void 0:i.owner)===this.owner&&i.key===r&&af(i.value)&&i.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let o of this.blocked.get(r)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var o;try{for(let l of this.blocked.get(r)||[])(o=this.storage)==null||o.removeItem(l);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,o){if(!b0(r,o)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,o),this.tasks.set(r,o)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let o=this.issue(r);if(o)throw new Error(o);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function zE(r,o,l,i){return l||{signature:JSON.stringify([r,o]),request:{...o,clientMutationId:i()}}}function PE(r,o,l,i){if(l.status==="confirmed"){r instanceof ir?r.clearConfirmed(o):r.delete(o);return}let u=N0(l,i);u?r.set(o,{...i,baseVersion:l.version,quantityUnit:l.inventory.unit,dirty:u,retry:null}):r.delete(o)}function TE(r,o,l){var i;return!l||(i=r.get(o))!=null&&i.retry||r instanceof ir&&r.recoveryBlocked(o)?!1:(r.delete(o),!r.has(o)&&!(r instanceof ir&&r.issue(o)))}var lr=ce(je(),1);function LE(r){return(r==null?void 0:r.status)==="error"&&r.error==="历史回执待核对，未加入灯塔同步队列"}function ME(r){var o;return LE(r.sync)?"historical":((o=r.sync)==null?void 0:o.version)===r.version?r.sync.status:"pending"}var Wn=ce(je(),1),Hn=ce(vt(),1);function mb({value:r,onChange:o,search:l,disabled:i,label:u}){let[d,f]=(0,Wn.useState)(""),[h,b]=(0,Wn.useState)([]),[v,m]=(0,Wn.useState)("idle"),[y,k]=(0,Wn.useState)(!1),[N,I]=(0,Wn.useState)(0),x=(0,Wn.useRef)(0),J=(0,Wn.useId)();return(0,Wn.useEffect)(()=>{r&&(f(""),k(!1))},[r]),(0,Wn.useEffect)(()=>{let A=++x.current;if(!y||r||!d.trim()){m("idle");return}m("loading"),b([]);let R=window.setTimeout(()=>{l(d.trim()).then(O=>{x.current===A&&(b(O),m("ready"))}).catch(()=>{x.current===A&&m("error")})},180);return()=>{window.clearTimeout(R),x.current===A&&x.current++}},[d,y,r,l,N]),(0,Hn.jsxs)("div",{className:"stocktake-person",onBlur:A=>{A.currentTarget.contains(A.relatedTarget)||k(!1)},children:[(0,Hn.jsx)(kl,{"aria-label":u,role:"combobox","aria-expanded":y&&!r&&!!d.trim(),"aria-controls":J,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:i,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>k(!0),onKeyDown:A=>{A.key==="Escape"&&k(!1)},onChange:A=>{x.current++,f(A.target.value),k(!0),o(null)}}),y&&!r&&d.trim()&&(0,Hn.jsxs)("div",{id:J,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[v==="loading"&&(0,Hn.jsx)("p",{role:"status",children:"查找中…"}),v==="error"&&(0,Hn.jsx)("button",{type:"button",onClick:()=>I(A=>A+1),children:"搜索失败，重试"}),v==="ready"&&(h.length?h.map(A=>(0,Hn.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{x.current++,o(A),f(""),k(!1)},children:[(0,Hn.jsx)("span",{children:A.name}),(0,Hn.jsx)("small",{children:[A.employeeNo,A.building,A.position].filter(Boolean).join(" · ")})]},`${A.recordId}:${A.openId}`)):(0,Hn.jsx)("p",{children:"无匹配在职员工"}))]})]})}var yr=ce(je(),1),We=ce(vt(),1),of="image/jpeg,image/png,image/webp",IE={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function UE(r){var l,i,u;let o=r;return((l=o==null?void 0:o.response)==null?void 0:l.status)===400&&((i=o.response.data)==null?void 0:i.detail)==="Bad Request"?"照片请求格式未被接收，请重新选择 JPEG、PNG 或 WebP 图片":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||[502,504].includes(((u=o==null?void 0:o.response)==null?void 0:u.status)||0)?"暂未收到照片保存回执，可点击重试上传。":Zt(r)}function $E({target:r,name:o,photos:l=[],canUpload:i,onBusy:u,onPhotoSaved:d,children:f}){let h=(0,yr.useRef)(null),b=(0,yr.useRef)(null),v=(0,yr.useRef)(null),[m,y]=(0,yr.useState)(!1),[k,N]=(0,yr.useState)(!1),[I,x]=(0,yr.useState)([]),[J,A]=(0,yr.useState)(""),[R,O]=(0,yr.useState)(""),[H,D]=(0,yr.useState)(null),se=l.length>=6,ie=se?"已达到每条 6 张照片上限":void 0,X=!i||m||se||I.length>0;(0,yr.useEffect)(()=>()=>{var Z;return(Z=v.current)==null?void 0:Z.abort()},[]);async function we(Z){if(!i||v.current||!Z.length)return;let pe=new AbortController;v.current=pe,y(!0),A(""),O(""),x([]),u(!0);let Se=0;try{for(;Se<Z.length;Se++){let q=Z[Se],V=await kE(r,q.file,q.source,q.id,pe.signal);d(r,V)}O(`已保存 ${Z.length} 张`)}catch(q){pe.signal.aborted||(x(Z.slice(Se)),A(`${Z[Se].file.name}：${UE(q)}`))}finally{v.current=null,y(!1),u(!1)}}function fe(Z,pe){if(!Z.length||X||v.current)return;if(O(""),Z.length+l.length>6){A(`每条记录最多 6 张，还可添加 ${6-l.length} 张。`);return}let Se=Z.find(q=>!of.split(",").includes(q.type)||!q.size||q.size>10485760);if(Se){A(`${Se.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}we(Z.map(q=>({file:q,source:pe,id:fo()})))}function ge(Z){if(!Z.currentTarget.contains(Z.target))return;let pe=Array.from(Z.clipboardData.files),Se=pe.length?pe:Array.from(Z.clipboardData.items).filter(q=>q.kind==="file").map(q=>q.getAsFile()).filter(q=>q!==null);Se.length&&!X&&(Z.preventDefault(),fe(Se,"paste"))}function De(Z){Z.dataTransfer.types.includes("Files")&&(Z.preventDefault(),N(!1),Z.currentTarget.contains(Z.target)&&fe(Array.from(Z.dataTransfer.files),"drop"))}return(0,We.jsxs)("article",{className:`stocktake-row stocktake-photo-row${k?" is-dragging":""}`,"aria-label":`${o}盘点`,tabIndex:i?0:void 0,onPaste:ge,onDrop:De,onDragOver:Z=>{!Z.dataTransfer.types.includes("Files")||!Z.currentTarget.contains(Z.target)||(Z.preventDefault(),Z.dataTransfer.dropEffect=X?"none":"copy",X||N(!0))},onDragLeave:Z=>{(!(Z.relatedTarget instanceof Node)||!Z.currentTarget.contains(Z.relatedTarget))&&N(!1)},children:[f(i&&(0,We.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${o}核验照片上传`,title:ie,children:[(0,We.jsx)("input",{ref:h,type:"file",hidden:!0,accept:of,capture:"environment",disabled:X,"aria-label":`拍摄${o}核验照片`,onChange:Z=>{let pe=Array.from(Z.target.files||[]);Z.target.value="",fe(pe,"camera")}}),(0,We.jsx)("input",{ref:b,type:"file",hidden:!0,accept:of,multiple:!0,disabled:X,"aria-label":`选择${o}核验照片`,onChange:Z=>{let pe=Array.from(Z.target.files||[]);Z.target.value="",fe(pe,"album")}}),I.length>0?(0,We.jsxs)(We.Fragment,{children:[(0,We.jsx)(Te,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void we(I),children:(0,We.jsx)(G2,{})}),(0,We.jsx)(Te,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{x([]),A("")},children:(0,We.jsx)(jv,{})})]}):(0,We.jsxs)(We.Fragment,{children:[(0,We.jsx)(Te,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":ie,title:ie||"拍摄核验照片",disabled:X,onClick:()=>{var Z;return(Z=h.current)==null?void 0:Z.click()},children:m?(0,We.jsx)(Ra,{className:"animate-spin","aria-hidden":"true"}):(0,We.jsx)(z2,{"aria-hidden":"true"})}),(0,We.jsx)(Te,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选择相册","aria-description":ie,title:ie||"从相册或文件选择照片",disabled:X,onClick:()=>{var Z;return(Z=b.current)==null?void 0:Z.click()},children:(0,We.jsx)(V2,{"aria-hidden":"true"})})]}),(0,We.jsx)("span",{role:"status",className:"sr-only",children:m?"保存照片中":R})]}),l.length>0&&(0,We.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${o}核验照片`,children:l.map((Z,pe)=>(0,We.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${o}第 ${pe+1} 张核验照片`,onClick:()=>D(Z),children:[(0,We.jsx)(k0,{url:g0(r,Z.id,"thumbnail"),thumbnail:!0}),pe===0&&l.length>1&&(0,We.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:l.length})]},Z.id))})),J&&(0,We.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:J}),H&&(0,We.jsx)(Lu,{open:!0,onOpenChange:Z=>{Z||D(null)},children:(0,We.jsxs)(Mu,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,We.jsxs)(vE,{children:[(0,We.jsxs)(Iu,{children:[o," · 核验照片"]}),(0,We.jsxs)(Uu,{children:[IE[H.source]," · ",H.uploadedBy," · 登记于 ",new Date(H.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,We.jsx)(k0,{url:g0(r,H.id,"original")})]})})]})}function k0({url:r,thumbnail:o=!1}){var b;let l=(b=(0,yr.useContext)(Cf))==null?void 0:b.stocktakeImpersonating,[i,u]=(0,yr.useState)(!1),[d,f]=(0,yr.useState)();if((0,yr.useEffect)(()=>{if(!l||i)return;let v=new AbortController,m="";return Xr.get(r,{responseType:"blob",signal:v.signal}).then(({data:y})=>{v.signal.aborted||(m=URL.createObjectURL(y),f({url:r,src:m}))}).catch(()=>{v.signal.aborted||u(!0)}),()=>{v.abort(),m&&URL.revokeObjectURL(m)}},[i,l,r]),i)return o?(0,We.jsx)($2,{"aria-hidden":"true"}):(0,We.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,We.jsx)(Te,{variant:"outline",onClick:()=>{f(void 0),u(!1)},children:"重新加载"})]});let h=l?(d==null?void 0:d.url)===r?d.src:"":r;return h?(0,We.jsx)("img",{src:h,alt:o?"":"带水印的盘点核验照片",loading:o?"lazy":void 0,decoding:"async",onError:()=>u(!0),className:o?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,We.jsx)(Ra,{className:"animate-spin","aria-label":"正在读取照片"})}var Fe=ce(vt(),1),qE=(0,lr.memo)(function({line:r,month:o,scope:l="sample",readOnly:i,syncState:u,syncWorkerEnabled:d,searchPeople:f,onSaved:h,onPhotoSaved:b,onBusy:v,drafts:m}){let y=u??ME(r),k=Bu(),N=vo(k,"update",r.inventory),I=vo(k,"confirm",r.inventory),x=`${l}:${o}:${r.inventory.building}:${r.inventory.recordId}`,J=(0,lr.useId)(),A=r.status==="confirmed"||i||!N&&!I?void 0:m.get(x),R=r.inventory.unit,O=A&&!A.retry&&cf(r,A)?{...A,baseVersion:r.version,quantityUnit:R,quantity:""}:A,[H,D]=(0,lr.useState)((O==null?void 0:O.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[se,ie]=(0,lr.useState)(O?O.person:r.confirmer),[X,we]=(0,lr.useState)(!1),[fe,ge]=(0,lr.useState)((O==null?void 0:O.note)??r.note),[,De]=(0,lr.useState)(0),[Z,pe]=(0,lr.useState)(O!=null&&O.retry?"error":"ready"),[Se,q]=(0,lr.useState)(null),[V,T]=(0,lr.useState)(O!=null&&O.retry?"上次保存结果待核对，请使用原请求重试。":""),ye=N0(r,{quantity:H,person:se,note:fe}),Ce=(0,lr.useRef)(!1),G=(0,lr.useRef)((O==null?void 0:O.retry)??null),[E,L]=(0,lr.useState)(r.version);E!==r.version&&(L(r.version),!O&&!G.current&&(D(r.actualQuantity===null?"":String(r.actualQuantity)),ie(r.confirmer),ge(r.note))),(0,lr.useEffect)(()=>{if(i||!N&&!I)return;if(!ye&&!G.current){m.delete(x);return}m.set(x,{baseVersion:(O==null?void 0:O.baseVersion)??r.version,quantityUnit:G.current?O==null?void 0:O.quantityUnit:R,quantity:H,person:se,note:fe,dirty:ye,retry:G.current});let re=m instanceof ir?m.issue(x):"";re&&(T(re),pe("error"))},[m,x,H,se,fe,ye,R,i,N,I]),(0,lr.useEffect)(()=>{r.status==="confirmed"&&(D(String(r.actualQuantity)),ie(r.confirmer),ge(r.note),m instanceof ir?m.clearConfirmed(x):m.delete(x))},[r.status,r.actualQuantity,r.confirmer,r.note,m,x]);let W=!!G.current,te;try{te=G.current?JSON.parse(G.current.signature)[0]:void 0}catch{}let ne=m instanceof ir?m.issue(x):"",ee=l==="review"&&m instanceof ir&&!!m.readTask(`bulk:review:${o}:${r.inventory.building}`),xe=(O==null?void 0:O.baseVersion)!==void 0&&O.baseVersion!==r.version&&!W,He=X||!!ee||i||!N&&!I||r.status==="confirmed"||Z==="submitting"||m instanceof ir&&m.recoveryBlocked(x)||xe,Ue=!i&&(N||I)&&!ee&&!W&&Z!=="submitting"&&!(m instanceof ir&&m.recoveryBlocked(x)),Be=!!ee||W||xe||!!ne||i||!N&&!I||r.status==="confirmed"||Z==="submitting",Ne=H.trim()&&Number.isFinite(Number(H))?Math.round((Number(H)-r.inventory.quantity)*1e3)/1e3:null,wt=()=>{pe("ready"),T("")};async function bt(re){var Mt;if(Ce.current||He||G.current&&te!==re)return;let Ke=!!G.current;if(re==="confirm"?!I:!N)return;let lt;try{if(lt=G.current?G.current.request.actualQuantity:_0(H),re==="confirm"&&!G.current){if(lt===null)throw new Error("请填写实际数量");if(!se)throw new Error("请从在职员工中选择确认人");if(Ne!==0&&!fe.trim())throw new Error("请填写差异说明")}}catch(ze){pe("error"),T(Zt(ze));return}let Oe={scope:l,month:o,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,...re==="confirm"?{expectedBookQuantity:r.inventory.quantity}:{},actualQuantity:lt,confirmer:se,note:fe};G.current=zE(re,Oe,G.current,()=>fo()),m.set(x,{quantityUnit:Ke?O==null?void 0:O.quantityUnit:R,quantity:H,person:se,note:fe,dirty:ye,retry:G.current});try{m instanceof ir&&m.assertSaved(x)}catch(ze){Ke||(G.current=null,m.set(x,{baseVersion:r.version,quantityUnit:R,quantity:H,person:se,note:fe,dirty:ye,retry:null})),pe("error"),T(Zt(ze));return}Ce.current=!0,pe("submitting"),q(re),T(""),v(r.inventory.recordId,!0);try{let ze=await NE(re,G.current.request);G.current=null,PE(m,x,ze.line,{quantity:ze.line.inventory.unit===R?H:"",person:se,note:fe}),h(ze.line,ze.sheetVersion);let ft=m instanceof ir?m.issue(x):"";T(ft),pe(ft?"error":"success")}catch(ze){let ft=(Mt=ze==null?void 0:ze.response)==null?void 0:Mt.status;!Ke&&ft&&[400,403,404,409,422].includes(ft)&&(G.current=null,m.set(x,{baseVersion:r.version,quantityUnit:R,quantity:H,person:se,note:fe,dirty:ye,retry:null})),pe("error"),T(Zt(ze))}finally{Ce.current=!1,q(null),v(r.inventory.recordId,!1)}}let Qe=(re,Ke)=>{var lt;return(0,Fe.jsxs)(Fe.Fragment,{children:[(0,Fe.jsxs)("div",{className:"stocktake-item",children:[(0,Fe.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),(0,Fe.jsx)("small",{children:[r.inventory.sku,r.inventory.specification,r.inventory.specialty||"未填专业"].filter(Boolean).join(" · ")}),(0,Fe.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location}),Ke]}),(0,Fe.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,Fe.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(Oe=>(0,Fe.jsx)(Bi,{variant:"outline",className:Oe==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Oe==="random"?"抽查":"变动"},Oe))}),(0,Fe.jsxs)("div",{className:"stocktake-number",children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),r.inventory.quantity,(0,Fe.jsx)("small",{children:r.inventory.unit})]}),(0,Fe.jsxs)("div",{className:"stocktake-actual",children:[(0,Fe.jsxs)("label",{children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,Fe.jsxs)("small",{children:["单位已变更，请按",R||"新单位","重新填写数量"]}),(0,Fe.jsx)(kl,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:H,placeholder:"数量",disabled:Be,onChange:Oe=>{D(Oe.target.value),wt()}})]}),re]}),(0,Fe.jsxs)("div",{className:`stocktake-number ${Ne?"stocktake-difference":""}`,children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),Ne===null?"—":Ne>0?`+${Ne}`:Ne]}),(0,Fe.jsxs)("div",{className:"stocktake-confirmer",children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,Fe.jsxs)("span",{children:[(lt=r.confirmer)==null?void 0:lt.name,(0,Fe.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,Fe.jsx)(mb,{label:`${r.inventory.name}确认人`,value:se,disabled:Be,search:f,onChange:Oe=>{ie(Oe),wt()}})]}),(0,Fe.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?d&&y==="error"?(0,Fe.jsx)(Bi,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):d&&(y==="pending"||y==="syncing")?(0,Fe.jsx)(Bi,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,Fe.jsx)(Bi,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,Fe.jsxs)(Fe.Fragment,{children:[N&&(0,Fe.jsx)(Te,{size:"sm",variant:"ghost",disabled:He||!N||W&&te!=="draft",onClick:()=>void bt("draft"),children:Z==="submitting"&&Se==="draft"?"暂存中":W&&te==="draft"?"核对原暂存":"暂存"}),I&&(0,Fe.jsx)(Te,{size:"sm",disabled:He||!I||W&&te!=="confirm",onClick:()=>void bt("confirm"),children:Z==="submitting"&&Se==="confirm"?"确认中":W&&te==="confirm"?"核对原确认":"确认"})]})}),(fe.length>0||Ne!==null&&Ne!==0)&&(0,Fe.jsxs)("label",{className:"stocktake-line-note",children:[(0,Fe.jsx)("span",{children:"差异说明"}),(0,Fe.jsx)(kl,{"aria-label":`${r.inventory.name}差异说明`,value:fe,disabled:Be,maxLength:1e3,onChange:Oe=>{ge(Oe.target.value),wt()}})]}),ee&&(0,Fe.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),W&&te==="refresh-line"&&(0,Fe.jsx)(Te,{size:"sm",variant:"outline",disabled:He||!N,onClick:()=>void bt("refresh-line"),children:"核对原台账刷新"}),ne&&(0,Fe.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[ne,m instanceof ir&&m.canDiscardObsoleteDraft(x)&&(0,Fe.jsx)(Te,{size:"sm",variant:"outline",disabled:i||!N&&!I||!!ee||W||Z==="submitting",onClick:()=>{if(!(i||!N&&!I||ee||W||Z==="submitting")){if(!m.discardObsoleteDraft(x)){T("旧草稿未能清理，原记录已保留"),pe("error");return}D(r.actualQuantity===null?"":String(r.actualQuantity)),ie(r.confirmer),ge(r.note),T(""),pe("ready"),De(Oe=>Oe+1)}},children:"放弃旧草稿，重新核对"})]}),xe&&(0,Fe.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,Fe.jsx)(Te,{variant:"outline",size:"sm",disabled:!Ue,onClick:()=>{if(!TE(m,x,Ue)){T("原草稿未能清理，内容已保留，请重试"),pe("error");return}D(r.actualQuantity===null?"":String(r.actualQuantity)),ie(r.confirmer),ge(r.note),T(""),pe("ready")},children:"使用服务器最新数据"})]}),(ye||Z==="error"||Z==="success")&&r.status!=="confirmed"&&(0,Fe.jsx)("div",{className:"stocktake-line-feedback",role:Z==="error"?"alert":"status",children:Z==="error"?(0,Fe.jsxs)(Fe.Fragment,{children:[(0,Fe.jsx)("span",{children:V}),N&&!W&&V.includes("库存已变化")&&(0,Fe.jsx)(Te,{size:"sm",variant:"outline",onClick:()=>void bt("refresh-line"),children:"更新台账数量"})]}):Z==="success"&&!ye?"草稿已保存":ye?"未保存":null})]})};return(0,Fe.jsx)($E,{target:{month:o,building:r.inventory.building,recordId:r.inventory.recordId,scope:l},name:r.inventory.name,photos:r.photos,canUpload:!Be&&N,onBusy:re=>{we(re),v(`photo:${x}:${J}`,re)},onPhotoSaved:b,children:Qe})}),gl=ce(vt(),1);function VE({month:r,onChange:o,label:l,disabled:i=!1}){let u=Ef();return(0,gl.jsxs)("div",{role:"group","aria-label":`${l}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,gl.jsx)(Te,{variant:"ghost",size:"icon-sm","aria-label":`${l}上个月`,disabled:i||r<="2000-01",onClick:()=>o(Eg(r,-1)),children:(0,gl.jsx)(Nv,{})}),(0,gl.jsx)(kl,{"aria-label":l,type:"month",value:r,min:"2000-01",max:u,disabled:i,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&B0(f,u)===f&&o(f)}}),(0,gl.jsx)(Te,{variant:"ghost",size:"icon-sm","aria-label":`${l}下个月`,disabled:i||r>=u,onClick:()=>o(Eg(r,1)),children:(0,gl.jsx)(_v,{})})]})}var Qn=ce(je(),1),ot=ce(vt(),1);function WE({open:r,onOpenChange:o,sheet:l,pending:i,currentMatches:u,profession:d,search:f,drafts:h,searchPeople:b,onSubmitting:v,onSaved:m,onAccepted:y}){var te,ne,ee,xe,He,Ue;let k=h instanceof ir?h:null,N=`bulk:review:${l.month}:${l.building}`,I=k==null?void 0:k.readTask(N),x=(te=I==null?void 0:I.retry)==null?void 0:te.request,J=!I||!!(x&&x.month===l.month&&x.building===l.building&&x.scope==="review"&&typeof x.clientMutationId=="string"&&Array.isArray(x.lines)||!x&&((ne=I.accepted)==null?void 0:ne.month)===l.month&&((ee=I.accepted)==null?void 0:ee.building)===l.building&&typeof((xe=I.accepted)==null?void 0:xe.id)=="string"),[A,R]=(0,Qn.useState)(J&&(x==null?void 0:x.confirmer)||null),[O,H]=(0,Qn.useState)("ready"),[D,se]=(0,Qn.useState)(""),[ie,X]=(0,Qn.useState)([]),we=(0,Qn.useRef)(!1),fe=(0,Qn.useRef)(J&&(I==null?void 0:I.accepted)||null),ge=(0,Qn.useRef)(J&&(I==null?void 0:I.retry)||null),[De,Z]=(0,Qn.useState)(0),pe=(He=ge.current)==null?void 0:He.request,Se=!!(pe||fe.current),q=(pe==null?void 0:pe.lines.length)??((Ue=fe.current)==null?void 0:Ue.count)??i.length,V=Bu(),T=V.specialties||[],ye=co(V,"confirm",i),Ce=d==="unassigned"?"未填专业":d==="all"||d==="own"?T.join("、")||"全部专业":d;(0,Qn.useEffect)(()=>{var Be;r&&(H("ready"),se(""),l.bulkTask&&["queued","running"].includes(l.bulkTask.status)?(fe.current=l.bulkTask,R(l.bulkTask.confirmer||null),L()):(Be=l.bulkTask)!=null&&Be.confirmer&&R(l.bulkTask.confirmer))},[r]);let G=Be=>`review:${l.month}:${l.building}:${Be}`,E=Be=>{var bt,Qe,re,Ke,lt;let Ne=((bt=fe.current)==null?void 0:bt.status)==="success"?fe.current.failures??[]:((Qe=Be.latestBulk)==null?void 0:Qe.failures)??[],wt=((re=ge.current)==null?void 0:re.request.lines.map(Oe=>Oe.recordId))??((Ke=Be.latestBulk)==null?void 0:Ke.recordIds)??[];Z(((lt=fe.current)==null?void 0:lt.confirmedCount)??wt.length-Ne.length);for(let Oe of Uy(Be.lines,wt,Ne))h.delete(G(Oe));ge.current=null,fe.current=null,k==null||k.deleteTask(N),m(Be),X(Ne),H("success")};async function L(){var Ne,wt,bt;if(we.current)return;if(!J||k!=null&&k.recoveryBlocked(N)){se((k==null?void 0:k.issue(N))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),H("error");return}let Be=!!(ge.current||fe.current);se("");try{let Qe=it=>{fe.current=it.status==="error"?null:it,k==null||k.saveTask(N,{retry:ge.current,accepted:fe.current}),H("accepted"),y==null||y(it)},re=(Ne=ge.current)==null?void 0:Ne.request,Ke=(re==null?void 0:re.lines)??i.map(it=>({recordId:it.inventory.recordId,expectedVersion:it.version})),lt=new Map(u.map(it=>[it.inventory.recordId,it.version])),Oe=Ke.length===lt.size&&Ke.every(it=>lt.get(it.recordId)===it.expectedVersion);if(re&&!fe.current&&!Oe){we.current=!0,H("accepted"),v(!0);let it=await Mf({...re,id:re.clientMutationId});if(it.status==="error")throw new Error("原批次未完成，请恢复原筛选范围后重试。");fe.current=it}if(fe.current){we.current=!0,H("accepted"),v(!0);let it=await hb(fe.current,Qe);E(it);return}if(!Oe||!i.length)throw new Error("筛选结果已变化，请关闭后重新核对。");if(!ge.current&&i.some(it=>{var Ot;return(Ot=h.get(G(it.inventory.recordId)))==null?void 0:Ot.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!ye)throw new Error("当前权限不能确认所选盘点条目");if(!A)throw new Error("请从在职员工中选择确认人");let Mt=((wt=ge.current)==null?void 0:wt.request.lines)||Qy({...l,lines:i},h),ze={scope:"review",month:l.month,building:l.building,expectedVersion:l.version,confirmer:A,lines:Mt},ft=JSON.stringify(ze);ge.current||(ge.current={signature:ft,request:{...ze,clientMutationId:fo()}}),k==null||k.saveTask(N,{retry:ge.current,accepted:fe.current}),k==null||k.assertSaved(N),we.current=!0,H("submitting"),v(!0);let Zr=await FE(ge.current.request,Qe);E(Zr)}catch(Qe){let re=(bt=Qe==null?void 0:Qe.response)==null?void 0:bt.status;ge.current&&!Be&&!fe.current&&(!we.current||re&&[400,403,404,409,422].includes(re))&&(ge.current=null,k==null||k.deleteTask(N)),se(Zt(Qe)),H("error")}finally{we.current=!1,v(!1)}}let W=Be=>{O==="submitting"||O==="accepted"||(Be&&(H("ready"),se("")),o(Be))};return(0,ot.jsx)(Lu,{open:r,onOpenChange:W,children:(0,ot.jsxs)(Mu,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,ot.jsx)(Iu,{children:O==="success"?ie.length?"核盘部分确认":"核盘已确认":"一键确认库存核盘"}),(0,ot.jsx)(Uu,{className:"sr-only",children:Se?"核对上次批量确认的结果":"确认当前筛选范围内所有分页的待盘条目"}),O==="success"?ie.length?(0,ot.jsxs)("div",{className:"space-y-2",children:[(0,ot.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[l.building,"本次已确认 ",De," 项，",ie.length," 项未确认，已保留草稿供重试。"]}),(0,ot.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:ie.map(Be=>(0,ot.jsxs)("li",{children:[Be.name,"：",Be.reason]},Be.recordId))})]}):(0,ot.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[l.building,"库存核盘已确认 ",De," 项，飞书同步中"]}):(0,ot.jsxs)(ot.Fragment,{children:[(0,ot.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,ot.jsxs)("span",{children:[l.month," · ",l.building]}),(0,ot.jsx)("strong",{children:Se?`原批次 ${q} 项`:`${q} 项待确认`})]}),Se?(0,ot.jsx)("p",{className:"text-sm text-slate-600",children:"正在核对原批次。筛选范围变化后只查询原结果，不提交新记录。"}):(0,ot.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,ot.jsxs)("p",{className:"break-all",children:[Ce,f&&` · 搜索“${f}”`]}),(0,ot.jsx)("p",{children:"仅确认当前筛选命中的可办理待盘项，包含其他分页。已盘和筛选外的记录保持不变。"}),(0,ot.jsx)("p",{children:"保留手填数量，空白数量按台账补齐。"})]}),(0,ot.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,ot.jsx)("span",{children:"批量确认人"}),(0,ot.jsx)(mb,{label:"批量确认人",value:A,onChange:R,search:b,disabled:O==="submitting"||O==="accepted"||!!ge.current})]}),O==="accepted"&&(0,ot.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),D&&(0,ot.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:D})]}),(0,ot.jsxs)(Lf,{children:[(0,ot.jsx)(Te,{variant:"outline",disabled:O==="submitting"||O==="accepted",onClick:()=>W(!1),children:O==="success"?"关闭":"取消"}),O!=="success"&&(0,ot.jsx)(Te,{disabled:O==="submitting"||O==="accepted"||!Se&&!ye||!i.length&&!fe.current&&!ge.current,onClick:()=>void L(),children:O==="accepted"?"处理中…":O==="submitting"?"正在提交…":fe.current?"查询处理结果":ge.current?"核对原批量请求":`确认这 ${q} 项`})]})]})})}var Ai=ce(je(),1),Gt=ce(vt(),1);function HE({open:r,onOpenChange:o,sheet:l,onSubmitting:i,onSaved:u}){let d=Av(Bu(),l),[f,h]=(0,Ai.useState)("ready"),[b,v]=(0,Ai.useState)(""),m=(0,Ai.useRef)(!1),y=(0,Ai.useRef)(null);(0,Ai.useEffect)(()=>{r&&(h("ready"),v(""))},[r]);let k=l.latestBulk;async function N(){if(!(!d||m.current||!k||k.status!=="confirmed")){m.current=!0,h("submitting"),v(""),i(!0);try{(!y.current||y.current.batchId!==k.id||y.current.expectedVersion!==l.version)&&(y.current={month:l.month,building:l.building,scope:"review",expectedVersion:l.version,batchId:k.id,clientMutationId:fo()}),u(await DE(y.current)),y.current=null,h("success")}catch(I){v(Zt(I)),h("error")}finally{m.current=!1,i(!1)}}}return(0,Gt.jsx)(Lu,{open:r,onOpenChange:I=>{m.current||o(I)},children:(0,Gt.jsxs)(Mu,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Gt.jsx)(Iu,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,Gt.jsx)(Uu,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,Gt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,Gt.jsxs)(Gt.Fragment,{children:[(0,Gt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Gt.jsxs)("span",{children:[l.month," · ",l.building]}),(0,Gt.jsxs)("strong",{children:[(k==null?void 0:k.count)||0," 项"]})]}),(0,Gt.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",k==null?void 0:k.confirmer.name," ·"," ",k!=null&&k.confirmedAt?new Date(k.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,Gt.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),b&&(0,Gt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:b})]}),(0,Gt.jsxs)(Lf,{children:[(0,Gt.jsx)(Te,{variant:"outline",disabled:f==="submitting",onClick:()=>o(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,Gt.jsx)(Te,{disabled:!d||f==="submitting"||(k==null?void 0:k.status)!=="confirmed",onClick:()=>void N(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var P=ce(vt(),1),y0=50,QE={sent:"已发送通知",completed:"已完成，未发送",missing:"未生成，未发送",pending:"发送结果待确认，请勿重复发送",review:"回执待核对，请勿重复发送",unavailable:"未能发送，请核对责任人和通知配置"},KE=r=>`${QE[r.status]}${r.sent>0?` · 已通知库房责任人 ${r.sent} 人`:""}`,su=Ef;function JE({onBack:r,allowedBuildings:o=R0,month:l,onMonthChange:i,scope:u,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:b,drafts:v,readOnlyReason:m}){var ia,Ur,_o,Dn,nn,jo;let y=Bu(),k=y.specialties||[],[N,I]=(0,ae.useState)(()=>k.length?"own":"all"),x=(0,ae.useCallback)(C=>Iy(C,N,y.specialties||[]),[N,y.specialties]),J=y.stocktakeReadOnly===!0,A=vo(y,"create"),R=f&&o.includes(f)?f:o[0],[O,H]=(0,ae.useState)(null),[D,se]=(0,ae.useState)(null),ie=!!D&&(D.lines.length>0?D.lines.every(C=>x(C.inventory.specialty)):!k.length&&N==="all"),X=co(y,"confirm",(D==null?void 0:D.lines)||[]),we=co(y,"update",(D==null?void 0:D.lines)||[]),fe=Av(y,D),[ge,De]=(0,ae.useState)("loading"),[Z,pe]=(0,ae.useState)(""),[Se,q]=(0,ae.useState)(!1),[V,T]=(0,ae.useState)(null),ye=(0,ae.useRef)(!1),Ce=(0,ae.useRef)(!0);(0,ae.useEffect)(()=>(Ce.current=!0,()=>{Ce.current=!1}),[]);let[G,E]=(0,ae.useState)(null),[L,W]=(0,ae.useState)("idle"),[te,ne]=(0,ae.useState)(""),[ee,xe]=(0,ae.useState)(!1),[He,Ue]=(0,ae.useState)(0),[Be,Ne]=(0,ae.useState)(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),[wt,bt]=(0,ae.useState)(""),[Qe,re]=(0,ae.useState)(1),[Ke,lt]=(0,ae.useState)(new Set),Oe=(0,ae.useRef)(0),Mt=(0,ae.useRef)(!1),ze=(0,ae.useRef)(new Map),ft=(0,ae.useRef)(new Map),Zr=(0,ae.useRef)(new Map),it=(0,ae.useRef)(new Map),[Ot,Al]=(0,ae.useState)(null),[Ii,wo]=(0,ae.useState)(!1),[cn,Ui]=(0,ae.useState)(null),[Ma,Ia]=(0,ae.useState)(""),[$i,Gn]=(0,ae.useState)(!1),[er,Cr]=(0,ae.useState)(0),[tr,Bl]=(0,ae.useState)(0),Nl=(0,ae.useRef)(""),[xo,Ua]=(0,ae.useState)(),bn=(0,ae.useRef)(0),Zn=(0,ae.useRef)(!1),Lr=(0,ae.useRef)(null),xt=(0,ae.useRef)(""),Pe=`${u}:${l}:${R}`,[$a,Eo]=(0,ae.useState)(!1),[fr,Yn]=(0,ae.useState)(l),[ea,ta]=(0,ae.useState)([]),[zt,dn]=(0,ae.useState)("ready"),[ra,Sr]=(0,ae.useState)(""),[_l,kn]=(0,ae.useState)(null),Kt=(0,ae.useRef)(!1),pt=(0,ae.useRef)(!0),ht=(0,ae.useRef)(null),Fr=(C,Q)=>JSON.stringify([C,[...Q].sort()]),[jl,Co]=(0,ae.useState)("");(0,ae.useEffect)(()=>(pt.current=!0,()=>{pt.current=!1}),[]);let na=$a&&(O==null?void 0:O.month)===fr&&jl===fr,Rl=(0,ae.useMemo)(()=>o.map(C=>{let Q=na?O==null?void 0:O.buildings.find(oe=>oe.building===C):void 0,Y=Q==null?void 0:Q.review,le=na?!Q||Q.status==="not_started"||!Y||Y.status==="not_started"?"missing":Y.status==="completed"&&Q.status==="completed"?"completed":"open":void 0;return{building:C,status:le,disabled:le!=="open",progress:Q&&Y&&le==="open"?`抽盘 ${Q.confirmed}/${Q.total} · 核盘 ${Y.confirmed}/${Y.total}`:void 0}}),[o,na,O,fr]),Mr=Rl.filter(C=>!C.disabled);(0,ae.useEffect)(()=>{if($a&&zt==="done"||!$a||Kt.current)return;let C=!1;return Yn(l),Co(""),dn("ready"),Sr(""),kn(null),ta([]),iu(l).then(Q=>{C||(ft.current.set(l,Q),H(Q),Co(l))}).catch(Q=>{C||Sr(`盘点范围读取失败，请重试：${Zt(Q)}`)}),()=>{C=!0}},[$a,l]);let Ae=(cn==null?void 0:cn.key)===Pe&&cn.version===(D==null?void 0:D.version)?cn.status:null,aa=(0,ae.useMemo)(()=>{var C;return new Map((C=Ae==null?void 0:Ae.lineStates)==null?void 0:C.map(Q=>[Q[0],Q]))},[Ae]),yn=Ae?Ae.pending+Ae.syncing+Ae.success+Ae.error:0,Yr=Ni(D),pr=JSON.stringify([y.accountId,Yr,Pe]),gt=!J&&!!D&&(D.browseStatus||D.status)==="open"&&D.month===l&&D.building===R&&D.scope===u&&l===su()&&(D.lines.some(C=>C.status==="draft")||!!((ia=D.browseLines)!=null&&ia.some(C=>C.status==="draft"))),At=gt&&(xo==null?void 0:xo.key)===pr?xo:void 0,hr=(0,ae.useMemo)(()=>{var Y,le;if(!D||!((Y=At==null?void 0:At.value)!=null&&Y.rows.length))return D;let C=new Map(At.value.rows.map(oe=>[oe.recordId,oe])),Q=oe=>{let ue=C.get(oe.inventory.recordId);return oe.status==="draft"&&ue&&ue.stockFingerprint===oe.stockFingerprint&&Number.isFinite(ue.quantity)&&ue.quantity>=0&&ue.quantity!==oe.inventory.quantity?{...oe,inventory:{...oe.inventory,quantity:ue.quantity}}:oe};return{...D,lines:D.lines.map(Q),browseLines:(le=D.browseLines)==null?void 0:le.map(Q)}},[D,At==null?void 0:At.value]);xt.current=Pe,(0,ae.useEffect)(()=>T(null),[Pe]),(0,ae.useEffect)(()=>{if(!gt)return;let C=new AbortController,Q=!1;async function Y(){if(Q||C.signal.aborted||document.visibilityState==="hidden")return;Q=!0;let oe=Nl.current===pr;Nl.current="";try{let ue=await wE(l,R,u,C.signal,oe);C.signal.aborted||Ua({key:pr,value:ue,unavailable:!1})}catch{C.signal.aborted||Ua(ue=>({key:pr,value:(ue==null?void 0:ue.key)===pr?ue.value:null,unavailable:!0}))}finally{Q=!1}}Y();let le=setInterval(()=>void Y(),3e4);return document.addEventListener("visibilitychange",Y),()=>{C.abort(),clearInterval(le),document.removeEventListener("visibilitychange",Y)}},[gt,pr,tr,l,R,u]),(0,ae.useEffect)(()=>{let C=!1,Q,Y=Date.now();if(Ia(""),J||!D||D.month!==l||D.building!==R||D.scope!==u||l<"2026-10")return;let le=D.version;async function oe(){try{let ue=await AE(l,R,u);if(C)return;Ui({key:Pe,version:le,status:ue}),Ia("");let Ze=Date.now()-Y,Ct=ue.pending+ue.syncing>0;if(ue.workerEnabled!==!1&&(Ct||Ze<12e4&&ue.error>0)){let Jt=Ct&&Date.now()<bn.current?250:Ct&&Ze<12e3?1200:Ze<12e4?5e3:3e4;Q=setTimeout(()=>void oe(),Jt)}}catch(ue){if(C)return;Ia(Zt(ue)),Date.now()-Y<12e4&&(Q=setTimeout(()=>void oe(),5e3))}}return oe(),()=>{C=!0,Q&&clearTimeout(Q)}},[l,R,u,D==null?void 0:D.month,D==null?void 0:D.building,D==null?void 0:D.scope,D==null?void 0:D.version,er,J]);async function wn(){var Q;if(J||!we||!D||!(Ae!=null&&Ae.error)||Ae.workerEnabled===!1||Zn.current)return;Zn.current=!0;let C=Pe;((Q=Lr.current)==null?void 0:Q.key)!==C&&(Lr.current={key:C,id:fo()}),Gn(!0),Ia("");try{let Y=await BE({month:l,building:R,scope:u,clientMutationId:Lr.current.id});Lr.current=null,xt.current===C&&(bn.current=Date.now()+3e3,Ui({key:C,version:D.version,status:Y}),Cr(le=>le+1))}catch(Y){xt.current===C&&Ia(Zt(Y))}finally{Gn(!1),Zn.current=!1}}let en=u==="review"?"库存核盘":"重点抽盘",rr=l===su(),xn=(0,ae.useCallback)(async(C=!1)=>{var le;let Q=++Oe.current;C&&(Ue(oe=>oe+1),Cr(oe=>oe+1),Bl(oe=>oe+1)),pe("");let Y=`${u}:${l}:${R}`;if(!C&&ze.current.get(Y)){se(ze.current.get(Y)),H(ft.current.get(l)||null),E(((le=ft.current.get(l))==null?void 0:le.generation)||null),De("ready");return}ze.current.get(Y)||(se(null),De("loading"));try{let[oe,ue]=await Promise.all([Cu(l,R,u),iu(l)]);if(Q!==Oe.current)return;let Ze=ze.current.get(Y),Ct=xg(oe,Ze);ze.current.set(Y,Ct),ft.current.set(l,ue),se(Ct),H(ue),E(ue.generation||null),xe(!1),De("ready")}catch(oe){Q===Oe.current&&(pe(Zt(oe)),De("error"))}},[l,R,u]);(0,ae.useEffect)(()=>(xn(),()=>{Oe.current++}),[xn]),(0,ae.useEffect)(()=>{re(1),bt(""),Ne(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),Al(null),wo(!1)},[u,l,R,b]),(0,ae.useEffect)(()=>{ne(""),W("idle"),xe(!1)},[l]),(0,ae.useEffect)(()=>{if(!G||G.month!==l||ee||!(G.status==="queued"||G.status==="running"||G.status==="error"&&G.retryAt))return;let C=!1,Q,Y=Oe.current,le=Date.now()+12e4,oe=async()=>{try{let ue=await iu(l);if(C||Y!==Oe.current)return;if(ft.current.set(l,ue),H(ue),ne(""),!ze.current.get(Pe)&&ue.buildings.some(Ct=>{var Jt;return Ct.building===R&&(u==="review"?(Jt=Ct.review)==null?void 0:Jt.status:Ct.status)!=="not_started"})){let Ct=await Cu(l,R,u);if(C||Y!==Oe.current)return;let Jt=xg(Ct,ze.current.get(Pe));ze.current.set(Pe,Jt),se(Jt),De("ready")}E(ue.generation||null);let Ze=ue.generation;if(!Ze||!(Ze.status==="queued"||Ze.status==="running"||Ze.status==="error"&&Ze.retryAt))return;if(Date.now()>=le){xe(!0);return}Q=setTimeout(()=>void oe(),2e3)}catch(ue){!C&&Y===Oe.current&&(ne(`生成状态读取失败：${Zt(ue)}`),xe(!0))}};return Q=setTimeout(()=>void oe(),500),()=>{C=!0,clearTimeout(Q)}},[G==null?void 0:G.id,G==null?void 0:G.status,G==null?void 0:G.retryAt,l,R,Pe,u,ee,He]);let Ol=(0,ae.useCallback)(C=>{let Q=C.toLocaleLowerCase(),Y=Zr.current.get(Q);if(!Y){Y=yE(C),Zr.current.set(Q,Y);let le=Y;le.finally(()=>{Zr.current.get(Q)===le&&Zr.current.delete(Q)}).catch(()=>{}),Zr.current.size>100&&Zr.current.delete(Zr.current.keys().next().value)}return Y},[]),$u=(0,ae.useCallback)((C,Q)=>{let Y=ze.current.get(Pe);if(!Y||Ni(Y)!==Yr)return;pe(oe=>oe==="仍有未确认条目"?"":oe);let le={...Y,version:Math.max(Y.version,Q),lines:Y.lines.map(oe=>oe.inventory.recordId!==C.inventory.recordId||oe.inventory.building!==C.inventory.building||oe.inventory.specialty!==C.inventory.specialty?oe:oe.version>C.version?vu(oe,C):vu(C,oe))};ze.current.set(Pe,le),xt.current===Pe&&(C.status==="confirmed"&&(bn.current=Date.now()+3e3),C.status==="draft"&&Y.lines.some(oe=>oe.inventory.recordId===C.inventory.recordId&&oe.stockFingerprint!==C.stockFingerprint)&&Bl(oe=>oe+1),se(le))},[Pe,Yr]),So=(0,ae.useCallback)((C,Q)=>{let Y=`${C.scope}:${C.month}:${C.building}`,le=ze.current.get(Y);if(Y!==Pe||!le||Ni(le)!==Yr)return;let oe={...le,lines:le.lines.map(ue=>{var Ze;return ue.inventory.recordId===C.recordId&&!((Ze=ue.photos)!=null&&Ze.some(Ct=>Ct.id===Q.id))?{...ue,photos:[...ue.photos||[],Q]}:ue})};ze.current.set(Y,oe),xt.current===Y&&se(oe)},[Pe,Yr]),Fo=(0,ae.useCallback)((C,Q)=>lt(Y=>{let le=new Set(Y);return Q?le.add(C):le.delete(C),le}),[]),Ir=(0,ae.useMemo)(()=>({filter:Be,search:wt}),[Be,wt]),It=(0,ae.useDeferredValue)(Ir),qa=It!==Ir,nr=(0,ae.useMemo)(()=>[...(hr==null?void 0:hr.lines)||[],...(hr==null?void 0:hr.browseLines)||[]].filter(C=>x(C.inventory.specialty)),[hr,x]),Va=(0,ae.useMemo)(()=>nr.filter(C=>C.status==="confirmed").length,[nr]),zl=(0,ae.useMemo)(()=>nr.filter(j0).length,[nr]),Dr=(0,ae.useMemo)(()=>Ky(nr,It.filter,It.search),[nr,It]),Do=(0,ae.useMemo)(()=>{if(u!=="review"||!hr)return[];let C=new Set(Dr);return hr.lines.filter(Q=>Q.status==="draft"&&C.has(Q))},[u,hr,Dr]),ar=u==="review"&&(((Ur=D==null?void 0:D.bulkTask)==null?void 0:Ur.status)==="queued"||((_o=D==null?void 0:D.bulkTask)==null?void 0:_o.status)==="running"||v instanceof ir&&!!v.readTask(`bulk:${Pe}`)),Pl=(0,ae.useMemo)(()=>{var Y;let C=(Y=D==null?void 0:D.latestBulk)==null?void 0:Y.recordIds;if(ie||!(C!=null&&C.length))return ie;let Q=new Set(nr.map(le=>le.inventory.recordId));return C.every(le=>Q.has(le))},[ie,D==null?void 0:D.latestBulk,nr]),Ao=Math.max(1,Math.ceil(Dr.length/y0)),tn=Math.min(Qe,Ao),En=(0,ae.useMemo)(()=>Wy(Dr),[Dr]),qi=(0,ae.useMemo)(()=>Hy(En,tn,y0),[En,tn]),Vi=(D==null?void 0:D.lines.filter(C=>C.status==="confirmed").length)||0,Cn=C=>{let Q=it.current.get(C);return Q||(Q=fo(),it.current.set(C,Q)),Q};async function qu(){if(!(!A||Mt.current||!rr)){Mt.current=!0,W("submitting"),ne("");try{let C=await EE({month:l,clientMutationId:Cn(`generate:${l}`)});if(it.current.delete(`generate:${l}`),W("idle"),xt.current!==Pe)return;E(C),xe(!1),(C.status==="success"||C.status==="error"&&!C.retryAt)&&await xn(!0)}catch(C){if(xt.current!==Pe){W("idle");return}ne(`生成请求未确认，请刷新状态或重试：${Zt(C)}`),W("error")}finally{Mt.current=!1}}}function Wi(C,Q){if(Kt.current||fr!==l||!rr||!A||zt==="done")return;let Y=Q?[...new Set([...ea,C])].filter(oe=>Mr.some(ue=>ue.building===oe)):ea.filter(oe=>oe!==C),le=o.filter(oe=>Y.includes(oe));ta(le),ht.current&&Fr(fr,ht.current.buildings)!==Fr(l,le)&&(dn("ready"),Sr(""),kn(null))}async function Hi(){if(!rr||!A||l!==su()||Kt.current||zt==="submitting"||zt==="done"||!na||!O||O.month!==l)return;let C=o.filter(oe=>ea.includes(oe)&&Mr.some(ue=>ue.building===oe));if(!C.length)return;let Q=Fr(l,C),Y=ht.current,le=Y&&Fr(Y.month,Y.buildings)===Q?Y:{month:l,buildings:C,clientMutationId:fo()};ht.current=le,Kt.current=!0,dn("submitting"),Sr(""),kn(null);try{let oe=await SE(le),ue=new Map(oe.results.map(Ze=>[Ze.building,Ze]));if(ue.size!==oe.results.length||C.some(Ze=>!ue.has(Ze)))throw new Error("返回的楼栋与本次选择不一致");if(!pt.current)return;ht.current=null,kn(oe.results),ta([]),dn("done")}catch(oe){if(!pt.current)return;let ue=CE(oe);Sr(ue?"请求超时，发送结果未确认。对相同楼栋重试会沿用本次请求编号。":`发送结果未确认或请求失败：${Zt(oe)}`),dn("error")}finally{Kt.current=!1}}let Tl=!!Mr.length&&Mr.every(C=>ea.includes(C.building)),Ll=o.filter(C=>ea.includes(C)),Qi=!!ht.current&&Fr(ht.current.month,ht.current.buildings)!==Fr(l,Ll),Bo=rr&&A&&l===su()&&na&&(O==null?void 0:O.month)===l&&Ll.length>0;async function rn(){if(!(!X||!D||Mt.current||Ke.size)){if(Vi!==D.lines.length){Ne("pending"),bt(""),re(1),pe("仍有未确认条目");return}Mt.current=!0,De("submitting"),pe("");try{let C=await _E({scope:u,month:l,building:R,expectedVersion:D.version,clientMutationId:Cn(`finish:${Pe}:${D.version}`)}),Q={...D,...C};ze.current.set(Pe,Q),xt.current===Pe&&(se(Q),De("ready"))}catch(C){xt.current===Pe&&(pe(Zt(C)),De("error"))}finally{Mt.current=!1}}}let Et=Ke.size>0||ge==="submitting"||L==="submitting",No=co(y,"export",(D==null?void 0:D.lines)||[]),Sn=!!(D&&D.month===l&&D.building===R&&D.scope===u&&D.lines.length&&o.includes(R)&&co(y,"read",D.lines)&&No);async function oa(){if(!Sn||!D||ye.current||Et||ge==="loading")return;ye.current=!0,q(!0),T(null);let C=Pe;try{let[Q,{downloadStocktakeExport:Y}]=await Promise.all([xE(l,R,u),my(()=>import("./part-v2-B_Qckwhs.js"),__vite__mapDeps([0,1,2]))]);if(!Ce.current||xt.current!==C)return;if(!Q||Q.month!==l||Q.building!==R||Q.scope!==u)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let le=Y(Q);T({error:!1,text:`已生成 ${R}${en}表格，共 ${le} 条记录`})}catch(Q){Ce.current&&xt.current===C&&T({error:!0,text:`导出失败：${Zt(Q)}`})}finally{ye.current=!1,Ce.current&&q(!1)}}let la=(G==null?void 0:G.month)===l&&(G.status==="queued"||G.status==="running"),Fn=(G==null?void 0:G.month)===l?G.buildings.filter(C=>C.status==="error")||[]:[],Ml=(0,ae.useMemo)(()=>{if(!D)return null;let C=D.createdAt;D.completedAt&&D.completedAt>C&&(C=D.completedAt);for(let Q of[D.lines,D.browseLines??[]])for(let Y of Q)Y.updatedAt>C&&(C=Y.updatedAt);return C},[D]);return(0,P.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,P.jsx)(bE,{title:en,updatedAt:Ml?new Date(Ml).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,P.jsxs)(Te,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:Et,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,P.jsx)(_2,{className:"h-4 w-4"}),"返回工作台"]})}),(0,P.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[y.stocktakeImpersonating&&(0,P.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"代登录 · 只读"}),m==="unverified-ledger"&&(0,P.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,P.jsxs)(Rv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,P.jsxs)(Ov,{className:"stocktake-command border-b border-blue-100",children:[(0,P.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map(C=>(0,P.jsx)(Te,{variant:u===C?"secondary":"ghost","aria-current":u===C?"page":void 0,disabled:Et,onClick:()=>{C!==u&&(se(null),De("loading"),d(C))},children:C==="sample"?"重点抽盘":"库存核盘"},C))}),(0,P.jsxs)("div",{className:"stocktake-title",children:[(0,P.jsxs)("div",{className:"stocktake-title-left",children:[(0,P.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,P.jsx)(mf,{className:"h-5 w-5 text-blue-600"}),en,"清单"]}),!!nr.length&&Va===nr.length&&(0,P.jsx)(Bi,{variant:"secondary",children:"已完成"})]}),(0,P.jsxs)("div",{className:"stocktake-command-actions",children:[(0,P.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["专业",(0,P.jsxs)("select",{"aria-label":"盘点专业",value:N,disabled:Et,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:C=>{I(C.target.value),re(1)},children:[!!k.length&&(0,P.jsxs)("option",{value:"own",children:["本专业（",k.join("、"),"）及未填专业"]}),(0,P.jsx)("option",{value:"all",children:"全部专业"}),zi.map(C=>(0,P.jsx)("option",{value:C,children:C},C)),(0,P.jsx)("option",{value:"unassigned",children:"未填专业"})]})]}),No&&(0,P.jsxs)(Te,{variant:"outline",size:"sm",disabled:!Sn||Se||Et||ge==="loading",onClick:()=>void oa(),title:"导出当前楼栋有导出权限的全部记录",children:[Se?(0,P.jsx)(Ra,{className:"h-4 w-4 animate-spin"}):(0,P.jsx)(I2,{className:"h-4 w-4"}),Se?"导出中…":`导出${R}${k.length?"本专业":"全部"}记录`]}),(0,P.jsx)(VE,{label:"盘点月份",month:l,disabled:Et,onChange:C=>{i(C),re(1),Ne("all")}}),(0,P.jsxs)(Te,{variant:"outline",size:"sm",disabled:Et||ge==="loading",onClick:()=>{Cr(C=>C+1),gt&&(Nl.current=pr,Bl(C=>C+1)),xn(!0)},"aria-label":"刷新盘点状态",children:[(0,P.jsx)(J2,{className:"h-4 w-4"}),"刷新"]}),rr&&A&&(0,P.jsxs)(Te,{size:"sm",disabled:Et||la||ge==="loading",onClick:()=>void qu(),children:[(0,P.jsx)(H2,{className:"h-4 w-4"}),L==="submitting"?"提交中…":la?"生成中":"生成本月清单"]}),rr&&A&&(0,P.jsxs)(Te,{size:"sm",variant:"outline",disabled:Et||ge==="loading",onClick:()=>{Yn(l),ta([]),dn("ready"),Sr(""),kn(null),Eo(!0)},children:[(0,P.jsx)(R2,{className:"h-4 w-4"}),"发送盘点通知"]})]})]}),(0,P.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:o.map(C=>{var Jt;let Q=ze.current.get(`${u}:${l}:${C}`),Y=(O==null?void 0:O.month)===l?O.buildings.find(Ar=>Ar.building===C):null,le=u==="review"?Y==null?void 0:Y.review:Y,oe=Q&&[...Q.lines,...Q.browseLines||[]].filter(Ar=>x(Ar.inventory.specialty)),ue=(Jt=le==null?void 0:le.professionCounts)==null?void 0:Jt.filter(Ar=>x(Ar.specialty)),Ze=(oe==null?void 0:oe.length)??(ue==null?void 0:ue.reduce((Ar,Wa)=>Ar+Wa.total,0))??(N==="all"?le==null?void 0:le.total:void 0),Ct=(oe==null?void 0:oe.filter(Ar=>Ar.status==="confirmed").length)??(ue==null?void 0:ue.reduce((Ar,Wa)=>Ar+Wa.confirmed,0))??(le==null?void 0:le.confirmed)??0;return(0,P.jsxs)(Te,{disabled:Et,"aria-pressed":C===R,variant:"ghost",onClick:()=>{h(C),re(1),Ne("all")},children:[C,(0,P.jsx)("span",{children:(le==null?void 0:le.status)==="not_started"&&!Q?"未生成":Ze===void 0?"—":`${Ct}/${Ze}`})]},C)})})]}),(L==="submitting"||la||Fn.length>0||te||(G==null?void 0:G.month)===l&&G.status==="success")&&(0,P.jsxs)("div",{className:`stocktake-generation ${Fn.length||te?"stocktake-generation-error":""}`,role:Fn.length||te?"alert":"status",children:[L==="submitting"?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ra,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):te?(0,P.jsx)("span",{children:te}):la?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ra,{className:`h-4 w-4 ${ee?"":"animate-spin"}`}),(0,P.jsx)("span",{children:ee?"后台仍在生成，可离开页面":`正在生成 · ${(G==null?void 0:G.buildings.filter(C=>C.status==="done").length)||0}/${(G==null?void 0:G.buildings.length)||0} 栋`})]}):Fn.length?(0,P.jsxs)("span",{children:[$y(Fn),G!=null&&G.retryAt?" · 将自动重试":""]}):(0,P.jsx)("span",{children:"本月清单已生成"}),ee&&(0,P.jsx)(Te,{size:"sm",variant:"outline",onClick:()=>void xn(!0),children:"查看进度"})]}),V&&(0,P.jsx)("div",{className:V.error?"stocktake-error":"stocktake-generation",role:V.error?"alert":"status",children:V.text}),Z&&(0,P.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,P.jsx)("span",{children:Z}),(0,P.jsx)(Te,{size:"sm",variant:"outline",disabled:Et,onClick:()=>void xn(!0),children:"重新加载"})]}),ge==="loading"&&(0,P.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,P.jsx)(Ra,{className:"animate-spin"}),"加载中"]}),ge!=="loading"&&!D&&ge!=="error"&&(0,P.jsxs)("div",{className:"stocktake-empty",children:[(0,P.jsx)(mf,{className:"h-7 w-7 text-slate-300"}),(0,P.jsxs)("span",{children:[R," ·"," ",la?"清单生成中":rr?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),D&&D.scope===u&&D.month===l&&D.building===R&&(0,P.jsxs)("section",{"aria-busy":qa,className:"stocktake-list",children:[D.bulkTask&&(0,P.jsx)("div",{className:"stocktake-generation",role:D.bulkTask.status==="error"?"alert":"status",children:D.bulkTask.status==="error"?D.bulkTask.error:"批量确认处理中，草稿已保留"}),!J&&(Ma||yn>0)&&(0,P.jsxs)("div",{className:"stocktake-generation",role:Ma||Ae!=null&&Ae.error?"alert":"status",children:[(0,P.jsx)("span",{children:(Ae==null?void 0:Ae.workerEnabled)===!1?"飞书结果同步未启用":Ma||(Ae!=null&&Ae.error?`飞书同步失败 ${Ae.error} 项 · ${Ae.message}`:Ae&&Ae.pending+Ae.syncing>0?`飞书同步中 · 已同步 ${Ae.success}/${yn}`:"飞书已同步")}),we&&(Ae==null?void 0:Ae.workerEnabled)!==!1&&!!(Ae!=null&&Ae.error)&&(0,P.jsx)(Te,{size:"sm",variant:"outline",disabled:$i||!we,onClick:()=>void wn(),children:$i?"提交中…":"重试同步"}),Ma&&!(Ae!=null&&Ae.error)&&(0,P.jsx)(Te,{size:"sm",variant:"outline",onClick:()=>Cr(C=>C+1),children:"重新查询同步状态"})]}),(0,P.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,P.jsxs)("div",{className:"stocktake-list-title",children:[R,en,"清单",(0,P.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,P.jsx)("b",{children:Va})," / ",nr.length]}),(0,P.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,P.jsx)("b",{children:nr.length-Va})]}),(0,P.jsxs)("span",{className:`stocktake-progress ${zl?"stocktake-difference":""}`,children:["差异 ",(0,P.jsx)("b",{children:zl})]}),qa&&(0,P.jsx)(Ra,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,P.jsxs)("div",{className:"stocktake-toolbar",children:[(0,P.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([C,Q])=>(0,P.jsx)(Te,{size:"sm",variant:Be===C?"secondary":"ghost","aria-pressed":Be===C,onClick:()=>{Ne(C),re(1)},children:Q},C))}),u==="review"&&X&&rr&&(ar||D.status==="open"&&(ie||Do.length>0))&&(0,P.jsx)(Te,{size:"sm",disabled:Et||ge==="loading"||qa||!ar&&!Do.length,onClick:()=>Al(Do),children:ar?"查看处理结果":k.length?"一键确认本专业":"一键确认"}),u==="review"&&fe&&Pl&&rr&&((Dn=D.latestBulk)==null?void 0:Dn.status)==="confirmed"&&(0,P.jsx)(Te,{size:"sm",variant:"outline",disabled:Et,onClick:()=>wo(!0),children:"一键撤销"}),(0,P.jsxs)("div",{className:"stocktake-search",children:[(0,P.jsx)(Y2,{"aria-hidden":"true"}),(0,P.jsx)(kl,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位等",title:"可按名称、类别号、规格、品牌、库位、专业、确认人或工号组合搜索，关键词用空格分隔",value:wt,onChange:C=>{bt(C.target.value),re(1)}})]})]}),(Be!=="all"||wt.trim())&&(0,P.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,P.jsx)("span",{role:"status",children:qa?"筛选中…":`筛选结果 ${Dr.length} / ${nr.length} 项`}),(0,P.jsx)(Te,{size:"sm",variant:"ghost",onClick:()=>{bt(""),Ne("all"),re(1)},children:"清除搜索和状态筛选"})]})]}),D.shortfall>0&&(0,P.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",D.shortfall," 项，近期已盘条目未重复抽取。"]}),rr&&D.status!=="completed"&&vo(y,"update")&&(0,P.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(At==null?void 0:At.unavailable)&&(0,P.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"台账暂未更新，显示最近可用的数量。"}),!(At!=null&&At.unavailable)&&!!((nn=At==null?void 0:At.value)!=null&&nn.unavailable)&&(0,P.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[At.value.unavailable," 项暂未取得可用的剩余库存，请核对库存条目或单位。"]}),(0,P.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,P.jsx)("span",{children:"物品 / 类别号"}),(0,P.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,P.jsx)("span",{children:"来源"}),(0,P.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,P.jsx)("span",{children:"实盘数量"}),(0,P.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,P.jsx)("span",{children:"确认人"}),(0,P.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),qi.map(C=>(0,P.jsxs)("section",{"aria-label":`${C.name}盘点分组`,children:[(0,P.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,P.jsx)("span",{children:C.name}),(0,P.jsxs)("small",{children:["已盘 ",C.confirmed," / ",C.total]})]}),C.lines.map(Q=>{let Y=aa.get(Q.inventory.recordId);return(0,P.jsx)(qE,{line:Q,scope:u,month:l,syncState:(Y==null?void 0:Y[1])===Q.version?Y[2]:void 0,syncWorkerEnabled:(Ae==null?void 0:Ae.workerEnabled)!==!1&&!J,readOnly:!rr||D.status==="completed"||!!(D.bulkTask&&["queued","running"].includes(D.bulkTask.status))||ge==="submitting",searchPeople:Ol,onSaved:$u,onPhotoSaved:So,onBusy:Fo,drafts:v},`${u}:${D.month}:${D.building}:${Q.inventory.recordId}:${Q.inventory.unit}:${Q.lastUndoneAt||""}`)})]},C.name)),!Dr.length&&(0,P.jsx)("div",{className:"stocktake-empty",children:D.lines.length||(jo=D.browseLines)!=null&&jo.length?"当前筛选下没有匹配条目":"本楼本月无盘点条目"}),(0,P.jsxs)("div",{className:"stocktake-footer",children:[(0,P.jsxs)("span",{children:["第 ",tn," / ",Ao," 页 · 共 ",Dr.length," 项"]}),(0,P.jsxs)("div",{children:[(0,P.jsx)(Te,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:tn<=1||Et,onClick:()=>re(tn-1),children:(0,P.jsx)(Nv,{})}),(0,P.jsx)(Te,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:tn>=Ao||Et,onClick:()=>re(tn+1),children:(0,P.jsx)(_v,{})}),X&&ie&&(0,P.jsx)(Te,{disabled:!rr||Et||D.status==="completed",onClick:()=>void rn(),children:D.status==="completed"?"已完成":ge==="submitting"?"保存中…":k.length?"完成本专业盘点":"完成本楼盘点"})]})]})]})]})]}),u==="review"&&(D==null?void 0:D.scope)===u&&D.month===l&&D.building===R&&(0,P.jsx)(WE,{open:Ot!==null,onOpenChange:C=>{C||Al(null)},sheet:hr||D,pending:Ot??[],currentMatches:Do,profession:N,search:It.search.trim(),drafts:v,searchPeople:Ol,onSubmitting:C=>{xt.current===Pe&&De(C?"submitting":"ready")},onAccepted:C=>{let Q={...D,bulkTask:C};ze.current.set(Pe,Q),xt.current===Pe&&se(Q)},onSaved:C=>{let Q={...C,browseLines:C.browseLines??D.browseLines,browseStatus:C.browseStatus??D.browseStatus};ze.current.set(Pe,Q),xt.current===Pe&&(bn.current=Date.now()+3e3,se(Q),pe(""))}},Pe),$a&&rr&&A&&(0,P.jsx)(Lu,{open:!0,onOpenChange:C=>{!C&&!Kt.current&&Eo(!1)},children:(0,P.jsxs)(Mu,{className:"max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white",children:[(0,P.jsx)(Iu,{className:"break-words",children:"发送盘点通知"}),(0,P.jsxs)(Uu,{className:"text-sm text-slate-600",children:["选择 ",fr," 的已授权楼栋，向所选楼栋的",(0,P.jsx)("strong",{children:"库房责任人"}),"发送盘点通知。"]}),na?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsxs)("div",{className:"flex flex-wrap items-center justify-between gap-2 text-sm",children:[(0,P.jsxs)("label",{className:"flex items-center gap-2",children:[(0,P.jsx)("input",{type:"checkbox",checked:Tl,disabled:!Mr.length||zt==="submitting"||zt==="done",onChange:C=>{if(Kt.current||zt==="done")return;let Q=C.target.checked?Mr.map(le=>le.building):[],Y=o.filter(le=>Q.includes(le));ta(Y),Qi&&(dn("ready"),Sr(""),kn(null))}}),"全选可通知楼栋"]}),(0,P.jsxs)("span",{role:"status",children:["已选 ",Ll.length," 栋"]})]}),(0,P.jsx)("div",{className:"max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100",children:Rl.map(C=>{let Q=C.status==="open"?"未完成":C.status==="completed"?"两项均已完成":C.status==="missing"?"尚未生成完整清单":"正在读取盘点状态";return(0,P.jsxs)("div",{className:"flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0",children:[(0,P.jsx)("input",{type:"checkbox","aria-label":`选择${C.building}`,checked:ea.includes(C.building),disabled:C.disabled||zt==="submitting"||zt==="done",onChange:Y=>Wi(C.building,Y.target.checked)}),(0,P.jsxs)("span",{className:"min-w-0 flex-1 break-words text-sm",children:[(0,P.jsx)("strong",{className:"mr-2",children:C.building}),(0,P.jsxs)("span",{className:"text-slate-600",children:[Q,C.progress?` · ${C.progress}`:""]})]})]},C.building)})}),zt==="done"&&_l&&(0,P.jsxs)("div",{role:"status",className:"rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm",children:[(0,P.jsx)("p",{className:"mb-2 font-medium",children:"本次实际发送结果（按楼栋）"}),(0,P.jsx)("ul",{className:"space-y-1",children:_l.map(C=>(0,P.jsxs)("li",{className:"break-words",children:[(0,P.jsx)("strong",{children:C.building}),"：",KE(C)]},C.building))})]}),ra&&(0,P.jsx)("p",{role:"alert",className:"break-words text-sm text-red-600",children:ra})]}):(0,P.jsx)("div",{role:"status",className:"flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm",children:ra?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)("span",{role:"alert",className:"break-words",children:ra}),(0,P.jsx)(Te,{size:"sm",variant:"outline",onClick:()=>{if((O==null?void 0:O.month)!==fr)return;Sr(""),Co("");let C=fr;iu(C).then(Q=>{!pt.current||fr!==C||(ft.current.set(C,Q),H(Q),Co(C))}).catch(Q=>{pt.current&&fr===C&&Sr(`盘点范围读取失败，请重试：${Zt(Q)}`)})},children:"重试读取"})]}):(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ra,{className:"h-4 w-4 animate-spin"}),"正在读取楼栋盘点范围…"]})}),(0,P.jsxs)(Lf,{className:"flex flex-wrap gap-2",children:[(0,P.jsx)(Te,{variant:"outline",disabled:zt==="submitting",onClick:()=>Eo(!1),children:zt==="done"?"关闭":"取消"}),zt!=="done"&&(0,P.jsx)(Te,{disabled:!Bo||zt==="submitting"||Et,onClick:()=>void Hi(),children:zt==="submitting"?"发送中…":zt==="error"&&ht.current&&!Qi?"使用相同楼栋重试":"发送通知"})]})]})}),u==="review"&&(D==null?void 0:D.scope)===u&&D.month===l&&D.building===R&&(0,P.jsx)(HE,{open:Ii,onOpenChange:wo,sheet:D,onSubmitting:C=>{xt.current===Pe&&De(C?"submitting":"ready")},onSaved:C=>{let Q={...C,browseLines:C.browseLines??D.browseLines,browseStatus:C.browseStatus??D.browseStatus},Y=new Set(D.lines.filter(le=>le.status==="confirmed").map(le=>le.inventory.recordId));Q.lines.filter(le=>le.status==="draft"&&Y.has(le.inventory.recordId)).forEach(le=>v.delete(`review:${l}:${R}:${le.inventory.recordId}`)),ze.current.set(Pe,Q),xt.current===Pe&&(se(Q),pe(""))}},`undo:${Pe}`)]})}var XE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
  .lh-stocktake .stocktake-command-actions > button[aria-label='刷新盘点状态'] {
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
`,ct=ce(vt(),1);function GE(r,o){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(f=>!R0.includes(f)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let i=[...new Set(r.allowedBuildings)];if(!vo(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!i.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:u,readOnlyReason:d}=r;return{principal:{...l,stocktakeReadOnly:o||u!=="active"&&u!=="fixture"||d==="unverified-ledger",stocktakeImpersonating:o},allowedBuildings:i,mode:u,readOnlyReason:d,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:u==="readonly"&&r.canImportHistory===!0}}function ZE({canImport:r,reload:o}){let[l,i]=(0,Yt.useState)(null),[u,d]=(0,Yt.useState)(""),[f,h]=(0,Yt.useState)(!1),b=(0,Yt.useRef)(null);(0,Yt.useEffect)(()=>()=>{var m;return(m=b.current)==null?void 0:m.abort()},[]);async function v(){var y;if(!r||!l||b.current)return;let m=new AbortController;b.current=m,h(!0),d("");try{await Xr.post("/api/inventory-management/stocktake/history-snapshot",l,{headers:{"Content-Type":"application/octet-stream"},signal:m.signal,timeout:9e4}),m.signal.aborted||await o(!0)}catch(k){if(m.signal.aborted)return;let N=k==null?void 0:k.response,I=(y=N==null?void 0:N.data)==null?void 0:y.message;d(typeof I=="string"&&I?I:"未能确认上传结果，请刷新状态后重试"),(N==null?void 0:N.status)===403&&await o()}finally{b.current=null,m.signal.aborted||h(!1)}}return(0,ct.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,ct.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,ct.jsxs)(ct.Fragment,{children:[(0,ct.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,ct.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,ct.jsx)(kl,{type:"file",accept:".json,application/json",disabled:f,onChange:m=>{var y;i(((y=m.currentTarget.files)==null?void 0:y[0])??null),d("")}})]}),(0,ct.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,ct.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),u&&(0,ct.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:u}),(0,ct.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,ct.jsx)(Te,{type:"button",size:"sm",disabled:!l||f,onClick:v,children:f?"正在上传…":"上传历史快照"}),(0,ct.jsx)(Te,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void o(),children:"刷新状态"})]})]})}function YE({options:r,session:o}){let[l,i]=(0,Yt.useState)(r.readUrl);(0,Yt.useEffect)(()=>{let x=()=>i(r.readUrl());return window.addEventListener("popstate",x),()=>window.removeEventListener("popstate",x)},[r]);let u=(0,Yt.useMemo)(()=>new URL(l,window.location.origin),[l]),d=u.searchParams.get("scope"),f=d==="review"?"review":"sample",h=u.searchParams.get("month"),b=B0(h),v=u.searchParams.get("building"),m=v&&o.allowedBuildings.includes(v)?v:o.allowedBuildings[0],y=u.searchParams.get("filter"),[k]=(0,Yt.useState)(()=>new ir(o.principal,o.principal.stocktakeReadOnly?null:void 0));(0,Yt.useEffect)(()=>{function x(J){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...k.values()].some(A=>A.dirty)&&(J.preventDefault(),J.returnValue="")}return window.addEventListener("beforeunload",x),()=>window.removeEventListener("beforeunload",x)},[k]);function N(x,J=!1){let A=new URL(r.readUrl(),window.location.origin);A.searchParams.set("scope",f==="sample"?"focus":"review"),A.searchParams.set("month",b),A.searchParams.set("building",m),A.searchParams.delete("filter");for(let[R,O]of Object.entries(x))A.searchParams.set(R,O);r.navigate("/stocktake?"+A.searchParams.toString(),J),i(r.readUrl())}let I=v!==null&&!o.allowedBuildings.includes(v)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==b?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return I?(0,ct.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,ct.jsx)("p",{role:"alert",children:I}),(0,ct.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>N({},!0),children:["打开",b," · ",m,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,ct.jsx)(Cf.Provider,{value:o.principal,children:(0,ct.jsx)(JE,{month:b,scope:f,initialBuilding:m,initialFilter:y,allowedBuildings:o.allowedBuildings,drafts:k,onBack:r.onBack,readOnlyReason:o.readOnlyReason,onBuildingChange:x=>N({building:x}),onMonthChange:x=>N({month:x}),onScopeChange:x=>N({scope:x==="sample"?"focus":"review"})})})}function e7({options:r}){let o=!!r.impersonationId,[l,i]=(0,Yt.useState)(null),[u,d]=(0,Yt.useState)(""),f=(0,Yt.useRef)(null),h=(0,Yt.useCallback)(async(v=!1)=>{var y,k;(y=f.current)==null||y.abort();let m=new AbortController;f.current=m,v&&i(null);try{let{data:N}=await Xr.get("/api/inventory-management/stocktake/session",{signal:m.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(m.signal.aborted)return;let I=GE(N,o);i(I),d("")}catch(N){if(m.signal.aborted)return;i(null);let I=(k=N==null?void 0:N.response)==null?void 0:k.status;d(I===401?"请先登录灯塔":I===403?"当前账号没有库存盘点权限":I===409?"页面登录身份已变化，请刷新后重试":N instanceof Error&&!I&&!("isAxiosError"in N)?N.message:"盘点身份读取失败，请重试")}},[o]);if((0,Yt.useEffect)(()=>{h(!0);let v=()=>{document.visibilityState!=="hidden"&&h()},m=y=>{var k;(k=f.current)==null||k.abort(),i(null),d(y.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",v),window.addEventListener("pageshow",v),document.addEventListener("visibilitychange",v),window.addEventListener("lighthouse-stocktake-access",m),()=>{var y;(y=f.current)==null||y.abort(),window.removeEventListener("focus",v),window.removeEventListener("pageshow",v),document.removeEventListener("visibilitychange",v),window.removeEventListener("lighthouse-stocktake-access",m)}},[h]),(0,Yt.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let v=window.setTimeout(()=>void h(),1200);return()=>window.clearTimeout(v)},[l,h]),!l)return(0,ct.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:u?"alert":"status",children:[u||"正在核对盘点权限…"," ",u&&(0,ct.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void h(!0),children:"重新读取"})]});let b=jE(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,ct.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,ct.jsx)(ZE,{canImport:l.canImportHistory===!0,reload:h},b+l.canImportHistory):(0,ct.jsx)(YE,{options:r,session:l},b)}function t7(r,o){let l=document.createElement("style");l.textContent=XE;let i=document.createElement("div");i.className="lh-stocktake";let u=document.createElement("div");u.className="lh-stocktake",r.append(l,i),document.body.append(u);let d=Xr.interceptors.request.use(h=>(h.headers.set("X-Clipflow-Impersonation",o.impersonationId||""),h)),f=(0,rw.createRoot)(i);return f.render((0,ct.jsx)(Sf.Provider,{value:u,children:(0,ct.jsx)(e7,{options:o})})),()=>{f.unmount(),Xr.interceptors.request.eject(d),u.remove(),l.remove(),i.remove()}}/*! Bundled license information:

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
*/const x7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:t7},Symbol.toStringTag,{value:"Module"}));export{ce as I,n7 as O,Wy as d,x7 as s,vn as x};
