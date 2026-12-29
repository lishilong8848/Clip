const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-DUVcDiK2.js","part-v2-BVGvUqiq.js","res-v2-CiRzgx6G.css"])))=>i.map(i=>d[i]);
import{br as my}from"./part-v2-BVGvUqiq.js";var gy=Object.create,Su=Object.defineProperty,vy=Object.getOwnPropertyDescriptor,by=Object.getOwnPropertyNames,ky=Object.getPrototypeOf,yy=Object.prototype.hasOwnProperty,wy=(r,o,l)=>o in r?Su(r,o,{enumerable:!0,configurable:!0,writable:!0,value:l}):r[o]=l,n7=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(o,l)=>(typeof require<"u"?require:o)[l]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),bn=(r,o)=>()=>(o||r((o={exports:{}}).exports,o),o.exports),xy=(r,o)=>{for(var l in o)Su(r,l,{get:o[l],enumerable:!0})},Ey=(r,o,l,i)=>{if(o&&typeof o=="object"||typeof o=="function")for(let u of by(o))!yy.call(r,u)&&u!==l&&Su(r,u,{get:()=>o[u],enumerable:!(i=vy(o,u))||i.enumerable});return r},ce=(r,o,l)=>(l=r!=null?gy(ky(r)):{},Ey(o||!r||!r.__esModule?Su(l,"default",{value:r,enumerable:!0}):l,r)),Na=(r,o,l)=>wy(r,typeof o!="symbol"?o+"":o,l);function Cy(r){var u;let o=r.trim().replace(/\s+/g," ");if(!o)return"未配置库房";let l=o.split(/\s*[·|｜]\s*/)[0];if(l!==o)return l;let i=o.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return i?i[1]:((u=o.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:u[1])||o}var Sy=["A楼","B楼","C楼","D楼","E楼","H楼"],Fu=["A楼","B楼","C楼","D楼","E楼","H楼","110站"];function w0(r){return r==="building_admin"||r==="professional_engineer"?Fu:r==="inventory_admin"||r==="purchase_applicant"?Sy:null}function Fy(r,o,l){let i=w0(r);return i?i.includes(o)?l===void 0?!0:Array.isArray(l)&&l.length>0&&l.length<=i.length&&l[0]===o&&new Set(l).size===l.length&&l.every(u=>i.includes(u)):!1:l===void 0&&o===null}var Dy=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],x0="/risk-inspection-dashboard/cross",Ay=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:x0,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],gu="/exhaust-valve-map",lf=Ay.map(r=>r.path),mg=new Set([...lf,gu]);function sf(r){return Array.isArray(r)&&r.length<=mg.size&&r.every(o=>typeof o=="string"&&mg.has(o))&&new Set(r).size===r.length}function By(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var Ny="/purchase-inventory-management";function _y(r){return r==="/purchase-inventory-management/apply/new"}var jy=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),gg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),Ry="/monthly-schedule",E0=[Ry,"/today-operations-panorama",x0],Oy="/construction-management",sl="/contract-management",vg="/inventory-management",bg="/operations-tools-management";function C0(r,o){let l=By(o);if(l===gu||l.startsWith(gu+"/"))return!1;if(r==="site_member")return E0.some(d=>l===d||l.startsWith(`${d}/`))||C0("guest",o);if(r==="admin")return!0;if(r==="guest"&&l.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>l===d||l.startsWith(`${d}/`))||l==="/system-configuration"||l.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return gg.has(l)||[...jy].some(d=>l===d||l.startsWith(`${d}/`));if(l===Oy)return r!=="guest";let i=gg.has(l),u=l===Ny||_y(l);return r==="editor"?!(l===sl||l.startsWith(`${sl}/`)):r==="inventory_admin"?i||l===vg||l===bg:r==="building_admin"?i||l===vg||l===bg||l==="/equipment-ledger-management"||l==="/equipment-lifecycle-dashboard"||u||l==="/training-certification-management"||l==="/risk-inspection-dashboard"||l==="/quality-assessment"||l==="/monthly-alarm-overview":r==="purchase_admin"?i||u||l===sl||l.startsWith(`${sl}/`):r==="purchase_applicant"?i||u:r==="duty_editor"?i:r==="supply_chain_admin"?i||u||l===sl||l.startsWith(`${sl}/`):i}function S0(r,o){return r==="site_member"&&(o==null?void 0:o.site_member)===void 0?[...new Set([...S0("guest",o),...E0])]:r==="admin"?[...lf]:((o==null?void 0:o[r])??lf.filter(l=>C0(r,l))).filter(l=>l!==gu)}var ul=["read","export","refresh"],Xr=["read","create","update","delete","export","refresh"],kf=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:Xr},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[...Xr,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[...Xr,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[...Xr,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:ul},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...ul,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:ul},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:ul},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:ul},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[...Xr,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[...Xr,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[...Xr,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:ul},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[...Xr,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:Xr},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:Xr},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:Xr},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[...Xr,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function Ta(r){return kf.find(o=>o.id===r)}function uf(r,o){return r===null||Array.isArray(r)&&r.length>0&&r.length<=o.length&&r.every(l=>typeof l=="string"&&o.includes(l))&&new Set(r).size===r.length}function Du(r){if(!Array.isArray(r)||r.length>100)return!1;let o=new Set;return r.every(l=>{if(!l||typeof l!="object"||Array.isArray(l)||Object.keys(l).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof l.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(l.id)||o.has(l.id)||!["allow","deny"].includes(l.effect))return!1;o.add(l.id);let i=kf.find(u=>u.id===l.module);return!!i&&Array.isArray(l.actions)&&l.actions.length>0&&l.actions.length<=i.actions.length&&l.actions.every(u=>typeof u=="string"&&i.actions.includes(u))&&new Set(l.actions).size===l.actions.length&&uf(l.buildings,Fu)&&uf(l.specialties,Pi)&&(i.scoped||l.buildings===null&&l.specialties===null)})}function La(r){let o=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(l=>typeof l=="string"?l.trim().replace(/^([abcdeh])楼$/i,(i,u)=>`${u.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return o.length&&o.every(l=>Fu.includes(l))?[...new Set(o)]:[]}function po(r){let o=A0(r),l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return o.length&&o.length===l.length?o:[]}function vl(r,o){if(r.module!==o.module||!r.actions.includes(o.action))return!1;let l=La(o.building),i=po(o.specialty);return(r.buildings===null||l.length>0&&l.every(u=>r.buildings.includes(u)))&&(r.specialties===null||i.length>0&&i.every(u=>r.specialties.includes(u)))}function yf(r,o){if(r.effect!=="deny"||r.module!==o.module||!r.actions.includes(o.action))return!1;let l=La(o.building),i=po(o.specialty);return(r.buildings===null||!l.length||l.some(u=>r.buildings.includes(u)))&&(r.specialties===null||!i.length||i.some(u=>r.specialties.includes(u)))}function _i(r,o){if(r.role==="admin")return!0;if(o.module==="file_publication_table")return!1;if(o.module==="file_publication")return o.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(o.module==="organization_profile")return r.role==="editor";if(o.module==="personnel_time_insights")return!1;if(o.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(o.module==="change_requests")return o.action==="create"&&r.role!=="site_member";if(o.module==="personality"&&o.action==="create")return r.role!=="site_member";if(o.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(o.module==="change_management"&&o.action==="delete")return["editor","duty_editor"].includes(r.role);if(o.module==="personnel_schedule")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="non_duty_schedule")return r.role==="editor"||o.action==="read"&&r.role==="site_member";if(o.module==="schedule_diagnostics")return r.role==="editor";if(o.module==="attendance")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="schedule_assignments"&&o.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let l=Ta(o.module);if(!l)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(o.module))return o.action==="read"?S0(r.role).includes(l.page):o.action==="create"&&["leave_requests","overtime_requests"].includes(o.module)?!0:o.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&o.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(o.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!l.scoped)return!0;let u=po(o.specialty);if(!u.length||!u.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=La(o.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let i=["purchase","inventory","stocktake","contracts","tools"].includes(o.module);if(r.role==="editor")return o.module!=="contracts"&&(o.module==="purchase"&&o.action==="delete"||!["delete","approve","order"].includes(o.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return i;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(o.action))return!1;let u=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=La(o.building);return u.includes(o.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function Py(r,o){return wf(r,o,!1)}function zy(r){let o=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),l=(o.personalRules===void 0||Du(o.personalRules))&&(!o.effectiveAuthorization||xf(o.effectiveAuthorization,o.role==="admin"));return i=>l?wf(o,i,!0):{allowed:!1,source:"none"}}function wf(r,o,l){let i=kf.find(g=>g.id===o.module);if(!i||!i.actions.includes(o.action)||!l&&r.personalRules!==void 0&&!Du(r.personalRules))return{allowed:!1,source:"none"};if(o.module==="inventory"&&o.action==="borrow"){let g=r.effectiveAuthorization;if(g&&!l&&!xf(g,r.role==="admin"))return{allowed:!1,source:"none"};let v=(g?[...g.overrides.rules,...g.baseline.rules,...(g.baseline.grantSnapshots||[]).flatMap(N=>[...N.baseline.rules,...N.overrides.rules,...(N.overrideLayers||[]).flatMap(L=>L.rules)])]:r.personalRules||[]).filter(N=>N.module==="inventory"&&N.actions.includes("borrow")),k=La(o.building),y=po(o.specialty);if(v.length&&k.length&&y.length&&k.length*y.length>1){let N=k.flatMap(L=>y.map(C=>wf(r,{...o,building:L,specialty:C},!0)));return N.find(L=>!L.allowed)||N[0]}v.some(N=>vl(N,o)||yf(N,o))||(o={...o,action:"create"})}if(r.effectiveAuthorization)return Ty(r,o,l);let u=r.personalRules||[],d=u.filter(g=>vl(g,o)),f=La(o.building),h=po(o.specialty);if(i.scoped&&u.some(g=>g.module===o.module&&g.actions.includes(o.action)&&(g.buildings!==null&&!f.length||g.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let b=i.scoped&&f.length&&h.length?f.flatMap(g=>h.map(v=>({...o,building:g,specialty:v}))):[o];return b.some(g=>u.some(v=>v.effect==="deny"&&vl(v,g)))?{allowed:!1,source:"deny"}:b.every(g=>_i(r,g)||u.some(v=>v.effect==="allow"&&vl(v,g)))?{allowed:!0,source:d.some(g=>g.effect==="allow")||!_i(r,o)?"allow":"role"}:{allowed:!1,source:"none"}}function Ty(r,o,l=!1){let i=r.effectiveAuthorization,u=Ta(o.module);if(!l&&!xf(i,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=La(o.building),f=po(o.specialty),h=i.baseline.grantSnapshots||[],b=(u.scoped&&d.length&&f.length?d.flatMap(g=>f.map(v=>({...o,building:g,specialty:v}))):[o]).map(g=>{let v=yg(i.overrides,g,r,i.baseline);if(v)return v;let k=[wg(i.baseline,r,g),...h.map(y=>{let N={...r,purchaseBuilding:y.scope.building,buildings:y.scope.buildings,specialties:y.scope.specialties};for(let L of[...y.overrideLayers||[]].reverse().concat([y.overrides])){let C=yg(L,g,N,y.baseline);if(C)return C}return wg(y.baseline,N,g)})];return k.find(y=>y.allowed)||k.find(y=>y.source==="deny")||{allowed:!1,source:"none"}});return b.some(g=>!g.allowed)?{allowed:!1,source:b.some(g=>g.source==="deny")?"deny":"none"}:{allowed:!0,source:b.some(g=>g.source==="allow")?"allow":"role"}}function kg(r,o){return!!r&&Du(r.rules)&&sf(r.pages)&&(r.nativeRole===null||Dy.includes(r.nativeRole))&&(o||r.nativeRole!=="admin")}function Id(r){return!!r&&Du(r.rules)&&sf(r.allowPages)&&sf(r.denyPages)}function xf(r,o=!1){if(!r||!["follow","independent"].includes(r.mode)||!kg(r.baseline,o)||!Id(r.overrides))return!1;let l=r.baseline.grantSnapshots;return l===void 0||Array.isArray(l)&&l.length<=8&&l.every(i=>{var u;return!!i&&kg(i.baseline,o)&&!("grantSnapshots"in i.baseline)&&Id(i.overrides)&&(i.overrideLayers===void 0||Array.isArray(i.overrideLayers)&&i.overrideLayers.length<=8&&i.overrideLayers.every(Id))&&!!i.scope&&Fy(i.baseline.nativeRole||"guest",i.scope.building,i.scope.buildings)&&(i.scope.specialties===void 0||uf(i.scope.specialties,Pi))&&(!["professional_admin","professional_engineer"].includes(i.baseline.nativeRole||"")||!!((u=i.scope.specialties)!=null&&u.length))})}function F0(r,o,l){let i=Ta(l.module);return l.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(l.module)?r.nativeRole!==null&&_i({...o,role:r.nativeRole},l):!i.scoped||l.module==="exhaust_valves"?!0:r.nativeRole===null?!1:D0(r,o,l)}function D0(r,o,l){if(r.nativeRole===null||!Ta(l.module).scoped)return!0;let i=o.buildings||(o.purchaseBuilding?[o.purchaseBuilding]:[]),u=La(l.building),d=po(l.specialty);return(!w0(r.nativeRole)||u.length>0&&u.every(f=>i.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=o.specialties)==null?void 0:h.includes(f)}))}function yg(r,o,l,i){let u=Ta(o.module).page,d=r.rules.filter(f=>vl(f,o));if(r.denyPages.includes(u)||r.rules.some(f=>yf(f,o)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(o.action==="read"&&r.allowPages.includes(u)&&F0(i,l,o))return{allowed:!0,source:"allow"}}function wg(r,o,l){let i=r.rules.filter(d=>vl(d,l));if(r.rules.some(d=>yf(d,l)))return{allowed:!1,source:"deny"};if(i.some(d=>d.effect==="allow")&&D0(r,o,l))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(l.module)){let d=r.nativeRole!==null&&_i({...o,role:r.nativeRole},l);return{allowed:d,source:d?"role":"none"}}let u=l.action==="read"?r.pages.includes(Ta(l.module).page)&&F0(r,o,l):r.nativeRole!==null&&_i({...o,role:r.nativeRole},l);return{allowed:u,source:u?"role":"none"}}function Ly(r,o){return Iy(zy(r),o)}function Iy(r,o){return Ta(o.module)?Ta(o.module).scoped?Fu.some(l=>Pi.some(i=>r({...o,building:l,specialty:i}).allowed)):r(o).allowed:!1}var Pi=["电气","暖通","弱电","消防","EHS","土建"];function A0(r){let o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],l=i=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[i]||i;return Pi.filter(i=>o.some(u=>typeof u=="string"&&l(u.trim().toUpperCase())===i))}function My(r,o,l){if(o==="all")return!0;let i=!(r!=null&&r.trim());if(o==="unassigned")return i;let u=A0(r);return o==="own"?i||u.some(d=>l.includes(d)):u.some(d=>d===o)}function Ni(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function vu(r,o){var u,d;if(!((u=o==null?void 0:o.photos)!=null&&u.length)||o.inventory.recordId!==r.inventory.recordId||o.inventory.building!==r.inventory.building||o.inventory.specialty!==r.inventory.specialty)return r;let l=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),i=o.photos.filter(f=>!l.has(f.id));return i.length?{...r,photos:[...r.photos||[],...i]}:r}function xg(r,o){if(!r||!o||Ni(r)!==Ni(o))return r;let l=new Map(o.lines.map(d=>[d.inventory.recordId,d])),i=o.version>r.version&&o.lines.length===r.lines.length&&r.lines.every(d=>{let f=l.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty}),u=r.lines.map(d=>{let f=l.get(d.inventory.recordId);return f&&i&&f.version>=d.version?vu(f,d):vu(d,f)});return{...i?o:r,browseLines:r.browseLines,browseStatus:r.browseStatus,lines:u}}function $y(r,o,l){let i=new Set(l.map(d=>d.recordId)),u=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return o.filter(d=>u.has(d)&&!i.has(d))}var Ef=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function Uy(r){let o=new Map;for(let l of r){let i=o.get(l.error)||[];i.push(l.building),o.set(l.error,i)}return[...o].map(([l,i])=>`${i.join("、")}：${l}`).join("；")}function Eg(r,o){let[l,i]=r.split("-").map(Number);return new Date(Date.UTC(l,i-1+o,1)).toISOString().slice(0,7)}function B0(r,o=Ef()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=o?r:o}function qy(r){return Cy(r)}var Vy=new Intl.Collator("zh-CN",{numeric:!0});function Wy(r){let o=new Map;for(let i of r){let u=qy(i.inventory.location),d=o.get(u)||[];d.push(i),o.set(u,d)}let l=Vy.compare;return[...o].sort(([i],[u])=>l(i,u)).map(([i,u])=>({name:i,total:u.length,confirmed:u.filter(d=>d.status==="confirmed").length,lines:u.sort((d,f)=>l(d.inventory.location,f.inventory.location)||l(d.inventory.sku,f.inventory.sku)||l(d.inventory.recordId,f.inventory.recordId))}))}function Hy(r,o,l){let i=0,u=(o-1)*l,d=u+l;return r.flatMap(f=>{let h=Math.max(0,u-i),b=Math.min(f.lines.length,d-i);return i+=f.lines.length,b>h?[{...f,lines:f.lines.slice(h,b)}]:[]})}function N0(r,o){var l,i,u,d;return o.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((l=o.person)==null?void 0:l.recordId)!==((i=r.confirmer)==null?void 0:i.recordId)||((u=o.person)==null?void 0:u.openId)!==((d=r.confirmer)==null?void 0:d.openId)||o.note!==r.note}function cf(r,o){return o.quantityUnit===void 0?!!r.quantityReviewRequired:o.quantityUnit!==r.inventory.unit}function Qy(r,o){return r.lines.filter(l=>l.status==="draft").map(l=>{let i=o.get(`review:${r.month}:${r.building}:${l.inventory.recordId}`);if(i&&!cf(l,i)&&i.baseVersion!==void 0&&i.baseVersion!==l.version)throw new Error(`${l.inventory.name}：草稿版本已变化，请先核对该条记录`);let u=i&&!cf(l,i)?_0(i.quantity)??l.actualQuantity:l.actualQuantity,d=(i==null?void 0:i.note)??l.note;if(u!==null&&Math.abs(u-l.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${l.inventory.name}：请填写差异说明`);return{recordId:l.inventory.recordId,expectedVersion:l.version,expectedBookQuantity:l.inventory.quantity,actualQuantity:u,confirmer:i?i.person:l.confirmer,note:d}})}function _0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function j0(r){return r.actualQuantity!==null&&Math.abs(r.actualQuantity-r.inventory.quantity)>1e-6}function Ky(r,o,l){let i=l.normalize("NFKC").toLowerCase().trim().split(/\s+/).filter(Boolean);return r.filter(u=>{var h,b;if(o==="pending"&&u.status!=="draft"||o==="confirmed"&&u.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(o)){if(u.status!=="confirmed"||u.actualQuantity===null)return!1;let g=u.actualQuantity-u.inventory.quantity;if(o==="surplus"&&g<=1e-6||o==="shortage"&&g>=-1e-6||o==="matched"&&Math.abs(g)>1e-6)return!1}if(o==="difference"&&!j0(u))return!1;if(!i.length)return!0;let d=u.inventory,f=[d.name,d.sku,d.location,d.specification,d.brand,d.specialty,(h=u.confirmer)==null?void 0:h.name,(b=u.confirmer)==null?void 0:b.employeeNo].join(" ").normalize("NFKC").toLowerCase();return i.every(g=>f.includes(g))})}function Zt(r){var u,d,f,h,b;let o=r||{},l=(d=(u=o.response)==null?void 0:u.data)==null?void 0:d.message;if(typeof l=="string")return l;if(Array.isArray(l))return l.join("；");let i=(h=(f=o.response)==null?void 0:f.data)==null?void 0:h.detail;return typeof i=="string"&&i!=="Bad Request"?i:((b=o.response)==null?void 0:b.status)===400?"盘点请求格式未被接收，请刷新清单后重试":["ECONNABORTED","ETIMEDOUT"].includes(o.code||"")||o.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":o.message||"未能确认保存结果，请保留草稿并重试"}var Jy=bn(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.portal"),i=Symbol.for("react.fragment"),u=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),b=Symbol.for("react.forward_ref"),g=Symbol.for("react.suspense"),v=Symbol.for("react.memo"),k=Symbol.for("react.lazy"),y=Symbol.for("react.activity"),N=Symbol.iterator;function L(w){return w===null||typeof w!="object"?null:(w=N&&w[N]||w["@@iterator"],typeof w=="function"?w:null)}var C={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},$=Object.assign,A={};function O(w,z,J){this.props=w,this.context=z,this.refs=A,this.updater=J||C}O.prototype.isReactComponent={},O.prototype.setState=function(w,z){if(typeof w!="object"&&typeof w!="function"&&w!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,w,z,"setState")},O.prototype.forceUpdate=function(w){this.updater.enqueueForceUpdate(this,w,"forceUpdate")};function U(){}U.prototype=O.prototype;function I(w,z,J){this.props=w,this.context=z,this.refs=A,this.updater=J||C}var S=I.prototype=new U;S.constructor=I,$(S,O.prototype),S.isPureReactComponent=!0;var de=Array.isArray;function oe(){}var X={H:null,A:null,T:null,S:null},Ce=Object.prototype.hasOwnProperty;function xe(w,z,J){var G=J.ref;return{$$typeof:o,type:w,key:z,ref:G!==void 0?G:null,props:J}}function ue(w,z){return xe(w.type,z,w.props)}function Fe(w){return typeof w=="object"&&w!==null&&w.$$typeof===o}function te(w){var z={"=":"=0",":":"=2"};return"$"+w.replace(/[=:]/g,function(J){return z[J]})}var fe=/\/+/g;function be(w,z){return typeof w=="object"&&w!==null&&w.key!=null?te(""+w.key):z.toString(36)}function H(w){switch(w.status){case"fulfilled":return w.value;case"rejected":throw w.reason;default:switch(typeof w.status=="string"?w.then(oe,oe):(w.status="pending",w.then(function(z){w.status==="pending"&&(w.status="fulfilled",w.value=z)},function(z){w.status==="pending"&&(w.status="rejected",w.reason=z)})),w.status){case"fulfilled":return w.value;case"rejected":throw w.reason}}throw w}function Q(w,z,J,G,Z){var ee=typeof w;(ee==="undefined"||ee==="boolean")&&(w=null);var Ee=!1;if(w===null)Ee=!0;else switch(ee){case"bigint":case"string":case"number":Ee=!0;break;case"object":switch(w.$$typeof){case o:case l:Ee=!0;break;case k:return Ee=w._init,Q(Ee(w._payload),z,J,G,Z)}}if(Ee)return Z=Z(w),Ee=G===""?"."+be(w,0):G,de(Z)?(J="",Ee!=null&&(J=Ee.replace(fe,"$&/")+"/"),Q(Z,z,J,"",function(Re){return Re})):Z!=null&&(Fe(Z)&&(Z=ue(Z,J+(Z.key==null||w&&w.key===Z.key?"":(""+Z.key).replace(fe,"$&/")+"/")+Ee)),z.push(Z)),1;Ee=0;var Qe=G===""?".":G+":";if(de(w))for(var Te=0;Te<w.length;Te++)G=w[Te],ee=Qe+be(G,Te),Ee+=Q(G,z,J,ee,Z);else if(Te=L(w),typeof Te=="function")for(w=Te.call(w),Te=0;!(G=w.next()).done;)G=G.value,ee=Qe+be(G,Te++),Ee+=Q(G,z,J,ee,Z);else if(ee==="object"){if(typeof w.then=="function")return Q(H(w),z,J,G,Z);throw z=String(w),Error("Objects are not valid as a React child (found: "+(z==="[object Object]"?"object with keys {"+Object.keys(w).join(", ")+"}":z)+"). If you meant to render a collection of children, use an array instead.")}return Ee}function M(w,z,J){if(w==null)return w;var G=[],Z=0;return Q(w,G,"","",function(ee){return z.call(J,ee,Z++)}),G}function ke(w){if(w._status===-1){var z=w._result;z=z(),z.then(function(J){(w._status===0||w._status===-1)&&(w._status=1,w._result=J)},function(J){(w._status===0||w._status===-1)&&(w._status=2,w._result=J)}),w._status===-1&&(w._status=0,w._result=z)}if(w._status===1)return w._result.default;throw w._result}var ye=typeof reportError=="function"?reportError:function(w){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var z=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof w=="object"&&w!==null&&typeof w.message=="string"?String(w.message):String(w),error:w});if(!window.dispatchEvent(z))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",w);return}console.error(w)},re={map:M,forEach:function(w,z,J){M(w,function(){z.apply(this,arguments)},J)},count:function(w){var z=0;return M(w,function(){z++}),z},toArray:function(w){return M(w,function(z){return z})||[]},only:function(w){if(!Fe(w))throw Error("React.Children.only expected to receive a single React element child.");return w}};r.Activity=y,r.Children=re,r.Component=O,r.Fragment=i,r.Profiler=d,r.PureComponent=I,r.StrictMode=u,r.Suspense=g,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=X,r.__COMPILER_RUNTIME={__proto__:null,c:function(w){return X.H.useMemoCache(w)}},r.cache=function(w){return function(){return w.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(w,z,J){if(w==null)throw Error("The argument must be a React element, but you passed "+w+".");var G=$({},w.props),Z=w.key;if(z!=null)for(ee in z.key!==void 0&&(Z=""+z.key),z)!Ce.call(z,ee)||ee==="key"||ee==="__self"||ee==="__source"||ee==="ref"&&z.ref===void 0||(G[ee]=z[ee]);var ee=arguments.length-2;if(ee===1)G.children=J;else if(1<ee){for(var Ee=Array(ee),Qe=0;Qe<ee;Qe++)Ee[Qe]=arguments[Qe+2];G.children=Ee}return xe(w.type,Z,G)},r.createContext=function(w){return w={$$typeof:h,_currentValue:w,_currentValue2:w,_threadCount:0,Provider:null,Consumer:null},w.Provider=w,w.Consumer={$$typeof:f,_context:w},w},r.createElement=function(w,z,J){var G,Z={},ee=null;if(z!=null)for(G in z.key!==void 0&&(ee=""+z.key),z)Ce.call(z,G)&&G!=="key"&&G!=="__self"&&G!=="__source"&&(Z[G]=z[G]);var Ee=arguments.length-2;if(Ee===1)Z.children=J;else if(1<Ee){for(var Qe=Array(Ee),Te=0;Te<Ee;Te++)Qe[Te]=arguments[Te+2];Z.children=Qe}if(w&&w.defaultProps)for(G in Ee=w.defaultProps,Ee)Z[G]===void 0&&(Z[G]=Ee[G]);return xe(w,ee,Z)},r.createRef=function(){return{current:null}},r.forwardRef=function(w){return{$$typeof:b,render:w}},r.isValidElement=Fe,r.lazy=function(w){return{$$typeof:k,_payload:{_status:-1,_result:w},_init:ke}},r.memo=function(w,z){return{$$typeof:v,type:w,compare:z===void 0?null:z}},r.startTransition=function(w){var z=X.T,J={};X.T=J;try{var G=w(),Z=X.S;Z!==null&&Z(J,G),typeof G=="object"&&G!==null&&typeof G.then=="function"&&G.then(oe,ye)}catch(ee){ye(ee)}finally{z!==null&&J.types!==null&&(z.types=J.types),X.T=z}},r.unstable_useCacheRefresh=function(){return X.H.useCacheRefresh()},r.use=function(w){return X.H.use(w)},r.useActionState=function(w,z,J){return X.H.useActionState(w,z,J)},r.useCallback=function(w,z){return X.H.useCallback(w,z)},r.useContext=function(w){return X.H.useContext(w)},r.useDebugValue=function(){},r.useDeferredValue=function(w,z){return X.H.useDeferredValue(w,z)},r.useEffect=function(w,z){return X.H.useEffect(w,z)},r.useEffectEvent=function(w){return X.H.useEffectEvent(w)},r.useId=function(){return X.H.useId()},r.useImperativeHandle=function(w,z,J){return X.H.useImperativeHandle(w,z,J)},r.useInsertionEffect=function(w,z){return X.H.useInsertionEffect(w,z)},r.useLayoutEffect=function(w,z){return X.H.useLayoutEffect(w,z)},r.useMemo=function(w,z){return X.H.useMemo(w,z)},r.useOptimistic=function(w,z){return X.H.useOptimistic(w,z)},r.useReducer=function(w,z,J){return X.H.useReducer(w,z,J)},r.useRef=function(w){return X.H.useRef(w)},r.useState=function(w){return X.H.useState(w)},r.useSyncExternalStore=function(w,z,J){return X.H.useSyncExternalStore(w,z,J)},r.useTransition=function(){return X.H.useTransition()},r.version="19.2.4"}),_e=bn((r,o)=>{o.exports=Jy()}),Xy=bn(r=>{function o(H,Q){var M=H.length;H.push(Q);e:for(;0<M;){var ke=M-1>>>1,ye=H[ke];if(0<u(ye,Q))H[ke]=Q,H[M]=ye,M=ke;else break e}}function l(H){return H.length===0?null:H[0]}function i(H){if(H.length===0)return null;var Q=H[0],M=H.pop();if(M!==Q){H[0]=M;e:for(var ke=0,ye=H.length,re=ye>>>1;ke<re;){var w=2*(ke+1)-1,z=H[w],J=w+1,G=H[J];if(0>u(z,M))J<ye&&0>u(G,z)?(H[ke]=G,H[J]=M,ke=J):(H[ke]=z,H[w]=M,ke=w);else if(J<ye&&0>u(G,M))H[ke]=G,H[J]=M,ke=J;else break e}}return Q}function u(H,Q){var M=H.sortIndex-Q.sortIndex;return M!==0?M:H.id-Q.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,b=[],g=[],v=1,k=null,y=3,N=!1,L=!1,C=!1,$=!1,A=typeof setTimeout=="function"?setTimeout:null,O=typeof clearTimeout=="function"?clearTimeout:null,U=typeof setImmediate<"u"?setImmediate:null;function I(H){for(var Q=l(g);Q!==null;){if(Q.callback===null)i(g);else if(Q.startTime<=H)i(g),Q.sortIndex=Q.expirationTime,o(b,Q);else break;Q=l(g)}}function S(H){if(C=!1,I(H),!L)if(l(b)!==null)L=!0,de||(de=!0,Fe());else{var Q=l(g);Q!==null&&be(S,Q.startTime-H)}}var de=!1,oe=-1,X=5,Ce=-1;function xe(){return $?!0:!(r.unstable_now()-Ce<X)}function ue(){if($=!1,de){var H=r.unstable_now();Ce=H;var Q=!0;try{e:{L=!1,C&&(C=!1,O(oe),oe=-1),N=!0;var M=y;try{t:{for(I(H),k=l(b);k!==null&&!(k.expirationTime>H&&xe());){var ke=k.callback;if(typeof ke=="function"){k.callback=null,y=k.priorityLevel;var ye=ke(k.expirationTime<=H);if(H=r.unstable_now(),typeof ye=="function"){k.callback=ye,I(H),Q=!0;break t}k===l(b)&&i(b),I(H)}else i(b);k=l(b)}if(k!==null)Q=!0;else{var re=l(g);re!==null&&be(S,re.startTime-H),Q=!1}}break e}finally{k=null,y=M,N=!1}Q=void 0}}finally{Q?Fe():de=!1}}}var Fe;typeof U=="function"?Fe=function(){U(ue)}:typeof MessageChannel<"u"?(te=new MessageChannel,fe=te.port2,te.port1.onmessage=ue,Fe=function(){fe.postMessage(null)}):Fe=function(){A(ue,0)};var te,fe;function be(H,Q){oe=A(function(){H(r.unstable_now())},Q)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(H){H.callback=null},r.unstable_forceFrameRate=function(H){0>H||125<H?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):X=0<H?Math.floor(1e3/H):5},r.unstable_getCurrentPriorityLevel=function(){return y},r.unstable_next=function(H){switch(y){case 1:case 2:case 3:var Q=3;break;default:Q=y}var M=y;y=Q;try{return H()}finally{y=M}},r.unstable_requestPaint=function(){$=!0},r.unstable_runWithPriority=function(H,Q){switch(H){case 1:case 2:case 3:case 4:case 5:break;default:H=3}var M=y;y=H;try{return Q()}finally{y=M}},r.unstable_scheduleCallback=function(H,Q,M){var ke=r.unstable_now();switch(typeof M=="object"&&M!==null?(M=M.delay,M=typeof M=="number"&&0<M?ke+M:ke):M=ke,H){case 1:var ye=-1;break;case 2:ye=250;break;case 5:ye=1073741823;break;case 4:ye=1e4;break;default:ye=5e3}return ye=M+ye,H={id:v++,callback:Q,priorityLevel:H,startTime:M,expirationTime:ye,sortIndex:-1},M>ke?(H.sortIndex=M,o(g,H),l(b)===null&&H===l(g)&&(C?(O(oe),oe=-1):C=!0,be(S,M-ke))):(H.sortIndex=ye,o(b,H),L||N||(L=!0,de||(de=!0,Fe()))),H},r.unstable_shouldYield=xe,r.unstable_wrapCallback=function(H){var Q=y;return function(){var M=y;y=Q;try{return H.apply(this,arguments)}finally{y=M}}}}),Gy=bn((r,o)=>{o.exports=Xy()}),Yy=bn(r=>{var o=_e();function l(g){var v="https://react.dev/errors/"+g;if(1<arguments.length){v+="?args[]="+encodeURIComponent(arguments[1]);for(var k=2;k<arguments.length;k++)v+="&args[]="+encodeURIComponent(arguments[k])}return"Minified React error #"+g+"; visit "+v+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function i(){}var u={d:{f:i,r:function(){throw Error(l(522))},D:i,C:i,L:i,m:i,X:i,S:i,M:i},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(g,v,k){var y=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:y==null?null:""+y,children:g,containerInfo:v,implementation:k}}var h=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function b(g,v){if(g==="font")return"";if(typeof v=="string")return v==="use-credentials"?v:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=u,r.createPortal=function(g,v){var k=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!v||v.nodeType!==1&&v.nodeType!==9&&v.nodeType!==11)throw Error(l(299));return f(g,v,null,k)},r.flushSync=function(g){var v=h.T,k=u.p;try{if(h.T=null,u.p=2,g)return g()}finally{h.T=v,u.p=k,u.d.f()}},r.preconnect=function(g,v){typeof g=="string"&&(v?(v=v.crossOrigin,v=typeof v=="string"?v==="use-credentials"?v:"":void 0):v=null,u.d.C(g,v))},r.prefetchDNS=function(g){typeof g=="string"&&u.d.D(g)},r.preinit=function(g,v){if(typeof g=="string"&&v&&typeof v.as=="string"){var k=v.as,y=b(k,v.crossOrigin),N=typeof v.integrity=="string"?v.integrity:void 0,L=typeof v.fetchPriority=="string"?v.fetchPriority:void 0;k==="style"?u.d.S(g,typeof v.precedence=="string"?v.precedence:void 0,{crossOrigin:y,integrity:N,fetchPriority:L}):k==="script"&&u.d.X(g,{crossOrigin:y,integrity:N,fetchPriority:L,nonce:typeof v.nonce=="string"?v.nonce:void 0})}},r.preinitModule=function(g,v){if(typeof g=="string")if(typeof v=="object"&&v!==null){if(v.as==null||v.as==="script"){var k=b(v.as,v.crossOrigin);u.d.M(g,{crossOrigin:k,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0})}}else v==null&&u.d.M(g)},r.preload=function(g,v){if(typeof g=="string"&&typeof v=="object"&&v!==null&&typeof v.as=="string"){var k=v.as,y=b(k,v.crossOrigin);u.d.L(g,k,{crossOrigin:y,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0,type:typeof v.type=="string"?v.type:void 0,fetchPriority:typeof v.fetchPriority=="string"?v.fetchPriority:void 0,referrerPolicy:typeof v.referrerPolicy=="string"?v.referrerPolicy:void 0,imageSrcSet:typeof v.imageSrcSet=="string"?v.imageSrcSet:void 0,imageSizes:typeof v.imageSizes=="string"?v.imageSizes:void 0,media:typeof v.media=="string"?v.media:void 0})}},r.preloadModule=function(g,v){if(typeof g=="string")if(v){var k=b(v.as,v.crossOrigin);u.d.m(g,{as:typeof v.as=="string"&&v.as!=="script"?v.as:void 0,crossOrigin:k,integrity:typeof v.integrity=="string"?v.integrity:void 0})}else u.d.m(g)},r.requestFormReset=function(g){u.d.r(g)},r.unstable_batchedUpdates=function(g,v){return g(v)},r.useFormState=function(g,v,k){return h.H.useFormState(g,v,k)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),Au=bn((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Yy()}),Zy=bn(r=>{var o=Gy(),l=_e(),i=Au();function u(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function g(e){if(f(e)!==e)throw Error(u(188))}function v(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(u(188));return t!==e?null:e}for(var n=e,a=t;;){var s=n.return;if(s===null)break;var c=s.alternate;if(c===null){if(a=s.return,a!==null){n=a;continue}break}if(s.child===c.child){for(c=s.child;c;){if(c===n)return g(s),e;if(c===a)return g(s),t;c=c.sibling}throw Error(u(188))}if(n.return!==a.return)n=s,a=c;else{for(var p=!1,m=s.child;m;){if(m===n){p=!0,n=s,a=c;break}if(m===a){p=!0,a=s,n=c;break}m=m.sibling}if(!p){for(m=c.child;m;){if(m===n){p=!0,n=c,a=s;break}if(m===a){p=!0,a=c,n=s;break}m=m.sibling}if(!p)throw Error(u(189))}}if(n.alternate!==a)throw Error(u(190))}if(n.tag!==3)throw Error(u(188));return n.stateNode.current===n?e:t}function k(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=k(e),t!==null)return t;e=e.sibling}return null}var y=Object.assign,N=Symbol.for("react.element"),L=Symbol.for("react.transitional.element"),C=Symbol.for("react.portal"),$=Symbol.for("react.fragment"),A=Symbol.for("react.strict_mode"),O=Symbol.for("react.profiler"),U=Symbol.for("react.consumer"),I=Symbol.for("react.context"),S=Symbol.for("react.forward_ref"),de=Symbol.for("react.suspense"),oe=Symbol.for("react.suspense_list"),X=Symbol.for("react.memo"),Ce=Symbol.for("react.lazy"),xe=Symbol.for("react.activity"),ue=Symbol.for("react.memo_cache_sentinel"),Fe=Symbol.iterator;function te(e){return e===null||typeof e!="object"?null:(e=Fe&&e[Fe]||e["@@iterator"],typeof e=="function"?e:null)}var fe=Symbol.for("react.client.reference");function be(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===fe?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case $:return"Fragment";case O:return"Profiler";case A:return"StrictMode";case de:return"Suspense";case oe:return"SuspenseList";case xe:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case C:return"Portal";case I:return e.displayName||"Context";case U:return(e._context.displayName||"Context")+".Consumer";case S:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case X:return t=e.displayName||null,t!==null?t:be(e.type)||"Memo";case Ce:t=e._payload,e=e._init;try{return be(e(t))}catch{}}return null}var H=Array.isArray,Q=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,M=i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ke={pending:!1,data:null,method:null,action:null},ye=[],re=-1;function w(e){return{current:e}}function z(e){0>re||(e.current=ye[re],ye[re]=null,re--)}function J(e,t){re++,ye[re]=e.current,e.current=t}var G=w(null),Z=w(null),ee=w(null),Ee=w(null);function Qe(e,t){switch(J(ee,t),J(Z,e),J(G,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Lm(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Lm(t),e=Im(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}z(G),J(G,e)}function Te(){z(G),z(Z),z(ee)}function Re(e){e.memoizedState!==null&&J(Ee,e);var t=G.current,n=Im(t,e.type);t!==n&&(J(Z,e),J(G,n))}function Le(e){Z.current===e&&(z(G),z(Z)),Ee.current===e&&(z(Ee),yi._currentValue=ke)}var st,Et;function qe(e){if(st===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);st=t&&t[1]||"",Et=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+st+e+Et}var se=!1;function Be(e,t){if(!e||se)return"";se=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var K=function(){throw Error()};if(Object.defineProperty(K.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(K,[])}catch(T){var R=T}Reflect.construct(e,[],K)}else{try{K.call()}catch(T){R=T}e.call(K.prototype)}}else{try{throw Error()}catch(T){R=T}(K=e())&&typeof K.catch=="function"&&K.catch(function(){})}}catch(T){if(T&&R&&typeof T.stack=="string")return[T.stack,R.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var s=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");s&&s.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var c=a.DetermineComponentFrameRoot(),p=c[0],m=c[1];if(p&&m){var x=p.split(`
`),j=m.split(`
`);for(s=a=0;a<x.length&&!x[a].includes("DetermineComponentFrameRoot");)a++;for(;s<j.length&&!j[s].includes("DetermineComponentFrameRoot");)s++;if(a===x.length||s===j.length)for(a=x.length-1,s=j.length-1;1<=a&&0<=s&&x[a]!==j[s];)s--;for(;1<=a&&0<=s;a--,s--)if(x[a]!==j[s]){if(a!==1||s!==1)do if(a--,s--,0>s||x[a]!==j[s]){var q=`
`+x[a].replace(" at new "," at ");return e.displayName&&q.includes("<anonymous>")&&(q=q.replace("<anonymous>",e.displayName)),q}while(1<=a&&0<=s);break}}}finally{se=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?qe(n):""}function ht(e,t){switch(e.tag){case 26:case 27:case 5:return qe(e.type);case 16:return qe("Lazy");case 13:return e.child!==t&&t!==null?qe("Suspense Fallback"):qe("Suspense");case 19:return qe("SuspenseList");case 0:case 15:return Be(e.type,!1);case 11:return Be(e.type.render,!1);case 1:return Be(e.type,!0);case 31:return qe("Activity");default:return""}}function He(e){try{var t="",n=null;do t+=ht(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var Ze=Object.prototype.hasOwnProperty,et=o.unstable_scheduleCallback,Ke=o.unstable_cancelCallback,Ut=o.unstable_shouldYield,ut=o.unstable_requestPaint,Pt=o.unstable_now,Al=o.unstable_getCurrentPriorityLevel,Mi=o.unstable_ImmediatePriority,wo=o.unstable_UserBlockingPriority,cn=o.unstable_NormalPriority,$i=o.unstable_LowPriority,Ia=o.unstable_IdlePriority,Ma=o.log,Ui=o.unstable_setDisableYieldValue,Gn=null,tr=null;function Sr(e){if(typeof Ma=="function"&&Ui(e),tr&&typeof tr.setStrictMode=="function")try{tr.setStrictMode(Gn,e)}catch{}}var rr=Math.clz32?Math.clz32:xo,Bl=Math.log,Nl=Math.LN2;function xo(e){return e>>>=0,e===0?32:31-(Bl(e)/Nl|0)|0}var $a=256,kn=262144,Yn=4194304;function Ir(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Ct(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var s=0,c=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var m=a&134217727;return m!==0?(a=m&~c,a!==0?s=Ir(a):(p&=m,p!==0?s=Ir(p):n||(n=m&~e,n!==0&&(s=Ir(n))))):(m=a&~c,m!==0?s=Ir(m):p!==0?s=Ir(p):n||(n=a&~e,n!==0&&(s=Ir(n)))),s===0?0:t!==0&&t!==s&&(t&c)===0&&(c=s&-s,n=t&-t,c>=n||c===32&&(n&4194048)!==0)?t:s}function Oe(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function Ua(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Eo(){var e=Yn;return Yn<<=1,(Yn&62914560)===0&&(Yn=4194304),e}function pr(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function Zn(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function ea(e,t,n,a,s,c){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var m=e.entanglements,x=e.expirationTimes,j=e.hiddenUpdates;for(n=p&~n;0<n;){var q=31-rr(n),K=1<<q;m[q]=0,x[q]=-1;var R=j[q];if(R!==null)for(j[q]=null,q=0;q<R.length;q++){var T=R[q];T!==null&&(T.lane&=-536870913)}n&=~K}a!==0&&ta(e,a,0),c!==0&&s===0&&e.tag!==0&&(e.suspendedLanes|=c&~(p&~t))}function ta(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-rr(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function zt(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-rr(n),s=1<<a;s&t|e[a]&t&&(e[a]|=t),n&=~s}}function dn(e,t){var n=t&-t;return n=(n&42)!==0?1:ra(n),(n&(e.suspendedLanes|t))!==0?0:n}function ra(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Fr(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function _l(){var e=M.p;return e!==0?e:(e=window.event,e===void 0?32:sg(e.type))}function yn(e,t){var n=M.p;try{return M.p=e,t()}finally{M.p=n}}var Jt=Math.random().toString(36).slice(2),mt="__reactFiber$"+Jt,gt="__reactProps$"+Jt,Dr="__reactContainer$"+Jt,jl="__reactEvents$"+Jt,Co="__reactListeners$"+Jt,na="__reactHandles$"+Jt,Rl="__reactResources$"+Jt,Mr="__reactMarker$"+Jt;function Ae(e){delete e[mt],delete e[gt],delete e[jl],delete e[Co],delete e[na]}function aa(e){var t=e[mt];if(t)return t;for(var n=e.parentNode;n;){if(t=n[Dr]||n[mt]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=Hm(e);e!==null;){if(n=e[mt])return n;e=Hm(e)}return t}e=n,n=e.parentNode}return null}function wn(e){if(e=e[mt]||e[Dr]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Zr(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(u(33))}function hr(e){var t=e[Rl];return t||(t=e[Rl]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function kt(e){e[Mr]=!0}var vt=new Set,mr={};function xn(e,t){en(e,t),en(e+"Capture",t)}function en(e,t){for(mr[e]=t,e=0;e<t.length;e++)vt.add(t[e])}var nr=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),fn={},Ol={};function Uu(e){return Ze.call(Ol,e)?!0:Ze.call(fn,e)?!1:nr.test(e)?Ol[e]=!0:(fn[e]=!0,!1)}function So(e,t,n){if(Uu(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function Fo(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function $r(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function Mt(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function qa(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function ar(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var s=a.get,c=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return s.call(this)},set:function(p){n=""+p,c.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function Va(e){if(!e._valueTracker){var t=qa(e)?"checked":"value";e._valueTracker=ar(e,t,""+e[t])}}function Pl(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=qa(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function Ar(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var Do=/[\n"\\]/g;function or(e){return e.replace(Do,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function zl(e,t,n,a,s,c,p,m){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+Mt(t)):e.value!==""+Mt(t)&&(e.value=""+Mt(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?tn(e,p,Mt(t)):n!=null?tn(e,p,Mt(n)):a!=null&&e.removeAttribute("value"),s==null&&c!=null&&(e.defaultChecked=!!c),s!=null&&(e.checked=s&&typeof s!="function"&&typeof s!="symbol"),m!=null&&typeof m!="function"&&typeof m!="symbol"&&typeof m!="boolean"?e.name=""+Mt(m):e.removeAttribute("name")}function Ao(e,t,n,a,s,c,p,m){if(c!=null&&typeof c!="function"&&typeof c!="symbol"&&typeof c!="boolean"&&(e.type=c),t!=null||n!=null){if(!(c!=="submit"&&c!=="reset"||t!=null)){Va(e);return}n=n!=null?""+Mt(n):"",t=t!=null?""+Mt(t):n,m||t===e.value||(e.value=t),e.defaultValue=t}a=a??s,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=m?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),Va(e)}function tn(e,t,n){t==="number"&&Ar(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function En(e,t,n,a){if(e=e.options,t){t={};for(var s=0;s<n.length;s++)t["$"+n[s]]=!0;for(n=0;n<e.length;n++)s=t.hasOwnProperty("$"+e[n].value),e[n].selected!==s&&(e[n].selected=s),s&&a&&(e[n].defaultSelected=!0)}else{for(n=""+Mt(n),t=null,s=0;s<e.length;s++){if(e[s].value===n){e[s].selected=!0,a&&(e[s].defaultSelected=!0);return}t!==null||e[s].disabled||(t=e[s])}t!==null&&(t.selected=!0)}}function qi(e,t,n){if(t!=null&&(t=""+Mt(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+Mt(n):""}function Vi(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(u(92));if(H(a)){if(1<a.length)throw Error(u(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=Mt(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),Va(e)}function Cn(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var qu=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Wi(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||qu.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function Hi(e,t,n){if(t!=null&&typeof t!="object")throw Error(u(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var s in t)a=t[s],t.hasOwnProperty(s)&&n[s]!==a&&Wi(e,s,a)}else for(var c in t)t.hasOwnProperty(c)&&Wi(e,c,t[c])}function Tl(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var Ll=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),Qi=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function Bo(e){return Qi.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function rn(){}var St=null;function No(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var Sn=null,oa=null;function la(e){var t=wn(e);if(t&&(e=t.stateNode)){var n=e[gt]||null;e:switch(e=t.stateNode,t.type){case"input":if(zl(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+or(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var s=a[gt]||null;if(!s)throw Error(u(90));zl(a,s.value,s.defaultValue,s.defaultValue,s.checked,s.defaultChecked,s.type,s.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&Pl(a)}break e;case"textarea":qi(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&En(e,!!n.multiple,t,!1)}}}var Fn=!1;function Il(e,t,n){if(Fn)return e(t,n);Fn=!0;try{var a=e(t);return a}finally{if(Fn=!1,(Sn!==null||oa!==null)&&(_s(),Sn&&(t=Sn,e=oa,oa=Sn=null,la(t),e)))for(t=0;t<e.length;t++)la(e[t])}}function ia(e,t){var n=e.stateNode;if(n===null)return null;var a=n[gt]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(u(231,t,typeof n));return n}var Ur=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),_o=!1;if(Ur)try{Dn={},Object.defineProperty(Dn,"passive",{get:function(){_o=!0}}),window.addEventListener("test",Dn,Dn),window.removeEventListener("test",Dn,Dn)}catch{_o=!1}var Dn,nn=null,jo=null,E=null;function V(){if(E)return E;var e,t=jo,n=t.length,a,s="value"in nn?nn.value:nn.textContent,c=s.length;for(e=0;e<n&&t[e]===s[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===s[c-a];a++);return E=s.slice(e,1<a?1-a:void 0)}function Y(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function ae(){return!0}function ne(){return!1}function ie(e){function t(n,a,s,c,p){this._reactName=n,this._targetInst=s,this.type=a,this.nativeEvent=c,this.target=p,this.currentTarget=null;for(var m in e)e.hasOwnProperty(m)&&(n=e[m],this[m]=n?n(c):c[m]);return this.isDefaultPrevented=(c.defaultPrevented!=null?c.defaultPrevented:c.returnValue===!1)?ae:ne,this.isPropagationStopped=ne,this}return y(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=ae)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=ae)},persist:function(){},isPersistent:ae}),t}var Ye={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Ft=ie(Ye),Xt=y({},Ye,{view:0,detail:0}),Br=ie(Xt),Wa,Vu,Ml,Ki=y({},Xt,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Hu,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Ml&&(Ml&&e.type==="mousemove"?(Wa=e.screenX-Ml.screenX,Vu=e.screenY-Ml.screenY):Vu=Wa=0,Ml=e),Wa)},movementY:function(e){return"movementY"in e?e.movementY:Vu}}),Mf=ie(Ki),gb=y({},Ki,{dataTransfer:0}),vb=ie(gb),bb=y({},Xt,{relatedTarget:0}),Wu=ie(bb),kb=y({},Ye,{animationName:0,elapsedTime:0,pseudoElement:0}),yb=ie(kb),wb=y({},Ye,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),xb=ie(wb),Eb=y({},Ye,{data:0}),$f=ie(Eb),Cb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},Sb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Fb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Db(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Fb[e])?!!t[e]:!1}function Hu(){return Db}var Ab=y({},Xt,{key:function(e){if(e.key){var t=Cb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=Y(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?Sb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Hu,charCode:function(e){return e.type==="keypress"?Y(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?Y(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Bb=ie(Ab),Nb=y({},Ki,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Uf=ie(Nb),_b=y({},Xt,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Hu}),jb=ie(_b),Rb=y({},Ye,{propertyName:0,elapsedTime:0,pseudoElement:0}),Ob=ie(Rb),Pb=y({},Ki,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),zb=ie(Pb),Tb=y({},Ye,{newState:0,oldState:0}),Lb=ie(Tb),Ib=[9,13,27,32],Qu=Ur&&"CompositionEvent"in window,$l=null;Ur&&"documentMode"in document&&($l=document.documentMode);var Mb=Ur&&"TextEvent"in window&&!$l,qf=Ur&&(!Qu||$l&&8<$l&&11>=$l),Vf=" ",Wf=!1;function Hf(e,t){switch(e){case"keyup":return Ib.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Qf(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var Ro=!1;function $b(e,t){switch(e){case"compositionend":return Qf(t);case"keypress":return t.which!==32?null:(Wf=!0,Vf);case"textInput":return e=t.data,e===Vf&&Wf?null:e;default:return null}}function Ub(e,t){if(Ro)return e==="compositionend"||!Qu&&Hf(e,t)?(e=V(),E=jo=nn=null,Ro=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return qf&&t.locale!=="ko"?null:t.data;default:return null}}var qb={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Kf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!qb[e.type]:t==="textarea"}function Jf(e,t,n,a){Sn?oa?oa.push(a):oa=[a]:Sn=a,t=Ms(t,"onChange"),0<t.length&&(n=new Ft("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var Ul=null,ql=null;function Vb(e){jm(e,0)}function Ji(e){var t=Zr(e);if(Pl(t))return e}function Xf(e,t){if(e==="change")return t}var Gf=!1;Ur&&(Ur?(Xi="oninput"in document,Xi||(Ju=document.createElement("div"),Ju.setAttribute("oninput","return;"),Xi=typeof Ju.oninput=="function"),Ku=Xi):Ku=!1,Gf=Ku&&(!document.documentMode||9<document.documentMode));var Ku,Xi,Ju;function Yf(){Ul&&(Ul.detachEvent("onpropertychange",Zf),ql=Ul=null)}function Zf(e){if(e.propertyName==="value"&&Ji(ql)){var t=[];Jf(t,ql,e,No(e)),Il(Vb,t)}}function Wb(e,t,n){e==="focusin"?(Yf(),Ul=t,ql=n,Ul.attachEvent("onpropertychange",Zf)):e==="focusout"&&Yf()}function Hb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ji(ql)}function Qb(e,t){if(e==="click")return Ji(t)}function Kb(e,t){if(e==="input"||e==="change")return Ji(t)}function Jb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var Nr=typeof Object.is=="function"?Object.is:Jb;function Vl(e,t){if(Nr(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var s=n[a];if(!Ze.call(t,s)||!Nr(e[s],t[s]))return!1}return!0}function ep(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function tp(e,t){var n=ep(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=ep(n)}}function rp(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?rp(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function np(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=Ar(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=Ar(e.document)}return t}function Xu(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Xb=Ur&&"documentMode"in document&&11>=document.documentMode,Oo=null,Gu=null,Wl=null,Yu=!1;function ap(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;Yu||Oo==null||Oo!==Ar(a)||(a=Oo,"selectionStart"in a&&Xu(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),Wl&&Vl(Wl,a)||(Wl=a,a=Ms(Gu,"onSelect"),0<a.length&&(t=new Ft("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=Oo)))}function Ha(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var Po={animationend:Ha("Animation","AnimationEnd"),animationiteration:Ha("Animation","AnimationIteration"),animationstart:Ha("Animation","AnimationStart"),transitionrun:Ha("Transition","TransitionRun"),transitionstart:Ha("Transition","TransitionStart"),transitioncancel:Ha("Transition","TransitionCancel"),transitionend:Ha("Transition","TransitionEnd")},Zu={},op={};Ur&&(op=document.createElement("div").style,"AnimationEvent"in window||(delete Po.animationend.animation,delete Po.animationiteration.animation,delete Po.animationstart.animation),"TransitionEvent"in window||delete Po.transitionend.transition);function Qa(e){if(Zu[e])return Zu[e];if(!Po[e])return e;var t=Po[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in op)return Zu[e]=t[n];return e}var lp=Qa("animationend"),ip=Qa("animationiteration"),sp=Qa("animationstart"),Gb=Qa("transitionrun"),Yb=Qa("transitionstart"),Zb=Qa("transitioncancel"),up=Qa("transitionend"),cp=new Map,ec="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");ec.push("scrollEnd");function an(e,t){cp.set(e,t),xn(t,[e])}var Gi=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},qr=[],zo=0,tc=0;function Yi(){for(var e=zo,t=tc=zo=0;t<e;){var n=qr[t];qr[t++]=null;var a=qr[t];qr[t++]=null;var s=qr[t];qr[t++]=null;var c=qr[t];if(qr[t++]=null,a!==null&&s!==null){var p=a.pending;p===null?s.next=s:(s.next=p.next,p.next=s),a.pending=s}c!==0&&dp(n,s,c)}}function Zi(e,t,n,a){qr[zo++]=e,qr[zo++]=t,qr[zo++]=n,qr[zo++]=a,tc|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function rc(e,t,n,a){return Zi(e,t,n,a),es(e)}function Ka(e,t){return Zi(e,null,null,t),es(e)}function dp(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var s=!1,c=e.return;c!==null;)c.childLanes|=n,a=c.alternate,a!==null&&(a.childLanes|=n),c.tag===22&&(e=c.stateNode,e===null||e._visibility&1||(s=!0)),e=c,c=c.return;return e.tag===3?(c=e.stateNode,s&&t!==null&&(s=31-rr(n),e=c.hiddenUpdates,a=e[s],a===null?e[s]=[t]:a.push(t),t.lane=n|536870912),c):null}function es(e){if(50<pi)throw pi=0,dd=null,Error(u(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var To={};function ek(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function _r(e,t,n,a){return new ek(e,t,n,a)}function nc(e){return e=e.prototype,!(!e||!e.isReactComponent)}function An(e,t){var n=e.alternate;return n===null?(n=_r(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function fp(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function ts(e,t,n,a,s,c){var p=0;if(a=e,typeof e=="function")nc(e)&&(p=1);else if(typeof e=="string")p=ny(e,n,G.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case xe:return e=_r(31,n,t,s),e.elementType=xe,e.lanes=c,e;case $:return Ja(n.children,s,c,t);case A:p=8,s|=24;break;case O:return e=_r(12,n,t,s|2),e.elementType=O,e.lanes=c,e;case de:return e=_r(13,n,t,s),e.elementType=de,e.lanes=c,e;case oe:return e=_r(19,n,t,s),e.elementType=oe,e.lanes=c,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case I:p=10;break e;case U:p=9;break e;case S:p=11;break e;case X:p=14;break e;case Ce:p=16,a=null;break e}p=29,n=Error(u(130,e===null?"null":typeof e,"")),a=null}return t=_r(p,n,t,s),t.elementType=e,t.type=a,t.lanes=c,t}function Ja(e,t,n,a){return e=_r(7,e,a,t),e.lanes=n,e}function ac(e,t,n){return e=_r(6,e,null,t),e.lanes=n,e}function pp(e){var t=_r(18,null,null,0);return t.stateNode=e,t}function oc(e,t,n){return t=_r(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var hp=new WeakMap;function Vr(e,t){if(typeof e=="object"&&e!==null){var n=hp.get(e);return n!==void 0?n:(t={value:e,source:t,stack:He(t)},hp.set(e,t),t)}return{value:e,source:t,stack:He(t)}}var Lo=[],Io=0,rs=null,Hl=0,Wr=[],Hr=0,sa=null,pn=1,hn="";function Bn(e,t){Lo[Io++]=Hl,Lo[Io++]=rs,rs=e,Hl=t}function mp(e,t,n){Wr[Hr++]=pn,Wr[Hr++]=hn,Wr[Hr++]=sa,sa=e;var a=pn;e=hn;var s=32-rr(a)-1;a&=~(1<<s),n+=1;var c=32-rr(t)+s;if(30<c){var p=s-s%5;c=(a&(1<<p)-1).toString(32),a>>=p,s-=p,pn=1<<32-rr(t)+s|n<<s|a,hn=c+e}else pn=1<<c|n<<s|a,hn=e}function lc(e){e.return!==null&&(Bn(e,1),mp(e,1,0))}function ic(e){for(;e===rs;)rs=Lo[--Io],Lo[Io]=null,Hl=Lo[--Io],Lo[Io]=null;for(;e===sa;)sa=Wr[--Hr],Wr[Hr]=null,hn=Wr[--Hr],Wr[Hr]=null,pn=Wr[--Hr],Wr[Hr]=null}function gp(e,t){Wr[Hr++]=pn,Wr[Hr++]=hn,Wr[Hr++]=sa,pn=t.id,hn=t.overflow,sa=e}var qt=null,ct=null,Ve=!1,ua=null,Qr=!1,sc=Error(u(519));function ca(e){var t=Error(u(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw Ql(Vr(t,e)),sc}function vp(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[mt]=e,t[gt]=a,n){case"dialog":Me("cancel",t),Me("close",t);break;case"iframe":case"object":case"embed":Me("load",t);break;case"video":case"audio":for(n=0;n<mi.length;n++)Me(mi[n],t);break;case"source":Me("error",t);break;case"img":case"image":case"link":Me("error",t),Me("load",t);break;case"details":Me("toggle",t);break;case"input":Me("invalid",t),Ao(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":Me("invalid",t);break;case"textarea":Me("invalid",t),Vi(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||zm(t.textContent,n)?(a.popover!=null&&(Me("beforetoggle",t),Me("toggle",t)),a.onScroll!=null&&Me("scroll",t),a.onScrollEnd!=null&&Me("scrollend",t),a.onClick!=null&&(t.onclick=rn),t=!0):t=!1,t||ca(e,!0)}function bp(e){for(qt=e.return;qt;)switch(qt.tag){case 5:case 31:case 13:Qr=!1;return;case 27:case 3:Qr=!0;return;default:qt=qt.return}}function Mo(e){if(e!==qt)return!1;if(!Ve)return bp(e),Ve=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||Cd(e.type,e.memoizedProps)),n=!n),n&&ct&&ca(e),bp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));ct=Wm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));ct=Wm(e)}else t===27?(t=ct,Ca(e.type)?(e=Bd,Bd=null,ct=e):ct=t):ct=qt?Kr(e.stateNode.nextSibling):null;return!0}function Xa(){ct=qt=null,Ve=!1}function uc(){var e=ua;return e!==null&&(kr===null?kr=e:kr.push.apply(kr,e),ua=null),e}function Ql(e){ua===null?ua=[e]:ua.push(e)}var cc=w(null),Ga=null,Nn=null;function da(e,t,n){J(cc,t._currentValue),t._currentValue=n}function _n(e){e._currentValue=cc.current,z(cc)}function dc(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function fc(e,t,n,a){var s=e.child;for(s!==null&&(s.return=e);s!==null;){var c=s.dependencies;if(c!==null){var p=s.child;c=c.firstContext;e:for(;c!==null;){var m=c;c=s;for(var x=0;x<t.length;x++)if(m.context===t[x]){c.lanes|=n,m=c.alternate,m!==null&&(m.lanes|=n),dc(c.return,n,e),a||(p=null);break e}c=m.next}}else if(s.tag===18){if(p=s.return,p===null)throw Error(u(341));p.lanes|=n,c=p.alternate,c!==null&&(c.lanes|=n),dc(p,n,e),p=null}else p=s.child;if(p!==null)p.return=s;else for(p=s;p!==null;){if(p===e){p=null;break}if(s=p.sibling,s!==null){s.return=p.return,p=s;break}p=p.return}s=p}}function $o(e,t,n,a){e=null;for(var s=t,c=!1;s!==null;){if(!c){if((s.flags&524288)!==0)c=!0;else if((s.flags&262144)!==0)break}if(s.tag===10){var p=s.alternate;if(p===null)throw Error(u(387));if(p=p.memoizedProps,p!==null){var m=s.type;Nr(s.pendingProps.value,p.value)||(e!==null?e.push(m):e=[m])}}else if(s===Ee.current){if(p=s.alternate,p===null)throw Error(u(387));p.memoizedState.memoizedState!==s.memoizedState.memoizedState&&(e!==null?e.push(yi):e=[yi])}s=s.return}e!==null&&fc(t,e,n,a),t.flags|=262144}function ns(e){for(e=e.firstContext;e!==null;){if(!Nr(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Ya(e){Ga=e,Nn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Vt(e){return kp(Ga,e)}function as(e,t){return Ga===null&&Ya(e),kp(e,t)}function kp(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},Nn===null){if(e===null)throw Error(u(308));Nn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else Nn=Nn.next=t;return n}var tk=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},rk=o.unstable_scheduleCallback,nk=o.unstable_NormalPriority,Nt={$$typeof:I,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function pc(){return{controller:new tk,data:new Map,refCount:0}}function Kl(e){e.refCount--,e.refCount===0&&rk(nk,function(){e.controller.abort()})}var Jl=null,hc=0,Uo=0,qo=null;function ak(e,t){if(Jl===null){var n=Jl=[];hc=0,Uo=vd(),qo={status:"pending",value:void 0,then:function(a){n.push(a)}}}return hc++,t.then(yp,yp),t}function yp(){if(--hc===0&&Jl!==null){qo!==null&&(qo.status="fulfilled");var e=Jl;Jl=null,Uo=0,qo=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function ok(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(s){n.push(s)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var s=0;s<n.length;s++)(0,n[s])(t)},function(s){for(a.status="rejected",a.reason=s,s=0;s<n.length;s++)(0,n[s])(void 0)}),a}var wp=Q.S;Q.S=function(e,t){am=Pt(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ak(e,t),wp!==null&&wp(e,t)};var Za=w(null);function mc(){var e=Za.current;return e!==null?e:lt.pooledCache}function os(e,t){t===null?J(Za,Za.current):J(Za,t.pool)}function xp(){var e=mc();return e===null?null:{parent:Nt._currentValue,pool:e}}var Vo=Error(u(460)),gc=Error(u(474)),ls=Error(u(542)),is={then:function(){}};function Ep(e){return e=e.status,e==="fulfilled"||e==="rejected"}function Cp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(rn,rn),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Fp(e),e;default:if(typeof t.status=="string")t.then(rn,rn);else{if(e=lt,e!==null&&100<e.shellSuspendCounter)throw Error(u(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var s=t;s.status="fulfilled",s.value=a}},function(a){if(t.status==="pending"){var s=t;s.status="rejected",s.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Fp(e),e}throw to=t,Vo}}function eo(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(to=n,Vo):n}}var to=null;function Sp(){if(to===null)throw Error(u(459));var e=to;return to=null,e}function Fp(e){if(e===Vo||e===ls)throw Error(u(483))}var Wo=null,Xl=0;function ss(e){var t=Xl;return Xl+=1,Wo===null&&(Wo=[]),Cp(Wo,e,t)}function Gl(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function us(e,t){throw t.$$typeof===N?Error(u(525)):(e=Object.prototype.toString.call(t),Error(u(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function Dp(e){function t(B,F){if(e){var _=B.deletions;_===null?(B.deletions=[F],B.flags|=16):_.push(F)}}function n(B,F){if(!e)return null;for(;F!==null;)t(B,F),F=F.sibling;return null}function a(B){for(var F=new Map;B!==null;)B.key!==null?F.set(B.key,B):F.set(B.index,B),B=B.sibling;return F}function s(B,F){return B=An(B,F),B.index=0,B.sibling=null,B}function c(B,F,_){return B.index=_,e?(_=B.alternate,_!==null?(_=_.index,_<F?(B.flags|=67108866,F):_):(B.flags|=67108866,F)):(B.flags|=1048576,F)}function p(B){return e&&B.alternate===null&&(B.flags|=67108866),B}function m(B,F,_,W){return F===null||F.tag!==6?(F=ac(_,B.mode,W),F.return=B,F):(F=s(F,_),F.return=B,F)}function x(B,F,_,W){var we=_.type;return we===$?q(B,F,_.props.children,W,_.key):F!==null&&(F.elementType===we||typeof we=="object"&&we!==null&&we.$$typeof===Ce&&eo(we)===F.type)?(F=s(F,_.props),Gl(F,_),F.return=B,F):(F=ts(_.type,_.key,_.props,null,B.mode,W),Gl(F,_),F.return=B,F)}function j(B,F,_,W){return F===null||F.tag!==4||F.stateNode.containerInfo!==_.containerInfo||F.stateNode.implementation!==_.implementation?(F=oc(_,B.mode,W),F.return=B,F):(F=s(F,_.children||[]),F.return=B,F)}function q(B,F,_,W,we){return F===null||F.tag!==7?(F=Ja(_,B.mode,W,we),F.return=B,F):(F=s(F,_),F.return=B,F)}function K(B,F,_){if(typeof F=="string"&&F!==""||typeof F=="number"||typeof F=="bigint")return F=ac(""+F,B.mode,_),F.return=B,F;if(typeof F=="object"&&F!==null){switch(F.$$typeof){case L:return _=ts(F.type,F.key,F.props,null,B.mode,_),Gl(_,F),_.return=B,_;case C:return F=oc(F,B.mode,_),F.return=B,F;case Ce:return F=eo(F),K(B,F,_)}if(H(F)||te(F))return F=Ja(F,B.mode,_,null),F.return=B,F;if(typeof F.then=="function")return K(B,ss(F),_);if(F.$$typeof===I)return K(B,as(B,F),_);us(B,F)}return null}function R(B,F,_,W){var we=F!==null?F.key:null;if(typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint")return we!==null?null:m(B,F,""+_,W);if(typeof _=="object"&&_!==null){switch(_.$$typeof){case L:return _.key===we?x(B,F,_,W):null;case C:return _.key===we?j(B,F,_,W):null;case Ce:return _=eo(_),R(B,F,_,W)}if(H(_)||te(_))return we!==null?null:q(B,F,_,W,null);if(typeof _.then=="function")return R(B,F,ss(_),W);if(_.$$typeof===I)return R(B,F,as(B,_),W);us(B,_)}return null}function T(B,F,_,W,we){if(typeof W=="string"&&W!==""||typeof W=="number"||typeof W=="bigint")return B=B.get(_)||null,m(F,B,""+W,we);if(typeof W=="object"&&W!==null){switch(W.$$typeof){case L:return B=B.get(W.key===null?_:W.key)||null,x(F,B,W,we);case C:return B=B.get(W.key===null?_:W.key)||null,j(F,B,W,we);case Ce:return W=eo(W),T(B,F,_,W,we)}if(H(W)||te(W))return B=B.get(_)||null,q(F,B,W,we,null);if(typeof W.then=="function")return T(B,F,_,ss(W),we);if(W.$$typeof===I)return T(B,F,_,as(F,W),we);us(F,W)}return null}function pe(B,F,_,W){for(var we=null,Je=null,ge=F,je=F=0,Ue=null;ge!==null&&je<_.length;je++){ge.index>je?(Ue=ge,ge=null):Ue=ge.sibling;var Xe=R(B,ge,_[je],W);if(Xe===null){ge===null&&(ge=Ue);break}e&&ge&&Xe.alternate===null&&t(B,ge),F=c(Xe,F,je),Je===null?we=Xe:Je.sibling=Xe,Je=Xe,ge=Ue}if(je===_.length)return n(B,ge),Ve&&Bn(B,je),we;if(ge===null){for(;je<_.length;je++)ge=K(B,_[je],W),ge!==null&&(F=c(ge,F,je),Je===null?we=ge:Je.sibling=ge,Je=ge);return Ve&&Bn(B,je),we}for(ge=a(ge);je<_.length;je++)Ue=T(ge,B,je,_[je],W),Ue!==null&&(e&&Ue.alternate!==null&&ge.delete(Ue.key===null?je:Ue.key),F=c(Ue,F,je),Je===null?we=Ue:Je.sibling=Ue,Je=Ue);return e&&ge.forEach(function(Ba){return t(B,Ba)}),Ve&&Bn(B,je),we}function Se(B,F,_,W){if(_==null)throw Error(u(151));for(var we=null,Je=null,ge=F,je=F=0,Ue=null,Xe=_.next();ge!==null&&!Xe.done;je++,Xe=_.next()){ge.index>je?(Ue=ge,ge=null):Ue=ge.sibling;var Ba=R(B,ge,Xe.value,W);if(Ba===null){ge===null&&(ge=Ue);break}e&&ge&&Ba.alternate===null&&t(B,ge),F=c(Ba,F,je),Je===null?we=Ba:Je.sibling=Ba,Je=Ba,ge=Ue}if(Xe.done)return n(B,ge),Ve&&Bn(B,je),we;if(ge===null){for(;!Xe.done;je++,Xe=_.next())Xe=K(B,Xe.value,W),Xe!==null&&(F=c(Xe,F,je),Je===null?we=Xe:Je.sibling=Xe,Je=Xe);return Ve&&Bn(B,je),we}for(ge=a(ge);!Xe.done;je++,Xe=_.next())Xe=T(ge,B,je,Xe.value,W),Xe!==null&&(e&&Xe.alternate!==null&&ge.delete(Xe.key===null?je:Xe.key),F=c(Xe,F,je),Je===null?we=Xe:Je.sibling=Xe,Je=Xe);return e&&ge.forEach(function(hy){return t(B,hy)}),Ve&&Bn(B,je),we}function ot(B,F,_,W){if(typeof _=="object"&&_!==null&&_.type===$&&_.key===null&&(_=_.props.children),typeof _=="object"&&_!==null){switch(_.$$typeof){case L:e:{for(var we=_.key;F!==null;){if(F.key===we){if(we=_.type,we===$){if(F.tag===7){n(B,F.sibling),W=s(F,_.props.children),W.return=B,B=W;break e}}else if(F.elementType===we||typeof we=="object"&&we!==null&&we.$$typeof===Ce&&eo(we)===F.type){n(B,F.sibling),W=s(F,_.props),Gl(W,_),W.return=B,B=W;break e}n(B,F);break}else t(B,F);F=F.sibling}_.type===$?(W=Ja(_.props.children,B.mode,W,_.key),W.return=B,B=W):(W=ts(_.type,_.key,_.props,null,B.mode,W),Gl(W,_),W.return=B,B=W)}return p(B);case C:e:{for(we=_.key;F!==null;){if(F.key===we)if(F.tag===4&&F.stateNode.containerInfo===_.containerInfo&&F.stateNode.implementation===_.implementation){n(B,F.sibling),W=s(F,_.children||[]),W.return=B,B=W;break e}else{n(B,F);break}else t(B,F);F=F.sibling}W=oc(_,B.mode,W),W.return=B,B=W}return p(B);case Ce:return _=eo(_),ot(B,F,_,W)}if(H(_))return pe(B,F,_,W);if(te(_)){if(we=te(_),typeof we!="function")throw Error(u(150));return _=we.call(_),Se(B,F,_,W)}if(typeof _.then=="function")return ot(B,F,ss(_),W);if(_.$$typeof===I)return ot(B,F,as(B,_),W);us(B,_)}return typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint"?(_=""+_,F!==null&&F.tag===6?(n(B,F.sibling),W=s(F,_),W.return=B,B=W):(n(B,F),W=ac(_,B.mode,W),W.return=B,B=W),p(B)):n(B,F)}return function(B,F,_,W){try{Xl=0;var we=ot(B,F,_,W);return Wo=null,we}catch(ge){if(ge===Vo||ge===ls)throw ge;var Je=_r(29,ge,null,B.mode);return Je.lanes=W,Je.return=B,Je}finally{}}}var ro=Dp(!0),Ap=Dp(!1),fa=!1;function vc(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function bc(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function pa(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function ha(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(Ge&2)!==0){var s=a.pending;return s===null?t.next=t:(t.next=s.next,s.next=t),a.pending=t,t=es(e),dp(e,null,n),t}return Zi(e,a,t,n),es(e)}function Yl(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,zt(e,n)}}function kc(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var s=null,c=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};c===null?s=c=p:c=c.next=p,n=n.next}while(n!==null);c===null?s=c=t:c=c.next=t}else s=c=t;n={baseState:a.baseState,firstBaseUpdate:s,lastBaseUpdate:c,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var yc=!1;function Zl(){if(yc){var e=qo;if(e!==null)throw e}}function ei(e,t,n,a){yc=!1;var s=e.updateQueue;fa=!1;var c=s.firstBaseUpdate,p=s.lastBaseUpdate,m=s.shared.pending;if(m!==null){s.shared.pending=null;var x=m,j=x.next;x.next=null,p===null?c=j:p.next=j,p=x;var q=e.alternate;q!==null&&(q=q.updateQueue,m=q.lastBaseUpdate,m!==p&&(m===null?q.firstBaseUpdate=j:m.next=j,q.lastBaseUpdate=x))}if(c!==null){var K=s.baseState;p=0,q=j=x=null,m=c;do{var R=m.lane&-536870913,T=R!==m.lane;if(T?($e&R)===R:(a&R)===R){R!==0&&R===Uo&&(yc=!0),q!==null&&(q=q.next={lane:0,tag:m.tag,payload:m.payload,callback:null,next:null});e:{var pe=e,Se=m;R=t;var ot=n;switch(Se.tag){case 1:if(pe=Se.payload,typeof pe=="function"){K=pe.call(ot,K,R);break e}K=pe;break e;case 3:pe.flags=pe.flags&-65537|128;case 0:if(pe=Se.payload,R=typeof pe=="function"?pe.call(ot,K,R):pe,R==null)break e;K=y({},K,R);break e;case 2:fa=!0}}R=m.callback,R!==null&&(e.flags|=64,T&&(e.flags|=8192),T=s.callbacks,T===null?s.callbacks=[R]:T.push(R))}else T={lane:R,tag:m.tag,payload:m.payload,callback:m.callback,next:null},q===null?(j=q=T,x=K):q=q.next=T,p|=R;if(m=m.next,m===null){if(m=s.shared.pending,m===null)break;T=m,m=T.next,T.next=null,s.lastBaseUpdate=T,s.shared.pending=null}}while(!0);q===null&&(x=K),s.baseState=x,s.firstBaseUpdate=j,s.lastBaseUpdate=q,c===null&&(s.shared.lanes=0),ka|=p,e.lanes=p,e.memoizedState=K}}function Bp(e,t){if(typeof e!="function")throw Error(u(191,e));e.call(t)}function Np(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)Bp(n[e],t)}var Ho=w(null),cs=w(0);function _p(e,t){e=Mn,J(cs,e),J(Ho,t),Mn=e|t.baseLanes}function wc(){J(cs,Mn),J(Ho,Ho.current)}function xc(){Mn=cs.current,z(Ho),z(cs)}var jr=w(null),on=null;function ma(e){var t=e.alternate;J(Dt,Dt.current&1),J(jr,e),on===null&&(t===null||Ho.current!==null||t.memoizedState!==null)&&(on=e)}function Ec(e){J(Dt,Dt.current),J(jr,e),on===null&&(on=e)}function jp(e){e.tag===22?(J(Dt,Dt.current),J(jr,e),on===null&&(on=e)):ga()}function ga(){J(Dt,Dt.current),J(jr,jr.current)}function Rr(e){z(jr),on===e&&(on=null),z(Dt)}var Dt=w(0);function ds(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||Dd(n)||Ad(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var jn=0,Ne=null,nt=null,_t=null,fs=!1,Qo=!1,no=!1,ps=0,ti=0,Ko=null,lk=0;function wt(){throw Error(u(321))}function Cc(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!Nr(e[n],t[n]))return!1;return!0}function Sc(e,t,n,a,s,c){return jn=c,Ne=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,Q.H=e===null||e.memoizedState===null?mh:Mc,no=!1,c=n(a,s),no=!1,Qo&&(c=Op(t,n,a,s)),Rp(e),c}function Rp(e){Q.H=ai;var t=nt!==null&&nt.next!==null;if(jn=0,_t=nt=Ne=null,fs=!1,ti=0,Ko=null,t)throw Error(u(300));e===null||jt||(e=e.dependencies,e!==null&&ns(e)&&(jt=!0))}function Op(e,t,n,a){Ne=e;var s=0;do{if(Qo&&(Ko=null),ti=0,Qo=!1,25<=s)throw Error(u(301));if(s+=1,_t=nt=null,e.updateQueue!=null){var c=e.updateQueue;c.lastEffect=null,c.events=null,c.stores=null,c.memoCache!=null&&(c.memoCache.index=0)}Q.H=gh,c=t(n,a)}while(Qo);return c}function ik(){var e=Q.H,t=e.useState()[0];return t=typeof t.then=="function"?ri(t):t,e=e.useState()[0],(nt!==null?nt.memoizedState:null)!==e&&(Ne.flags|=1024),t}function Fc(){var e=ps!==0;return ps=0,e}function Dc(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function Ac(e){if(fs){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}fs=!1}jn=0,_t=nt=Ne=null,Qo=!1,ti=ps=0,Ko=null}function lr(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return _t===null?Ne.memoizedState=_t=e:_t=_t.next=e,_t}function At(){if(nt===null){var e=Ne.alternate;e=e!==null?e.memoizedState:null}else e=nt.next;var t=_t===null?Ne.memoizedState:_t.next;if(t!==null)_t=t,nt=e;else{if(e===null)throw Ne.alternate===null?Error(u(467)):Error(u(310));nt=e,e={memoizedState:nt.memoizedState,baseState:nt.baseState,baseQueue:nt.baseQueue,queue:nt.queue,next:null},_t===null?Ne.memoizedState=_t=e:_t=_t.next=e}return _t}function hs(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function ri(e){var t=ti;return ti+=1,Ko===null&&(Ko=[]),e=Cp(Ko,e,t),t=Ne,(_t===null?t.memoizedState:_t.next)===null&&(t=t.alternate,Q.H=t===null||t.memoizedState===null?mh:Mc),e}function ms(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return ri(e);if(e.$$typeof===I)return Vt(e)}throw Error(u(438,String(e)))}function Bc(e){var t=null,n=Ne.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=Ne.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(s){return s.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=hs(),Ne.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=ue;return t.index++,n}function Rn(e,t){return typeof t=="function"?t(e):t}function gs(e){var t=At();return Nc(t,nt,e)}function Nc(e,t,n){var a=e.queue;if(a===null)throw Error(u(311));a.lastRenderedReducer=n;var s=e.baseQueue,c=a.pending;if(c!==null){if(s!==null){var p=s.next;s.next=c.next,c.next=p}t.baseQueue=s=c,a.pending=null}if(c=e.baseState,s===null)e.memoizedState=c;else{t=s.next;var m=p=null,x=null,j=t,q=!1;do{var K=j.lane&-536870913;if(K!==j.lane?($e&K)===K:(jn&K)===K){var R=j.revertLane;if(R===0)x!==null&&(x=x.next={lane:0,revertLane:0,gesture:null,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null}),K===Uo&&(q=!0);else if((jn&R)===R){j=j.next,R===Uo&&(q=!0);continue}else K={lane:0,revertLane:j.revertLane,gesture:null,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null},x===null?(m=x=K,p=c):x=x.next=K,Ne.lanes|=R,ka|=R;K=j.action,no&&n(c,K),c=j.hasEagerState?j.eagerState:n(c,K)}else R={lane:K,revertLane:j.revertLane,gesture:j.gesture,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null},x===null?(m=x=R,p=c):x=x.next=R,Ne.lanes|=K,ka|=K;j=j.next}while(j!==null&&j!==t);if(x===null?p=c:x.next=m,!Nr(c,e.memoizedState)&&(jt=!0,q&&(n=qo,n!==null)))throw n;e.memoizedState=c,e.baseState=p,e.baseQueue=x,a.lastRenderedState=c}return s===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function _c(e){var t=At(),n=t.queue;if(n===null)throw Error(u(311));n.lastRenderedReducer=e;var a=n.dispatch,s=n.pending,c=t.memoizedState;if(s!==null){n.pending=null;var p=s=s.next;do c=e(c,p.action),p=p.next;while(p!==s);Nr(c,t.memoizedState)||(jt=!0),t.memoizedState=c,t.baseQueue===null&&(t.baseState=c),n.lastRenderedState=c}return[c,a]}function Pp(e,t,n){var a=Ne,s=At(),c=Ve;if(c){if(n===void 0)throw Error(u(407));n=n()}else n=t();var p=!Nr((nt||s).memoizedState,n);if(p&&(s.memoizedState=n,jt=!0),s=s.queue,Oc(Lp.bind(null,a,s,e),[e]),s.getSnapshot!==t||p||_t!==null&&_t.memoizedState.tag&1){if(a.flags|=2048,Jo(9,{destroy:void 0},Tp.bind(null,a,s,n,t),null),lt===null)throw Error(u(349));c||(jn&127)!==0||zp(a,t,n)}return n}function zp(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=Ne.updateQueue,t===null?(t=hs(),Ne.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Tp(e,t,n,a){t.value=n,t.getSnapshot=a,Ip(t)&&Mp(e)}function Lp(e,t,n){return n(function(){Ip(t)&&Mp(e)})}function Ip(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!Nr(e,n)}catch{return!0}}function Mp(e){var t=Ka(e,2);t!==null&&yr(t,e,2)}function jc(e){var t=lr();if(typeof e=="function"){var n=e;if(e=n(),no){Sr(!0);try{n()}finally{Sr(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Rn,lastRenderedState:e},t}function $p(e,t,n,a){return e.baseState=n,Nc(e,nt,typeof a=="function"?a:Rn)}function sk(e,t,n,a,s){if(ks(e))throw Error(u(485));if(e=t.action,e!==null){var c={payload:s,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){c.listeners.push(p)}};Q.T!==null?n(!0):c.isTransition=!1,a(c),n=t.pending,n===null?(c.next=t.pending=c,Up(t,c)):(c.next=n.next,t.pending=n.next=c)}}function Up(e,t){var n=t.action,a=t.payload,s=e.state;if(t.isTransition){var c=Q.T,p={};Q.T=p;try{var m=n(s,a),x=Q.S;x!==null&&x(p,m),qp(e,t,m)}catch(j){Rc(e,t,j)}finally{c!==null&&p.types!==null&&(c.types=p.types),Q.T=c}}else try{c=n(s,a),qp(e,t,c)}catch(j){Rc(e,t,j)}}function qp(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){Vp(e,t,a)},function(a){return Rc(e,t,a)}):Vp(e,t,n)}function Vp(e,t,n){t.status="fulfilled",t.value=n,Wp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,Up(e,n)))}function Rc(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Wp(t),t=t.next;while(t!==a)}e.action=null}function Wp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Hp(e,t){return t}function Qp(e,t){if(Ve){var n=lt.formState;if(n!==null){e:{var a=Ne;if(Ve){if(ct){t:{for(var s=ct,c=Qr;s.nodeType!==8;){if(!c){s=null;break t}if(s=Kr(s.nextSibling),s===null){s=null;break t}}c=s.data,s=c==="F!"||c==="F"?s:null}if(s){ct=Kr(s.nextSibling),a=s.data==="F!";break e}}ca(a)}a=!1}a&&(t=n[0])}}return n=lr(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Hp,lastRenderedState:t},n.queue=a,n=fh.bind(null,Ne,a),a.dispatch=n,a=jc(!1),c=Ic.bind(null,Ne,!1,a.queue),a=lr(),s={state:t,dispatch:null,action:e,pending:null},a.queue=s,n=sk.bind(null,Ne,s,c,n),s.dispatch=n,a.memoizedState=e,[t,n,!1]}function Kp(e){var t=At();return Jp(t,nt,e)}function Jp(e,t,n){if(t=Nc(e,t,Hp)[0],e=gs(Rn)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=ri(t)}catch(p){throw p===Vo?ls:p}else a=t;t=At();var s=t.queue,c=s.dispatch;return n!==t.memoizedState&&(Ne.flags|=2048,Jo(9,{destroy:void 0},uk.bind(null,s,n),null)),[a,c,e]}function uk(e,t){e.action=t}function Xp(e){var t=At(),n=nt;if(n!==null)return Jp(t,n,e);At(),t=t.memoizedState,n=At();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function Jo(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=Ne.updateQueue,t===null&&(t=hs(),Ne.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function Gp(){return At().memoizedState}function vs(e,t,n,a){var s=lr();Ne.flags|=e,s.memoizedState=Jo(1|t,{destroy:void 0},n,a===void 0?null:a)}function bs(e,t,n,a){var s=At();a=a===void 0?null:a;var c=s.memoizedState.inst;nt!==null&&a!==null&&Cc(a,nt.memoizedState.deps)?s.memoizedState=Jo(t,c,n,a):(Ne.flags|=e,s.memoizedState=Jo(1|t,c,n,a))}function Yp(e,t){vs(8390656,8,e,t)}function Oc(e,t){bs(2048,8,e,t)}function ck(e){Ne.flags|=4;var t=Ne.updateQueue;if(t===null)t=hs(),Ne.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function Zp(e){var t=At().memoizedState;return ck({ref:t,nextImpl:e}),function(){if((Ge&2)!==0)throw Error(u(440));return t.impl.apply(void 0,arguments)}}function eh(e,t){return bs(4,2,e,t)}function th(e,t){return bs(4,4,e,t)}function rh(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function nh(e,t,n){n=n!=null?n.concat([e]):null,bs(4,4,rh.bind(null,t,e),n)}function Pc(){}function ah(e,t){var n=At();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&Cc(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function oh(e,t){var n=At();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&Cc(t,a[1]))return a[0];if(a=e(),no){Sr(!0);try{e()}finally{Sr(!1)}}return n.memoizedState=[a,t],a}function zc(e,t,n){return n===void 0||(jn&1073741824)!==0&&($e&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=lm(),Ne.lanes|=e,ka|=e,n)}function lh(e,t,n,a){return Nr(n,t)?n:Ho.current!==null?(e=zc(e,n,a),Nr(e,t)||(jt=!0),e):(jn&42)===0||(jn&1073741824)!==0&&($e&261930)===0?(jt=!0,e.memoizedState=n):(e=lm(),Ne.lanes|=e,ka|=e,t)}function ih(e,t,n,a,s){var c=M.p;M.p=c!==0&&8>c?c:8;var p=Q.T,m={};Q.T=m,Ic(e,!1,t,n);try{var x=s(),j=Q.S;if(j!==null&&j(m,x),x!==null&&typeof x=="object"&&typeof x.then=="function"){var q=ok(x,a);ni(e,t,q,zr(e))}else ni(e,t,a,zr(e))}catch(K){ni(e,t,{then:function(){},status:"rejected",reason:K},zr())}finally{M.p=c,p!==null&&m.types!==null&&(p.types=m.types),Q.T=p}}function dk(){}function Tc(e,t,n,a){if(e.tag!==5)throw Error(u(476));var s=sh(e).queue;ih(e,s,t,ke,n===null?dk:function(){return uh(e),n(a)})}function sh(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:ke,baseState:ke,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Rn,lastRenderedState:ke},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Rn,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function uh(e){var t=sh(e);t.next===null&&(t=e.alternate.memoizedState),ni(e,t.next.queue,{},zr())}function Lc(){return Vt(yi)}function ch(){return At().memoizedState}function dh(){return At().memoizedState}function fk(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=zr();e=pa(n);var a=ha(t,e,n);a!==null&&(yr(a,t,n),Yl(a,t,n)),t={cache:pc()},e.payload=t;return}t=t.return}}function pk(e,t,n){var a=zr();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},ks(e)?ph(t,n):(n=rc(e,t,n,a),n!==null&&(yr(n,e,a),hh(n,t,a)))}function fh(e,t,n){var a=zr();ni(e,t,n,a)}function ni(e,t,n,a){var s={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(ks(e))ph(t,s);else{var c=e.alternate;if(e.lanes===0&&(c===null||c.lanes===0)&&(c=t.lastRenderedReducer,c!==null))try{var p=t.lastRenderedState,m=c(p,n);if(s.hasEagerState=!0,s.eagerState=m,Nr(m,p))return Zi(e,t,s,0),lt===null&&Yi(),!1}catch{}finally{}if(n=rc(e,t,s,a),n!==null)return yr(n,e,a),hh(n,t,a),!0}return!1}function Ic(e,t,n,a){if(a={lane:2,revertLane:vd(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},ks(e)){if(t)throw Error(u(479))}else t=rc(e,n,a,2),t!==null&&yr(t,e,2)}function ks(e){var t=e.alternate;return e===Ne||t!==null&&t===Ne}function ph(e,t){Qo=fs=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function hh(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,zt(e,n)}}var ai={readContext:Vt,use:ms,useCallback:wt,useContext:wt,useEffect:wt,useImperativeHandle:wt,useLayoutEffect:wt,useInsertionEffect:wt,useMemo:wt,useReducer:wt,useRef:wt,useState:wt,useDebugValue:wt,useDeferredValue:wt,useTransition:wt,useSyncExternalStore:wt,useId:wt,useHostTransitionStatus:wt,useFormState:wt,useActionState:wt,useOptimistic:wt,useMemoCache:wt,useCacheRefresh:wt};ai.useEffectEvent=wt;var mh={readContext:Vt,use:ms,useCallback:function(e,t){return lr().memoizedState=[e,t===void 0?null:t],e},useContext:Vt,useEffect:Yp,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,vs(4194308,4,rh.bind(null,t,e),n)},useLayoutEffect:function(e,t){return vs(4194308,4,e,t)},useInsertionEffect:function(e,t){vs(4,2,e,t)},useMemo:function(e,t){var n=lr();t=t===void 0?null:t;var a=e();if(no){Sr(!0);try{e()}finally{Sr(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=lr();if(n!==void 0){var s=n(t);if(no){Sr(!0);try{n(t)}finally{Sr(!1)}}}else s=t;return a.memoizedState=a.baseState=s,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:s},a.queue=e,e=e.dispatch=pk.bind(null,Ne,e),[a.memoizedState,e]},useRef:function(e){var t=lr();return e={current:e},t.memoizedState=e},useState:function(e){e=jc(e);var t=e.queue,n=fh.bind(null,Ne,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:Pc,useDeferredValue:function(e,t){var n=lr();return zc(n,e,t)},useTransition:function(){var e=jc(!1);return e=ih.bind(null,Ne,e.queue,!0,!1),lr().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=Ne,s=lr();if(Ve){if(n===void 0)throw Error(u(407));n=n()}else{if(n=t(),lt===null)throw Error(u(349));($e&127)!==0||zp(a,t,n)}s.memoizedState=n;var c={value:n,getSnapshot:t};return s.queue=c,Yp(Lp.bind(null,a,c,e),[e]),a.flags|=2048,Jo(9,{destroy:void 0},Tp.bind(null,a,c,n,t),null),n},useId:function(){var e=lr(),t=lt.identifierPrefix;if(Ve){var n=hn,a=pn;n=(a&~(1<<32-rr(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=ps++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=lk++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:Lc,useFormState:Qp,useActionState:Qp,useOptimistic:function(e){var t=lr();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=Ic.bind(null,Ne,!0,n),n.dispatch=t,[e,t]},useMemoCache:Bc,useCacheRefresh:function(){return lr().memoizedState=fk.bind(null,Ne)},useEffectEvent:function(e){var t=lr(),n={impl:e};return t.memoizedState=n,function(){if((Ge&2)!==0)throw Error(u(440));return n.impl.apply(void 0,arguments)}}},Mc={readContext:Vt,use:ms,useCallback:ah,useContext:Vt,useEffect:Oc,useImperativeHandle:nh,useInsertionEffect:eh,useLayoutEffect:th,useMemo:oh,useReducer:gs,useRef:Gp,useState:function(){return gs(Rn)},useDebugValue:Pc,useDeferredValue:function(e,t){var n=At();return lh(n,nt.memoizedState,e,t)},useTransition:function(){var e=gs(Rn)[0],t=At().memoizedState;return[typeof e=="boolean"?e:ri(e),t]},useSyncExternalStore:Pp,useId:ch,useHostTransitionStatus:Lc,useFormState:Kp,useActionState:Kp,useOptimistic:function(e,t){var n=At();return $p(n,nt,e,t)},useMemoCache:Bc,useCacheRefresh:dh};Mc.useEffectEvent=Zp;var gh={readContext:Vt,use:ms,useCallback:ah,useContext:Vt,useEffect:Oc,useImperativeHandle:nh,useInsertionEffect:eh,useLayoutEffect:th,useMemo:oh,useReducer:_c,useRef:Gp,useState:function(){return _c(Rn)},useDebugValue:Pc,useDeferredValue:function(e,t){var n=At();return nt===null?zc(n,e,t):lh(n,nt.memoizedState,e,t)},useTransition:function(){var e=_c(Rn)[0],t=At().memoizedState;return[typeof e=="boolean"?e:ri(e),t]},useSyncExternalStore:Pp,useId:ch,useHostTransitionStatus:Lc,useFormState:Xp,useActionState:Xp,useOptimistic:function(e,t){var n=At();return nt!==null?$p(n,nt,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:Bc,useCacheRefresh:dh};gh.useEffectEvent=Zp;function $c(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:y({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var Uc={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=zr(),s=pa(a);s.payload=t,n!=null&&(s.callback=n),t=ha(e,s,a),t!==null&&(yr(t,e,a),Yl(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=zr(),s=pa(a);s.tag=1,s.payload=t,n!=null&&(s.callback=n),t=ha(e,s,a),t!==null&&(yr(t,e,a),Yl(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=zr(),a=pa(n);a.tag=2,t!=null&&(a.callback=t),t=ha(e,a,n),t!==null&&(yr(t,e,n),Yl(t,e,n))}};function vh(e,t,n,a,s,c,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,c,p):t.prototype&&t.prototype.isPureReactComponent?!Vl(n,a)||!Vl(s,c):!0}function bh(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&Uc.enqueueReplaceState(t,t.state,null)}function ao(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=y({},n));for(var s in e)n[s]===void 0&&(n[s]=e[s])}return n}function kh(e){Gi(e)}function yh(e){console.error(e)}function wh(e){Gi(e)}function ys(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function xh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(s){setTimeout(function(){throw s})}}function qc(e,t,n){return n=pa(n),n.tag=3,n.payload={element:null},n.callback=function(){ys(e,t)},n}function Eh(e){return e=pa(e),e.tag=3,e}function Ch(e,t,n,a){var s=n.type.getDerivedStateFromError;if(typeof s=="function"){var c=a.value;e.payload=function(){return s(c)},e.callback=function(){xh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){xh(t,n,a),typeof s!="function"&&(ya===null?ya=new Set([this]):ya.add(this));var m=a.stack;this.componentDidCatch(a.value,{componentStack:m!==null?m:""})})}function hk(e,t,n,a,s){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&$o(t,n,s,!0),n=jr.current,n!==null){switch(n.tag){case 31:case 13:return on===null?js():n.alternate===null&&xt===0&&(xt=3),n.flags&=-257,n.flags|=65536,n.lanes=s,a===is?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),hd(e,a,s)),!1;case 22:return n.flags|=65536,a===is?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),hd(e,a,s)),!1}throw Error(u(435,n.tag))}return hd(e,a,s),js(),!1}if(Ve)return t=jr.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=s,a!==sc&&(e=Error(u(422),{cause:a}),Ql(Vr(e,n)))):(a!==sc&&(t=Error(u(423),{cause:a}),Ql(Vr(t,n))),e=e.current.alternate,e.flags|=65536,s&=-s,e.lanes|=s,a=Vr(a,n),s=qc(e.stateNode,a,s),kc(e,s),xt!==4&&(xt=2)),!1;var c=Error(u(520),{cause:a});if(c=Vr(c,n),fi===null?fi=[c]:fi.push(c),xt!==4&&(xt=2),t===null)return!0;a=Vr(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=s&-s,n.lanes|=e,e=qc(n.stateNode,a,e),kc(n,e),!1;case 1:if(t=n.type,c=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||c!==null&&typeof c.componentDidCatch=="function"&&(ya===null||!ya.has(c))))return n.flags|=65536,s&=-s,n.lanes|=s,s=Eh(s),Ch(s,e,n,a),kc(n,s),!1}n=n.return}while(n!==null);return!1}var Vc=Error(u(461)),jt=!1;function Wt(e,t,n,a){t.child=e===null?Ap(t,null,n,a):ro(t,e.child,n,a)}function Sh(e,t,n,a,s){n=n.render;var c=t.ref;if("ref"in a){var p={};for(var m in a)m!=="ref"&&(p[m]=a[m])}else p=a;return Ya(t),a=Sc(e,t,n,p,c,s),m=Fc(),e!==null&&!jt?(Dc(e,t,s),On(e,t,s)):(Ve&&m&&lc(t),t.flags|=1,Wt(e,t,a,s),t.child)}function Fh(e,t,n,a,s){if(e===null){var c=n.type;return typeof c=="function"&&!nc(c)&&c.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=c,Dh(e,t,c,a,s)):(e=ts(n.type,null,a,t,t.mode,s),e.ref=t.ref,e.return=t,t.child=e)}if(c=e.child,!Yc(e,s)){var p=c.memoizedProps;if(n=n.compare,n=n!==null?n:Vl,n(p,a)&&e.ref===t.ref)return On(e,t,s)}return t.flags|=1,e=An(c,a),e.ref=t.ref,e.return=t,t.child=e}function Dh(e,t,n,a,s){if(e!==null){var c=e.memoizedProps;if(Vl(c,a)&&e.ref===t.ref)if(jt=!1,t.pendingProps=a=c,Yc(e,s))(e.flags&131072)!==0&&(jt=!0);else return t.lanes=e.lanes,On(e,t,s)}return Wc(e,t,n,a,s)}function Ah(e,t,n,a){var s=a.children,c=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(c=c!==null?c.baseLanes|n:n,e!==null){for(a=t.child=e.child,s=0;a!==null;)s=s|a.lanes|a.childLanes,a=a.sibling;a=s&~c}else a=0,t.child=null;return Bh(e,t,c,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&os(t,c!==null?c.cachePool:null),c!==null?_p(t,c):wc(),jp(t);else return a=t.lanes=536870912,Bh(e,t,c!==null?c.baseLanes|n:n,n,a)}else c!==null?(os(t,c.cachePool),_p(t,c),ga(),t.memoizedState=null):(e!==null&&os(t,null),wc(),ga());return Wt(e,t,s,n),t.child}function oi(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Bh(e,t,n,a,s){var c=mc();return c=c===null?null:{parent:Nt._currentValue,pool:c},t.memoizedState={baseLanes:n,cachePool:c},e!==null&&os(t,null),wc(),jp(t),e!==null&&$o(e,t,a,!0),t.childLanes=s,null}function ws(e,t){return t=Es({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Nh(e,t,n){return ro(t,e.child,null,n),e=ws(t,t.pendingProps),e.flags|=2,Rr(t),t.memoizedState=null,e}function mk(e,t,n){var a=t.pendingProps,s=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(Ve){if(a.mode==="hidden")return e=ws(t,a),t.lanes=536870912,oi(null,e);if(Ec(t),(e=ct)?(e=Vm(e,Qr),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:sa!==null?{id:pn,overflow:hn}:null,retryLane:536870912,hydrationErrors:null},n=pp(e),n.return=t,t.child=n,qt=t,ct=null)):e=null,e===null)throw ca(t);return t.lanes=536870912,null}return ws(t,a)}var c=e.memoizedState;if(c!==null){var p=c.dehydrated;if(Ec(t),s)if(t.flags&256)t.flags&=-257,t=Nh(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(u(558));else if(jt||$o(e,t,n,!1),s=(n&e.childLanes)!==0,jt||s){if(a=lt,a!==null&&(p=dn(a,n),p!==0&&p!==c.retryLane))throw c.retryLane=p,Ka(e,p),yr(a,e,p),Vc;js(),t=Nh(e,t,n)}else e=c.treeContext,ct=Kr(p.nextSibling),qt=t,Ve=!0,ua=null,Qr=!1,e!==null&&gp(t,e),t=ws(t,a),t.flags|=4096;return t}return e=An(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function xs(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(u(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function Wc(e,t,n,a,s){return Ya(t),n=Sc(e,t,n,a,void 0,s),a=Fc(),e!==null&&!jt?(Dc(e,t,s),On(e,t,s)):(Ve&&a&&lc(t),t.flags|=1,Wt(e,t,n,s),t.child)}function _h(e,t,n,a,s,c){return Ya(t),t.updateQueue=null,n=Op(t,a,n,s),Rp(e),a=Fc(),e!==null&&!jt?(Dc(e,t,c),On(e,t,c)):(Ve&&a&&lc(t),t.flags|=1,Wt(e,t,n,c),t.child)}function jh(e,t,n,a,s){if(Ya(t),t.stateNode===null){var c=To,p=n.contextType;typeof p=="object"&&p!==null&&(c=Vt(p)),c=new n(a,c),t.memoizedState=c.state!==null&&c.state!==void 0?c.state:null,c.updater=Uc,t.stateNode=c,c._reactInternals=t,c=t.stateNode,c.props=a,c.state=t.memoizedState,c.refs={},vc(t),p=n.contextType,c.context=typeof p=="object"&&p!==null?Vt(p):To,c.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&($c(t,n,p,a),c.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof c.getSnapshotBeforeUpdate=="function"||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(p=c.state,typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount(),p!==c.state&&Uc.enqueueReplaceState(c,c.state,null),ei(t,a,c,s),Zl(),c.state=t.memoizedState),typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){c=t.stateNode;var m=t.memoizedProps,x=ao(n,m);c.props=x;var j=c.context,q=n.contextType;p=To,typeof q=="object"&&q!==null&&(p=Vt(q));var K=n.getDerivedStateFromProps;q=typeof K=="function"||typeof c.getSnapshotBeforeUpdate=="function",m=t.pendingProps!==m,q||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(m||j!==p)&&bh(t,c,a,p),fa=!1;var R=t.memoizedState;c.state=R,ei(t,a,c,s),Zl(),j=t.memoizedState,m||R!==j||fa?(typeof K=="function"&&($c(t,n,K,a),j=t.memoizedState),(x=fa||vh(t,n,x,a,R,j,p))?(q||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount()),typeof c.componentDidMount=="function"&&(t.flags|=4194308)):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=j),c.props=a,c.state=j,c.context=p,a=x):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{c=t.stateNode,bc(e,t),p=t.memoizedProps,q=ao(n,p),c.props=q,K=t.pendingProps,R=c.context,j=n.contextType,x=To,typeof j=="object"&&j!==null&&(x=Vt(j)),m=n.getDerivedStateFromProps,(j=typeof m=="function"||typeof c.getSnapshotBeforeUpdate=="function")||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(p!==K||R!==x)&&bh(t,c,a,x),fa=!1,R=t.memoizedState,c.state=R,ei(t,a,c,s),Zl();var T=t.memoizedState;p!==K||R!==T||fa||e!==null&&e.dependencies!==null&&ns(e.dependencies)?(typeof m=="function"&&($c(t,n,m,a),T=t.memoizedState),(q=fa||vh(t,n,q,a,R,T,x)||e!==null&&e.dependencies!==null&&ns(e.dependencies))?(j||typeof c.UNSAFE_componentWillUpdate!="function"&&typeof c.componentWillUpdate!="function"||(typeof c.componentWillUpdate=="function"&&c.componentWillUpdate(a,T,x),typeof c.UNSAFE_componentWillUpdate=="function"&&c.UNSAFE_componentWillUpdate(a,T,x)),typeof c.componentDidUpdate=="function"&&(t.flags|=4),typeof c.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&R===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&R===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=T),c.props=a,c.state=T,c.context=x,a=q):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&R===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&R===e.memoizedState||(t.flags|=1024),a=!1)}return c=a,xs(e,t),a=(t.flags&128)!==0,c||a?(c=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:c.render(),t.flags|=1,e!==null&&a?(t.child=ro(t,e.child,null,s),t.child=ro(t,null,n,s)):Wt(e,t,n,s),t.memoizedState=c.state,e=t.child):e=On(e,t,s),e}function Rh(e,t,n,a){return Xa(),t.flags|=256,Wt(e,t,n,a),t.child}var Hc={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Qc(e){return{baseLanes:e,cachePool:xp()}}function Kc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=Pr),e}function Oh(e,t,n){var a=t.pendingProps,s=!1,c=(t.flags&128)!==0,p;if((p=c)||(p=e!==null&&e.memoizedState===null?!1:(Dt.current&2)!==0),p&&(s=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(Ve){if(s?ma(t):ga(),(e=ct)?(e=Vm(e,Qr),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:sa!==null?{id:pn,overflow:hn}:null,retryLane:536870912,hydrationErrors:null},n=pp(e),n.return=t,t.child=n,qt=t,ct=null)):e=null,e===null)throw ca(t);return Ad(e)?t.lanes=32:t.lanes=536870912,null}var m=a.children;return a=a.fallback,s?(ga(),s=t.mode,m=Es({mode:"hidden",children:m},s),a=Ja(a,s,n,null),m.return=t,a.return=t,m.sibling=a,t.child=m,a=t.child,a.memoizedState=Qc(n),a.childLanes=Kc(e,p,n),t.memoizedState=Hc,oi(null,a)):(ma(t),Jc(t,m))}var x=e.memoizedState;if(x!==null&&(m=x.dehydrated,m!==null)){if(c)t.flags&256?(ma(t),t.flags&=-257,t=Xc(e,t,n)):t.memoizedState!==null?(ga(),t.child=e.child,t.flags|=128,t=null):(ga(),m=a.fallback,s=t.mode,a=Es({mode:"visible",children:a.children},s),m=Ja(m,s,n,null),m.flags|=2,a.return=t,m.return=t,a.sibling=m,t.child=a,ro(t,e.child,null,n),a=t.child,a.memoizedState=Qc(n),a.childLanes=Kc(e,p,n),t.memoizedState=Hc,t=oi(null,a));else if(ma(t),Ad(m)){if(p=m.nextSibling&&m.nextSibling.dataset,p)var j=p.dgst;p=j,a=Error(u(419)),a.stack="",a.digest=p,Ql({value:a,source:null,stack:null}),t=Xc(e,t,n)}else if(jt||$o(e,t,n,!1),p=(n&e.childLanes)!==0,jt||p){if(p=lt,p!==null&&(a=dn(p,n),a!==0&&a!==x.retryLane))throw x.retryLane=a,Ka(e,a),yr(p,e,a),Vc;Dd(m)||js(),t=Xc(e,t,n)}else Dd(m)?(t.flags|=192,t.child=e.child,t=null):(e=x.treeContext,ct=Kr(m.nextSibling),qt=t,Ve=!0,ua=null,Qr=!1,e!==null&&gp(t,e),t=Jc(t,a.children),t.flags|=4096);return t}return s?(ga(),m=a.fallback,s=t.mode,x=e.child,j=x.sibling,a=An(x,{mode:"hidden",children:a.children}),a.subtreeFlags=x.subtreeFlags&65011712,j!==null?m=An(j,m):(m=Ja(m,s,n,null),m.flags|=2),m.return=t,a.return=t,a.sibling=m,t.child=a,oi(null,a),a=t.child,m=e.child.memoizedState,m===null?m=Qc(n):(s=m.cachePool,s!==null?(x=Nt._currentValue,s=s.parent!==x?{parent:x,pool:x}:s):s=xp(),m={baseLanes:m.baseLanes|n,cachePool:s}),a.memoizedState=m,a.childLanes=Kc(e,p,n),t.memoizedState=Hc,oi(e.child,a)):(ma(t),n=e.child,e=n.sibling,n=An(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function Jc(e,t){return t=Es({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function Es(e,t){return e=_r(22,e,null,t),e.lanes=0,e}function Xc(e,t,n){return ro(t,e.child,null,n),e=Jc(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function Ph(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),dc(e.return,t,n)}function Gc(e,t,n,a,s,c){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:s,treeForkCount:c}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=s,p.treeForkCount=c)}function zh(e,t,n){var a=t.pendingProps,s=a.revealOrder,c=a.tail;a=a.children;var p=Dt.current,m=(p&2)!==0;if(m?(p=p&1|2,t.flags|=128):p&=1,J(Dt,p),Wt(e,t,a,n),a=Ve?Hl:0,!m&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&Ph(e,n,t);else if(e.tag===19)Ph(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(s){case"forwards":for(n=t.child,s=null;n!==null;)e=n.alternate,e!==null&&ds(e)===null&&(s=n),n=n.sibling;n=s,n===null?(s=t.child,t.child=null):(s=n.sibling,n.sibling=null),Gc(t,!1,s,n,c,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,s=t.child,t.child=null;s!==null;){if(e=s.alternate,e!==null&&ds(e)===null){t.child=s;break}e=s.sibling,s.sibling=n,n=s,s=e}Gc(t,!0,n,null,c,a);break;case"together":Gc(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function On(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),ka|=t.lanes,(n&t.childLanes)===0)if(e!==null){if($o(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(u(153));if(t.child!==null){for(e=t.child,n=An(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=An(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function Yc(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&ns(e)))}function gk(e,t,n){switch(t.tag){case 3:Qe(t,t.stateNode.containerInfo),da(t,Nt,e.memoizedState.cache),Xa();break;case 27:case 5:Re(t);break;case 4:Qe(t,t.stateNode.containerInfo);break;case 10:da(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Ec(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(ma(t),t.flags|=128,null):(n&t.child.childLanes)!==0?Oh(e,t,n):(ma(t),e=On(e,t,n),e!==null?e.sibling:null);ma(t);break;case 19:var s=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||($o(e,t,n,!1),a=(n&t.childLanes)!==0),s){if(a)return zh(e,t,n);t.flags|=128}if(s=t.memoizedState,s!==null&&(s.rendering=null,s.tail=null,s.lastEffect=null),J(Dt,Dt.current),a)break;return null;case 22:return t.lanes=0,Ah(e,t,n,t.pendingProps);case 24:da(t,Nt,e.memoizedState.cache)}return On(e,t,n)}function Th(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)jt=!0;else{if(!Yc(e,n)&&(t.flags&128)===0)return jt=!1,gk(e,t,n);jt=(e.flags&131072)!==0}else jt=!1,Ve&&(t.flags&1048576)!==0&&mp(t,Hl,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=eo(t.elementType),t.type=e,typeof e=="function")nc(e)?(a=ao(e,a),t.tag=1,t=jh(null,t,e,a,n)):(t.tag=0,t=Wc(null,t,e,a,n));else{if(e!=null){var s=e.$$typeof;if(s===S){t.tag=11,t=Sh(null,t,e,a,n);break e}else if(s===X){t.tag=14,t=Fh(null,t,e,a,n);break e}}throw t=be(e)||e,Error(u(306,t,""))}}return t;case 0:return Wc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,s=ao(a,t.pendingProps),jh(e,t,a,s,n);case 3:e:{if(Qe(t,t.stateNode.containerInfo),e===null)throw Error(u(387));a=t.pendingProps;var c=t.memoizedState;s=c.element,bc(e,t),ei(t,a,null,n);var p=t.memoizedState;if(a=p.cache,da(t,Nt,a),a!==c.cache&&fc(t,[Nt],n,!0),Zl(),a=p.element,c.isDehydrated)if(c={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=c,t.memoizedState=c,t.flags&256){t=Rh(e,t,a,n);break e}else if(a!==s){s=Vr(Error(u(424)),t),Ql(s),t=Rh(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(ct=Kr(e.firstChild),qt=t,Ve=!0,ua=null,Qr=!0,n=Ap(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(Xa(),a===s){t=On(e,t,n);break e}Wt(e,t,a,n)}t=t.child}return t;case 26:return xs(e,t),e===null?(n=Xm(t.type,null,t.pendingProps,null))?t.memoizedState=n:Ve||(n=t.type,e=t.pendingProps,a=$s(ee.current).createElement(n),a[mt]=t,a[gt]=e,Ht(a,n,e),kt(a),t.stateNode=a):t.memoizedState=Xm(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Re(t),e===null&&Ve&&(a=t.stateNode=Qm(t.type,t.pendingProps,ee.current),qt=t,Qr=!0,s=ct,Ca(t.type)?(Bd=s,ct=Kr(a.firstChild)):ct=s),Wt(e,t,t.pendingProps.children,n),xs(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&Ve&&((s=a=ct)&&(a=Vk(a,t.type,t.pendingProps,Qr),a!==null?(t.stateNode=a,qt=t,ct=Kr(a.firstChild),Qr=!1,s=!0):s=!1),s||ca(t)),Re(t),s=t.type,c=t.pendingProps,p=e!==null?e.memoizedProps:null,a=c.children,Cd(s,c)?a=null:p!==null&&Cd(s,p)&&(t.flags|=32),t.memoizedState!==null&&(s=Sc(e,t,ik,null,null,n),yi._currentValue=s),xs(e,t),Wt(e,t,a,n),t.child;case 6:return e===null&&Ve&&((e=n=ct)&&(n=Wk(n,t.pendingProps,Qr),n!==null?(t.stateNode=n,qt=t,ct=null,e=!0):e=!1),e||ca(t)),null;case 13:return Oh(e,t,n);case 4:return Qe(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=ro(t,null,a,n):Wt(e,t,a,n),t.child;case 11:return Sh(e,t,t.type,t.pendingProps,n);case 7:return Wt(e,t,t.pendingProps,n),t.child;case 8:return Wt(e,t,t.pendingProps.children,n),t.child;case 12:return Wt(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,da(t,t.type,a.value),Wt(e,t,a.children,n),t.child;case 9:return s=t.type._context,a=t.pendingProps.children,Ya(t),s=Vt(s),a=a(s),t.flags|=1,Wt(e,t,a,n),t.child;case 14:return Fh(e,t,t.type,t.pendingProps,n);case 15:return Dh(e,t,t.type,t.pendingProps,n);case 19:return zh(e,t,n);case 31:return mk(e,t,n);case 22:return Ah(e,t,n,t.pendingProps);case 24:return Ya(t),a=Vt(Nt),e===null?(s=mc(),s===null&&(s=lt,c=pc(),s.pooledCache=c,c.refCount++,c!==null&&(s.pooledCacheLanes|=n),s=c),t.memoizedState={parent:a,cache:s},vc(t),da(t,Nt,s)):((e.lanes&n)!==0&&(bc(e,t),ei(t,null,null,n),Zl()),s=e.memoizedState,c=t.memoizedState,s.parent!==a?(s={parent:a,cache:a},t.memoizedState=s,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=s),da(t,Nt,a)):(a=c.cache,da(t,Nt,a),a!==s.cache&&fc(t,[Nt],n,!0))),Wt(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(u(156,t.tag))}function Pn(e){e.flags|=4}function Zc(e,t,n,a,s){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(s&335544128)===s)if(e.stateNode.complete)e.flags|=8192;else if(cm())e.flags|=8192;else throw to=is,gc}else e.flags&=-16777217}function Lh(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!tg(t))if(cm())e.flags|=8192;else throw to=is,gc}function Cs(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Eo():536870912,e.lanes|=t,Zo|=t)}function li(e,t){if(!Ve)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function dt(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var s=e.child;s!==null;)n|=s.lanes|s.childLanes,a|=s.subtreeFlags&65011712,a|=s.flags&65011712,s.return=e,s=s.sibling;else for(s=e.child;s!==null;)n|=s.lanes|s.childLanes,a|=s.subtreeFlags,a|=s.flags,s.return=e,s=s.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function vk(e,t,n){var a=t.pendingProps;switch(ic(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return dt(t),null;case 1:return dt(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),_n(Nt),Te(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(Mo(t)?Pn(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,uc())),dt(t),null;case 26:var s=t.type,c=t.memoizedState;return e===null?(Pn(t),c!==null?(dt(t),Lh(t,c)):(dt(t),Zc(t,s,null,a,n))):c?c!==e.memoizedState?(Pn(t),dt(t),Lh(t,c)):(dt(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&Pn(t),dt(t),Zc(t,s,e,a,n)),null;case 27:if(Le(t),n=ee.current,s=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&Pn(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return dt(t),null}e=G.current,Mo(t)?vp(t):(e=Qm(s,a,n),t.stateNode=e,Pn(t))}return dt(t),null;case 5:if(Le(t),s=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&Pn(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return dt(t),null}if(c=G.current,Mo(t))vp(t);else{var p=$s(ee.current);switch(c){case 1:c=p.createElementNS("http://www.w3.org/2000/svg",s);break;case 2:c=p.createElementNS("http://www.w3.org/1998/Math/MathML",s);break;default:switch(s){case"svg":c=p.createElementNS("http://www.w3.org/2000/svg",s);break;case"math":c=p.createElementNS("http://www.w3.org/1998/Math/MathML",s);break;case"script":c=p.createElement("div"),c.innerHTML="<script><\/script>",c=c.removeChild(c.firstChild);break;case"select":c=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?c.multiple=!0:a.size&&(c.size=a.size);break;default:c=typeof a.is=="string"?p.createElement(s,{is:a.is}):p.createElement(s)}}c[mt]=t,c[gt]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)c.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=c;e:switch(Ht(c,s,a),s){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&Pn(t)}}return dt(t),Zc(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&Pn(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(u(166));if(e=ee.current,Mo(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,s=qt,s!==null)switch(s.tag){case 27:case 5:a=s.memoizedProps}e[mt]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||zm(e.nodeValue,n)),e||ca(t,!0)}else e=$s(e).createTextNode(a),e[mt]=t,t.stateNode=e}return dt(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=Mo(t),n!==null){if(e===null){if(!a)throw Error(u(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(557));e[mt]=t}else Xa(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;dt(t),e=!1}else n=uc(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(Rr(t),t):(Rr(t),null);if((t.flags&128)!==0)throw Error(u(558))}return dt(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(s=Mo(t),a!==null&&a.dehydrated!==null){if(e===null){if(!s)throw Error(u(318));if(s=t.memoizedState,s=s!==null?s.dehydrated:null,!s)throw Error(u(317));s[mt]=t}else Xa(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;dt(t),s=!1}else s=uc(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=s),s=!0;if(!s)return t.flags&256?(Rr(t),t):(Rr(t),null)}return Rr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,s=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(s=a.alternate.memoizedState.cachePool.pool),c=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(c=a.memoizedState.cachePool.pool),c!==s&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),Cs(t,t.updateQueue),dt(t),null);case 4:return Te(),e===null&&kd(t.stateNode.containerInfo),dt(t),null;case 10:return _n(t.type),dt(t),null;case 19:if(z(Dt),a=t.memoizedState,a===null)return dt(t),null;if(s=(t.flags&128)!==0,c=a.rendering,c===null)if(s)li(a,!1);else{if(xt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(c=ds(e),c!==null){for(t.flags|=128,li(a,!1),e=c.updateQueue,t.updateQueue=e,Cs(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)fp(n,e),n=n.sibling;return J(Dt,Dt.current&1|2),Ve&&Bn(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&Pt()>Bs&&(t.flags|=128,s=!0,li(a,!1),t.lanes=4194304)}else{if(!s)if(e=ds(c),e!==null){if(t.flags|=128,s=!0,e=e.updateQueue,t.updateQueue=e,Cs(t,e),li(a,!0),a.tail===null&&a.tailMode==="hidden"&&!c.alternate&&!Ve)return dt(t),null}else 2*Pt()-a.renderingStartTime>Bs&&n!==536870912&&(t.flags|=128,s=!0,li(a,!1),t.lanes=4194304);a.isBackwards?(c.sibling=t.child,t.child=c):(e=a.last,e!==null?e.sibling=c:t.child=c,a.last=c)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=Pt(),e.sibling=null,n=Dt.current,J(Dt,s?n&1|2:n&1),Ve&&Bn(t,a.treeForkCount),e):(dt(t),null);case 22:case 23:return Rr(t),xc(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(dt(t),t.subtreeFlags&6&&(t.flags|=8192)):dt(t),n=t.updateQueue,n!==null&&Cs(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&z(Za),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),_n(Nt),dt(t),null;case 25:return null;case 30:return null}throw Error(u(156,t.tag))}function bk(e,t){switch(ic(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return _n(Nt),Te(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return Le(t),null;case 31:if(t.memoizedState!==null){if(Rr(t),t.alternate===null)throw Error(u(340));Xa()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(Rr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(u(340));Xa()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return z(Dt),null;case 4:return Te(),null;case 10:return _n(t.type),null;case 22:case 23:return Rr(t),xc(),e!==null&&z(Za),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return _n(Nt),null;case 25:return null;default:return null}}function Ih(e,t){switch(ic(t),t.tag){case 3:_n(Nt),Te();break;case 26:case 27:case 5:Le(t);break;case 4:Te();break;case 31:t.memoizedState!==null&&Rr(t);break;case 13:Rr(t);break;case 19:z(Dt);break;case 10:_n(t.type);break;case 22:case 23:Rr(t),xc(),e!==null&&z(Za);break;case 24:_n(Nt)}}function ii(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var s=a.next;n=s;do{if((n.tag&e)===e){a=void 0;var c=n.create,p=n.inst;a=c(),p.destroy=a}n=n.next}while(n!==s)}}catch(m){rt(t,t.return,m)}}function va(e,t,n){try{var a=t.updateQueue,s=a!==null?a.lastEffect:null;if(s!==null){var c=s.next;a=c;do{if((a.tag&e)===e){var p=a.inst,m=p.destroy;if(m!==void 0){p.destroy=void 0,s=t;var x=n,j=m;try{j()}catch(q){rt(s,x,q)}}}a=a.next}while(a!==c)}}catch(q){rt(t,t.return,q)}}function Mh(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{Np(t,n)}catch(a){rt(e,e.return,a)}}}function $h(e,t,n){n.props=ao(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){rt(e,t,a)}}function si(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(s){rt(e,t,s)}}function mn(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(s){rt(e,t,s)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(s){rt(e,t,s)}else n.current=null}function Uh(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(s){rt(e,e.return,s)}}function ed(e,t,n){try{var a=e.stateNode;Lk(a,e.type,n,t),a[gt]=t}catch(s){rt(e,e.return,s)}}function qh(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Ca(e.type)||e.tag===4}function td(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||qh(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Ca(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function rd(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=rn));else if(a!==4&&(a===27&&Ca(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(rd(e,t,n),e=e.sibling;e!==null;)rd(e,t,n),e=e.sibling}function Ss(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&Ca(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(Ss(e,t,n),e=e.sibling;e!==null;)Ss(e,t,n),e=e.sibling}function Vh(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,s=t.attributes;s.length;)t.removeAttributeNode(s[0]);Ht(t,a,n),t[mt]=e,t[gt]=n}catch(c){rt(e,e.return,c)}}var zn=!1,Rt=!1,nd=!1,Wh=typeof WeakSet=="function"?WeakSet:Set,$t=null;function kk(e,t){if(e=e.containerInfo,xd=Ks,e=np(e),Xu(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var s=a.anchorOffset,c=a.focusNode;a=a.focusOffset;try{n.nodeType,c.nodeType}catch{n=null;break e}var p=0,m=-1,x=-1,j=0,q=0,K=e,R=null;t:for(;;){for(var T;K!==n||s!==0&&K.nodeType!==3||(m=p+s),K!==c||a!==0&&K.nodeType!==3||(x=p+a),K.nodeType===3&&(p+=K.nodeValue.length),(T=K.firstChild)!==null;)R=K,K=T;for(;;){if(K===e)break t;if(R===n&&++j===s&&(m=p),R===c&&++q===a&&(x=p),(T=K.nextSibling)!==null)break;K=R,R=K.parentNode}K=T}n=m===-1||x===-1?null:{start:m,end:x}}else n=null}n=n||{start:0,end:0}}else n=null;for(Ed={focusedElem:e,selectionRange:n},Ks=!1,$t=t;$t!==null;)if(t=$t,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,$t=e;else for(;$t!==null;){switch(t=$t,c=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)s=e[n],s.ref.impl=s.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&c!==null){e=void 0,n=t,s=c.memoizedProps,c=c.memoizedState,a=n.stateNode;try{var pe=ao(n.type,s);e=a.getSnapshotBeforeUpdate(pe,c),a.__reactInternalSnapshotBeforeUpdate=e}catch(Se){rt(n,n.return,Se)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)Fd(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Fd(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(u(163))}if(e=t.sibling,e!==null){e.return=t.return,$t=e;break}$t=t.return}}function Hh(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:Ln(e,n),a&4&&ii(5,n);break;case 1:if(Ln(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){rt(n,n.return,p)}else{var s=ao(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(s,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){rt(n,n.return,p)}}a&64&&Mh(n),a&512&&si(n,n.return);break;case 3:if(Ln(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{Np(e,t)}catch(p){rt(n,n.return,p)}}break;case 27:t===null&&a&4&&Vh(n);case 26:case 5:Ln(e,n),t===null&&a&4&&Uh(n),a&512&&si(n,n.return);break;case 12:Ln(e,n);break;case 31:Ln(e,n),a&4&&Jh(e,n);break;case 13:Ln(e,n),a&4&&Xh(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Ak.bind(null,n),Hk(e,n))));break;case 22:if(a=n.memoizedState!==null||zn,!a){t=t!==null&&t.memoizedState!==null||Rt,s=zn;var c=Rt;zn=a,(Rt=t)&&!c?In(e,n,(n.subtreeFlags&8772)!==0):Ln(e,n),zn=s,Rt=c}break;case 30:break;default:Ln(e,n)}}function Qh(e){var t=e.alternate;t!==null&&(e.alternate=null,Qh(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&Ae(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var bt=null,gr=!1;function Tn(e,t,n){for(n=n.child;n!==null;)Kh(e,t,n),n=n.sibling}function Kh(e,t,n){if(tr&&typeof tr.onCommitFiberUnmount=="function")try{tr.onCommitFiberUnmount(Gn,n)}catch{}switch(n.tag){case 26:Rt||mn(n,t),Tn(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:Rt||mn(n,t);var a=bt,s=gr;Ca(n.type)&&(bt=n.stateNode,gr=!1),Tn(e,t,n),vi(n.stateNode),bt=a,gr=s;break;case 5:Rt||mn(n,t);case 6:if(a=bt,s=gr,bt=null,Tn(e,t,n),bt=a,gr=s,bt!==null)if(gr)try{(bt.nodeType===9?bt.body:bt.nodeName==="HTML"?bt.ownerDocument.body:bt).removeChild(n.stateNode)}catch(c){rt(n,t,c)}else try{bt.removeChild(n.stateNode)}catch(c){rt(n,t,c)}break;case 18:bt!==null&&(gr?(e=bt,Um(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),il(e)):Um(bt,n.stateNode));break;case 4:a=bt,s=gr,bt=n.stateNode.containerInfo,gr=!0,Tn(e,t,n),bt=a,gr=s;break;case 0:case 11:case 14:case 15:va(2,n,t),Rt||va(4,n,t),Tn(e,t,n);break;case 1:Rt||(mn(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&$h(n,t,a)),Tn(e,t,n);break;case 21:Tn(e,t,n);break;case 22:Rt=(a=Rt)||n.memoizedState!==null,Tn(e,t,n),Rt=a;break;default:Tn(e,t,n)}}function Jh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{il(e)}catch(n){rt(t,t.return,n)}}}function Xh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{il(e)}catch(n){rt(t,t.return,n)}}function yk(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Wh),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Wh),t;default:throw Error(u(435,e.tag))}}function Fs(e,t){var n=yk(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var s=Bk.bind(null,e,a);a.then(s,s)}})}function vr(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var s=n[a],c=e,p=t,m=p;e:for(;m!==null;){switch(m.tag){case 27:if(Ca(m.type)){bt=m.stateNode,gr=!1;break e}break;case 5:bt=m.stateNode,gr=!1;break e;case 3:case 4:bt=m.stateNode.containerInfo,gr=!0;break e}m=m.return}if(bt===null)throw Error(u(160));Kh(c,p,s),bt=null,gr=!1,c=s.alternate,c!==null&&(c.return=null),s.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Gh(t,e),t=t.sibling}var ln=null;function Gh(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:vr(t,e),br(e),a&4&&(va(3,e,e.return),ii(3,e),va(5,e,e.return));break;case 1:vr(t,e),br(e),a&512&&(Rt||n===null||mn(n,n.return)),a&64&&zn&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var s=ln;if(vr(t,e),br(e),a&512&&(Rt||n===null||mn(n,n.return)),a&4){var c=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,s=s.ownerDocument||s;t:switch(a){case"title":c=s.getElementsByTagName("title")[0],(!c||c[Mr]||c[mt]||c.namespaceURI==="http://www.w3.org/2000/svg"||c.hasAttribute("itemprop"))&&(c=s.createElement(a),s.head.insertBefore(c,s.querySelector("head > title"))),Ht(c,a,n),c[mt]=e,kt(c),a=c;break e;case"link":var p=Zm("link","href",s).get(a+(n.href||""));if(p){for(var m=0;m<p.length;m++)if(c=p[m],c.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&c.getAttribute("rel")===(n.rel==null?null:n.rel)&&c.getAttribute("title")===(n.title==null?null:n.title)&&c.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(m,1);break t}}c=s.createElement(a),Ht(c,a,n),s.head.appendChild(c);break;case"meta":if(p=Zm("meta","content",s).get(a+(n.content||""))){for(m=0;m<p.length;m++)if(c=p[m],c.getAttribute("content")===(n.content==null?null:""+n.content)&&c.getAttribute("name")===(n.name==null?null:n.name)&&c.getAttribute("property")===(n.property==null?null:n.property)&&c.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&c.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(m,1);break t}}c=s.createElement(a),Ht(c,a,n),s.head.appendChild(c);break;default:throw Error(u(468,a))}c[mt]=e,kt(c),a=c}e.stateNode=a}else eg(s,e.type,e.stateNode);else e.stateNode=Ym(s,a,e.memoizedProps);else c!==a?(c===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):c.count--,a===null?eg(s,e.type,e.stateNode):Ym(s,a,e.memoizedProps)):a===null&&e.stateNode!==null&&ed(e,e.memoizedProps,n.memoizedProps)}break;case 27:vr(t,e),br(e),a&512&&(Rt||n===null||mn(n,n.return)),n!==null&&a&4&&ed(e,e.memoizedProps,n.memoizedProps);break;case 5:if(vr(t,e),br(e),a&512&&(Rt||n===null||mn(n,n.return)),e.flags&32){s=e.stateNode;try{Cn(s,"")}catch(pe){rt(e,e.return,pe)}}a&4&&e.stateNode!=null&&(s=e.memoizedProps,ed(e,s,n!==null?n.memoizedProps:s)),a&1024&&(nd=!0);break;case 6:if(vr(t,e),br(e),a&4){if(e.stateNode===null)throw Error(u(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(pe){rt(e,e.return,pe)}}break;case 3:if(Vs=null,s=ln,ln=Us(t.containerInfo),vr(t,e),ln=s,br(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{il(t.containerInfo)}catch(pe){rt(e,e.return,pe)}nd&&(nd=!1,Yh(e));break;case 4:a=ln,ln=Us(e.stateNode.containerInfo),vr(t,e),br(e),ln=a;break;case 12:vr(t,e),br(e);break;case 31:vr(t,e),br(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 13:vr(t,e),br(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(As=Pt()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 22:s=e.memoizedState!==null;var x=n!==null&&n.memoizedState!==null,j=zn,q=Rt;if(zn=j||s,Rt=q||x,vr(t,e),Rt=q,zn=j,br(e),a&8192)e:for(t=e.stateNode,t._visibility=s?t._visibility&-2:t._visibility|1,s&&(n===null||x||zn||Rt||oo(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){x=n=t;try{if(c=x.stateNode,s)p=c.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{m=x.stateNode;var K=x.memoizedProps.style,R=K!=null&&K.hasOwnProperty("display")?K.display:null;m.style.display=R==null||typeof R=="boolean"?"":(""+R).trim()}}catch(pe){rt(x,x.return,pe)}}}else if(t.tag===6){if(n===null){x=t;try{x.stateNode.nodeValue=s?"":x.memoizedProps}catch(pe){rt(x,x.return,pe)}}}else if(t.tag===18){if(n===null){x=t;try{var T=x.stateNode;s?qm(T,!0):qm(x.stateNode,!1)}catch(pe){rt(x,x.return,pe)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,Fs(e,n))));break;case 19:vr(t,e),br(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 30:break;case 21:break;default:vr(t,e),br(e)}}function br(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(qh(a)){n=a;break}a=a.return}if(n==null)throw Error(u(160));switch(n.tag){case 27:var s=n.stateNode,c=td(e);Ss(e,c,s);break;case 5:var p=n.stateNode;n.flags&32&&(Cn(p,""),n.flags&=-33);var m=td(e);Ss(e,m,p);break;case 3:case 4:var x=n.stateNode.containerInfo,j=td(e);rd(e,j,x);break;default:throw Error(u(161))}}catch(q){rt(e,e.return,q)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Yh(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Yh(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function Ln(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Hh(e,t.alternate,t),t=t.sibling}function oo(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:va(4,t,t.return),oo(t);break;case 1:mn(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&$h(t,t.return,n),oo(t);break;case 27:vi(t.stateNode);case 26:case 5:mn(t,t.return),oo(t);break;case 22:t.memoizedState===null&&oo(t);break;case 30:oo(t);break;default:oo(t)}e=e.sibling}}function In(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,s=e,c=t,p=c.flags;switch(c.tag){case 0:case 11:case 15:In(s,c,n),ii(4,c);break;case 1:if(In(s,c,n),a=c,s=a.stateNode,typeof s.componentDidMount=="function")try{s.componentDidMount()}catch(j){rt(a,a.return,j)}if(a=c,s=a.updateQueue,s!==null){var m=a.stateNode;try{var x=s.shared.hiddenCallbacks;if(x!==null)for(s.shared.hiddenCallbacks=null,s=0;s<x.length;s++)Bp(x[s],m)}catch(j){rt(a,a.return,j)}}n&&p&64&&Mh(c),si(c,c.return);break;case 27:Vh(c);case 26:case 5:In(s,c,n),n&&a===null&&p&4&&Uh(c),si(c,c.return);break;case 12:In(s,c,n);break;case 31:In(s,c,n),n&&p&4&&Jh(s,c);break;case 13:In(s,c,n),n&&p&4&&Xh(s,c);break;case 22:c.memoizedState===null&&In(s,c,n),si(c,c.return);break;case 30:break;default:In(s,c,n)}t=t.sibling}}function ad(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&Kl(n))}function od(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Kl(e))}function sn(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Zh(e,t,n,a),t=t.sibling}function Zh(e,t,n,a){var s=t.flags;switch(t.tag){case 0:case 11:case 15:sn(e,t,n,a),s&2048&&ii(9,t);break;case 1:sn(e,t,n,a);break;case 3:sn(e,t,n,a),s&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Kl(e)));break;case 12:if(s&2048){sn(e,t,n,a),e=t.stateNode;try{var c=t.memoizedProps,p=c.id,m=c.onPostCommit;typeof m=="function"&&m(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(x){rt(t,t.return,x)}}else sn(e,t,n,a);break;case 31:sn(e,t,n,a);break;case 13:sn(e,t,n,a);break;case 23:break;case 22:c=t.stateNode,p=t.alternate,t.memoizedState!==null?c._visibility&2?sn(e,t,n,a):ui(e,t):c._visibility&2?sn(e,t,n,a):(c._visibility|=2,Xo(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),s&2048&&ad(p,t);break;case 24:sn(e,t,n,a),s&2048&&od(t.alternate,t);break;default:sn(e,t,n,a)}}function Xo(e,t,n,a,s){for(s=s&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var c=e,p=t,m=n,x=a,j=p.flags;switch(p.tag){case 0:case 11:case 15:Xo(c,p,m,x,s),ii(8,p);break;case 23:break;case 22:var q=p.stateNode;p.memoizedState!==null?q._visibility&2?Xo(c,p,m,x,s):ui(c,p):(q._visibility|=2,Xo(c,p,m,x,s)),s&&j&2048&&ad(p.alternate,p);break;case 24:Xo(c,p,m,x,s),s&&j&2048&&od(p.alternate,p);break;default:Xo(c,p,m,x,s)}t=t.sibling}}function ui(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,s=a.flags;switch(a.tag){case 22:ui(n,a),s&2048&&ad(a.alternate,a);break;case 24:ui(n,a),s&2048&&od(a.alternate,a);break;default:ui(n,a)}t=t.sibling}}var ci=8192;function Go(e,t,n){if(e.subtreeFlags&ci)for(e=e.child;e!==null;)em(e,t,n),e=e.sibling}function em(e,t,n){switch(e.tag){case 26:Go(e,t,n),e.flags&ci&&e.memoizedState!==null&&ay(n,ln,e.memoizedState,e.memoizedProps);break;case 5:Go(e,t,n);break;case 3:case 4:var a=ln;ln=Us(e.stateNode.containerInfo),Go(e,t,n),ln=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=ci,ci=16777216,Go(e,t,n),ci=a):Go(e,t,n));break;default:Go(e,t,n)}}function tm(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function di(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];$t=a,nm(a,e)}tm(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)rm(e),e=e.sibling}function rm(e){switch(e.tag){case 0:case 11:case 15:di(e),e.flags&2048&&va(9,e,e.return);break;case 3:di(e);break;case 12:di(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Ds(e)):di(e);break;default:di(e)}}function Ds(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];$t=a,nm(a,e)}tm(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:va(8,t,t.return),Ds(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,Ds(t));break;default:Ds(t)}e=e.sibling}}function nm(e,t){for(;$t!==null;){var n=$t;switch(n.tag){case 0:case 11:case 15:va(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:Kl(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,$t=a;else e:for(n=e;$t!==null;){a=$t;var s=a.sibling,c=a.return;if(Qh(a),a===n){$t=null;break e}if(s!==null){s.return=c,$t=s;break e}$t=c}}}var wk={getCacheForType:function(e){var t=Vt(Nt),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return Vt(Nt).controller.signal}},xk=typeof WeakMap=="function"?WeakMap:Map,Ge=0,lt=null,Ie=null,$e=0,tt=0,Or=null,ba=!1,Yo=!1,ld=!1,Mn=0,xt=0,ka=0,lo=0,id=0,Pr=0,Zo=0,fi=null,kr=null,sd=!1,As=0,am=0,Bs=1/0,Ns=null,ya=null,Tt=0,wa=null,el=null,$n=0,ud=0,cd=null,om=null,pi=0,dd=null;function zr(){return(Ge&2)!==0&&$e!==0?$e&-$e:Q.T!==null?vd():_l()}function lm(){if(Pr===0)if(($e&536870912)===0||Ve){var e=kn;kn<<=1,(kn&3932160)===0&&(kn=262144),Pr=e}else Pr=536870912;return e=jr.current,e!==null&&(e.flags|=32),Pr}function yr(e,t,n){(e===lt&&(tt===2||tt===9)||e.cancelPendingCommit!==null)&&(tl(e,0),xa(e,$e,Pr,!1)),Zn(e,n),((Ge&2)===0||e!==lt)&&(e===lt&&((Ge&2)===0&&(lo|=n),xt===4&&xa(e,$e,Pr,!1)),gn(e))}function im(e,t,n){if((Ge&6)!==0)throw Error(u(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||Oe(e,t),s=a?Sk(e,t):pd(e,t,!0),c=a;do{if(s===0){Yo&&!a&&xa(e,t,0,!1);break}else{if(n=e.current.alternate,c&&!Ek(n)){s=pd(e,t,!1),c=!1;continue}if(s===2){if(c=t,e.errorRecoveryDisabledLanes&c)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var m=e;s=fi;var x=m.current.memoizedState.isDehydrated;if(x&&(tl(m,p).flags|=256),p=pd(m,p,!1),p!==2){if(ld&&!x){m.errorRecoveryDisabledLanes|=c,lo|=c,s=4;break e}c=kr,kr=s,c!==null&&(kr===null?kr=c:kr.push.apply(kr,c))}s=p}if(c=!1,s!==2)continue}}if(s===1){tl(e,0),xa(e,t,0,!0);break}e:{switch(a=e,c=s,c){case 0:case 1:throw Error(u(345));case 4:if((t&4194048)!==t)break;case 6:xa(a,t,Pr,!ba);break e;case 2:kr=null;break;case 3:case 5:break;default:throw Error(u(329))}if((t&62914560)===t&&(s=As+300-Pt(),10<s)){if(xa(a,t,Pr,!ba),Ct(a,0,!0)!==0)break e;$n=t,a.timeoutHandle=Mm(sm.bind(null,a,n,kr,Ns,sd,t,Pr,lo,Zo,ba,c,"Throttled",-0,0),s);break e}sm(a,n,kr,Ns,sd,t,Pr,lo,Zo,ba,c,null,-0,0)}}break}while(!0);gn(e)}function sm(e,t,n,a,s,c,p,m,x,j,q,K,R,T){if(e.timeoutHandle=-1,K=t.subtreeFlags,K&8192||(K&16785408)===16785408){K={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:rn},em(t,c,K);var pe=(c&62914560)===c?As-Pt():(c&4194048)===c?am-Pt():0;if(pe=oy(K,pe),pe!==null){$n=c,e.cancelPendingCommit=pe(gm.bind(null,e,t,c,n,a,s,p,m,x,q,K,null,R,T)),xa(e,c,p,!j);return}}gm(e,t,c,n,a,s,p,m,x)}function Ek(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var s=n[a],c=s.getSnapshot;s=s.value;try{if(!Nr(c(),s))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function xa(e,t,n,a){t&=~id,t&=~lo,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var s=t;0<s;){var c=31-rr(s),p=1<<c;a[c]=-1,s&=~p}n!==0&&ta(e,n,t)}function _s(){return(Ge&6)===0?(hi(0),!1):!0}function fd(){if(Ie!==null){if(tt===0)var e=Ie.return;else e=Ie,Nn=Ga=null,Ac(e),Wo=null,Xl=0,e=Ie;for(;e!==null;)Ih(e.alternate,e),e=e.return;Ie=null}}function tl(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,$k(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),$n=0,fd(),lt=e,Ie=n=An(e.current,null),$e=t,tt=0,Or=null,ba=!1,Yo=Oe(e,t),ld=!1,Zo=Pr=id=lo=ka=xt=0,kr=fi=null,sd=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var s=31-rr(a),c=1<<s;t|=e[s],a&=~c}return Mn=t,Yi(),n}function um(e,t){Ne=null,Q.H=ai,t===Vo||t===ls?(t=Sp(),tt=3):t===gc?(t=Sp(),tt=4):tt=t===Vc?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,Or=t,Ie===null&&(xt=1,ys(e,Vr(t,e.current)))}function cm(){var e=jr.current;return e===null?!0:($e&4194048)===$e?on===null:($e&62914560)===$e||($e&536870912)!==0?e===on:!1}function dm(){var e=Q.H;return Q.H=ai,e===null?ai:e}function fm(){var e=Q.A;return Q.A=wk,e}function js(){xt=4,ba||($e&4194048)!==$e&&jr.current!==null||(Yo=!0),(ka&134217727)===0&&(lo&134217727)===0||lt===null||xa(lt,$e,Pr,!1)}function pd(e,t,n){var a=Ge;Ge|=2;var s=dm(),c=fm();(lt!==e||$e!==t)&&(Ns=null,tl(e,t)),t=!1;var p=xt;e:do try{if(tt!==0&&Ie!==null){var m=Ie,x=Or;switch(tt){case 8:fd(),p=6;break e;case 3:case 2:case 9:case 6:jr.current===null&&(t=!0);var j=tt;if(tt=0,Or=null,rl(e,m,x,j),n&&Yo){p=0;break e}break;default:j=tt,tt=0,Or=null,rl(e,m,x,j)}}Ck(),p=xt;break}catch(q){um(e,q)}while(!0);return t&&e.shellSuspendCounter++,Nn=Ga=null,Ge=a,Q.H=s,Q.A=c,Ie===null&&(lt=null,$e=0,Yi()),p}function Ck(){for(;Ie!==null;)pm(Ie)}function Sk(e,t){var n=Ge;Ge|=2;var a=dm(),s=fm();lt!==e||$e!==t?(Ns=null,Bs=Pt()+500,tl(e,t)):Yo=Oe(e,t);e:do try{if(tt!==0&&Ie!==null){t=Ie;var c=Or;t:switch(tt){case 1:tt=0,Or=null,rl(e,t,c,1);break;case 2:case 9:if(Ep(c)){tt=0,Or=null,hm(t);break}t=function(){tt!==2&&tt!==9||lt!==e||(tt=7),gn(e)},c.then(t,t);break e;case 3:tt=7;break e;case 4:tt=5;break e;case 7:Ep(c)?(tt=0,Or=null,hm(t)):(tt=0,Or=null,rl(e,t,c,7));break;case 5:var p=null;switch(Ie.tag){case 26:p=Ie.memoizedState;case 5:case 27:var m=Ie;if(p?tg(p):m.stateNode.complete){tt=0,Or=null;var x=m.sibling;if(x!==null)Ie=x;else{var j=m.return;j!==null?(Ie=j,Rs(j)):Ie=null}break t}}tt=0,Or=null,rl(e,t,c,5);break;case 6:tt=0,Or=null,rl(e,t,c,6);break;case 8:fd(),xt=6;break e;default:throw Error(u(462))}}Fk();break}catch(q){um(e,q)}while(!0);return Nn=Ga=null,Q.H=a,Q.A=s,Ge=n,Ie!==null?0:(lt=null,$e=0,Yi(),xt)}function Fk(){for(;Ie!==null&&!Ut();)pm(Ie)}function pm(e){var t=Th(e.alternate,e,Mn);e.memoizedProps=e.pendingProps,t===null?Rs(e):Ie=t}function hm(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=_h(n,t,t.pendingProps,t.type,void 0,$e);break;case 11:t=_h(n,t,t.pendingProps,t.type.render,t.ref,$e);break;case 5:Ac(t);default:Ih(n,t),t=Ie=fp(t,Mn),t=Th(n,t,Mn)}e.memoizedProps=e.pendingProps,t===null?Rs(e):Ie=t}function rl(e,t,n,a){Nn=Ga=null,Ac(t),Wo=null,Xl=0;var s=t.return;try{if(hk(e,s,t,n,$e)){xt=1,ys(e,Vr(n,e.current)),Ie=null;return}}catch(c){if(s!==null)throw Ie=s,c;xt=1,ys(e,Vr(n,e.current)),Ie=null;return}t.flags&32768?(Ve||a===1?e=!0:Yo||($e&536870912)!==0?e=!1:(ba=e=!0,(a===2||a===9||a===3||a===6)&&(a=jr.current,a!==null&&a.tag===13&&(a.flags|=16384))),mm(t,e)):Rs(t)}function Rs(e){var t=e;do{if((t.flags&32768)!==0){mm(t,ba);return}e=t.return;var n=vk(t.alternate,t,Mn);if(n!==null){Ie=n;return}if(t=t.sibling,t!==null){Ie=t;return}Ie=t=e}while(t!==null);xt===0&&(xt=5)}function mm(e,t){do{var n=bk(e.alternate,e);if(n!==null){n.flags&=32767,Ie=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Ie=e;return}Ie=e=n}while(e!==null);xt=6,Ie=null}function gm(e,t,n,a,s,c,p,m,x){e.cancelPendingCommit=null;do Os();while(Tt!==0);if((Ge&6)!==0)throw Error(u(327));if(t!==null){if(t===e.current)throw Error(u(177));if(c=t.lanes|t.childLanes,c|=tc,ea(e,n,c,p,m,x),e===lt&&(Ie=lt=null,$e=0),el=t,wa=e,$n=n,ud=c,cd=s,om=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,Nk(cn,function(){return wm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=Q.T,Q.T=null,s=M.p,M.p=2,p=Ge,Ge|=4;try{kk(e,t,n)}finally{Ge=p,M.p=s,Q.T=a}}Tt=1,vm(),bm(),km()}}function vm(){if(Tt===1){Tt=0;var e=wa,t=el,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=Q.T,Q.T=null;var a=M.p;M.p=2;var s=Ge;Ge|=4;try{Gh(t,e);var c=Ed,p=np(e.containerInfo),m=c.focusedElem,x=c.selectionRange;if(p!==m&&m&&m.ownerDocument&&rp(m.ownerDocument.documentElement,m)){if(x!==null&&Xu(m)){var j=x.start,q=x.end;if(q===void 0&&(q=j),"selectionStart"in m)m.selectionStart=j,m.selectionEnd=Math.min(q,m.value.length);else{var K=m.ownerDocument||document,R=K&&K.defaultView||window;if(R.getSelection){var T=R.getSelection(),pe=m.textContent.length,Se=Math.min(x.start,pe),ot=x.end===void 0?Se:Math.min(x.end,pe);!T.extend&&Se>ot&&(p=ot,ot=Se,Se=p);var B=tp(m,Se),F=tp(m,ot);if(B&&F&&(T.rangeCount!==1||T.anchorNode!==B.node||T.anchorOffset!==B.offset||T.focusNode!==F.node||T.focusOffset!==F.offset)){var _=K.createRange();_.setStart(B.node,B.offset),T.removeAllRanges(),Se>ot?(T.addRange(_),T.extend(F.node,F.offset)):(_.setEnd(F.node,F.offset),T.addRange(_))}}}}for(K=[],T=m;T=T.parentNode;)T.nodeType===1&&K.push({element:T,left:T.scrollLeft,top:T.scrollTop});for(typeof m.focus=="function"&&m.focus(),m=0;m<K.length;m++){var W=K[m];W.element.scrollLeft=W.left,W.element.scrollTop=W.top}}Ks=!!xd,Ed=xd=null}finally{Ge=s,M.p=a,Q.T=n}}e.current=t,Tt=2}}function bm(){if(Tt===2){Tt=0;var e=wa,t=el,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=Q.T,Q.T=null;var a=M.p;M.p=2;var s=Ge;Ge|=4;try{Hh(e,t.alternate,t)}finally{Ge=s,M.p=a,Q.T=n}}Tt=3}}function km(){if(Tt===4||Tt===3){Tt=0,ut();var e=wa,t=el,n=$n,a=om;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?Tt=5:(Tt=0,el=wa=null,ym(e,e.pendingLanes));var s=e.pendingLanes;if(s===0&&(ya=null),Fr(n),t=t.stateNode,tr&&typeof tr.onCommitFiberRoot=="function")try{tr.onCommitFiberRoot(Gn,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=Q.T,s=M.p,M.p=2,Q.T=null;try{for(var c=e.onRecoverableError,p=0;p<a.length;p++){var m=a[p];c(m.value,{componentStack:m.stack})}}finally{Q.T=t,M.p=s}}($n&3)!==0&&Os(),gn(e),s=e.pendingLanes,(n&261930)!==0&&(s&42)!==0?e===dd?pi++:(pi=0,dd=e):pi=0,hi(0)}}function ym(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Kl(t)))}function Os(){return vm(),bm(),km(),wm()}function wm(){if(Tt!==5)return!1;var e=wa,t=ud;ud=0;var n=Fr($n),a=Q.T,s=M.p;try{M.p=32>n?32:n,Q.T=null,n=cd,cd=null;var c=wa,p=$n;if(Tt=0,el=wa=null,$n=0,(Ge&6)!==0)throw Error(u(331));var m=Ge;if(Ge|=4,rm(c.current),Zh(c,c.current,p,n),Ge=m,hi(0,!1),tr&&typeof tr.onPostCommitFiberRoot=="function")try{tr.onPostCommitFiberRoot(Gn,c)}catch{}return!0}finally{M.p=s,Q.T=a,ym(e,t)}}function xm(e,t,n){t=Vr(n,t),t=qc(e.stateNode,t,2),e=ha(e,t,2),e!==null&&(Zn(e,2),gn(e))}function rt(e,t,n){if(e.tag===3)xm(e,e,n);else for(;t!==null;){if(t.tag===3){xm(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(ya===null||!ya.has(a))){e=Vr(n,e),n=Eh(2),a=ha(t,n,2),a!==null&&(Ch(n,a,t,e),Zn(a,2),gn(a));break}}t=t.return}}function hd(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new xk;var s=new Set;a.set(t,s)}else s=a.get(t),s===void 0&&(s=new Set,a.set(t,s));s.has(n)||(ld=!0,s.add(n),e=Dk.bind(null,e,t,n),t.then(e,e))}function Dk(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,lt===e&&($e&n)===n&&(xt===4||xt===3&&($e&62914560)===$e&&300>Pt()-As?(Ge&2)===0&&tl(e,0):id|=n,Zo===$e&&(Zo=0)),gn(e)}function Em(e,t){t===0&&(t=Eo()),e=Ka(e,t),e!==null&&(Zn(e,t),gn(e))}function Ak(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),Em(e,n)}function Bk(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,s=e.memoizedState;s!==null&&(n=s.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(u(314))}a!==null&&a.delete(t),Em(e,n)}function Nk(e,t){return et(e,t)}var Ps=null,nl=null,md=!1,zs=!1,gd=!1,Ea=0;function gn(e){e!==nl&&e.next===null&&(nl===null?Ps=nl=e:nl=nl.next=e),zs=!0,md||(md=!0,jk())}function hi(e,t){if(!gd&&zs){gd=!0;do for(var n=!1,a=Ps;a!==null;){if(e!==0){var s=a.pendingLanes;if(s===0)var c=0;else{var p=a.suspendedLanes,m=a.pingedLanes;c=(1<<31-rr(42|e)+1)-1,c&=s&~(p&~m),c=c&201326741?c&201326741|1:c?c|2:0}c!==0&&(n=!0,Dm(a,c))}else c=$e,c=Ct(a,a===lt?c:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(c&3)===0||Oe(a,c)||(n=!0,Dm(a,c));a=a.next}while(n);gd=!1}}function _k(){Cm()}function Cm(){zs=md=!1;var e=0;Ea!==0&&Mk()&&(e=Ea);for(var t=Pt(),n=null,a=Ps;a!==null;){var s=a.next,c=Sm(a,t);c===0?(a.next=null,n===null?Ps=s:n.next=s,s===null&&(nl=n)):(n=a,(e!==0||(c&3)!==0)&&(zs=!0)),a=s}Tt!==0&&Tt!==5||hi(e),Ea!==0&&(Ea=0)}function Sm(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,s=e.expirationTimes,c=e.pendingLanes&-62914561;0<c;){var p=31-rr(c),m=1<<p,x=s[p];x===-1?((m&n)===0||(m&a)!==0)&&(s[p]=Ua(m,t)):x<=t&&(e.expiredLanes|=m),c&=~m}if(t=lt,n=$e,n=Ct(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(tt===2||tt===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&Ke(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||Oe(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&Ke(a),Fr(n)){case 2:case 8:n=wo;break;case 32:n=cn;break;case 268435456:n=Ia;break;default:n=cn}return a=Fm.bind(null,e),n=et(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&Ke(a),e.callbackPriority=2,e.callbackNode=null,2}function Fm(e,t){if(Tt!==0&&Tt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(Os()&&e.callbackNode!==n)return null;var a=$e;return a=Ct(e,e===lt?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(im(e,a,t),Sm(e,Pt()),e.callbackNode!=null&&e.callbackNode===n?Fm.bind(null,e):null)}function Dm(e,t){if(Os())return null;im(e,t,!0)}function jk(){Uk(function(){(Ge&6)!==0?et(Mi,_k):Cm()})}function vd(){if(Ea===0){var e=Uo;e===0&&(e=$a,$a<<=1,($a&261888)===0&&($a=256)),Ea=e}return Ea}function Am(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:Bo(""+e)}function Bm(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function Rk(e,t,n,a,s){if(t==="submit"&&n&&n.stateNode===s){var c=Am((s[gt]||null).action),p=a.submitter;p&&(t=(t=p[gt]||null)?Am(t.formAction):p.getAttribute("formAction"),t!==null&&(c=t,p=null));var m=new Ft("action","action",null,a,s);e.push({event:m,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if(Ea!==0){var x=p?Bm(s,p):new FormData(s);Tc(n,{pending:!0,data:x,method:s.method,action:c},null,x)}}else typeof c=="function"&&(m.preventDefault(),x=p?Bm(s,p):new FormData(s),Tc(n,{pending:!0,data:x,method:s.method,action:c},c,x))},currentTarget:s}]})}}for(Ls=0;Ls<ec.length;Ls++)Ts=ec[Ls],Nm=Ts.toLowerCase(),_m=Ts[0].toUpperCase()+Ts.slice(1),an(Nm,"on"+_m);var Ts,Nm,_m,Ls;an(lp,"onAnimationEnd"),an(ip,"onAnimationIteration"),an(sp,"onAnimationStart"),an("dblclick","onDoubleClick"),an("focusin","onFocus"),an("focusout","onBlur"),an(Gb,"onTransitionRun"),an(Yb,"onTransitionStart"),an(Zb,"onTransitionCancel"),an(up,"onTransitionEnd"),en("onMouseEnter",["mouseout","mouseover"]),en("onMouseLeave",["mouseout","mouseover"]),en("onPointerEnter",["pointerout","pointerover"]),en("onPointerLeave",["pointerout","pointerover"]),xn("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),xn("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),xn("onBeforeInput",["compositionend","keypress","textInput","paste"]),xn("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),xn("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),xn("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var mi="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Ok=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(mi));function jm(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],s=a.event;a=a.listeners;e:{var c=void 0;if(t)for(var p=a.length-1;0<=p;p--){var m=a[p],x=m.instance,j=m.currentTarget;if(m=m.listener,x!==c&&s.isPropagationStopped())break e;c=m,s.currentTarget=j;try{c(s)}catch(q){Gi(q)}s.currentTarget=null,c=x}else for(p=0;p<a.length;p++){if(m=a[p],x=m.instance,j=m.currentTarget,m=m.listener,x!==c&&s.isPropagationStopped())break e;c=m,s.currentTarget=j;try{c(s)}catch(q){Gi(q)}s.currentTarget=null,c=x}}}}function Me(e,t){var n=t[jl];n===void 0&&(n=t[jl]=new Set);var a=e+"__bubble";n.has(a)||(Rm(t,e,2,!1),n.add(a))}function bd(e,t,n){var a=0;t&&(a|=4),Rm(n,e,a,t)}var Is="_reactListening"+Math.random().toString(36).slice(2);function kd(e){if(!e[Is]){e[Is]=!0,vt.forEach(function(n){n!=="selectionchange"&&(Ok.has(n)||bd(n,!1,e),bd(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Is]||(t[Is]=!0,bd("selectionchange",!1,t))}}function Rm(e,t,n,a){switch(sg(t)){case 2:var s=sy;break;case 8:s=uy;break;default:s=Od}n=s.bind(null,t,n,e),s=void 0,!_o||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(s=!0),a?s!==void 0?e.addEventListener(t,n,{capture:!0,passive:s}):e.addEventListener(t,n,!0):s!==void 0?e.addEventListener(t,n,{passive:s}):e.addEventListener(t,n,!1)}function yd(e,t,n,a,s){var c=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var m=a.stateNode.containerInfo;if(m===s)break;if(p===4)for(p=a.return;p!==null;){var x=p.tag;if((x===3||x===4)&&p.stateNode.containerInfo===s)return;p=p.return}for(;m!==null;){if(p=aa(m),p===null)return;if(x=p.tag,x===5||x===6||x===26||x===27){a=c=p;continue e}m=m.parentNode}}a=a.return}Il(function(){var j=c,q=No(n),K=[];e:{var R=cp.get(e);if(R!==void 0){var T=Ft,pe=e;switch(e){case"keypress":if(Y(n)===0)break e;case"keydown":case"keyup":T=Bb;break;case"focusin":pe="focus",T=Wu;break;case"focusout":pe="blur",T=Wu;break;case"beforeblur":case"afterblur":T=Wu;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":T=Mf;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":T=vb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":T=jb;break;case lp:case ip:case sp:T=yb;break;case up:T=Ob;break;case"scroll":case"scrollend":T=Br;break;case"wheel":T=zb;break;case"copy":case"cut":case"paste":T=xb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":T=Uf;break;case"toggle":case"beforetoggle":T=Lb}var Se=(t&4)!==0,ot=!Se&&(e==="scroll"||e==="scrollend"),B=Se?R!==null?R+"Capture":null:R;Se=[];for(var F=j,_;F!==null;){var W=F;if(_=W.stateNode,W=W.tag,W!==5&&W!==26&&W!==27||_===null||B===null||(W=ia(F,B),W!=null&&Se.push(gi(F,W,_))),ot)break;F=F.return}0<Se.length&&(R=new T(R,pe,null,n,q),K.push({event:R,listeners:Se}))}}if((t&7)===0){e:{if(R=e==="mouseover"||e==="pointerover",T=e==="mouseout"||e==="pointerout",R&&n!==St&&(pe=n.relatedTarget||n.fromElement)&&(aa(pe)||pe[Dr]))break e;if((T||R)&&(R=q.window===q?q:(R=q.ownerDocument)?R.defaultView||R.parentWindow:window,T?(pe=n.relatedTarget||n.toElement,T=j,pe=pe?aa(pe):null,pe!==null&&(ot=f(pe),Se=pe.tag,pe!==ot||Se!==5&&Se!==27&&Se!==6)&&(pe=null)):(T=null,pe=j),T!==pe)){if(Se=Mf,W="onMouseLeave",B="onMouseEnter",F="mouse",(e==="pointerout"||e==="pointerover")&&(Se=Uf,W="onPointerLeave",B="onPointerEnter",F="pointer"),ot=T==null?R:Zr(T),_=pe==null?R:Zr(pe),R=new Se(W,F+"leave",T,n,q),R.target=ot,R.relatedTarget=_,W=null,aa(q)===j&&(Se=new Se(B,F+"enter",pe,n,q),Se.target=_,Se.relatedTarget=ot,W=Se),ot=W,T&&pe)t:{for(Se=Pk,B=T,F=pe,_=0,W=B;W;W=Se(W))_++;W=0;for(var we=F;we;we=Se(we))W++;for(;0<_-W;)B=Se(B),_--;for(;0<W-_;)F=Se(F),W--;for(;_--;){if(B===F||F!==null&&B===F.alternate){Se=B;break t}B=Se(B),F=Se(F)}Se=null}else Se=null;T!==null&&Om(K,R,T,Se,!1),pe!==null&&ot!==null&&Om(K,ot,pe,Se,!0)}}e:{if(R=j?Zr(j):window,T=R.nodeName&&R.nodeName.toLowerCase(),T==="select"||T==="input"&&R.type==="file")var Je=Xf;else if(Kf(R))if(Gf)Je=Kb;else{Je=Hb;var ge=Wb}else T=R.nodeName,!T||T.toLowerCase()!=="input"||R.type!=="checkbox"&&R.type!=="radio"?j&&Tl(j.elementType)&&(Je=Xf):Je=Qb;if(Je&&(Je=Je(e,j))){Jf(K,Je,n,q);break e}ge&&ge(e,R,j),e==="focusout"&&j&&R.type==="number"&&j.memoizedProps.value!=null&&tn(R,"number",R.value)}switch(ge=j?Zr(j):window,e){case"focusin":(Kf(ge)||ge.contentEditable==="true")&&(Oo=ge,Gu=j,Wl=null);break;case"focusout":Wl=Gu=Oo=null;break;case"mousedown":Yu=!0;break;case"contextmenu":case"mouseup":case"dragend":Yu=!1,ap(K,n,q);break;case"selectionchange":if(Xb)break;case"keydown":case"keyup":ap(K,n,q)}var je;if(Qu)e:{switch(e){case"compositionstart":var Ue="onCompositionStart";break e;case"compositionend":Ue="onCompositionEnd";break e;case"compositionupdate":Ue="onCompositionUpdate";break e}Ue=void 0}else Ro?Hf(e,n)&&(Ue="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(Ue="onCompositionStart");Ue&&(qf&&n.locale!=="ko"&&(Ro||Ue!=="onCompositionStart"?Ue==="onCompositionEnd"&&Ro&&(je=V()):(nn=q,jo="value"in nn?nn.value:nn.textContent,Ro=!0)),ge=Ms(j,Ue),0<ge.length&&(Ue=new $f(Ue,e,null,n,q),K.push({event:Ue,listeners:ge}),je?Ue.data=je:(je=Qf(n),je!==null&&(Ue.data=je)))),(je=Mb?$b(e,n):Ub(e,n))&&(Ue=Ms(j,"onBeforeInput"),0<Ue.length&&(ge=new $f("onBeforeInput","beforeinput",null,n,q),K.push({event:ge,listeners:Ue}),ge.data=je)),Rk(K,e,j,n,q)}jm(K,t)})}function gi(e,t,n){return{instance:e,listener:t,currentTarget:n}}function Ms(e,t){for(var n=t+"Capture",a=[];e!==null;){var s=e,c=s.stateNode;if(s=s.tag,s!==5&&s!==26&&s!==27||c===null||(s=ia(e,n),s!=null&&a.unshift(gi(e,s,c)),s=ia(e,t),s!=null&&a.push(gi(e,s,c))),e.tag===3)return a;e=e.return}return[]}function Pk(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Om(e,t,n,a,s){for(var c=t._reactName,p=[];n!==null&&n!==a;){var m=n,x=m.alternate,j=m.stateNode;if(m=m.tag,x!==null&&x===a)break;m!==5&&m!==26&&m!==27||j===null||(x=j,s?(j=ia(n,c),j!=null&&p.unshift(gi(n,j,x))):s||(j=ia(n,c),j!=null&&p.push(gi(n,j,x)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var zk=/\r\n?/g,Tk=/\u0000|\uFFFD/g;function Pm(e){return(typeof e=="string"?e:""+e).replace(zk,`
`).replace(Tk,"")}function zm(e,t){return t=Pm(t),Pm(e)===t}function at(e,t,n,a,s,c){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||Cn(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&Cn(e,""+a);break;case"className":Fo(e,"class",a);break;case"tabIndex":Fo(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":Fo(e,n,a);break;case"style":Hi(e,a,c);break;case"data":if(t!=="object"){Fo(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=Bo(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof c=="function"&&(n==="formAction"?(t!=="input"&&at(e,t,"name",s.name,s,null),at(e,t,"formEncType",s.formEncType,s,null),at(e,t,"formMethod",s.formMethod,s,null),at(e,t,"formTarget",s.formTarget,s,null)):(at(e,t,"encType",s.encType,s,null),at(e,t,"method",s.method,s,null),at(e,t,"target",s.target,s,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=Bo(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=rn);break;case"onScroll":a!=null&&Me("scroll",e);break;case"onScrollEnd":a!=null&&Me("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(s.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=Bo(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":Me("beforetoggle",e),Me("toggle",e),So(e,"popover",a);break;case"xlinkActuate":$r(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":$r(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":$r(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":$r(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":$r(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":$r(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":$r(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":$r(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":$r(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":So(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=Ll.get(n)||n,So(e,n,a))}}function wd(e,t,n,a,s,c){switch(n){case"style":Hi(e,a,c);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(s.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"children":typeof a=="string"?Cn(e,a):(typeof a=="number"||typeof a=="bigint")&&Cn(e,""+a);break;case"onScroll":a!=null&&Me("scroll",e);break;case"onScrollEnd":a!=null&&Me("scrollend",e);break;case"onClick":a!=null&&(e.onclick=rn);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!mr.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(s=n.endsWith("Capture"),t=n.slice(2,s?n.length-7:void 0),c=e[gt]||null,c=c!=null?c[n]:null,typeof c=="function"&&e.removeEventListener(t,c,s),typeof a=="function")){typeof c!="function"&&c!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,s);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):So(e,n,a)}}}function Ht(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":Me("error",e),Me("load",e);var a=!1,s=!1,c;for(c in n)if(n.hasOwnProperty(c)){var p=n[c];if(p!=null)switch(c){case"src":a=!0;break;case"srcSet":s=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:at(e,t,c,p,n,null)}}s&&at(e,t,"srcSet",n.srcSet,n,null),a&&at(e,t,"src",n.src,n,null);return;case"input":Me("invalid",e);var m=c=p=s=null,x=null,j=null;for(a in n)if(n.hasOwnProperty(a)){var q=n[a];if(q!=null)switch(a){case"name":s=q;break;case"type":p=q;break;case"checked":x=q;break;case"defaultChecked":j=q;break;case"value":c=q;break;case"defaultValue":m=q;break;case"children":case"dangerouslySetInnerHTML":if(q!=null)throw Error(u(137,t));break;default:at(e,t,a,q,n,null)}}Ao(e,c,m,x,j,p,s,!1);return;case"select":Me("invalid",e),a=p=c=null;for(s in n)if(n.hasOwnProperty(s)&&(m=n[s],m!=null))switch(s){case"value":c=m;break;case"defaultValue":p=m;break;case"multiple":a=m;default:at(e,t,s,m,n,null)}t=c,n=p,e.multiple=!!a,t!=null?En(e,!!a,t,!1):n!=null&&En(e,!!a,n,!0);return;case"textarea":Me("invalid",e),c=s=a=null;for(p in n)if(n.hasOwnProperty(p)&&(m=n[p],m!=null))switch(p){case"value":a=m;break;case"defaultValue":s=m;break;case"children":c=m;break;case"dangerouslySetInnerHTML":if(m!=null)throw Error(u(91));break;default:at(e,t,p,m,n,null)}Vi(e,a,s,c);return;case"option":for(x in n)if(n.hasOwnProperty(x)&&(a=n[x],a!=null))switch(x){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:at(e,t,x,a,n,null)}return;case"dialog":Me("beforetoggle",e),Me("toggle",e),Me("cancel",e),Me("close",e);break;case"iframe":case"object":Me("load",e);break;case"video":case"audio":for(a=0;a<mi.length;a++)Me(mi[a],e);break;case"image":Me("error",e),Me("load",e);break;case"details":Me("toggle",e);break;case"embed":case"source":case"link":Me("error",e),Me("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(j in n)if(n.hasOwnProperty(j)&&(a=n[j],a!=null))switch(j){case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:at(e,t,j,a,n,null)}return;default:if(Tl(t)){for(q in n)n.hasOwnProperty(q)&&(a=n[q],a!==void 0&&wd(e,t,q,a,n,void 0));return}}for(m in n)n.hasOwnProperty(m)&&(a=n[m],a!=null&&at(e,t,m,a,n,null))}function Lk(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var s=null,c=null,p=null,m=null,x=null,j=null,q=null;for(T in n){var K=n[T];if(n.hasOwnProperty(T)&&K!=null)switch(T){case"checked":break;case"value":break;case"defaultValue":x=K;default:a.hasOwnProperty(T)||at(e,t,T,null,a,K)}}for(var R in a){var T=a[R];if(K=n[R],a.hasOwnProperty(R)&&(T!=null||K!=null))switch(R){case"type":c=T;break;case"name":s=T;break;case"checked":j=T;break;case"defaultChecked":q=T;break;case"value":p=T;break;case"defaultValue":m=T;break;case"children":case"dangerouslySetInnerHTML":if(T!=null)throw Error(u(137,t));break;default:T!==K&&at(e,t,R,T,a,K)}}zl(e,p,m,x,j,q,c,s);return;case"select":T=p=m=R=null;for(c in n)if(x=n[c],n.hasOwnProperty(c)&&x!=null)switch(c){case"value":break;case"multiple":T=x;default:a.hasOwnProperty(c)||at(e,t,c,null,a,x)}for(s in a)if(c=a[s],x=n[s],a.hasOwnProperty(s)&&(c!=null||x!=null))switch(s){case"value":R=c;break;case"defaultValue":m=c;break;case"multiple":p=c;default:c!==x&&at(e,t,s,c,a,x)}t=m,n=p,a=T,R!=null?En(e,!!n,R,!1):!!a!=!!n&&(t!=null?En(e,!!n,t,!0):En(e,!!n,n?[]:"",!1));return;case"textarea":T=R=null;for(m in n)if(s=n[m],n.hasOwnProperty(m)&&s!=null&&!a.hasOwnProperty(m))switch(m){case"value":break;case"children":break;default:at(e,t,m,null,a,s)}for(p in a)if(s=a[p],c=n[p],a.hasOwnProperty(p)&&(s!=null||c!=null))switch(p){case"value":R=s;break;case"defaultValue":T=s;break;case"children":break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(u(91));break;default:s!==c&&at(e,t,p,s,a,c)}qi(e,R,T);return;case"option":for(var pe in n)if(R=n[pe],n.hasOwnProperty(pe)&&R!=null&&!a.hasOwnProperty(pe))switch(pe){case"selected":e.selected=!1;break;default:at(e,t,pe,null,a,R)}for(x in a)if(R=a[x],T=n[x],a.hasOwnProperty(x)&&R!==T&&(R!=null||T!=null))switch(x){case"selected":e.selected=R&&typeof R!="function"&&typeof R!="symbol";break;default:at(e,t,x,R,a,T)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var Se in n)R=n[Se],n.hasOwnProperty(Se)&&R!=null&&!a.hasOwnProperty(Se)&&at(e,t,Se,null,a,R);for(j in a)if(R=a[j],T=n[j],a.hasOwnProperty(j)&&R!==T&&(R!=null||T!=null))switch(j){case"children":case"dangerouslySetInnerHTML":if(R!=null)throw Error(u(137,t));break;default:at(e,t,j,R,a,T)}return;default:if(Tl(t)){for(var ot in n)R=n[ot],n.hasOwnProperty(ot)&&R!==void 0&&!a.hasOwnProperty(ot)&&wd(e,t,ot,void 0,a,R);for(q in a)R=a[q],T=n[q],!a.hasOwnProperty(q)||R===T||R===void 0&&T===void 0||wd(e,t,q,R,a,T);return}}for(var B in n)R=n[B],n.hasOwnProperty(B)&&R!=null&&!a.hasOwnProperty(B)&&at(e,t,B,null,a,R);for(K in a)R=a[K],T=n[K],!a.hasOwnProperty(K)||R===T||R==null&&T==null||at(e,t,K,R,a,T)}function Tm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function Ik(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var s=n[a],c=s.transferSize,p=s.initiatorType,m=s.duration;if(c&&m&&Tm(p)){for(p=0,m=s.responseEnd,a+=1;a<n.length;a++){var x=n[a],j=x.startTime;if(j>m)break;var q=x.transferSize,K=x.initiatorType;q&&Tm(K)&&(x=x.responseEnd,p+=q*(x<m?1:(m-j)/(x-j)))}if(--a,t+=8*(c+p)/(s.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var xd=null,Ed=null;function $s(e){return e.nodeType===9?e:e.ownerDocument}function Lm(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Im(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Cd(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Sd=null;function Mk(){var e=window.event;return e&&e.type==="popstate"?e===Sd?!1:(Sd=e,!0):(Sd=null,!1)}var Mm=typeof setTimeout=="function"?setTimeout:void 0,$k=typeof clearTimeout=="function"?clearTimeout:void 0,$m=typeof Promise=="function"?Promise:void 0,Uk=typeof queueMicrotask=="function"?queueMicrotask:typeof $m<"u"?function(e){return $m.resolve(null).then(e).catch(qk)}:Mm;function qk(e){setTimeout(function(){throw e})}function Ca(e){return e==="head"}function Um(e,t){var n=t,a=0;do{var s=n.nextSibling;if(e.removeChild(n),s&&s.nodeType===8)if(n=s.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(s),il(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")vi(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,vi(n);for(var c=n.firstChild;c;){var p=c.nextSibling,m=c.nodeName;c[Mr]||m==="SCRIPT"||m==="STYLE"||m==="LINK"&&c.rel.toLowerCase()==="stylesheet"||n.removeChild(c),c=p}}else n==="body"&&vi(e.ownerDocument.body);n=s}while(n);il(t)}function qm(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function Fd(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":Fd(n),Ae(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function Vk(e,t,n,a){for(;e.nodeType===1;){var s=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[Mr])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(c=e.getAttribute("rel"),c==="stylesheet"&&e.hasAttribute("data-precedence")||c!==s.rel||e.getAttribute("href")!==(s.href==null||s.href===""?null:s.href)||e.getAttribute("crossorigin")!==(s.crossOrigin==null?null:s.crossOrigin)||e.getAttribute("title")!==(s.title==null?null:s.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(c=e.getAttribute("src"),(c!==(s.src==null?null:s.src)||e.getAttribute("type")!==(s.type==null?null:s.type)||e.getAttribute("crossorigin")!==(s.crossOrigin==null?null:s.crossOrigin))&&c&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var c=s.name==null?null:""+s.name;if(s.type==="hidden"&&e.getAttribute("name")===c)return e}else return e;if(e=Kr(e.nextSibling),e===null)break}return null}function Wk(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Kr(e.nextSibling),e===null))return null;return e}function Vm(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Kr(e.nextSibling),e===null))return null;return e}function Dd(e){return e.data==="$?"||e.data==="$~"}function Ad(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function Hk(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Kr(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Bd=null;function Wm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Kr(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function Hm(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function Qm(e,t,n){switch(t=$s(n),e){case"html":if(e=t.documentElement,!e)throw Error(u(452));return e;case"head":if(e=t.head,!e)throw Error(u(453));return e;case"body":if(e=t.body,!e)throw Error(u(454));return e;default:throw Error(u(451))}}function vi(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);Ae(e)}var Jr=new Map,Km=new Set;function Us(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var Un=M.d;M.d={f:Qk,r:Kk,D:Jk,C:Xk,L:Gk,m:Yk,X:ey,S:Zk,M:ty};function Qk(){var e=Un.f(),t=_s();return e||t}function Kk(e){var t=wn(e);t!==null&&t.tag===5&&t.type==="form"?uh(t):Un.r(e)}var al=typeof document>"u"?null:document;function Jm(e,t,n){var a=al;if(a&&typeof t=="string"&&t){var s=or(t);s='link[rel="'+e+'"][href="'+s+'"]',typeof n=="string"&&(s+='[crossorigin="'+n+'"]'),Km.has(s)||(Km.add(s),e={rel:e,crossOrigin:n,href:t},a.querySelector(s)===null&&(t=a.createElement("link"),Ht(t,"link",e),kt(t),a.head.appendChild(t)))}}function Jk(e){Un.D(e),Jm("dns-prefetch",e,null)}function Xk(e,t){Un.C(e,t),Jm("preconnect",e,t)}function Gk(e,t,n){Un.L(e,t,n);var a=al;if(a&&e&&t){var s='link[rel="preload"][as="'+or(t)+'"]';t==="image"&&n&&n.imageSrcSet?(s+='[imagesrcset="'+or(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(s+='[imagesizes="'+or(n.imageSizes)+'"]')):s+='[href="'+or(e)+'"]';var c=s;switch(t){case"style":c=ol(e);break;case"script":c=ll(e)}Jr.has(c)||(e=y({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),Jr.set(c,e),a.querySelector(s)!==null||t==="style"&&a.querySelector(bi(c))||t==="script"&&a.querySelector(ki(c))||(t=a.createElement("link"),Ht(t,"link",e),kt(t),a.head.appendChild(t)))}}function Yk(e,t){Un.m(e,t);var n=al;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",s='link[rel="modulepreload"][as="'+or(a)+'"][href="'+or(e)+'"]',c=s;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":c=ll(e)}if(!Jr.has(c)&&(e=y({rel:"modulepreload",href:e},t),Jr.set(c,e),n.querySelector(s)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(ki(c)))return}a=n.createElement("link"),Ht(a,"link",e),kt(a),n.head.appendChild(a)}}}function Zk(e,t,n){Un.S(e,t,n);var a=al;if(a&&e){var s=hr(a).hoistableStyles,c=ol(e);t=t||"default";var p=s.get(c);if(!p){var m={loading:0,preload:null};if(p=a.querySelector(bi(c)))m.loading=5;else{e=y({rel:"stylesheet",href:e,"data-precedence":t},n),(n=Jr.get(c))&&Nd(e,n);var x=p=a.createElement("link");kt(x),Ht(x,"link",e),x._p=new Promise(function(j,q){x.onload=j,x.onerror=q}),x.addEventListener("load",function(){m.loading|=1}),x.addEventListener("error",function(){m.loading|=2}),m.loading|=4,qs(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:m},s.set(c,p)}}}function ey(e,t){Un.X(e,t);var n=al;if(n&&e){var a=hr(n).hoistableScripts,s=ll(e),c=a.get(s);c||(c=n.querySelector(ki(s)),c||(e=y({src:e,async:!0},t),(t=Jr.get(s))&&_d(e,t),c=n.createElement("script"),kt(c),Ht(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(s,c))}}function ty(e,t){Un.M(e,t);var n=al;if(n&&e){var a=hr(n).hoistableScripts,s=ll(e),c=a.get(s);c||(c=n.querySelector(ki(s)),c||(e=y({src:e,async:!0,type:"module"},t),(t=Jr.get(s))&&_d(e,t),c=n.createElement("script"),kt(c),Ht(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(s,c))}}function Xm(e,t,n,a){var s=(s=ee.current)?Us(s):null;if(!s)throw Error(u(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=ol(n.href),n=hr(s).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=ol(n.href);var c=hr(s).hoistableStyles,p=c.get(e);if(p||(s=s.ownerDocument||s,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},c.set(e,p),(c=s.querySelector(bi(e)))&&!c._p&&(p.instance=c,p.state.loading=5),Jr.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},Jr.set(e,n),c||ry(s,e,n,p.state))),t&&a===null)throw Error(u(528,""));return p}if(t&&a!==null)throw Error(u(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=ll(n),n=hr(s).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(u(444,e))}}function ol(e){return'href="'+or(e)+'"'}function bi(e){return'link[rel="stylesheet"]['+e+"]"}function Gm(e){return y({},e,{"data-precedence":e.precedence,precedence:null})}function ry(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),Ht(t,"link",n),kt(t),e.head.appendChild(t))}function ll(e){return'[src="'+or(e)+'"]'}function ki(e){return"script[async]"+e}function Ym(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+or(n.href)+'"]');if(a)return t.instance=a,kt(a),a;var s=y({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),kt(a),Ht(a,"style",s),qs(a,n.precedence,e),t.instance=a;case"stylesheet":s=ol(n.href);var c=e.querySelector(bi(s));if(c)return t.state.loading|=4,t.instance=c,kt(c),c;a=Gm(n),(s=Jr.get(s))&&Nd(a,s),c=(e.ownerDocument||e).createElement("link"),kt(c);var p=c;return p._p=new Promise(function(m,x){p.onload=m,p.onerror=x}),Ht(c,"link",a),t.state.loading|=4,qs(c,n.precedence,e),t.instance=c;case"script":return c=ll(n.src),(s=e.querySelector(ki(c)))?(t.instance=s,kt(s),s):(a=n,(s=Jr.get(c))&&(a=y({},n),_d(a,s)),e=e.ownerDocument||e,s=e.createElement("script"),kt(s),Ht(s,"link",a),e.head.appendChild(s),t.instance=s);case"void":return null;default:throw Error(u(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,qs(a,n.precedence,e));return t.instance}function qs(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),s=a.length?a[a.length-1]:null,c=s,p=0;p<a.length;p++){var m=a[p];if(m.dataset.precedence===t)c=m;else if(c!==s)break}c?c.parentNode.insertBefore(e,c.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function Nd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function _d(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var Vs=null;function Zm(e,t,n){if(Vs===null){var a=new Map,s=Vs=new Map;s.set(n,a)}else s=Vs,a=s.get(n),a||(a=new Map,s.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),s=0;s<n.length;s++){var c=n[s];if(!(c[Mr]||c[mt]||e==="link"&&c.getAttribute("rel")==="stylesheet")&&c.namespaceURI!=="http://www.w3.org/2000/svg"){var p=c.getAttribute(t)||"";p=e+p;var m=a.get(p);m?m.push(c):a.set(p,[c])}}return a}function eg(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function ny(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function tg(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function ay(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var s=ol(a.href),c=t.querySelector(bi(s));if(c){t=c._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Ws.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=c,kt(c);return}c=t.ownerDocument||t,a=Gm(a),(s=Jr.get(s))&&Nd(a,s),c=c.createElement("link"),kt(c);var p=c;p._p=new Promise(function(m,x){p.onload=m,p.onerror=x}),Ht(c,"link",a),n.instance=c}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=Ws.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var jd=0;function oy(e,t){return e.stylesheets&&e.count===0&&Qs(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&Qs(e,e.stylesheets),e.unsuspend){var c=e.unsuspend;e.unsuspend=null,c()}},6e4+t);0<e.imgBytes&&jd===0&&(jd=62500*Ik());var s=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Qs(e,e.stylesheets),e.unsuspend)){var c=e.unsuspend;e.unsuspend=null,c()}},(e.imgBytes>jd?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(s)}}:null}function Ws(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Qs(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Hs=null;function Qs(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Hs=new Map,t.forEach(ly,e),Hs=null,Ws.call(e))}function ly(e,t){if(!(t.state.loading&4)){var n=Hs.get(e);if(n)var a=n.get(null);else{n=new Map,Hs.set(e,n);for(var s=e.querySelectorAll("link[data-precedence],style[data-precedence]"),c=0;c<s.length;c++){var p=s[c];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}s=t.instance,p=s.getAttribute("data-precedence"),c=n.get(p)||a,c===a&&n.set(null,s),n.set(p,s),this.count++,a=Ws.bind(this),s.addEventListener("load",a),s.addEventListener("error",a),c?c.parentNode.insertBefore(s,c.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(s,e.firstChild)),t.state.loading|=4}}var yi={$$typeof:I,Provider:null,Consumer:null,_currentValue:ke,_currentValue2:ke,_threadCount:0};function iy(e,t,n,a,s,c,p,m,x){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=pr(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=pr(0),this.hiddenUpdates=pr(null),this.identifierPrefix=a,this.onUncaughtError=s,this.onCaughtError=c,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=x,this.incompleteTransitions=new Map}function rg(e,t,n,a,s,c,p,m,x,j,q,K){return e=new iy(e,t,n,p,x,j,q,K,m),t=1,c===!0&&(t|=24),c=_r(3,null,null,t),e.current=c,c.stateNode=e,t=pc(),t.refCount++,e.pooledCache=t,t.refCount++,c.memoizedState={element:a,isDehydrated:n,cache:t},vc(c),e}function ng(e){return e?(e=To,e):To}function ag(e,t,n,a,s,c){s=ng(s),a.context===null?a.context=s:a.pendingContext=s,a=pa(t),a.payload={element:n},c=c===void 0?null:c,c!==null&&(a.callback=c),n=ha(e,a,t),n!==null&&(yr(n,e,t),Yl(n,e,t))}function og(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function Rd(e,t){og(e,t),(e=e.alternate)&&og(e,t)}function lg(e){if(e.tag===13||e.tag===31){var t=Ka(e,67108864);t!==null&&yr(t,e,67108864),Rd(e,67108864)}}function ig(e){if(e.tag===13||e.tag===31){var t=zr();t=ra(t);var n=Ka(e,t);n!==null&&yr(n,e,t),Rd(e,t)}}var Ks=!0;function sy(e,t,n,a){var s=Q.T;Q.T=null;var c=M.p;try{M.p=2,Od(e,t,n,a)}finally{M.p=c,Q.T=s}}function uy(e,t,n,a){var s=Q.T;Q.T=null;var c=M.p;try{M.p=8,Od(e,t,n,a)}finally{M.p=c,Q.T=s}}function Od(e,t,n,a){if(Ks){var s=Pd(a);if(s===null)yd(e,t,a,Js,n),ug(e,a);else if(dy(s,e,t,n,a))a.stopPropagation();else if(ug(e,a),t&4&&-1<cy.indexOf(e)){for(;s!==null;){var c=wn(s);if(c!==null)switch(c.tag){case 3:if(c=c.stateNode,c.current.memoizedState.isDehydrated){var p=Ir(c.pendingLanes);if(p!==0){var m=c;for(m.pendingLanes|=2,m.entangledLanes|=2;p;){var x=1<<31-rr(p);m.entanglements[1]|=x,p&=~x}gn(c),(Ge&6)===0&&(Bs=Pt()+500,hi(0))}}break;case 31:case 13:m=Ka(c,2),m!==null&&yr(m,c,2),_s(),Rd(c,2)}if(c=Pd(a),c===null&&yd(e,t,a,Js,n),c===s)break;s=c}s!==null&&a.stopPropagation()}else yd(e,t,a,null,n)}}function Pd(e){return e=No(e),zd(e)}var Js=null;function zd(e){if(Js=null,e=aa(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=b(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Js=e,null}function sg(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(Al()){case Mi:return 2;case wo:return 8;case cn:case $i:return 32;case Ia:return 268435456;default:return 32}default:return 32}}var Td=!1,Sa=null,Fa=null,Da=null,wi=new Map,xi=new Map,Aa=[],cy="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function ug(e,t){switch(e){case"focusin":case"focusout":Sa=null;break;case"dragenter":case"dragleave":Fa=null;break;case"mouseover":case"mouseout":Da=null;break;case"pointerover":case"pointerout":wi.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":xi.delete(t.pointerId)}}function Ei(e,t,n,a,s,c){return e===null||e.nativeEvent!==c?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:c,targetContainers:[s]},t!==null&&(t=wn(t),t!==null&&lg(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,s!==null&&t.indexOf(s)===-1&&t.push(s),e)}function dy(e,t,n,a,s){switch(t){case"focusin":return Sa=Ei(Sa,e,t,n,a,s),!0;case"dragenter":return Fa=Ei(Fa,e,t,n,a,s),!0;case"mouseover":return Da=Ei(Da,e,t,n,a,s),!0;case"pointerover":var c=s.pointerId;return wi.set(c,Ei(wi.get(c)||null,e,t,n,a,s)),!0;case"gotpointercapture":return c=s.pointerId,xi.set(c,Ei(xi.get(c)||null,e,t,n,a,s)),!0}return!1}function cg(e){var t=aa(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,yn(e.priority,function(){ig(n)});return}}else if(t===31){if(t=b(n),t!==null){e.blockedOn=t,yn(e.priority,function(){ig(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Xs(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=Pd(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);St=a,n.target.dispatchEvent(a),St=null}else return t=wn(n),t!==null&&lg(t),e.blockedOn=n,!1;t.shift()}return!0}function dg(e,t,n){Xs(e)&&n.delete(t)}function fy(){Td=!1,Sa!==null&&Xs(Sa)&&(Sa=null),Fa!==null&&Xs(Fa)&&(Fa=null),Da!==null&&Xs(Da)&&(Da=null),wi.forEach(dg),xi.forEach(dg)}function Gs(e,t){e.blockedOn===t&&(e.blockedOn=null,Td||(Td=!0,o.unstable_scheduleCallback(o.unstable_NormalPriority,fy)))}var Ys=null;function fg(e){Ys!==e&&(Ys=e,o.unstable_scheduleCallback(o.unstable_NormalPriority,function(){Ys===e&&(Ys=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],s=e[t+2];if(typeof a!="function"){if(zd(a||n)===null)continue;break}var c=wn(n);c!==null&&(e.splice(t,3),t-=3,Tc(c,{pending:!0,data:s,method:n.method,action:a},a,s))}}))}function il(e){function t(x){return Gs(x,e)}Sa!==null&&Gs(Sa,e),Fa!==null&&Gs(Fa,e),Da!==null&&Gs(Da,e),wi.forEach(t),xi.forEach(t);for(var n=0;n<Aa.length;n++){var a=Aa[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<Aa.length&&(n=Aa[0],n.blockedOn===null);)cg(n),n.blockedOn===null&&Aa.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var s=n[a],c=n[a+1],p=s[gt]||null;if(typeof c=="function")p||fg(n);else if(p){var m=null;if(c&&c.hasAttribute("formAction")){if(s=c,p=c[gt]||null)m=p.formAction;else if(zd(s)!==null)continue}else m=p.action;typeof m=="function"?n[a+1]=m:(n.splice(a,3),a-=3),fg(n)}}}function pg(){function e(c){c.canIntercept&&c.info==="react-transition"&&c.intercept({handler:function(){return new Promise(function(p){return s=p})},focusReset:"manual",scroll:"manual"})}function t(){s!==null&&(s(),s=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var c=navigation.currentEntry;c&&c.url!=null&&navigation.navigate(c.url,{state:c.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,s=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),s!==null&&(s(),s=null)}}}function Ld(e){this._internalRoot=e}Zs.prototype.render=Ld.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(u(409));var n=t.current,a=zr();ag(n,a,e,t,null,null)},Zs.prototype.unmount=Ld.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;ag(e.current,2,null,e,null,null),_s(),t[Dr]=null}};function Zs(e){this._internalRoot=e}Zs.prototype.unstable_scheduleHydration=function(e){if(e){var t=_l();e={blockedOn:null,target:e,priority:t};for(var n=0;n<Aa.length&&t!==0&&t<Aa[n].priority;n++);Aa.splice(n,0,e),n===0&&cg(e)}};var hg=l.version;if(hg!=="19.2.4")throw Error(u(527,hg,"19.2.4"));M.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(u(188)):(e=Object.keys(e).join(","),Error(u(268,e)));return e=v(t),e=e!==null?k(e):null,e=e===null?null:e.stateNode,e};var py={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:Q,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Ci=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Ci.isDisabled&&Ci.supportsFiber))try{Gn=Ci.inject(py),tr=Ci}catch{}var Ci;r.createRoot=function(e,t){if(!d(e))throw Error(u(299));var n=!1,a="",s=kh,c=yh,p=wh;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(s=t.onUncaughtError),t.onCaughtError!==void 0&&(c=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=rg(e,1,!1,null,null,n,a,null,s,c,p,pg),e[Dr]=t.current,kd(e),new Ld(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(u(299));var a=!1,s="",c=kh,p=yh,m=wh,x=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(s=n.identifierPrefix),n.onUncaughtError!==void 0&&(c=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(m=n.onRecoverableError),n.formState!==void 0&&(x=n.formState)),t=rg(e,1,!0,t,n??null,a,s,x,c,p,m,pg),t.context=ng(null),n=t.current,a=zr(),a=ra(a),s=pa(a),s.callback=null,ha(n,s,a),n=a,t.current.lanes=n,Zn(t,n),gn(t),e[Dr]=t.current,kd(e),new Zs(t)},r.version="19.2.4"}),ew=bn((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Zy()}),tw=bn(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.fragment");function i(u,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var b in d)b!=="key"&&(f[b]=d[b])}else f=d;return d=f.ref,{$$typeof:o,type:u,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=l,r.jsx=i,r.jsxs=i}),yt=bn((r,o)=>{o.exports=tw()}),er=ce(_e(),1),rw=ce(ew(),1),R0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],O0=ce(_e(),1),Cf=(0,O0.createContext)(null);function Bu(){let r=(0,O0.useContext)(Cf);if(!r)throw new Error("未取得灯塔盘点身份");return r}var nw=ce(_e(),1),Sf=(0,nw.createContext)(null),ur=ce(_e(),1),aw=ce(_e(),1);function Cg(r,o){if(typeof r=="function")return r(o);r!=null&&(r.current=o)}function Nu(...r){return o=>{let l=!1,i=r.map(u=>{let d=Cg(u,o);return!l&&typeof d=="function"&&(l=!0),d});if(l)return()=>{for(let u=0;u<i.length;u++){let d=i[u];typeof d=="function"?d():Cg(r[u],null)}}}}function ko(...r){return aw.useCallback(Nu(...r),r)}var Sg=ce(yt(),1),ow=Symbol.for("react.lazy"),bu=ur[" use ".trim().toString()];function lw(r){return typeof r=="object"&&r!==null&&"then"in r}function P0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===ow&&"_payload"in r&&lw(r._payload)}function iw(r){let o=sw(r),l=ur.forwardRef((i,u)=>{let{children:d,...f}=i;P0(d)&&typeof bu=="function"&&(d=bu(d._payload));let h=ur.Children.toArray(d),b=h.find(cw);if(b){let g=b.props.children,v=h.map(k=>k===b?ur.Children.count(g)>1?ur.Children.only(null):ur.isValidElement(g)?g.props.children:null:k);return(0,Sg.jsx)(o,{...f,ref:u,children:ur.isValidElement(g)?ur.cloneElement(g,void 0,v):null})}return(0,Sg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}var z0=iw("Slot");function sw(r){let o=ur.forwardRef((l,i)=>{let{children:u,...d}=l;if(P0(u)&&typeof bu=="function"&&(u=bu(u._payload)),ur.isValidElement(u)){let f=fw(u),h=dw(d,u.props);return u.type!==ur.Fragment&&(h.ref=i?Nu(i,f):f),ur.cloneElement(u,h)}return ur.Children.count(u)>1?ur.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var uw=Symbol("radix.slottable");function cw(r){return ur.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===uw}function dw(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function fw(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}function T0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=T0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function pw(){for(var r,o,l=0,i="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=T0(r))&&(i&&(i+=" "),i+=o);return i}var Fg=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,Dg=pw,L0=(r,o)=>l=>{var i;if((o==null?void 0:o.variants)==null)return Dg(r,l==null?void 0:l.class,l==null?void 0:l.className);let{variants:u,defaultVariants:d}=o,f=Object.keys(u).map(g=>{let v=l==null?void 0:l[g],k=d==null?void 0:d[g];if(v===null)return null;let y=Fg(v)||Fg(k);return u[g][y]}),h=l&&Object.entries(l).reduce((g,v)=>{let[k,y]=v;return y===void 0||(g[k]=y),g},{}),b=o==null||(i=o.compoundVariants)===null||i===void 0?void 0:i.reduce((g,v)=>{let{class:k,className:y,...N}=v;return Object.entries(N).every(L=>{let[C,$]=L;return Array.isArray($)?$.includes({...d,...h}[C]):{...d,...h}[C]===$})?[...g,k,y]:g},[]);return Dg(r,f,b,l==null?void 0:l.class,l==null?void 0:l.className)};function I0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=I0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function hw(){for(var r,o,l=0,i="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=I0(r))&&(i&&(i+=" "),i+=o);return i}var mw=(r,o)=>{let l=new Array(r.length+o.length);for(let i=0;i<r.length;i++)l[i]=r[i];for(let i=0;i<o.length;i++)l[r.length+i]=o[i];return l},gw=(r,o)=>({classGroupId:r,validator:o}),M0=(r=new Map,o=null,l)=>({nextPart:r,validators:o,classGroupId:l}),Ag=[],vw="arbitrary..",bw=r=>{let o=yw(r),{conflictingClassGroups:l,conflictingClassGroupModifiers:i}=r;return{getClassGroupId:u=>{if(u.startsWith("[")&&u.endsWith("]"))return kw(u);let d=u.split("-"),f=d[0]===""&&d.length>1?1:0;return $0(d,f,o)},getConflictingClassGroupIds:(u,d)=>{if(d){let f=i[u],h=l[u];return f?h?mw(h,f):f:h||Ag}return l[u]||Ag}}},$0=(r,o,l)=>{if(r.length-o===0)return l.classGroupId;let i=r[o],u=l.nextPart.get(i);if(u){let b=$0(r,o+1,u);if(b)return b}let d=l.validators;if(d===null)return;let f=o===0?r.join("-"):r.slice(o).join("-"),h=d.length;for(let b=0;b<h;b++){let g=d[b];if(g.validator(f))return g.classGroupId}},kw=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let o=r.slice(1,-1),l=o.indexOf(":"),i=o.slice(0,l);return i?vw+i:void 0})(),yw=r=>{let{theme:o,classGroups:l}=r;return ww(l,o)},ww=(r,o)=>{let l=M0();for(let i in r){let u=r[i];Ff(u,l,i,o)}return l},Ff=(r,o,l,i)=>{let u=r.length;for(let d=0;d<u;d++){let f=r[d];xw(f,o,l,i)}},xw=(r,o,l,i)=>{if(typeof r=="string"){Ew(r,o,l);return}if(typeof r=="function"){Cw(r,o,l,i);return}Sw(r,o,l,i)},Ew=(r,o,l)=>{let i=r===""?o:U0(o,r);i.classGroupId=l},Cw=(r,o,l,i)=>{if(Fw(r)){Ff(r(i),o,l,i);return}o.validators===null&&(o.validators=[]),o.validators.push(gw(l,r))},Sw=(r,o,l,i)=>{let u=Object.entries(r),d=u.length;for(let f=0;f<d;f++){let[h,b]=u[f];Ff(b,U0(o,h),l,i)}},U0=(r,o)=>{let l=r,i=o.split("-"),u=i.length;for(let d=0;d<u;d++){let f=i[d],h=l.nextPart.get(f);h||(h=M0(),l.nextPart.set(f,h)),l=h}return l},Fw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,Dw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let o=0,l=Object.create(null),i=Object.create(null),u=(d,f)=>{l[d]=f,o++,o>r&&(o=0,i=l,l=Object.create(null))};return{get(d){let f=l[d];if(f!==void 0)return f;if((f=i[d])!==void 0)return u(d,f),f},set(d,f){d in l?l[d]=f:u(d,f)}}},Aw=[],Bg=(r,o,l,i,u)=>({modifiers:r,hasImportantModifier:o,baseClassName:l,maybePostfixModifierPosition:i,isExternal:u}),Bw=r=>{let{prefix:o,experimentalParseClassName:l}=r,i=u=>{let d=[],f=0,h=0,b=0,g,v=u.length;for(let C=0;C<v;C++){let $=u[C];if(f===0&&h===0){if($===":"){d.push(u.slice(b,C)),b=C+1;continue}if($==="/"){g=C;continue}}$==="["?f++:$==="]"?f--:$==="("?h++:$===")"&&h--}let k=d.length===0?u:u.slice(b),y=k,N=!1;k.endsWith("!")?(y=k.slice(0,-1),N=!0):k.startsWith("!")&&(y=k.slice(1),N=!0);let L=g&&g>b?g-b:void 0;return Bg(d,N,y,L)};if(o){let u=o+":",d=i;i=f=>f.startsWith(u)?d(f.slice(u.length)):Bg(Aw,!1,f,void 0,!0)}if(l){let u=i;i=d=>l({className:d,parseClassName:u})}return i},Nw=r=>{let o=new Map;return r.orderSensitiveModifiers.forEach((l,i)=>{o.set(l,1e6+i)}),l=>{let i=[],u=[];for(let d=0;d<l.length;d++){let f=l[d],h=f[0]==="[",b=o.has(f);h||b?(u.length>0&&(u.sort(),i.push(...u),u=[]),i.push(f)):u.push(f)}return u.length>0&&(u.sort(),i.push(...u)),i}},_w=r=>({cache:Dw(r.cacheSize),parseClassName:Bw(r),sortModifiers:Nw(r),...bw(r)}),jw=/\s+/,Rw=(r,o)=>{let{parseClassName:l,getClassGroupId:i,getConflictingClassGroupIds:u,sortModifiers:d}=o,f=[],h=r.trim().split(jw),b="";for(let g=h.length-1;g>=0;g-=1){let v=h[g],{isExternal:k,modifiers:y,hasImportantModifier:N,baseClassName:L,maybePostfixModifierPosition:C}=l(v);if(k){b=v+(b.length>0?" "+b:b);continue}let $=!!C,A=i($?L.substring(0,C):L);if(!A){if(!$){b=v+(b.length>0?" "+b:b);continue}if(A=i(L),!A){b=v+(b.length>0?" "+b:b);continue}$=!1}let O=y.length===0?"":y.length===1?y[0]:d(y).join(":"),U=N?O+"!":O,I=U+A;if(f.indexOf(I)>-1)continue;f.push(I);let S=u(A,$);for(let de=0;de<S.length;++de){let oe=S[de];f.push(U+oe)}b=v+(b.length>0?" "+b:b)}return b},Ow=(...r)=>{let o=0,l,i,u="";for(;o<r.length;)(l=r[o++])&&(i=q0(l))&&(u&&(u+=" "),u+=i);return u},q0=r=>{if(typeof r=="string")return r;let o,l="";for(let i=0;i<r.length;i++)r[i]&&(o=q0(r[i]))&&(l&&(l+=" "),l+=o);return l},Pw=(r,...o)=>{let l,i,u,d,f=b=>{let g=o.reduce((v,k)=>k(v),r());return l=_w(g),i=l.cache.get,u=l.cache.set,d=h,h(b)},h=b=>{let g=i(b);if(g)return g;let v=Rw(b,l);return u(b,v),v};return d=f,(...b)=>d(Ow(...b))},zw=[],Lt=r=>{let o=l=>l[r]||zw;return o.isThemeGetter=!0,o},V0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,W0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Tw=/^\d+\/\d+$/,Lw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Iw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Mw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,$w=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Uw=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,cl=r=>Tw.test(r),ze=r=>!!r&&!Number.isNaN(Number(r)),_a=r=>!!r&&Number.isInteger(Number(r)),Md=r=>r.endsWith("%")&&ze(r.slice(0,-1)),qn=r=>Lw.test(r),qw=()=>!0,Vw=r=>Iw.test(r)&&!Mw.test(r),H0=()=>!1,Ww=r=>$w.test(r),Hw=r=>Uw.test(r),Qw=r=>!he(r)&&!me(r),Kw=r=>wl(r,J0,H0),he=r=>V0.test(r),io=r=>wl(r,X0,Vw),$d=r=>wl(r,Zw,ze),Ng=r=>wl(r,Q0,H0),Jw=r=>wl(r,K0,Hw),eu=r=>wl(r,G0,Ww),me=r=>W0.test(r),Si=r=>xl(r,X0),Xw=r=>xl(r,e1),_g=r=>xl(r,Q0),Gw=r=>xl(r,J0),Yw=r=>xl(r,K0),tu=r=>xl(r,G0,!0),wl=(r,o,l)=>{let i=V0.exec(r);return i?i[1]?o(i[1]):l(i[2]):!1},xl=(r,o,l=!1)=>{let i=W0.exec(r);return i?i[1]?o(i[1]):l:!1},Q0=r=>r==="position"||r==="percentage",K0=r=>r==="image"||r==="url",J0=r=>r==="length"||r==="size"||r==="bg-size",X0=r=>r==="length",Zw=r=>r==="number",e1=r=>r==="family-name",G0=r=>r==="shadow",t1=()=>{let r=Lt("color"),o=Lt("font"),l=Lt("text"),i=Lt("font-weight"),u=Lt("tracking"),d=Lt("leading"),f=Lt("breakpoint"),h=Lt("container"),b=Lt("spacing"),g=Lt("radius"),v=Lt("shadow"),k=Lt("inset-shadow"),y=Lt("text-shadow"),N=Lt("drop-shadow"),L=Lt("blur"),C=Lt("perspective"),$=Lt("aspect"),A=Lt("ease"),O=Lt("animate"),U=()=>["auto","avoid","all","avoid-page","page","left","right","column"],I=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],S=()=>[...I(),me,he],de=()=>["auto","hidden","clip","visible","scroll"],oe=()=>["auto","contain","none"],X=()=>[me,he,b],Ce=()=>[cl,"full","auto",...X()],xe=()=>[_a,"none","subgrid",me,he],ue=()=>["auto",{span:["full",_a,me,he]},_a,me,he],Fe=()=>[_a,"auto",me,he],te=()=>["auto","min","max","fr",me,he],fe=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],be=()=>["start","end","center","stretch","center-safe","end-safe"],H=()=>["auto",...X()],Q=()=>[cl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...X()],M=()=>[r,me,he],ke=()=>[...I(),_g,Ng,{position:[me,he]}],ye=()=>["no-repeat",{repeat:["","x","y","space","round"]}],re=()=>["auto","cover","contain",Gw,Kw,{size:[me,he]}],w=()=>[Md,Si,io],z=()=>["","none","full",g,me,he],J=()=>["",ze,Si,io],G=()=>["solid","dashed","dotted","double"],Z=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],ee=()=>[ze,Md,_g,Ng],Ee=()=>["","none",L,me,he],Qe=()=>["none",ze,me,he],Te=()=>["none",ze,me,he],Re=()=>[ze,me,he],Le=()=>[cl,"full",...X()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[qn],breakpoint:[qn],color:[qw],container:[qn],"drop-shadow":[qn],ease:["in","out","in-out"],font:[Qw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[qn],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[qn],shadow:[qn],spacing:["px",ze],text:[qn],"text-shadow":[qn],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",cl,he,me,$]}],container:["container"],columns:[{columns:[ze,he,me,h]}],"break-after":[{"break-after":U()}],"break-before":[{"break-before":U()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:S()}],overflow:[{overflow:de()}],"overflow-x":[{"overflow-x":de()}],"overflow-y":[{"overflow-y":de()}],overscroll:[{overscroll:oe()}],"overscroll-x":[{"overscroll-x":oe()}],"overscroll-y":[{"overscroll-y":oe()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:Ce()}],"inset-x":[{"inset-x":Ce()}],"inset-y":[{"inset-y":Ce()}],start:[{start:Ce()}],end:[{end:Ce()}],top:[{top:Ce()}],right:[{right:Ce()}],bottom:[{bottom:Ce()}],left:[{left:Ce()}],visibility:["visible","invisible","collapse"],z:[{z:[_a,"auto",me,he]}],basis:[{basis:[cl,"full","auto",h,...X()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[ze,cl,"auto","initial","none",he]}],grow:[{grow:["",ze,me,he]}],shrink:[{shrink:["",ze,me,he]}],order:[{order:[_a,"first","last","none",me,he]}],"grid-cols":[{"grid-cols":xe()}],"col-start-end":[{col:ue()}],"col-start":[{"col-start":Fe()}],"col-end":[{"col-end":Fe()}],"grid-rows":[{"grid-rows":xe()}],"row-start-end":[{row:ue()}],"row-start":[{"row-start":Fe()}],"row-end":[{"row-end":Fe()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":te()}],"auto-rows":[{"auto-rows":te()}],gap:[{gap:X()}],"gap-x":[{"gap-x":X()}],"gap-y":[{"gap-y":X()}],"justify-content":[{justify:[...fe(),"normal"]}],"justify-items":[{"justify-items":[...be(),"normal"]}],"justify-self":[{"justify-self":["auto",...be()]}],"align-content":[{content:["normal",...fe()]}],"align-items":[{items:[...be(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...be(),{baseline:["","last"]}]}],"place-content":[{"place-content":fe()}],"place-items":[{"place-items":[...be(),"baseline"]}],"place-self":[{"place-self":["auto",...be()]}],p:[{p:X()}],px:[{px:X()}],py:[{py:X()}],ps:[{ps:X()}],pe:[{pe:X()}],pt:[{pt:X()}],pr:[{pr:X()}],pb:[{pb:X()}],pl:[{pl:X()}],m:[{m:H()}],mx:[{mx:H()}],my:[{my:H()}],ms:[{ms:H()}],me:[{me:H()}],mt:[{mt:H()}],mr:[{mr:H()}],mb:[{mb:H()}],ml:[{ml:H()}],"space-x":[{"space-x":X()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":X()}],"space-y-reverse":["space-y-reverse"],size:[{size:Q()}],w:[{w:[h,"screen",...Q()]}],"min-w":[{"min-w":[h,"screen","none",...Q()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...Q()]}],h:[{h:["screen","lh",...Q()]}],"min-h":[{"min-h":["screen","lh","none",...Q()]}],"max-h":[{"max-h":["screen","lh",...Q()]}],"font-size":[{text:["base",l,Si,io]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[i,me,$d]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Md,he]}],"font-family":[{font:[Xw,he,o]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[u,me,he]}],"line-clamp":[{"line-clamp":[ze,"none",me,$d]}],leading:[{leading:[d,...X()]}],"list-image":[{"list-image":["none",me,he]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",me,he]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:M()}],"text-color":[{text:M()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...G(),"wavy"]}],"text-decoration-thickness":[{decoration:[ze,"from-font","auto",me,io]}],"text-decoration-color":[{decoration:M()}],"underline-offset":[{"underline-offset":[ze,"auto",me,he]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:X()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",me,he]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",me,he]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ke()}],"bg-repeat":[{bg:ye()}],"bg-size":[{bg:re()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},_a,me,he],radial:["",me,he],conic:[_a,me,he]},Yw,Jw]}],"bg-color":[{bg:M()}],"gradient-from-pos":[{from:w()}],"gradient-via-pos":[{via:w()}],"gradient-to-pos":[{to:w()}],"gradient-from":[{from:M()}],"gradient-via":[{via:M()}],"gradient-to":[{to:M()}],rounded:[{rounded:z()}],"rounded-s":[{"rounded-s":z()}],"rounded-e":[{"rounded-e":z()}],"rounded-t":[{"rounded-t":z()}],"rounded-r":[{"rounded-r":z()}],"rounded-b":[{"rounded-b":z()}],"rounded-l":[{"rounded-l":z()}],"rounded-ss":[{"rounded-ss":z()}],"rounded-se":[{"rounded-se":z()}],"rounded-ee":[{"rounded-ee":z()}],"rounded-es":[{"rounded-es":z()}],"rounded-tl":[{"rounded-tl":z()}],"rounded-tr":[{"rounded-tr":z()}],"rounded-br":[{"rounded-br":z()}],"rounded-bl":[{"rounded-bl":z()}],"border-w":[{border:J()}],"border-w-x":[{"border-x":J()}],"border-w-y":[{"border-y":J()}],"border-w-s":[{"border-s":J()}],"border-w-e":[{"border-e":J()}],"border-w-t":[{"border-t":J()}],"border-w-r":[{"border-r":J()}],"border-w-b":[{"border-b":J()}],"border-w-l":[{"border-l":J()}],"divide-x":[{"divide-x":J()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":J()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...G(),"hidden","none"]}],"divide-style":[{divide:[...G(),"hidden","none"]}],"border-color":[{border:M()}],"border-color-x":[{"border-x":M()}],"border-color-y":[{"border-y":M()}],"border-color-s":[{"border-s":M()}],"border-color-e":[{"border-e":M()}],"border-color-t":[{"border-t":M()}],"border-color-r":[{"border-r":M()}],"border-color-b":[{"border-b":M()}],"border-color-l":[{"border-l":M()}],"divide-color":[{divide:M()}],"outline-style":[{outline:[...G(),"none","hidden"]}],"outline-offset":[{"outline-offset":[ze,me,he]}],"outline-w":[{outline:["",ze,Si,io]}],"outline-color":[{outline:M()}],shadow:[{shadow:["","none",v,tu,eu]}],"shadow-color":[{shadow:M()}],"inset-shadow":[{"inset-shadow":["none",k,tu,eu]}],"inset-shadow-color":[{"inset-shadow":M()}],"ring-w":[{ring:J()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:M()}],"ring-offset-w":[{"ring-offset":[ze,io]}],"ring-offset-color":[{"ring-offset":M()}],"inset-ring-w":[{"inset-ring":J()}],"inset-ring-color":[{"inset-ring":M()}],"text-shadow":[{"text-shadow":["none",y,tu,eu]}],"text-shadow-color":[{"text-shadow":M()}],opacity:[{opacity:[ze,me,he]}],"mix-blend":[{"mix-blend":[...Z(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":Z()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[ze]}],"mask-image-linear-from-pos":[{"mask-linear-from":ee()}],"mask-image-linear-to-pos":[{"mask-linear-to":ee()}],"mask-image-linear-from-color":[{"mask-linear-from":M()}],"mask-image-linear-to-color":[{"mask-linear-to":M()}],"mask-image-t-from-pos":[{"mask-t-from":ee()}],"mask-image-t-to-pos":[{"mask-t-to":ee()}],"mask-image-t-from-color":[{"mask-t-from":M()}],"mask-image-t-to-color":[{"mask-t-to":M()}],"mask-image-r-from-pos":[{"mask-r-from":ee()}],"mask-image-r-to-pos":[{"mask-r-to":ee()}],"mask-image-r-from-color":[{"mask-r-from":M()}],"mask-image-r-to-color":[{"mask-r-to":M()}],"mask-image-b-from-pos":[{"mask-b-from":ee()}],"mask-image-b-to-pos":[{"mask-b-to":ee()}],"mask-image-b-from-color":[{"mask-b-from":M()}],"mask-image-b-to-color":[{"mask-b-to":M()}],"mask-image-l-from-pos":[{"mask-l-from":ee()}],"mask-image-l-to-pos":[{"mask-l-to":ee()}],"mask-image-l-from-color":[{"mask-l-from":M()}],"mask-image-l-to-color":[{"mask-l-to":M()}],"mask-image-x-from-pos":[{"mask-x-from":ee()}],"mask-image-x-to-pos":[{"mask-x-to":ee()}],"mask-image-x-from-color":[{"mask-x-from":M()}],"mask-image-x-to-color":[{"mask-x-to":M()}],"mask-image-y-from-pos":[{"mask-y-from":ee()}],"mask-image-y-to-pos":[{"mask-y-to":ee()}],"mask-image-y-from-color":[{"mask-y-from":M()}],"mask-image-y-to-color":[{"mask-y-to":M()}],"mask-image-radial":[{"mask-radial":[me,he]}],"mask-image-radial-from-pos":[{"mask-radial-from":ee()}],"mask-image-radial-to-pos":[{"mask-radial-to":ee()}],"mask-image-radial-from-color":[{"mask-radial-from":M()}],"mask-image-radial-to-color":[{"mask-radial-to":M()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":I()}],"mask-image-conic-pos":[{"mask-conic":[ze]}],"mask-image-conic-from-pos":[{"mask-conic-from":ee()}],"mask-image-conic-to-pos":[{"mask-conic-to":ee()}],"mask-image-conic-from-color":[{"mask-conic-from":M()}],"mask-image-conic-to-color":[{"mask-conic-to":M()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ke()}],"mask-repeat":[{mask:ye()}],"mask-size":[{mask:re()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",me,he]}],filter:[{filter:["","none",me,he]}],blur:[{blur:Ee()}],brightness:[{brightness:[ze,me,he]}],contrast:[{contrast:[ze,me,he]}],"drop-shadow":[{"drop-shadow":["","none",N,tu,eu]}],"drop-shadow-color":[{"drop-shadow":M()}],grayscale:[{grayscale:["",ze,me,he]}],"hue-rotate":[{"hue-rotate":[ze,me,he]}],invert:[{invert:["",ze,me,he]}],saturate:[{saturate:[ze,me,he]}],sepia:[{sepia:["",ze,me,he]}],"backdrop-filter":[{"backdrop-filter":["","none",me,he]}],"backdrop-blur":[{"backdrop-blur":Ee()}],"backdrop-brightness":[{"backdrop-brightness":[ze,me,he]}],"backdrop-contrast":[{"backdrop-contrast":[ze,me,he]}],"backdrop-grayscale":[{"backdrop-grayscale":["",ze,me,he]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[ze,me,he]}],"backdrop-invert":[{"backdrop-invert":["",ze,me,he]}],"backdrop-opacity":[{"backdrop-opacity":[ze,me,he]}],"backdrop-saturate":[{"backdrop-saturate":[ze,me,he]}],"backdrop-sepia":[{"backdrop-sepia":["",ze,me,he]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":X()}],"border-spacing-x":[{"border-spacing-x":X()}],"border-spacing-y":[{"border-spacing-y":X()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",me,he]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[ze,"initial",me,he]}],ease:[{ease:["linear","initial",A,me,he]}],delay:[{delay:[ze,me,he]}],animate:[{animate:["none",O,me,he]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[C,me,he]}],"perspective-origin":[{"perspective-origin":S()}],rotate:[{rotate:Qe()}],"rotate-x":[{"rotate-x":Qe()}],"rotate-y":[{"rotate-y":Qe()}],"rotate-z":[{"rotate-z":Qe()}],scale:[{scale:Te()}],"scale-x":[{"scale-x":Te()}],"scale-y":[{"scale-y":Te()}],"scale-z":[{"scale-z":Te()}],"scale-3d":["scale-3d"],skew:[{skew:Re()}],"skew-x":[{"skew-x":Re()}],"skew-y":[{"skew-y":Re()}],transform:[{transform:[me,he,"","none","gpu","cpu"]}],"transform-origin":[{origin:S()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Le()}],"translate-x":[{"translate-x":Le()}],"translate-y":[{"translate-y":Le()}],"translate-z":[{"translate-z":Le()}],"translate-none":["translate-none"],accent:[{accent:M()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:M()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",me,he]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":X()}],"scroll-mx":[{"scroll-mx":X()}],"scroll-my":[{"scroll-my":X()}],"scroll-ms":[{"scroll-ms":X()}],"scroll-me":[{"scroll-me":X()}],"scroll-mt":[{"scroll-mt":X()}],"scroll-mr":[{"scroll-mr":X()}],"scroll-mb":[{"scroll-mb":X()}],"scroll-ml":[{"scroll-ml":X()}],"scroll-p":[{"scroll-p":X()}],"scroll-px":[{"scroll-px":X()}],"scroll-py":[{"scroll-py":X()}],"scroll-ps":[{"scroll-ps":X()}],"scroll-pe":[{"scroll-pe":X()}],"scroll-pt":[{"scroll-pt":X()}],"scroll-pr":[{"scroll-pr":X()}],"scroll-pb":[{"scroll-pb":X()}],"scroll-pl":[{"scroll-pl":X()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",me,he]}],fill:[{fill:["none",...M()]}],"stroke-w":[{stroke:[ze,Si,io,$d]}],stroke:[{stroke:["none",...M()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},r1=Pw(t1);function cr(...r){return r1(hw(r))}var n1=ce(yt(),1),a1=L0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Pe({className:r,variant:o,size:l,asChild:i=!1,...u}){return(0,n1.jsx)(i?z0:"button",{"data-slot":"button",className:cr(a1({variant:o,size:l,className:r})),...u})}var o1=ce(yt(),1);function kl({className:r,type:o,...l}){return(0,o1.jsx)("input",{type:o,"data-slot":"input",className:cr("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...l})}function Y0(r,o){return function(){return r.apply(o,arguments)}}var{toString:l1}=Object.prototype,{getPrototypeOf:yl}=Object,{iterator:zi,toStringTag:Z0}=Symbol,ku=(({hasOwnProperty:r})=>(o,l)=>r.call(o,l))(Object.prototype),ji=(r,o)=>{let l=r,i=[];for(;l!=null&&l!==Object.prototype;){if(i.indexOf(l)!==-1)return!1;if(i.push(l),ku(l,o))return!0;l=yl(l)}return!1},i1=(r,o)=>r!=null&&ji(r,o)?r[o]:void 0,Df=(r=>o=>{let l=l1.call(o);return r[l]||(r[l]=l.slice(8,-1).toLowerCase())})(Object.create(null)),Yr=r=>(r=r.toLowerCase(),o=>Df(o)===r),_u=r=>o=>typeof o===r,{isArray:ho}=Array,mo=_u("undefined");function El(r){return r!==null&&!mo(r)&&r.constructor!==null&&!mo(r.constructor)&&Cr(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var ev=Yr("ArrayBuffer");function s1(r){let o;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?o=ArrayBuffer.isView(r):o=r&&r.buffer&&ev(r.buffer),o}var u1=_u("string"),Cr=_u("function"),tv=_u("number"),Cl=r=>r!==null&&typeof r=="object",c1=r=>r===!0||r===!1,uu=r=>{if(!Cl(r))return!1;let o=yl(r);return(o===null||o===Object.prototype||yl(o)===null)&&!ji(r,Z0)&&!ji(r,zi)},d1=r=>{if(!Cl(r)||El(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},f1=Yr("Date"),p1=Yr("File"),h1=r=>!!(r&&typeof r.uri<"u"),m1=r=>r&&typeof r.getParts<"u",g1=Yr("Blob"),v1=Yr("FileList"),b1=Yr("Set"),k1=r=>Cl(r)&&Cr(r.pipe);function y1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var jg=y1(),Rg=typeof jg.FormData<"u"?jg.FormData:void 0,w1=r=>{if(!r)return!1;if(Rg&&r instanceof Rg)return!0;let o=yl(r);if(!o||o===Object.prototype||!Cr(r.append))return!1;let l=Df(r);return l==="formdata"||l==="object"&&Cr(r.toString)&&r.toString()==="[object FormData]"},x1=Yr("URLSearchParams"),[E1,C1,S1,F1]=["ReadableStream","Request","Response","Headers"].map(Yr),D1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Ti(r,o,{allOwnKeys:l=!1}={}){if(r===null||typeof r>"u")return;let i,u;if(typeof r!="object"&&(r=[r]),ho(r))for(i=0,u=r.length;i<u;i++)o.call(null,r[i],i,r);else{if(El(r))return;let d=l?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(i=0;i<f;i++)h=d[i],o.call(null,r[h],h,r)}}function rv(r,o){if(El(r))return null;o=o.toLowerCase();let l=Object.keys(r),i=l.length,u;for(;i-- >0;)if(u=l[i],o===u.toLowerCase())return u;return null}var uo=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,nv=r=>!mo(r)&&r!==uo;function df(...r){let{caseless:o,skipUndefined:l}=nv(this)&&this||{},i={},u=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=o&&typeof f=="string"&&rv(i,f)||f,b=ku(i,h)?i[h]:void 0;uu(b)&&uu(d)?i[h]=df(b,d):uu(d)?i[h]=df({},d):ho(d)?i[h]=d.slice():(!l||!mo(d))&&(i[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||El(h)||(Ti(h,u),typeof h!="object"||ho(h)))continue;let b=Object.getOwnPropertySymbols(h);for(let g=0;g<b.length;g++){let v=b[g];I1.call(h,v)&&u(h[v],v)}}return i}var A1=(r,o,l,{allOwnKeys:i}={})=>(Ti(o,(u,d)=>{l&&Cr(u)?Object.defineProperty(r,d,{__proto__:null,value:Y0(u,l),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:u,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:i}),r),B1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),N1=(r,o,l,i)=>{r.prototype=Object.create(o.prototype,i),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:o.prototype}),l&&Object.assign(r.prototype,l)},_1=(r,o,l,i)=>{let u,d,f,h={};if(o=o||{},r==null)return o;do{for(u=Object.getOwnPropertyNames(r),d=u.length;d-- >0;)f=u[d],(!i||i(f,r,o))&&!h[f]&&(o[f]=r[f],h[f]=!0);r=l!==!1&&yl(r)}while(r&&(!l||l(r,o))&&r!==Object.prototype);return o},j1=(r,o,l)=>{r=String(r),(l===void 0||l>r.length)&&(l=r.length),l-=o.length;let i=r.indexOf(o,l);return i!==-1&&i===l},R1=r=>{if(!r)return null;if(ho(r))return r;let o=r.length;if(!tv(o))return null;let l=new Array(o);for(;o-- >0;)l[o]=r[o];return l},O1=(r=>o=>r&&o instanceof r)(typeof Uint8Array<"u"&&yl(Uint8Array)),P1=(r,o)=>{let l=(r&&r[zi]).call(r),i;for(;(i=l.next())&&!i.done;){let u=i.value;o.call(r,u[0],u[1])}},z1=(r,o)=>{let l,i=[];for(;(l=r.exec(o))!==null;)i.push(l);return i},T1=Yr("HTMLFormElement"),L1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(o,l,i){return l.toUpperCase()+i}),{propertyIsEnumerable:I1}=Object.prototype,M1=Yr("RegExp"),av=(r,o)=>{let l=Object.getOwnPropertyDescriptors(r),i={};Ti(l,(u,d)=>{let f;(f=o(u,d,r))!==!1&&(i[d]=f||u)}),Object.defineProperties(r,i)},$1=r=>{av(r,(o,l)=>{if(Cr(r)&&["arguments","caller","callee"].includes(l))return!1;let i=r[l];if(Cr(i)){if(o.enumerable=!1,"writable"in o){o.writable=!1;return}o.set||(o.set=()=>{throw Error("Can not rewrite read-only method '"+l+"'")})}})},U1=(r,o)=>{let l={},i=u=>{u.forEach(d=>{l[d]=!0})};return ho(r)?i(r):i(String(r).split(o)),l},q1=()=>{},V1=(r,o)=>r!=null&&Number.isFinite(r=+r)?r:o;function W1(r){return!!(r&&Cr(r.append)&&r[Z0]==="FormData"&&r[zi])}var H1=r=>{let o=new WeakSet,l=i=>{if(Cl(i)){if(o.has(i))return;if(El(i))return i;if(!("toJSON"in i)){o.add(i);let u;if(b1(i)){u=[];for(let d of i){let f=l(d);!mo(f)&&u.push(f)}}else u=ho(i)?[]:{},Ti(i,(d,f)=>{let h=l(d);!mo(h)&&(u[f]=h)});return o.delete(i),u}}return i};return l(r)},Q1=Yr("AsyncFunction"),K1=r=>r&&(Cl(r)||Cr(r))&&Cr(r.then)&&Cr(r.catch),ov=((r,o)=>r?setImmediate:o?((l,i)=>(uo.addEventListener("message",({source:u,data:d})=>{u===uo&&d===l&&i.length&&i.shift()()},!1),u=>{i.push(u),uo.postMessage(l,"*")}))(`axios@${Math.random()}`,[]):l=>setTimeout(l))(typeof setImmediate=="function",Cr(uo.postMessage)),J1=typeof queueMicrotask<"u"?queueMicrotask.bind(uo):typeof process<"u"&&process.nextTick||ov,lv=r=>r!=null&&Cr(r[zi]),X1=r=>r!=null&&ji(r,zi)&&lv(r),D={isArray:ho,isArrayBuffer:ev,isBuffer:El,isFormData:w1,isArrayBufferView:s1,isString:u1,isNumber:tv,isBoolean:c1,isObject:Cl,isPlainObject:uu,isEmptyObject:d1,isReadableStream:E1,isRequest:C1,isResponse:S1,isHeaders:F1,isUndefined:mo,isDate:f1,isFile:p1,isReactNativeBlob:h1,isReactNative:m1,isBlob:g1,isRegExp:M1,isFunction:Cr,isStream:k1,isURLSearchParams:x1,isTypedArray:O1,isFileList:v1,forEach:Ti,merge:df,extend:A1,trim:D1,stripBOM:B1,inherits:N1,toFlatObject:_1,kindOf:Df,kindOfTest:Yr,endsWith:j1,toArray:R1,forEachEntry:P1,matchAll:z1,isHTMLForm:T1,hasOwnProperty:ku,hasOwnProp:ku,hasOwnInPrototypeChain:ji,getSafeProp:i1,reduceDescriptors:av,freezeMethods:$1,toObjectSet:U1,toCamelCase:L1,noop:q1,toFiniteNumber:V1,findKey:rv,global:uo,isContextDefined:nv,isSpecCompliantForm:W1,toJSONObject:H1,isAsyncFn:Q1,isThenable:K1,setImmediate:ov,asap:J1,isIterable:lv,isSafeIterable:X1},G1=D.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),Y1=r=>{let o={},l,i,u;return r&&r.split(`
`).forEach(function(d){u=d.indexOf(":"),l=d.substring(0,u).trim().toLowerCase(),i=d.substring(u+1).trim();let f=D.hasOwnProp(o,l);!l||f&&D.hasOwnProp(G1,l)||(l==="set-cookie"?f?o[l].push(i):o[l]=[i]:o[l]=f?o[l]+", "+i:i)}),o};function Z1(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}var e5=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),t5=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Af(r,o){return D.isArray(r)?r.map(l=>Af(l,o)):Z1(String(r).replace(o,""))}var r5=r=>Af(r,e5),n5=r=>Af(r,t5);function iv(r){let o=Object.create(null);return D.forEach(r.toJSON(),(l,i)=>{o[i]=n5(l)}),o}var Og=Symbol("internals");function Fi(r){return r&&String(r).trim().toLowerCase()}function cu(r){return r===!1||r==null?r:D.isArray(r)?r.map(cu):r5(String(r))}function a5(r){let o=Object.create(null),l=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,i;for(;i=l.exec(r);)o[i[1]]=i[2];return o}var o5=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function Ud(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}function l5(r){let o=r.length-1;if(o<1||r.charCodeAt(0)!==34||r.charCodeAt(o)!==34)return r;let l="";for(let i=1;i<o;i++){let u=r.charCodeAt(i);if(u===34||u===92&&(i+=1,i>=o))return r;l+=r[i]}return l}function i5(r){let o=Object.create(null),l=String(r),i=0,u=!1,d=!1;function f(h){let b=Ud(l.slice(i,h)),g=b.indexOf("=");if(g<1)return;let v=Ud(b.slice(0,g));if(!o5.test(v))return;let k=v.toLowerCase();if(k==="__proto__"||k==="constructor"||k==="prototype")return;let y=Ud(b.slice(g+1));o[k]=l5(y)}for(let h=0;h<l.length;h++){let b=l.charCodeAt(h);u?d?d=!1:b===92?d=!0:b===34&&(u=!1):b===34?u=!0:(b===44||b===59)&&(f(h),i=h+1)}return f(l.length),o}var s5=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function qd(r,o,l,i,u){if(D.isFunction(i))return i.call(this,o,l);if(u&&(o=l),!!D.isString(o)){if(D.isString(i))return o.indexOf(i)!==-1;if(D.isRegExp(i))return i.test(o)}}function u5(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(o,l,i)=>l.toUpperCase()+i)}function c5(r,o){let l=D.toCamelCase(" "+o);["get","set","has"].forEach(i=>{Object.defineProperty(r,i+l,{__proto__:null,value:function(u,d,f){return this[i].call(this,o,u,d,f)},configurable:!0})})}var ju=class{constructor(r){r&&this.set(r)}set(r,o,l){let i=this;function u(f,h,b){let g=Fi(h);if(!g)return;let v=D.findKey(i,g);(!v||i[v]===void 0||b===!0||b===void 0&&i[v]!==!1)&&(i[v||h]=cu(f))}let d=(f,h)=>D.forEach(f,(b,g)=>u(b,g,h));if(D.isPlainObject(r)||r instanceof this.constructor)d(r,o);else if(D.isString(r)&&(r=r.trim())&&!s5(r))d(Y1(r),o);else if(D.isObject(r)&&D.isSafeIterable(r)){let f=Object.create(null),h,b;for(let g of r){if(!D.isArray(g))throw new TypeError("Object iterator must return a key-value pair");b=g[0],D.hasOwnProp(f,b)?(h=f[b],f[b]=D.isArray(h)?[...h,g[1]]:[h,g[1]]):f[b]=g[1]}d(f,o)}else r!=null&&u(o,r,l);return this}get(r,o){if(r=Fi(r),r){let l=D.findKey(this,r);if(l){let i=this[l];if(!o)return i;if(o===!0)return a5(i);if(D.isFunction(o))return o.call(this,i,l);if(D.isRegExp(o))return o.exec(i);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,o){if(r=Fi(r),r){let l=D.findKey(this,r);return!!(l&&this[l]!==void 0&&(!o||qd(this,this[l],l,o)))}return!1}delete(r,o){let l=this,i=!1;function u(d){if(d=Fi(d),d){let f=D.findKey(l,d);f&&(!o||qd(l,l[f],f,o))&&(delete l[f],i=!0)}}return D.isArray(r)?r.forEach(u):u(r),i}clear(r){let o=Object.keys(this),l=o.length,i=!1;for(;l--;){let u=o[l];(!r||qd(this,this[u],u,r,!0))&&(delete this[u],i=!0)}return i}normalize(r){let o=this,l={};return D.forEach(this,(i,u)=>{let d=D.findKey(l,u);if(d){o[d]=cu(i),delete o[u];return}let f=r?u5(u):String(u).trim();f!==u&&delete o[u],o[f]=cu(i),l[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let o=Object.create(null);return D.forEach(this,(l,i)=>{l!=null&&l!==!1&&(o[i]=r&&D.isArray(l)?l.join(", "):l)}),o}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,o])=>r+": "+o).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return D.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return i5(r)}static concat(r,...o){let l=new this(r);return o.forEach(i=>l.set(i)),l}static accessor(r){let o=(this[Og]=this[Og]={accessors:{}}).accessors,l=this.prototype;function i(u){let d=Fi(u);o[d]||(c5(l,u),o[d]=!0)}return D.isArray(r)?r.forEach(i):i(r),this}};ju.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);D.reduceDescriptors(ju.prototype,({value:r},o)=>{let l=o[0].toUpperCase()+o.slice(1);return{get:()=>r,set(i){this[l]=i}}});D.freezeMethods(ju);var Lr=ju,yu="[REDACTED ****]";function d5(r){if(D.hasOwnProp(r,"toJSON"))return!0;let o=Object.getPrototypeOf(r);for(;o&&o!==Object.prototype;){if(D.hasOwnProp(o,"toJSON"))return!0;o=Object.getPrototypeOf(o)}return!1}function f5(r,o){let l=new Set(o.map(d=>String(d).toLowerCase())),i=[],u=d=>{if(d===null||typeof d!="object"||D.isBuffer(d))return d;if(i.indexOf(d)!==-1)return;d instanceof Lr&&(d=d.toJSON()),i.push(d);let f;if(D.isArray(d))f=[],d.forEach((h,b)=>{let g=u(h);D.isUndefined(g)||(f[b]=g)});else{if(!D.isPlainObject(d)&&d5(d))return i.pop(),d;f=Object.create(null);for(let[h,b]of Object.entries(d)){let g=l.has(h.toLowerCase())?yu:u(b);D.isUndefined(g)||(f[h]=g)}}return i.pop(),f};return u(r)}function Pg(r){try{return String(r)}catch{return""}}function p5(r){return r.errors.map(o=>{try{return o&&o.message?Pg(o.message):Pg(o)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var dr=class sv extends Error{static from(o,l,i,u,d,f){let h=o.message;!h&&D.isArray(o.errors)&&o.errors.length&&(h=p5(o));let b=new sv(h,l||o.code,i,u,d);return Object.defineProperty(b,"cause",{__proto__:null,value:o,writable:!0,enumerable:!1,configurable:!0}),b.name=o.name,o.status!=null&&b.status==null&&(b.status=o.status),f&&Object.assign(b,f),b}constructor(o,l,i,u,d){super(o),Object.defineProperty(this,"message",{__proto__:null,value:o,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,l&&(this.code=l),i&&(this.config=i),u&&(this.request=u),d&&(this.response=d,this.status=d.status)}toJSON(){let o=this.config,l=o&&D.hasOwnProp(o,"redact")?o.redact:void 0,i=D.isArray(l)&&l.length>0?f5(o,l):D.toJSONObject(o);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:i,code:this.code,status:this.status}}};dr.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";dr.ERR_BAD_OPTION="ERR_BAD_OPTION";dr.ECONNABORTED="ECONNABORTED";dr.ETIMEDOUT="ETIMEDOUT";dr.ECONNREFUSED="ECONNREFUSED";dr.ERR_NETWORK="ERR_NETWORK";dr.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";dr.ERR_DEPRECATED="ERR_DEPRECATED";dr.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";dr.ERR_BAD_REQUEST="ERR_BAD_REQUEST";dr.ERR_CANCELED="ERR_CANCELED";dr.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";dr.ERR_INVALID_URL="ERR_INVALID_URL";dr.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var ve=dr,h5=null,uv=100;function ff(r){return D.isPlainObject(r)||D.isArray(r)}function cv(r){return D.endsWith(r,"[]")?r.slice(0,-2):r}function Vd(r,o,l){return r?r.concat(o).map(function(i,u){return i=cv(i),!l&&u?"["+i+"]":i}).join(l?".":""):o}function m5(r){return D.isArray(r)&&!r.some(ff)}var g5=D.toFlatObject(D,{},null,function(r){return/^is[A-Z]/.test(r)});function v5(r,o,l){if(!D.isObject(r))throw new TypeError("target must be an object");o=o||new FormData,l=D.toFlatObject(l,{metaTokens:!0,dots:!1,indexes:!1},!1,function(A,O){return!D.isUndefined(O[A])});let i=l.metaTokens,u=l.visitor||L,d=l.dots,f=l.indexes,h=l.Blob||typeof Blob<"u"&&Blob,b=l.maxDepth===void 0?uv:l.maxDepth,g=h&&D.isSpecCompliantForm(o),v=[];if(!D.isFunction(u))throw new TypeError("visitor must be a function");function k(A){if(A===null)return"";if(D.isDate(A))return A.toISOString();if(D.isBoolean(A))return A.toString();if(!g&&D.isBlob(A))throw new ve("Blob is not supported. Use a Buffer instead.");if(D.isArrayBuffer(A)||D.isTypedArray(A)){if(g&&typeof h=="function")return new h([A]);throw new ve("Blob is not supported. Use a Buffer instead.",ve.ERR_NOT_SUPPORT)}return A}function y(A){if(A>b)throw new ve("Object is too deeply nested ("+A+" levels). Max depth: "+b,ve.ERR_FORM_DATA_DEPTH_EXCEEDED)}function N(A,O){if(b===1/0)return JSON.stringify(A);let U=[];return JSON.stringify(A,function(I,S){if(!D.isObject(S))return S;for(;U.length&&U[U.length-1]!==this;)U.pop();return U.push(S),y(O+U.length-1),S})}function L(A,O,U){let I=A;if(D.isReactNative(o)&&D.isReactNativeBlob(A))return o.append(Vd(U,O,d),k(A)),!1;if(A&&!U&&typeof A=="object"){if(D.endsWith(O,"{}"))O=i?O:O.slice(0,-2),A=N(A,1);else if(D.isArray(A)&&m5(A)||(D.isFileList(A)||D.endsWith(O,"[]"))&&(I=D.toArray(A)))return O=cv(O),I.forEach(function(S,de){!(D.isUndefined(S)||S===null)&&o.append(f===!0?Vd([O],de,d):f===null?O:O+"[]",k(S))}),!1}return ff(A)?!0:(o.append(Vd(U,O,d),k(A)),!1)}let C=Object.assign(g5,{defaultVisitor:L,convertValue:k,isVisitable:ff});function $(A,O,U=0){if(!D.isUndefined(A)){if(y(U),v.indexOf(A)!==-1)throw new Error("Circular reference detected in "+O.join("."));v.push(A),D.forEach(A,function(I,S){(!(D.isUndefined(I)||I===null)&&u.call(o,I,D.isString(S)?S.trim():S,O,C))===!0&&$(I,O?O.concat(S):[S],U+1)}),v.pop()}}if(!D.isObject(r))throw new TypeError("data must be an object");return $(r),o}var Ru=v5;function zg(r){let o={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(l){return o[l]})}function dv(r,o){this._pairs=[],r&&Ru(r,this,o)}var fv=dv.prototype;fv.append=function(r,o){this._pairs.push([r,o])};fv.toString=function(r){let o=r?l=>r.call(this,l,zg):zg;return this._pairs.map(function(l){return o(l[0])+"="+o(l[1])},"").join("&")};var pv=dv;function b5(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function hv(r,o,l){if(!o)return r;r=r||"";let i=D.isFunction(l)?{serialize:l}:l,u=D.getSafeProp(i,"encode")||b5,d=D.getSafeProp(i,"serialize"),f;if(d?f=d(o,i):f=D.isURLSearchParams(o)?o.toString():new pv(o,i).toString(u),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var k5=class{constructor(){this.handlers=[]}use(r,o,l){return this.handlers.push({fulfilled:r,rejected:o,synchronous:l?l.synchronous:!1,runWhen:l?l.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){D.forEach(this.handlers,function(o){o!==null&&r(o)})}},Tg=k5,Bf={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},y5=typeof URLSearchParams<"u"?URLSearchParams:pv,w5=typeof FormData<"u"?FormData:null,x5=typeof Blob<"u"?Blob:null,E5={isBrowser:!0,classes:{URLSearchParams:y5,FormData:w5,Blob:x5},protocols:["http","https","file","blob","url","data"]},mv={};xy(mv,{hasBrowserEnv:()=>Nf,hasStandardBrowserEnv:()=>C5,hasStandardBrowserWebWorkerEnv:()=>S5,navigator:()=>pf,origin:()=>F5});var Nf=typeof window<"u"&&typeof document<"u",pf=typeof navigator=="object"&&navigator||void 0,C5=Nf&&(!pf||["ReactNative","NativeScript","NS"].indexOf(pf.product)<0),S5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",F5=Nf&&window.location.href||"http://localhost",Kt={...mv,...E5};function D5(r,o){return Ru(r,new Kt.classes.URLSearchParams,{visitor:function(l,i,u,d){return Kt.isNode&&D.isBuffer(l)?(this.append(i,l.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...o})}var Lg=uv;function gv(r){if(r>Lg)throw new ve("FormData field is too deeply nested ("+r+" levels). Max depth: "+Lg,ve.ERR_FORM_DATA_DEPTH_EXCEEDED)}function A5(r){let o=[],l=/[^.[\]]+|\[([^.[\]]*)]/g,i;for(;(i=l.exec(r))!==null;)gv(o.length),o.push(i[0]==="[]"?"":i[1]||i[0]);return o}function B5(r){let o={},l=Object.keys(r),i,u=l.length,d;for(i=0;i<u;i++)d=l[i],o[d]=r[d];return o}function N5(r){function o(l,i,u,d){gv(d);let f=l[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),b=d>=l.length;return f=!f&&D.isArray(u)?u.length:f,b?(D.hasOwnProp(u,f)?u[f]=D.isArray(u[f])?u[f].concat(i):[u[f],i]:u[f]=i,!h):((!D.hasOwnProp(u,f)||!D.isObject(u[f]))&&(u[f]=[]),o(l,i,u[f],d)&&D.isArray(u[f])&&(u[f]=B5(u[f])),!h)}if(D.isFormData(r)&&D.isFunction(r.entries)){let l={};return D.forEachEntry(r,(i,u)=>{o(A5(i),u,l,0)}),l}return null}var vv=N5,dl=(r,o)=>r!=null&&D.hasOwnProp(r,o)?r[o]:void 0;function _5(r,o,l){if(D.isString(r))try{return(o||JSON.parse)(r),D.trim(r)}catch(i){if(i.name!=="SyntaxError")throw i}return(l||JSON.stringify)(r)}var _f={transitional:Bf,adapter:["xhr","http","fetch"],transformRequest:[function(r,o){let l=o.getContentType()||"",i=l.indexOf("application/json")>-1,u=D.isObject(r);if(u&&D.isHTMLForm(r)&&(r=new FormData(r)),D.isFormData(r))return i?JSON.stringify(vv(r)):r;if(D.isArrayBuffer(r)||D.isBuffer(r)||D.isStream(r)||D.isFile(r)||D.isBlob(r)||D.isReadableStream(r))return r;if(D.isArrayBufferView(r))return r.buffer;if(D.isURLSearchParams(r))return o.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(u){let f=dl(this,"formSerializer");if(l.indexOf("application/x-www-form-urlencoded")>-1)return D5(r,f).toString();if((d=D.isFileList(r))||l.indexOf("multipart/form-data")>-1){let h=dl(this,"env"),b=h&&h.FormData;return Ru(d?{"files[]":r}:r,b&&new b,f)}}return u||i?(o.setContentType("application/json",!1),_5(r)):r}],transformResponse:[function(r){let o=dl(this,"transitional")||_f.transitional,l=o&&o.forcedJSONParsing,i=dl(this,"responseType"),u=i==="json";if(D.isResponse(r)||D.isReadableStream(r))return r;if(r&&D.isString(r)&&(l&&!i||u)){let d=!(o&&o.silentJSONParsing)&&u;try{return JSON.parse(r,dl(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?ve.from(f,ve.ERR_BAD_RESPONSE,this,null,dl(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Kt.classes.FormData,Blob:Kt.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};D.forEach(["delete","get","head","post","put","patch","query"],r=>{_f.headers[r]={}});var jf=_f;function Wd(r,o){let l=this||jf,i=o||l,u=Lr.from(i.headers),d=i.data;return D.forEach(r,function(f){d=f.call(l,d,u.normalize(),o?o.status:void 0)}),u.normalize(),d}function bv(r){return!!(r&&r.__CANCEL__)}var j5=class extends ve{constructor(r,o,l){super(r??"canceled",ve.ERR_CANCELED,o,l),this.name="CanceledError",this.__CANCEL__=!0}},Li=j5;function kv(r,o,l){let i=l.config.validateStatus;!l.status||!i||i(l.status)?r(l):o(new ve("Request failed with status code "+l.status,l.status>=400&&l.status<500?ve.ERR_BAD_REQUEST:ve.ERR_BAD_RESPONSE,l.config,l.request,l))}function R5(r){let o=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return o&&o[1]||""}function O5(r,o){r=r||10;let l=new Array(r),i=new Array(r),u=0,d=0,f;return o=o!==void 0?o:1e3,function(h){let b=Date.now(),g=i[d];f||(f=b),l[u]=h,i[u]=b;let v=d,k=0;for(;v!==u;)k+=l[v++],v=v%r;if(u=(u+1)%r,u===d&&(d=(d+1)%r),b-f<o)return;let y=g&&b-g;return y?Math.round(k*1e3/y):void 0}}var P5=O5;function z5(r,o){let l=0,i=1e3/o,u,d,f=(h,b=Date.now())=>{l=b,u=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let b=Date.now(),g=b-l;g>=i?f(h,b):(u=h,d||(d=setTimeout(()=>{d=null,f(u)},i-g)))},()=>u&&f(u)]}var T5=z5,wu=(r,o,l=3)=>{let i=0,u=P5(50,250);return T5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,b=Math.max(0,h!=null?Math.min(f,h):f),g=Math.max(0,b-i),v=u(g);i=Math.max(i,b);let k={loaded:b,total:h,progress:h?b/h:void 0,bytes:g,rate:v||void 0,estimated:v&&h?(h-b)/v:void 0,event:d,lengthComputable:h!=null,[o?"download":"upload"]:!0};r(k)},l)},Ig=(r,o)=>{let l=r!=null;return[i=>o[0]({lengthComputable:l,total:r,loaded:i}),o[1]]},Mg=(r,o=D.asap)=>(...l)=>o(()=>r(...l)),L5=Kt.hasStandardBrowserEnv?((r,o)=>l=>(l=new URL(l,Kt.origin),r.protocol===l.protocol&&r.host===l.host&&(o||r.port===l.port)))(new URL(Kt.origin),Kt.navigator&&/(msie|trident)/i.test(Kt.navigator.userAgent)):()=>!0,I5=Kt.hasStandardBrowserEnv?{write(r,o,l,i,u,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(o)}`];D.isNumber(l)&&h.push(`expires=${new Date(l).toUTCString()}`),D.isString(i)&&h.push(`path=${i}`),D.isString(u)&&h.push(`domain=${u}`),d===!0&&h.push("secure"),D.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let o=document.cookie.split(";");for(let l=0;l<o.length;l++){let i=o[l].replace(/^\s+/,""),u=i.indexOf("=");if(u!==-1&&i.slice(0,u)===r)try{return decodeURIComponent(i.slice(u+1))}catch{return i.slice(u+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function M5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function $5(r,o){if(!o)return r;let l=r.length;for(;l>0&&r.charCodeAt(l-1)===47;)l--;return r.slice(0,l)+"/"+o.replace(/^\/+/,"")}var U5=/^https?:(?!\/\/)/i,q5=/[\t\n\r]/g;function V5(r){let o=0;for(;o<r.length&&r.charCodeAt(o)<=32;)o++;return r.slice(o)}function W5(r){return V5(r).replace(q5,"")}function H5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(o,l,i="")=>`${l}${i}${yu}`)}function Q5(r){let o=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${yu}@`),l=o.indexOf("#"),i=(l===-1?o:o.slice(0,l)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${yu}`);return l===-1?i:`${i}#${H5(o.slice(l+1))}`}function $g(r,o){if(typeof r=="string"){let l=W5(r);if(U5.test(l))throw new ve(`Invalid URL ${JSON.stringify(Q5(l))}: missing "//" after protocol`,ve.ERR_INVALID_URL,o)}}function yv(r,o,l,i){$g(o,i);let u=!M5(o);return r&&(u||l===!1)?($g(r,i),$5(r,o)):o}var Ug=r=>r instanceof Lr?{...r}:r,K5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(o=>Object.getOwnPropertyDescriptor(r,o).enumerable)):Object.keys(r);function go(r,o){r=r||{},o=o||{};let l=Object.create(null);Object.defineProperty(l,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function i(v,k,y,N){return D.isPlainObject(v)&&D.isPlainObject(k)?D.merge.call({caseless:N},v,k):D.isPlainObject(k)?D.merge({},k):D.isArray(k)?k.slice():k}function u(v,k,y,N){if(D.isUndefined(k)){if(!D.isUndefined(v))return i(void 0,v,y,N)}else return i(v,k,y,N)}function d(v,k){if(!D.isUndefined(k))return i(void 0,k)}function f(v,k){if(D.isUndefined(k)){if(!D.isUndefined(v))return i(void 0,v)}else return i(void 0,k)}function h(v){let k=D.hasOwnProp(o,"transitional")?o.transitional:void 0;if(!D.isUndefined(k))if(D.isPlainObject(k)){if(D.hasOwnProp(k,v))return k[v]}else return;let y=D.hasOwnProp(r,"transitional")?r.transitional:void 0;if(D.isPlainObject(y)&&D.hasOwnProp(y,v))return y[v]}function b(v,k,y){if(D.hasOwnProp(o,y))return i(v,k);if(D.hasOwnProp(r,y))return i(void 0,v)}let g={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:b,headers:(v,k,y)=>u(Ug(v),Ug(k),y,!0)};return D.forEach(K5({...r,...o}),function(v){if(v==="__proto__"||v==="constructor"||v==="prototype")return;let k=D.hasOwnProp(g,v)?g[v]:u,y=D.hasOwnProp(r,v)?r[v]:void 0,N=D.hasOwnProp(o,v)?o[v]:void 0,L=k(y,N,v);D.isUndefined(L)&&k!==b||(l[v]=L)}),D.hasOwnProp(o,"validateStatus")&&D.isUndefined(o.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(D.hasOwnProp(r,"validateStatus")?l.validateStatus=i(void 0,r.validateStatus):delete l.validateStatus),l}var J5=["content-type","content-length"];function X5(r,o,l){if(l!=="content-only"){r.set(o);return}Object.entries(o||{}).forEach(([i,u])=>{J5.includes(i.toLowerCase())&&r.set(i,u)})}var G5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16)));function Y5(r){let o=go({},r),l=y=>D.hasOwnProp(o,y)?o[y]:void 0,i=l("data"),u=l("withXSRFToken"),d=l("xsrfHeaderName"),f=l("xsrfCookieName"),h=l("headers"),b=l("auth"),g=l("baseURL"),v=l("allowAbsoluteUrls"),k=l("url");if(o.headers=h=Lr.from(h),o.url=hv(yv(g,k,v,o),l("params"),l("paramsSerializer")),b){let y=D.getSafeProp(b,"username")||"",N=D.getSafeProp(b,"password")||"";try{h.set("Authorization","Basic "+btoa(y+":"+(N?G5(N):"")))}catch(L){throw ve.from(L,ve.ERR_BAD_OPTION_VALUE,r)}}if(D.isFormData(i)&&(Kt.hasStandardBrowserEnv||Kt.hasStandardBrowserWebWorkerEnv||D.isReactNative(i)?h.setContentType(void 0):D.isFunction(i.getHeaders)&&X5(h,i.getHeaders(),l("formDataHeaderPolicy"))),Kt.hasStandardBrowserEnv&&(D.isFunction(u)&&(u=u(o)),u===!0||u==null&&L5(o.url))){let y=d&&f&&I5.read(f);y&&h.set(d,y)}return o}var wv=Y5,Z5=typeof XMLHttpRequest<"u",e2=Z5&&function(r){return new Promise(function(o,l){let i=wv(r),u=i.data,d=Lr.from(i.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:b}=i,g,v,k,y,N;function L(){y&&y(),N&&N(),i.cancelToken&&i.cancelToken.unsubscribe(g),i.signal&&i.signal.removeEventListener("abort",g)}let C=new XMLHttpRequest;C.open(i.method.toUpperCase(),i.url,!0),C.timeout=i.timeout;function $(){if(!C)return;let O=Lr.from("getAllResponseHeaders"in C&&C.getAllResponseHeaders()),U={data:!f||f==="text"||f==="json"?C.responseText:C.response,status:C.status,statusText:C.statusText,headers:O,config:r,request:C};kv(function(I){o(I),L()},function(I){l(I),L()},U),C=null}"onloadend"in C?C.onloadend=$:C.onreadystatechange=function(){!C||C.readyState!==4||C.status===0&&!(C.responseURL&&C.responseURL.startsWith("file:"))||setTimeout($)},C.onabort=function(){C&&(l(new ve("Request aborted",ve.ECONNABORTED,r,C)),L(),C=null)},C.onerror=function(O){let U=O&&O.message?O.message:"Network Error",I=new ve(U,ve.ERR_NETWORK,r,C);I.event=O||null,l(I),L(),C=null},C.ontimeout=function(){let O=i.timeout?"timeout of "+i.timeout+"ms exceeded":"timeout exceeded",U=i.transitional||Bf;i.timeoutErrorMessage&&(O=i.timeoutErrorMessage),l(new ve(O,U.clarifyTimeoutError?ve.ETIMEDOUT:ve.ECONNABORTED,r,C)),L(),C=null},u===void 0&&d.setContentType(null),"setRequestHeader"in C&&D.forEach(iv(d),function(O,U){C.setRequestHeader(U,O)}),D.isUndefined(i.withCredentials)||(C.withCredentials=!!i.withCredentials),f&&f!=="json"&&(C.responseType=i.responseType),b&&([k,N]=wu(b,!0),C.addEventListener("progress",k)),h&&C.upload&&([v,y]=wu(h),C.upload.addEventListener("progress",v),C.upload.addEventListener("loadend",y)),(i.cancelToken||i.signal)&&(g=O=>{C&&(l(!O||O.type?new Li(null,r,C):O),C.abort(),L(),C=null)},i.cancelToken&&i.cancelToken.subscribe(g),i.signal&&(i.signal.aborted?g():i.signal.addEventListener("abort",g)));let A=R5(i.url);if(A&&!Kt.protocols.includes(A)){l(new ve("Unsupported protocol "+A+":",ve.ERR_BAD_REQUEST,r)),L();return}C.send(u||null)})},t2=(r,o)=>{if(r=r?r.filter(Boolean):[],!o&&!r.length)return;let l=new AbortController,i=!1,u=function(b){if(!i){i=!0,f();let g=b instanceof Error?b:this.reason;l.abort(g instanceof ve?g:new Li(g instanceof Error?g.message:g))}},d=o&&setTimeout(()=>{d=null,u(new ve(`timeout of ${o}ms exceeded`,ve.ETIMEDOUT))},o),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(b=>{b.unsubscribe?b.unsubscribe(u):b.removeEventListener("abort",u)}),r=null)};r.forEach(b=>{if(!i){if(b.aborted){u.call(b);return}b.addEventListener("abort",u,{once:!0})}});let{signal:h}=l;return h.unsubscribe=()=>D.asap(f),h},r2=t2,n2=function*(r,o){let l=r.byteLength;if(l<o){yield r;return}let i=0,u;for(;i<l;)u=i+o,yield r.slice(i,u),i=u},a2=async function*(r,o){for await(let l of o2(r))yield*n2(l,o)},o2=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let o=r.getReader();try{for(;;){let{done:l,value:i}=await o.read();if(l)break;yield i}}finally{await o.cancel()}},qg=(r,o,l,i)=>{let u=a2(r,o),d=0,f,h=b=>{f||(f=!0,i&&i(b))};return new ReadableStream({async pull(b){try{let{done:g,value:v}=await u.next();if(g){h(),b.close();return}let k=v.byteLength;if(l){let y=d+=k;l(y)}b.enqueue(new Uint8Array(v))}catch(g){throw h(g),g}},cancel(b){return h(b),u.return()}},{highWaterMark:2})},Vg=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,xv=(r,o,l)=>o+2<l&&Vg(r.charCodeAt(o+1))&&Vg(r.charCodeAt(o+2)),Wg=r=>r<=57?r-48:(r&223)-55,l2=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,i2=r=>r===9||r===10||r===12||r===13||r===32,s2=r=>{let o=Math.floor(r/4),l=r%4;return o*3+(l===2?1:l===3?2:0)},u2=r=>{let o=r.length,l=0;return o>0&&r.charCodeAt(o-1)===61&&(l++,o>1&&r.charCodeAt(o-2)===61&&l++),Math.floor((o-l)*3/4)},c2=r=>{let o=r.length,l=0,i=0,u=!1;for(let d=0;d<o;d++){let f=r.charCodeAt(d);if(f===37&&xv(r,d,o)&&(f=Wg(r.charCodeAt(d+1))*16+Wg(r.charCodeAt(d+2)),d+=2),!i2(f)){if(f===61){i++;continue}if(!l2(f)||i>0){u=!0;continue}l++}}return u||i>2||i>0&&(l+i)%4!==0||l%4===1?u2(r):s2(l)},d2=(r,o)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let l=r.indexOf(",");if(l<0)return 0;let i=r.slice(5,l),u=r.slice(l+1);if(/;base64/i.test(i))return o(u);let d=0;for(let f=0,h=u.length;f<h;f++){let b=u.charCodeAt(f);if(b===37&&xv(u,f,h))d+=1,f+=2;else if(b<128)d+=1;else if(b<2048)d+=2;else if(b>=55296&&b<=56319&&f+1<h){let g=u.charCodeAt(f+1);g>=56320&&g<=57343?(d+=4,f++):d+=3}else d+=3}return d};function f2(r){let o=typeof r=="string"?r.indexOf("#"):-1;return d2(o===-1?r:r.slice(0,o),c2)}var Rf="1.19.0",Hg=64*1024,{isFunction:ru}=D,p2=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16))),Qg=r=>{if(!D.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},Kg=(r,...o)=>{try{return!!r(...o)}catch{return!1}},h2=r=>{let o=r.indexOf("://"),l=r;return o!==-1&&(l=l.slice(o+3)),l.includes("@")||l.includes(":")},m2=r=>{let o=D.global!==void 0&&D.global!==null?D.global:globalThis,{ReadableStream:l,TextEncoder:i}=o;r=D.merge.call({skipUndefined:!0},{Request:o.Request,Response:o.Response},r);let{fetch:u,Request:d,Response:f}=r,h=u?ru(u):typeof fetch=="function",b=ru(d),g=ru(f);if(!h)return!1;let v=h&&ru(l),k=h&&(typeof i=="function"?(A=>O=>A.encode(O))(new i):async A=>new Uint8Array(await new d(A).arrayBuffer())),y=b&&v&&Kg(()=>{let A=!1,O=new d(Kt.origin,{body:new l,method:"POST",get duplex(){return A=!0,"half"}}),U=O.headers.has("Content-Type");return O.body!=null&&O.body.cancel(),A&&!U}),N=g&&v&&Kg(()=>D.isReadableStream(new f("").body)),L={stream:N&&(A=>A.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(A=>{!L[A]&&(L[A]=(O,U)=>{let I=O&&O[A];if(I)return I.call(O);throw new ve(`Response type '${A}' is not supported`,ve.ERR_NOT_SUPPORT,U)})});let C=async A=>{if(A==null)return 0;if(D.isBlob(A))return A.size;if(D.isSpecCompliantForm(A))return(await new d(Kt.origin,{method:"POST",body:A}).arrayBuffer()).byteLength;if(D.isArrayBufferView(A)||D.isArrayBuffer(A))return A.byteLength;if(D.isURLSearchParams(A)&&(A=A+""),D.isString(A))return(await k(A)).byteLength},$=async(A,O)=>D.toFiniteNumber(A.getContentLength())??C(O);return async A=>{let{url:O,method:U,data:I,signal:S,cancelToken:de,timeout:oe,onDownloadProgress:X,onUploadProgress:Ce,responseType:xe,headers:ue,withCredentials:Fe="same-origin",fetchOptions:te,maxContentLength:fe,maxBodyLength:be}=wv(A),H=D.isNumber(fe)&&fe>-1,Q=D.isNumber(be)&&be>-1,M=Z=>D.hasOwnProp(A,Z)?A[Z]:void 0,ke=u||fetch;xe=xe?(xe+"").toLowerCase():"text";let ye=r2([S,de&&de.toAbortSignal()],oe),re=null,w=ye&&ye.unsubscribe&&(()=>{ye.unsubscribe()}),z,J=null,G=()=>new ve("Request body larger than maxBodyLength limit",ve.ERR_BAD_REQUEST,A,re);try{let Z,ee=M("auth");if(ee){let se=D.getSafeProp(ee,"username")||"",Be=D.getSafeProp(ee,"password")||"";Z={username:se,password:Be}}if(h2(O)){let se=new URL(O,Kt.origin);if(!Z&&(se.username||se.password)){let Be=Qg(se.username),ht=Qg(se.password);Z={username:Be,password:ht}}(se.username||se.password)&&(se.username="",se.password="",O=se.href)}if(Z&&(ue.delete("authorization"),ue.set("Authorization","Basic "+btoa(p2((Z.username||"")+":"+(Z.password||""))))),H&&typeof O=="string"&&O.startsWith("data:")&&f2(O)>fe)throw new ve("maxContentLength size of "+fe+" exceeded",ve.ERR_BAD_RESPONSE,A,re);if(Q&&U!=="get"&&U!=="head"){let se=await C(I);if(typeof se=="number"&&isFinite(se)&&(z=se,se>be))throw G()}let Ee=Q&&(D.isReadableStream(I)||D.isStream(I)),Qe=(se,Be,ht)=>qg(se,Hg,He=>{if(Q&&He>be)throw J=G();Be&&Be(He)},ht);if(y&&U!=="get"&&U!=="head"&&(Ce||Ee)){if(z=z??await $(ue,I),z!==0||Ee){let se=new d(O,{method:"POST",body:I,duplex:"half"}),Be;if(D.isFormData(I)&&(Be=se.headers.get("content-type"))&&ue.setContentType(Be),se.body){let[ht,He]=Ce&&Ig(z,wu(Mg(Ce)))||[];I=Qe(se.body,ht,He)}}}else if(Ee&&!b&&v&&U!=="get"&&U!=="head")I=Qe(I);else if(Ee&&b&&!y&&U!=="get"&&U!=="head")throw new ve("Stream request bodies are not supported by the current fetch implementation",ve.ERR_NOT_SUPPORT,A,re);D.isString(Fe)||(Fe=Fe?"include":"omit");let Te=b&&"credentials"in d.prototype;if(D.isFormData(I)){let se=ue.getContentType();se&&/^multipart\/form-data/i.test(se)&&!/boundary=/i.test(se)&&ue.delete("content-type")}ue.set("User-Agent","axios/"+Rf,!1);let Re={...te,signal:ye,method:U.toUpperCase(),headers:iv(ue.normalize()),body:I,duplex:"half",credentials:Te?Fe:void 0};re=b&&new d(O,Re);let Le=await(b?ke(re,te):ke(O,Re)),st=Lr.from(Le.headers);if(H){let se=D.toFiniteNumber(st.getContentLength());if(se!=null&&se>fe)throw new ve("maxContentLength size of "+fe+" exceeded",ve.ERR_BAD_RESPONSE,A,re)}let Et=N&&(xe==="stream"||xe==="response");if(N&&Le.body&&(X||H||Et&&w)){let se={};["status","statusText","headers"].forEach(Ke=>{se[Ke]=Le[Ke]});let Be=D.toFiniteNumber(st.getContentLength()),[ht,He]=X&&Ig(Be,wu(Mg(X),!0))||[],Ze=0,et=Ke=>{if(H&&(Ze=Ke,Ze>fe))throw new ve("maxContentLength size of "+fe+" exceeded",ve.ERR_BAD_RESPONSE,A,re);ht&&ht(Ke)};Le=new f(qg(Le.body,Hg,et,()=>{He&&He(),w&&w()}),se)}xe=xe||"text";let qe=await L[D.findKey(L,xe)||"text"](Le,A);if(H&&!N&&!Et){let se;if(qe!=null&&(typeof qe.byteLength=="number"?se=qe.byteLength:typeof qe.size=="number"?se=qe.size:typeof qe=="string"&&(se=typeof i=="function"?new i().encode(qe).byteLength:qe.length)),typeof se=="number"&&se>fe)throw new ve("maxContentLength size of "+fe+" exceeded",ve.ERR_BAD_RESPONSE,A,re)}return!Et&&w&&w(),await new Promise((se,Be)=>{kv(se,Be,{data:qe,headers:Lr.from(Le.headers),status:Le.status,statusText:Le.statusText,config:A,request:re})})}catch(Z){if(w&&w(),ye&&ye.aborted&&ye.reason instanceof ve){let ee=ye.reason;throw ee.config=A,re&&(ee.request=re),Z!==ee&&Object.defineProperty(ee,"cause",{__proto__:null,value:Z,writable:!0,enumerable:!1,configurable:!0}),ee}if(J)throw re&&!J.request&&(J.request=re),J;if(Z instanceof ve)throw re&&!Z.request&&(Z.request=re),Z;if(Z&&Z.name==="TypeError"&&/Load failed|fetch/i.test(Z.message)){let ee=new ve("Network Error",ve.ERR_NETWORK,A,re,Z&&Z.response);throw Object.defineProperty(ee,"cause",{__proto__:null,value:Z.cause||Z,writable:!0,enumerable:!1,configurable:!0}),ee}throw ve.from(Z,Z&&Z.code,A,re,Z&&Z.response)}}},g2=new Map,Ev=r=>{let o=r&&r.env||{},{fetch:l,Request:i,Response:u}=o,d=[i,u,l],f=d.length,h=f,b,g,v=g2;for(;h--;)b=d[h],g=v.get(b),g===void 0&&v.set(b,g=h?new Map:m2(o)),v=g;return g};Ev();var Of={http:h5,xhr:e2,fetch:{get:Ev}};D.forEach(Of,(r,o)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:o})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:o})}});var Jg=r=>`- ${r}`,v2=r=>D.isFunction(r)||r===null||r===!1;function b2(r,o){r=D.isArray(r)?r:[r];let{length:l}=r,i,u,d={};for(let f=0;f<l;f++){i=r[f];let h;if(u=i,!v2(i)&&(u=Of[(h=String(i)).toLowerCase()],u===void 0))throw new ve(`Unknown adapter '${h}'`);if(u&&(D.isFunction(u)||(u=u.get(o))))break;d[h||"#"+f]=u}if(!u){let f=Object.entries(d).map(([b,g])=>`adapter ${b} `+(g===!1?"is not supported by the environment":"is not available in the build")),h=l?f.length>1?`since :
`+f.map(Jg).join(`
`):" "+Jg(f[0]):"as no adapter specified";throw new ve("There is no suitable adapter to dispatch the request "+h,ve.ERR_NOT_SUPPORT)}return u}var Cv={getAdapter:b2,adapters:Of};function Hd(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new Li(null,r)}function Qd(r){return Hd(r),r.headers=Lr.from(r.headers),r.data=Wd.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),Cv.getAdapter(r.adapter||jf.adapter,r)(r).then(function(o){Hd(r),r.response=o;try{o.data=Wd.call(r,r.transformResponse,o)}finally{delete r.response}return o.headers=Lr.from(o.headers),o},function(o){if(!bv(o)&&(Hd(r),o&&o.response)){r.response=o.response;try{o.response.data=Wd.call(r,r.transformResponse,o.response)}finally{delete r.response}o.response.headers=Lr.from(o.response.headers)}return Promise.reject(o)})}var Ou={};["object","boolean","number","function","string","symbol"].forEach((r,o)=>{Ou[r]=function(l){return typeof l===r||"a"+(o<1?"n ":" ")+r}});var Xg={};Ou.transitional=function(r,o,l){function i(u,d){return"[Axios v"+Rf+"] Transitional option '"+u+"'"+d+(l?". "+l:"")}return(u,d,f)=>{if(r===!1)throw new ve(i(d," has been removed"+(o?" in "+o:"")),ve.ERR_DEPRECATED);return o&&!Xg[d]&&(Xg[d]=!0,console.warn(i(d," has been deprecated since v"+o+" and will be removed in the near future"))),r?r(u,d,f):!0}};Ou.spelling=function(r){return(o,l)=>(console.warn(`${l} is likely a misspelling of ${r}`),!0)};function k2(r,o,l){if(typeof r!="object"||r===null)throw new ve("options must be an object",ve.ERR_BAD_OPTION_VALUE);let i=Object.keys(r),u=i.length;for(;u-- >0;){let d=i[u],f=Object.prototype.hasOwnProperty.call(o,d)?o[d]:void 0;if(f){let h=r[d],b=h===void 0||f(h,d,r);if(b!==!0)throw new ve("option "+d+" must be "+b,ve.ERR_BAD_OPTION_VALUE);continue}if(l!==!0)throw new ve("Unknown option "+d,ve.ERR_BAD_OPTION)}}var du={assertOptions:k2,validators:Ou},Gt=du.validators,xu=class{constructor(r){this.defaults=r||{},this.interceptors={request:new Tg,response:new Tg}}async request(r,o){try{return await this._request(r,o)}catch(l){if(l instanceof Error){let i={};Error.captureStackTrace?Error.captureStackTrace(i):i=new Error;let u=(()=>{if(!i.stack)return"";let d=i.stack.indexOf(`
`);return d===-1?"":i.stack.slice(d+1)})();try{if(!l.stack)l.stack=u;else if(u){let d=u.indexOf(`
`),f=d===-1?-1:u.indexOf(`
`,d+1),h=f===-1?"":u.slice(f+1);String(l.stack).endsWith(h)||(l.stack+=`
`+u)}}catch{}}throw l}}_request(r,o){typeof r=="string"?(o=o||{},o.url=r):o=r||{},o=go(this.defaults,o);let{transitional:l,paramsSerializer:i,headers:u}=o;l!==void 0&&du.assertOptions(l,{silentJSONParsing:Gt.transitional(Gt.boolean),forcedJSONParsing:Gt.transitional(Gt.boolean),clarifyTimeoutError:Gt.transitional(Gt.boolean),legacyInterceptorReqResOrdering:Gt.transitional(Gt.boolean),advertiseZstdAcceptEncoding:Gt.transitional(Gt.boolean),validateStatusUndefinedResolves:Gt.transitional(Gt.boolean)},!1),i!=null&&(D.isFunction(i)?o.paramsSerializer={serialize:i}:du.assertOptions(i,{encode:Gt.function,serialize:Gt.function},!0)),o.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?o.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:o.allowAbsoluteUrls=!0),du.assertOptions(o,{baseUrl:Gt.spelling("baseURL"),withXsrfToken:Gt.spelling("withXSRFToken")},!0),o.method=(o.method||this.defaults.method||"get").toLowerCase();let d=u&&D.merge(u.common,u[o.method]);u&&D.forEach(["delete","get","head","post","put","patch","query","common"],N=>{delete u[N]}),o.headers=Lr.concat(d,u);let f=[],h=!0;this.interceptors.request.forEach(function(N){if(typeof N.runWhen=="function"&&N.runWhen(o)===!1)return;h=h&&N.synchronous;let L=o.transitional||Bf;L&&L.legacyInterceptorReqResOrdering?f.unshift(N.fulfilled,N.rejected):f.push(N.fulfilled,N.rejected)});let b=[];this.interceptors.response.forEach(function(N){b.push(N.fulfilled,N.rejected)});let g,v=0,k;if(!h){let N=[Qd.bind(this),void 0];for(N.unshift(...f),N.push(...b),k=N.length,g=Promise.resolve(o);v<k;)g=g.then(N[v++],N[v++]);return g}k=f.length;let y=o;for(;v<k;){let N=f[v++],L=f[v++];try{y=N?N(y):y}catch(C){if(!L){g=Promise.reject(C);break}try{let $=L.call(this,C);D.isThenable($)&&(g=Promise.resolve($).then(()=>Qd.call(this,y)))}catch($){g=Promise.reject($)}break}}if(!g)try{g=Qd.call(this,y)}catch(N){g=Promise.reject(N)}for(v=0,k=b.length;v<k;)g=g.then(b[v++],b[v++]);return g}getUri(r){r=go(this.defaults,r);let o=yv(r.baseURL,r.url,r.allowAbsoluteUrls,r);return hv(o,r.params,r.paramsSerializer)}};D.forEach(["delete","get","head","options"],function(r){xu.prototype[r]=function(o,l){return this.request(go(l||{},{method:r,url:o,data:l&&D.hasOwnProp(l,"data")?l.data:void 0}))}});D.forEach(["post","put","patch","query"],function(r){function o(l){return function(i,u,d){return this.request(go(d||{},{method:r,headers:l?{"Content-Type":"multipart/form-data"}:{},url:i,data:u}))}}xu.prototype[r]=o(),r!=="query"&&(xu.prototype[r+"Form"]=o(!0))});var fu=xu,y2=class Sv{constructor(o){if(typeof o!="function")throw new TypeError("executor must be a function.");let l;this.promise=new Promise(function(u){l=u});let i=this;this.promise.then(u=>{if(!i._listeners)return;let d=i._listeners.length;for(;d-- >0;)i._listeners[d](u);i._listeners=null}),this.promise.then=u=>{let d,f=new Promise(h=>{i.subscribe(h),d=h}).then(u);return f.cancel=function(){i.unsubscribe(d)},f},o(function(u,d,f){i.reason||(i.reason=new Li(u,d,f),l(i.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(o){if(this.reason){o(this.reason);return}this._listeners?this._listeners.push(o):this._listeners=[o]}unsubscribe(o){if(!this._listeners)return;let l=this._listeners.indexOf(o);l!==-1&&this._listeners.splice(l,1)}toAbortSignal(){let o=new AbortController,l=i=>{o.abort(i)};return this.subscribe(l),o.signal.unsubscribe=()=>this.unsubscribe(l),o.signal}static source(){let o;return{token:new Sv(function(l){o=l}),cancel:o}}},w2=y2;function x2(r){return function(o){return r.apply(null,o)}}function E2(r){return D.isObject(r)&&r.isAxiosError===!0}var hf={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(hf).forEach(([r,o])=>{hf[o]=r});var C2=hf;function Fv(r){let o=new fu(r),l=Y0(fu.prototype.request,o);return D.extend(l,fu.prototype,o,{allOwnKeys:!0}),D.extend(l,o,null,{allOwnKeys:!0}),l.create=function(i){return Fv(go(r,i))},l}var Ot=Fv(jf);Ot.Axios=fu;Ot.CanceledError=Li;Ot.CancelToken=w2;Ot.isCancel=bv;Ot.VERSION=Rf;Ot.toFormData=Ru;Ot.AxiosError=ve;Ot.Cancel=Ot.CanceledError;Ot.all=function(r){return Promise.all(r)};Ot.spread=x2;Ot.isAxiosError=E2;Ot.mergeConfig=go;Ot.AxiosHeaders=Lr;Ot.formToJSON=r=>vv(D.isHTMLForm(r)?new FormData(r):r);Ot.getAdapter=Cv.getAdapter;Ot.HttpStatusCode=C2;Ot.default=Ot;var Dv=Ot,{Axios:a7,AxiosError:o7,CanceledError:l7,isCancel:i7,CancelToken:s7,VERSION:u7,all:c7,Cancel:d7,isAxiosError:f7,spread:p7,toFormData:h7,AxiosHeaders:m7,HttpStatusCode:g7,formToJSON:v7,getAdapter:b7,mergeConfig:k7,create:y7}=Dv,Gr=Dv.create({baseURL:"/",withCredentials:!0,timeout:2e4});Gr.interceptors.request.use(r=>{let o=new URL(r.url??"",window.location.origin);if(o.origin!==window.location.origin||!o.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});Gr.interceptors.response.use(r=>r,r=>{var o,l,i,u;return(((o=r==null?void 0:r.response)==null?void 0:o.status)===401||((l=r==null?void 0:r.response)==null?void 0:l.status)===403&&((i=r==null?void 0:r.config)==null?void 0:i.method)==="get")&&(String((u=r==null?void 0:r.config)==null?void 0:u.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function fo(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let o=Array.from(r,l=>l.toString(16).padStart(2,"0")).join("");return[o.slice(0,8),o.slice(8,12),o.slice(12,16),o.slice(16,20),o.slice(20)].join("-")}function vo(r,o,l){return!r.effectiveAuthorization||r.stocktakeReadOnly&&o!=="read"&&o!=="export"?!1:l?Py(r,{module:"stocktake",action:o,building:l.building,specialty:l.specialty}).allowed:Ly(r,{module:"stocktake",action:o})}function co(r,o,l){return vo(r,o)&&l.every(i=>vo(r,o,i.inventory))}function Av(r,o){if(!(o!=null&&o.latestBulk))return!1;let l=o.latestBulk.recordIds;if(!l)return co(r,"delete",o.lines);if(l.length!==o.latestBulk.count||new Set(l).size!==l.length)return!1;let i=l.map(u=>o.lines.find(d=>d.inventory.recordId===u));return i.every(u=>!!u)&&co(r,"delete",i)}var le=ce(_e(),1),Gg=ce(_e()),S2=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),F2=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(o,l,i)=>i?i.toUpperCase():l.toLowerCase()),Yg=r=>{let o=F2(r);return o.charAt(0).toUpperCase()+o.slice(1)},Bv=(...r)=>r.filter((o,l,i)=>!!o&&o.trim()!==""&&i.indexOf(o)===l).join(" ").trim(),D2=r=>{for(let o in r)if(o.startsWith("aria-")||o==="role"||o==="title")return!0},Kd=ce(_e()),A2={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},B2=(0,Kd.forwardRef)(({color:r="currentColor",size:o=24,strokeWidth:l=2,absoluteStrokeWidth:i,className:u="",children:d,iconNode:f,...h},b)=>(0,Kd.createElement)("svg",{ref:b,...A2,width:o,height:o,stroke:r,strokeWidth:i?Number(l)*24/Number(o):l,className:Bv("lucide",u),...!d&&!D2(h)&&{"aria-hidden":"true"},...h},[...f.map(([g,v])=>(0,Kd.createElement)(g,v)),...Array.isArray(d)?d:[d]])),fr=(r,o)=>{let l=(0,Gg.forwardRef)(({className:i,...u},d)=>(0,Gg.createElement)(B2,{ref:d,iconNode:o,className:Bv(`lucide-${S2(Yg(r))}`,`lucide-${r}`,i),...u}));return l.displayName=Yg(r),l},N2=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],_2=fr("arrow-left",N2),j2=[["path",{d:"M10.268 21a2 2 0 0 0 3.464 0",key:"vwvbt9"}],["path",{d:"M22 8c0-2.3-.8-4.3-2-6",key:"5bb3ad"}],["path",{d:"M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326",key:"11g9vi"}],["path",{d:"M4 2C2.8 3.7 2 5.7 2 8",key:"tap9e0"}]],R2=fr("bell-ring",j2),O2=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],P2=fr("camera",O2),z2=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Nv=fr("chevron-left",z2),T2=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],_v=fr("chevron-right",T2),L2=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],mf=fr("clipboard-check",L2),I2=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],M2=fr("download",I2),$2=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],U2=fr("image-off",$2),q2=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],V2=fr("images",q2),W2=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],H2=fr("list-restart",W2),Q2=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Ra=fr("loader-circle",Q2),K2=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],J2=fr("refresh-cw",K2),X2=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],G2=fr("rotate-cw",X2),Y2=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Z2=fr("search",Y2),ex=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],jv=fr("x",ex),Sl=ce(_e(),1),Fl=ce(yt(),1),Rv=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:cr("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...o}));Rv.displayName="Card";var Ov=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:cr("flex flex-col space-y-1.5 p-6",r),...o}));Ov.displayName="CardHeader";var tx=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:cr("text-2xl font-semibold leading-none tracking-tight",r),...o}));tx.displayName="CardTitle";var rx=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:cr("text-sm text-muted-foreground",r),...o}));rx.displayName="CardDescription";var nx=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:cr("p-6 pt-0",r),...o}));nx.displayName="CardContent";var ax=Sl.forwardRef(({className:r,...o},l)=>(0,Fl.jsx)("div",{ref:l,className:cr("flex items-center p-6 pt-0",r),...o}));ax.displayName="CardFooter";var ox=ce(yt(),1),lx=L0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Bi({className:r,variant:o,color:l,asChild:i=!1,...u}){return(0,ox.jsx)(i?z0:"span",{"data-slot":"badge",className:cr(lx({variant:o,color:l}),r),...u})}var pu=ce(_e(),1),ix=ce(Au(),1),Bt=ce(_e(),1);function za(r,o,{checkForDefaultPrevented:l=!0}={}){return function(i){if(r==null||r(i),l===!1||!i.defaultPrevented)return o==null?void 0:o(i)}}var Kn=ce(_e(),1),Pv=ce(yt(),1);function sx(r,o){let l=Kn.createContext(o),i=d=>{let{children:f,...h}=d,b=Kn.useMemo(()=>h,Object.values(h));return(0,Pv.jsx)(l.Provider,{value:b,children:f})};i.displayName=r+"Provider";function u(d){let f=Kn.useContext(l);if(f)return f;if(o!==void 0)return o;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[i,u]}function ux(r,o=[]){let l=[];function i(d,f){let h=Kn.createContext(f),b=l.length;l=[...l,f];let g=k=>{var A;let{scope:y,children:N,...L}=k,C=((A=y==null?void 0:y[r])==null?void 0:A[b])||h,$=Kn.useMemo(()=>L,Object.values(L));return(0,Pv.jsx)(C.Provider,{value:$,children:N})};g.displayName=d+"Provider";function v(k,y){var C;let N=((C=y==null?void 0:y[r])==null?void 0:C[b])||h,L=Kn.useContext(N);if(L)return L;if(f!==void 0)return f;throw new Error(`\`${k}\` must be used within \`${d}\``)}return[g,v]}let u=()=>{let d=l.map(f=>Kn.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return Kn.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return u.scopeName=r,[i,cx(u,...o)]}function cx(...r){let o=r[0];if(r.length===1)return o;let l=()=>{let i=r.map(u=>({useScope:u(),scopeName:u.scopeName}));return function(u){let d=i.reduce((f,{useScope:h,scopeName:b})=>{let g=h(u)[`__scope${b}`];return{...f,...g}},{});return Kn.useMemo(()=>({[`__scope${o.scopeName}`]:d}),[d])}};return l.scopeName=o.scopeName,l}var zv=ce(_e(),1),dx=ce(_e(),1),Ri=globalThis!=null&&globalThis.document?dx.useLayoutEffect:()=>{},fx=zv[" useId ".trim().toString()]||(()=>{}),px=0;function Jd(r){let[o,l]=zv.useState(fx());return Ri(()=>{l(i=>i??String(px++))},[r]),r||(o?`radix-${o}`:"")}var Pa=ce(_e(),1);ce(_e(),1);var hx=Pa[" useInsertionEffect ".trim().toString()]||Ri;function mx({prop:r,defaultProp:o,onChange:l=()=>{},caller:i}){let[u,d,f]=gx({defaultProp:o,onChange:l}),h=r!==void 0,b=h?r:u;{let v=Pa.useRef(r!==void 0);Pa.useEffect(()=>{let k=v.current;k!==h&&console.warn(`${i} is changing from ${k?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),v.current=h},[h,i])}let g=Pa.useCallback(v=>{var k;if(h){let y=vx(v)?v(r):v;y!==r&&((k=f.current)==null||k.call(f,y))}else d(v)},[h,r,d,f]);return[b,g]}function gx({defaultProp:r,onChange:o}){let[l,i]=Pa.useState(r),u=Pa.useRef(l),d=Pa.useRef(o);return hx(()=>{d.current=o},[o]),Pa.useEffect(()=>{var f;u.current!==l&&((f=d.current)==null||f.call(d,l),u.current=l)},[l,u]),[l,i,d]}function vx(r){return typeof r=="function"}var Qt=ce(_e(),1),bx=ce(_e(),1),kx=ce(Au(),1),xr=ce(_e(),1),Zg=ce(yt(),1);function yx(r){let o=wx(r),l=xr.forwardRef((i,u)=>{let{children:d,...f}=i,h=xr.Children.toArray(d),b=h.find(Ex);if(b){let g=b.props.children,v=h.map(k=>k===b?xr.Children.count(g)>1?xr.Children.only(null):xr.isValidElement(g)?g.props.children:null:k);return(0,Zg.jsx)(o,{...f,ref:u,children:xr.isValidElement(g)?xr.cloneElement(g,void 0,v):null})}return(0,Zg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function wx(r){let o=xr.forwardRef((l,i)=>{let{children:u,...d}=l;if(xr.isValidElement(u)){let f=Sx(u),h=Cx(d,u.props);return u.type!==xr.Fragment&&(h.ref=i?Nu(i,f):f),xr.cloneElement(u,h)}return xr.Children.count(u)>1?xr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var xx=Symbol("radix.slottable");function Ex(r){return xr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===xx}function Cx(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function Sx(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var Fx=ce(yt(),1),Dx=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],Xn=Dx.reduce((r,o)=>{let l=yx(`Primitive.${o}`),i=bx.forwardRef((u,d)=>{let{asChild:f,...h}=u,b=f?l:o;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,Fx.jsx)(b,{...h,ref:d})});return i.displayName=`Primitive.${o}`,{...r,[o]:i}},{});function Ax(r,o){r&&kx.flushSync(()=>r.dispatchEvent(o))}var Xd=ce(_e(),1);function Oi(r){let o=Xd.useRef(r);return Xd.useEffect(()=>{o.current=r}),Xd.useMemo(()=>(...l)=>{var i;return(i=o.current)==null?void 0:i.call(o,...l)},[])}var Bx=ce(_e(),1);function Nx(r,o=globalThis==null?void 0:globalThis.document){let l=Oi(r);Bx.useEffect(()=>{let i=u=>{u.key==="Escape"&&l(u)};return o.addEventListener("keydown",i,{capture:!0}),()=>o.removeEventListener("keydown",i,{capture:!0})},[l,o])}var Tv=ce(yt(),1),_x="DismissableLayer",gf="dismissableLayer.update",jx="dismissableLayer.pointerDownOutside",Rx="dismissableLayer.focusOutside",e0,Lv=Qt.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Iv=Qt.forwardRef((r,o)=>{let{disableOutsidePointerEvents:l=!1,onEscapeKeyDown:i,onPointerDownOutside:u,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...b}=r,g=Qt.useContext(Lv),[v,k]=Qt.useState(null),y=(v==null?void 0:v.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,N]=Qt.useState({}),L=ko(o,oe=>k(oe)),C=Array.from(g.layers),[$]=[...g.layersWithOutsidePointerEventsDisabled].slice(-1),A=C.indexOf($),O=v?C.indexOf(v):-1,U=g.layersWithOutsidePointerEventsDisabled.size>0,I=O>=A,S=zx(oe=>{let X=oe.target,Ce=[...g.branches].some(xe=>xe.contains(X));!I||Ce||(u==null||u(oe),f==null||f(oe),oe.defaultPrevented||(h==null||h()))},y),de=Tx(oe=>{let X=oe.target;[...g.branches].some(Ce=>Ce.contains(X))||(d==null||d(oe),f==null||f(oe),oe.defaultPrevented||(h==null||h()))},y);return Nx(oe=>{O===g.layers.size-1&&(i==null||i(oe),!oe.defaultPrevented&&h&&(oe.preventDefault(),h()))},y),Qt.useEffect(()=>{if(v)return l&&(g.layersWithOutsidePointerEventsDisabled.size===0&&(e0=y.body.style.pointerEvents,y.body.style.pointerEvents="none"),g.layersWithOutsidePointerEventsDisabled.add(v)),g.layers.add(v),t0(),()=>{l&&g.layersWithOutsidePointerEventsDisabled.size===1&&(y.body.style.pointerEvents=e0)}},[v,y,l,g]),Qt.useEffect(()=>()=>{v&&(g.layers.delete(v),g.layersWithOutsidePointerEventsDisabled.delete(v),t0())},[v,g]),Qt.useEffect(()=>{let oe=()=>N({});return document.addEventListener(gf,oe),()=>document.removeEventListener(gf,oe)},[]),(0,Tv.jsx)(Xn.div,{...b,ref:L,style:{pointerEvents:U?I?"auto":"none":void 0,...r.style},onFocusCapture:za(r.onFocusCapture,de.onFocusCapture),onBlurCapture:za(r.onBlurCapture,de.onBlurCapture),onPointerDownCapture:za(r.onPointerDownCapture,S.onPointerDownCapture)})});Iv.displayName=_x;var Ox="DismissableLayerBranch",Px=Qt.forwardRef((r,o)=>{let l=Qt.useContext(Lv),i=Qt.useRef(null),u=ko(o,i);return Qt.useEffect(()=>{let d=i.current;if(d)return l.branches.add(d),()=>{l.branches.delete(d)}},[l.branches]),(0,Tv.jsx)(Xn.div,{...r,ref:u})});Px.displayName=Ox;function zx(r,o=globalThis==null?void 0:globalThis.document){let l=Oi(r),i=Qt.useRef(!1),u=Qt.useRef(()=>{});return Qt.useEffect(()=>{let d=h=>{if(h.target&&!i.current){let b=function(){Mv(jx,l,g,{discrete:!0})},g={originalEvent:h};h.pointerType==="touch"?(o.removeEventListener("click",u.current),u.current=b,o.addEventListener("click",u.current,{once:!0})):b()}else o.removeEventListener("click",u.current);i.current=!1},f=window.setTimeout(()=>{o.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),o.removeEventListener("pointerdown",d),o.removeEventListener("click",u.current)}},[o,l]),{onPointerDownCapture:()=>i.current=!0}}function Tx(r,o=globalThis==null?void 0:globalThis.document){let l=Oi(r),i=Qt.useRef(!1);return Qt.useEffect(()=>{let u=d=>{d.target&&!i.current&&Mv(Rx,l,{originalEvent:d},{discrete:!1})};return o.addEventListener("focusin",u),()=>o.removeEventListener("focusin",u)},[o,l]),{onFocusCapture:()=>i.current=!0,onBlurCapture:()=>i.current=!1}}function t0(){let r=new CustomEvent(gf);document.dispatchEvent(r)}function Mv(r,o,l,{discrete:i}){let u=l.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:l});o&&u.addEventListener(r,o,{once:!0}),i?Ax(u,d):u.dispatchEvent(d)}var so=ce(_e(),1),Lx=ce(yt(),1),Gd="focusScope.autoFocusOnMount",Yd="focusScope.autoFocusOnUnmount",r0={bubbles:!1,cancelable:!0},Ix="FocusScope",$v=so.forwardRef((r,o)=>{let{loop:l=!1,trapped:i=!1,onMountAutoFocus:u,onUnmountAutoFocus:d,...f}=r,[h,b]=so.useState(null),g=Oi(u),v=Oi(d),k=so.useRef(null),y=ko(o,C=>b(C)),N=so.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;so.useEffect(()=>{if(i){let C=function(U){if(N.paused||!h)return;let I=U.target;h.contains(I)?k.current=I:ja(k.current,{select:!0})},$=function(U){if(N.paused||!h)return;let I=U.relatedTarget;I!==null&&(h.contains(I)||ja(k.current,{select:!0}))},A=function(U){if(document.activeElement===document.body)for(let I of U)I.removedNodes.length>0&&ja(h)};document.addEventListener("focusin",C),document.addEventListener("focusout",$);let O=new MutationObserver(A);return h&&O.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",C),document.removeEventListener("focusout",$),O.disconnect()}}},[i,h,N.paused]),so.useEffect(()=>{if(h){a0.add(N);let C=document.activeElement;if(!h.contains(C)){let $=new CustomEvent(Gd,r0);h.addEventListener(Gd,g),h.dispatchEvent($),$.defaultPrevented||(Mx(Wx(Uv(h)),{select:!0}),document.activeElement===C&&ja(h))}return()=>{h.removeEventListener(Gd,g),setTimeout(()=>{let $=new CustomEvent(Yd,r0);h.addEventListener(Yd,v),h.dispatchEvent($),$.defaultPrevented||ja(C??document.body,{select:!0}),h.removeEventListener(Yd,v),a0.remove(N)},0)}}},[h,g,v,N]);let L=so.useCallback(C=>{if(!l&&!i||N.paused)return;let $=C.key==="Tab"&&!C.altKey&&!C.ctrlKey&&!C.metaKey,A=document.activeElement;if($&&A){let O=C.currentTarget,[U,I]=$x(O);U&&I?!C.shiftKey&&A===I?(C.preventDefault(),l&&ja(U,{select:!0})):C.shiftKey&&A===U&&(C.preventDefault(),l&&ja(I,{select:!0})):A===O&&C.preventDefault()}},[l,i,N.paused]);return(0,Lx.jsx)(Xn.div,{tabIndex:-1,...f,ref:y,onKeyDown:L})});$v.displayName=Ix;function Mx(r,{select:o=!1}={}){let l=document.activeElement;for(let i of r)if(ja(i,{select:o}),document.activeElement!==l)return}function $x(r){let o=Uv(r),l=n0(o,r),i=n0(o.reverse(),r);return[l,i]}function Uv(r){let o=[],l=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:i=>{let u=i.tagName==="INPUT"&&i.type==="hidden";return i.disabled||i.hidden||u?NodeFilter.FILTER_SKIP:i.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;l.nextNode();)o.push(l.currentNode);return o}function n0(r,o){for(let l of r)if(!Ux(l,{upTo:o}))return l}function Ux(r,{upTo:o}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(o!==void 0&&r===o)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function qx(r){return r instanceof HTMLInputElement&&"select"in r}function ja(r,{select:o=!1}={}){if(r&&r.focus){let l=document.activeElement;r.focus({preventScroll:!0}),r!==l&&qx(r)&&o&&r.select()}}var a0=Vx();function Vx(){let r=[];return{add(o){let l=r[0];o!==l&&(l==null||l.pause()),r=o0(r,o),r.unshift(o)},remove(o){var l;r=o0(r,o),(l=r[0])==null||l.resume()}}}function o0(r,o){let l=[...r],i=l.indexOf(o);return i!==-1&&l.splice(i,1),l}function Wx(r){return r.filter(o=>o.tagName!=="A")}var l0=ce(_e(),1),Hx=ce(Au(),1),Qx=ce(yt(),1),Kx="Portal",qv=l0.forwardRef((r,o)=>{var h;let{container:l,...i}=r,[u,d]=l0.useState(!1);Ri(()=>d(!0),[]);let f=l||u&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?Hx.default.createPortal((0,Qx.jsx)(Xn.div,{...i,ref:o}),f):null});qv.displayName=Kx;var Oa=ce(_e(),1),Jx=ce(_e(),1);function Xx(r,o){return Jx.useReducer((l,i)=>o[l][i]??l,r)}var Pu=r=>{let{present:o,children:l}=r,i=Gx(o),u=typeof l=="function"?l({present:i.isPresent}):Oa.Children.only(l),d=ko(i.ref,Yx(u));return typeof l=="function"||i.isPresent?Oa.cloneElement(u,{ref:d}):null};Pu.displayName="Presence";function Gx(r){let[o,l]=Oa.useState(),i=Oa.useRef(null),u=Oa.useRef(r),d=Oa.useRef("none"),f=r?"mounted":"unmounted",[h,b]=Xx(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Oa.useEffect(()=>{let g=nu(i.current);d.current=h==="mounted"?g:"none"},[h]),Ri(()=>{let g=i.current,v=u.current;if(v!==r){let k=d.current,y=nu(g);r?b("MOUNT"):y==="none"||(g==null?void 0:g.display)==="none"?b("UNMOUNT"):b(v&&k!==y?"ANIMATION_OUT":"UNMOUNT"),u.current=r}},[r,b]),Ri(()=>{if(o){let g,v=o.ownerDocument.defaultView??window,k=N=>{let L=nu(i.current).includes(CSS.escape(N.animationName));if(N.target===o&&L&&(b("ANIMATION_END"),!u.current)){let C=o.style.animationFillMode;o.style.animationFillMode="forwards",g=v.setTimeout(()=>{o.style.animationFillMode==="forwards"&&(o.style.animationFillMode=C)})}},y=N=>{N.target===o&&(d.current=nu(i.current))};return o.addEventListener("animationstart",y),o.addEventListener("animationcancel",k),o.addEventListener("animationend",k),()=>{v.clearTimeout(g),o.removeEventListener("animationstart",y),o.removeEventListener("animationcancel",k),o.removeEventListener("animationend",k)}}else b("ANIMATION_END")},[o,b]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:Oa.useCallback(g=>{i.current=g?getComputedStyle(g):null,l(g)},[])}}function nu(r){return(r==null?void 0:r.animationName)||"none"}function Yx(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var Zx=ce(_e(),1),Zd=0;function e6(){Zx.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??i0()),document.body.insertAdjacentElement("beforeend",r[1]??i0()),Zd++,()=>{Zd===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(o=>o.remove()),Zd--}},[])}function i0(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var vn=function(){return vn=Object.assign||function(r){for(var o,l=1,i=arguments.length;l<i;l++){o=arguments[l];for(var u in o)Object.prototype.hasOwnProperty.call(o,u)&&(r[u]=o[u])}return r},vn.apply(this,arguments)};function Vv(r,o){var l={};for(var i in r)Object.prototype.hasOwnProperty.call(r,i)&&o.indexOf(i)<0&&(l[i]=r[i]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var u=0,i=Object.getOwnPropertySymbols(r);u<i.length;u++)o.indexOf(i[u])<0&&Object.prototype.propertyIsEnumerable.call(r,i[u])&&(l[i[u]]=r[i[u]]);return l}function t6(r,o,l){for(var i=0,u=o.length,d;i<u;i++)(d||!(i in o))&&(d||(d=Array.prototype.slice.call(o,0,i)),d[i]=o[i]);return r.concat(d||Array.prototype.slice.call(o))}var s0=ce(_e()),Vn=ce(_e()),hu="right-scroll-bar-position",mu="width-before-scroll-bar",r6="with-scroll-bars-hidden",n6="--removed-body-scroll-bar-size";function ef(r,o){return typeof r=="function"?r(o):r&&(r.current=o),r}var a6=ce(_e());function o6(r,o){var l=(0,a6.useState)(function(){return{value:r,callback:o,facade:{get current(){return l.value},set current(i){var u=l.value;u!==i&&(l.value=i,l.callback(i,u))}}}})[0];return l.callback=o,l.facade}var u0=ce(_e()),l6=typeof window<"u"?u0.useLayoutEffect:u0.useEffect,c0=new WeakMap;function i6(r,o){var l=o6(null,function(i){return r.forEach(function(u){return ef(u,i)})});return l6(function(){var i=c0.get(l);if(i){var u=new Set(i),d=new Set(r),f=l.current;u.forEach(function(h){d.has(h)||ef(h,null)}),d.forEach(function(h){u.has(h)||ef(h,f)})}c0.set(l,r)},[r]),l}function s6(r){return r}function u6(r,o){o===void 0&&(o=s6);var l=[],i=!1,u={read:function(){if(i)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return l.length?l[l.length-1]:r},useMedium:function(d){var f=o(d,i);return l.push(f),function(){l=l.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(i=!0;l.length;){var f=l;l=[],f.forEach(d)}l={push:function(h){return d(h)},filter:function(){return l}}},assignMedium:function(d){i=!0;var f=[];if(l.length){var h=l;l=[],h.forEach(d),f=l}var b=function(){var v=f;f=[],v.forEach(d)},g=function(){return Promise.resolve().then(b)};g(),l={push:function(v){f.push(v),g()},filter:function(v){return f=f.filter(v),l}}}};return u}function c6(r){r===void 0&&(r={});var o=u6(null);return o.options=vn({async:!0,ssr:!1},r),o}var d6=ce(_e()),Wv=function(r){var o=r.sideCar,l=Vv(r,["sideCar"]);if(!o)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var i=o.read();if(!i)throw new Error("Sidecar medium not found");return d6.createElement(i,vn({},l))};Wv.isSideCarExport=!0;function f6(r,o){return r.useMedium(o),Wv}var Hv=c6(),tf=function(){},zu=Vn.forwardRef(function(r,o){var l=Vn.useRef(null),i=Vn.useState({onScrollCapture:tf,onWheelCapture:tf,onTouchMoveCapture:tf}),u=i[0],d=i[1],f=r.forwardProps,h=r.children,b=r.className,g=r.removeScrollBar,v=r.enabled,k=r.shards,y=r.sideCar,N=r.noRelative,L=r.noIsolation,C=r.inert,$=r.allowPinchZoom,A=r.as,O=A===void 0?"div":A,U=r.gapMode,I=Vv(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),S=y,de=i6([l,o]),oe=vn(vn({},I),u);return Vn.createElement(Vn.Fragment,null,v&&Vn.createElement(S,{sideCar:Hv,removeScrollBar:g,shards:k,noRelative:N,noIsolation:L,inert:C,setCallbacks:d,allowPinchZoom:!!$,lockRef:l,gapMode:U}),f?Vn.cloneElement(Vn.Children.only(h),vn(vn({},oe),{ref:de})):Vn.createElement(O,vn({},oe,{className:b,ref:de}),h))});zu.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};zu.classNames={fullWidth:mu,zeroRight:hu};var It=ce(_e()),vf=ce(_e()),p6=ce(_e()),h6=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function m6(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var o=h6();return o&&r.setAttribute("nonce",o),r}function g6(r,o){r.styleSheet?r.styleSheet.cssText=o:r.appendChild(document.createTextNode(o))}function v6(r){var o=document.head||document.getElementsByTagName("head")[0];o.appendChild(r)}var b6=function(){var r=0,o=null;return{add:function(l){r==0&&(o=m6())&&(g6(o,l),v6(o)),r++},remove:function(){r--,!r&&o&&(o.parentNode&&o.parentNode.removeChild(o),o=null)}}},k6=function(){var r=b6();return function(o,l){p6.useEffect(function(){return r.add(o),function(){r.remove()}},[o&&l])}},Qv=function(){var r=k6(),o=function(l){var i=l.styles,u=l.dynamic;return r(i,u),null};return o},y6={left:0,top:0,right:0,gap:0},rf=function(r){return parseInt(r||"",10)||0},w6=function(r){var o=window.getComputedStyle(document.body),l=o[r==="padding"?"paddingLeft":"marginLeft"],i=o[r==="padding"?"paddingTop":"marginTop"],u=o[r==="padding"?"paddingRight":"marginRight"];return[rf(l),rf(i),rf(u)]},x6=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return y6;var o=w6(r),l=document.documentElement.clientWidth,i=window.innerWidth;return{left:o[0],top:o[1],right:o[2],gap:Math.max(0,i-l+o[2]-o[0])}},E6=Qv(),bl="data-scroll-locked",C6=function(r,o,l,i){var u=r.left,d=r.top,f=r.right,h=r.gap;return l===void 0&&(l="margin"),`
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
`)},d0=function(){var r=parseInt(document.body.getAttribute(bl)||"0",10);return isFinite(r)?r:0},S6=function(){vf.useEffect(function(){return document.body.setAttribute(bl,(d0()+1).toString()),function(){var r=d0()-1;r<=0?document.body.removeAttribute(bl):document.body.setAttribute(bl,r.toString())}},[])},F6=function(r){var o=r.noRelative,l=r.noImportant,i=r.gapMode,u=i===void 0?"margin":i;S6();var d=vf.useMemo(function(){return x6(u)},[u]);return vf.createElement(E6,{styles:C6(d,!o,u,l?"":"!important")})},bf=!1;if(typeof window<"u")try{Di=Object.defineProperty({},"passive",{get:function(){return bf=!0,!0}}),window.addEventListener("test",Di,Di),window.removeEventListener("test",Di,Di)}catch{bf=!1}var Di,fl=bf?{passive:!1}:!1,D6=function(r){return r.tagName==="TEXTAREA"},Kv=function(r,o){if(!(r instanceof Element))return!1;var l=window.getComputedStyle(r);return l[o]!=="hidden"&&!(l.overflowY===l.overflowX&&!D6(r)&&l[o]==="visible")},A6=function(r){return Kv(r,"overflowY")},B6=function(r){return Kv(r,"overflowX")},f0=function(r,o){var l=o.ownerDocument,i=o;do{typeof ShadowRoot<"u"&&i instanceof ShadowRoot&&(i=i.host);var u=Jv(r,i);if(u){var d=Xv(r,i),f=d[1],h=d[2];if(f>h)return!0}i=i.parentNode}while(i&&i!==l.body);return!1},N6=function(r){var o=r.scrollTop,l=r.scrollHeight,i=r.clientHeight;return[o,l,i]},_6=function(r){var o=r.scrollLeft,l=r.scrollWidth,i=r.clientWidth;return[o,l,i]},Jv=function(r,o){return r==="v"?A6(o):B6(o)},Xv=function(r,o){return r==="v"?N6(o):_6(o)},j6=function(r,o){return r==="h"&&o==="rtl"?-1:1},R6=function(r,o,l,i,u){var d=j6(r,window.getComputedStyle(o).direction),f=d*i,h=l.target,b=o.contains(h),g=!1,v=f>0,k=0,y=0;do{if(!h)break;var N=Xv(r,h),L=N[0],C=N[1],$=N[2],A=C-$-d*L;(L||A)&&Jv(r,h)&&(k+=A,y+=L);var O=h.parentNode;h=O&&O.nodeType===Node.DOCUMENT_FRAGMENT_NODE?O.host:O}while(!b&&h!==document.body||b&&(o.contains(h)||o===h));return(v&&Math.abs(k)<1||!v&&Math.abs(y)<1)&&(g=!0),g},au=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},p0=function(r){return[r.deltaX,r.deltaY]},h0=function(r){return r&&"current"in r?r.current:r},O6=function(r,o){return r[0]===o[0]&&r[1]===o[1]},P6=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},z6=0,pl=[];function T6(r){var o=It.useRef([]),l=It.useRef([0,0]),i=It.useRef(),u=It.useState(z6++)[0],d=It.useState(Qv)[0],f=It.useRef(r);It.useEffect(function(){f.current=r},[r]),It.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(u));var C=t6([r.lockRef.current],(r.shards||[]).map(h0)).filter(Boolean);return C.forEach(function($){return $.classList.add("allow-interactivity-".concat(u))}),function(){document.body.classList.remove("block-interactivity-".concat(u)),C.forEach(function($){return $.classList.remove("allow-interactivity-".concat(u))})}}},[r.inert,r.lockRef.current,r.shards]);var h=It.useCallback(function(C,$){if("touches"in C&&C.touches.length===2||C.type==="wheel"&&C.ctrlKey)return!f.current.allowPinchZoom;var A=au(C),O=l.current,U="deltaX"in C?C.deltaX:O[0]-A[0],I="deltaY"in C?C.deltaY:O[1]-A[1],S,de=C.target,oe=Math.abs(U)>Math.abs(I)?"h":"v";if("touches"in C&&oe==="h"&&de.type==="range")return!1;var X=window.getSelection(),Ce=X&&X.anchorNode,xe=Ce?Ce===de||Ce.contains(de):!1;if(xe)return!1;var ue=f0(oe,de);if(!ue)return!0;if(ue?S=oe:(S=oe==="v"?"h":"v",ue=f0(oe,de)),!ue)return!1;if(!i.current&&"changedTouches"in C&&(U||I)&&(i.current=S),!S)return!0;var Fe=i.current||S;return R6(Fe,$,C,Fe==="h"?U:I)},[]),b=It.useCallback(function(C){var $=C;if(!(!pl.length||pl[pl.length-1]!==d)){var A="deltaY"in $?p0($):au($),O=o.current.filter(function(S){return S.name===$.type&&(S.target===$.target||$.target===S.shadowParent)&&O6(S.delta,A)})[0];if(O&&O.should){$.cancelable&&$.preventDefault();return}if(!O){var U=(f.current.shards||[]).map(h0).filter(Boolean).filter(function(S){return S.contains($.target)}),I=U.length>0?h($,U[0]):!f.current.noIsolation;I&&$.cancelable&&$.preventDefault()}}},[]),g=It.useCallback(function(C,$,A,O){var U={name:C,delta:$,target:A,should:O,shadowParent:L6(A)};o.current.push(U),setTimeout(function(){o.current=o.current.filter(function(I){return I!==U})},1)},[]),v=It.useCallback(function(C){l.current=au(C),i.current=void 0},[]),k=It.useCallback(function(C){g(C.type,p0(C),C.target,h(C,r.lockRef.current))},[]),y=It.useCallback(function(C){g(C.type,au(C),C.target,h(C,r.lockRef.current))},[]);It.useEffect(function(){return pl.push(d),r.setCallbacks({onScrollCapture:k,onWheelCapture:k,onTouchMoveCapture:y}),document.addEventListener("wheel",b,fl),document.addEventListener("touchmove",b,fl),document.addEventListener("touchstart",v,fl),function(){pl=pl.filter(function(C){return C!==d}),document.removeEventListener("wheel",b,fl),document.removeEventListener("touchmove",b,fl),document.removeEventListener("touchstart",v,fl)}},[]);var N=r.removeScrollBar,L=r.inert;return It.createElement(It.Fragment,null,L?It.createElement(d,{styles:P6(u)}):null,N?It.createElement(F6,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function L6(r){for(var o=null;r!==null;)r instanceof ShadowRoot&&(o=r.host,r=r.host),r=r.parentNode;return o}var I6=f6(Hv,T6),Gv=s0.forwardRef(function(r,o){return s0.createElement(zu,vn({},r,{ref:o,sideCar:I6}))});Gv.classNames=zu.classNames;var M6=Gv,$6=function(r){if(typeof document>"u")return null;var o=Array.isArray(r)?r[0]:r;return o.ownerDocument.body},hl=new WeakMap,ou=new WeakMap,lu={},nf=0,Yv=function(r){return r&&(r.host||Yv(r.parentNode))},U6=function(r,o){return o.map(function(l){if(r.contains(l))return l;var i=Yv(l);return i&&r.contains(i)?i:(console.error("aria-hidden",l,"in not contained inside",r,". Doing nothing"),null)}).filter(function(l){return!!l})},q6=function(r,o,l,i){var u=U6(o,Array.isArray(r)?r:[r]);lu[l]||(lu[l]=new WeakMap);var d=lu[l],f=[],h=new Set,b=new Set(u),g=function(k){!k||h.has(k)||(h.add(k),g(k.parentNode))};u.forEach(g);var v=function(k){!k||b.has(k)||Array.prototype.forEach.call(k.children,function(y){if(h.has(y))v(y);else try{var N=y.getAttribute(i),L=N!==null&&N!=="false",C=(hl.get(y)||0)+1,$=(d.get(y)||0)+1;hl.set(y,C),d.set(y,$),f.push(y),C===1&&L&&ou.set(y,!0),$===1&&y.setAttribute(l,"true"),L||y.setAttribute(i,"true")}catch(A){console.error("aria-hidden: cannot operate on ",y,A)}})};return v(o),h.clear(),nf++,function(){f.forEach(function(k){var y=hl.get(k)-1,N=d.get(k)-1;hl.set(k,y),d.set(k,N),y||(ou.has(k)||k.removeAttribute(i),ou.delete(k)),N||k.removeAttribute(l)}),nf--,nf||(hl=new WeakMap,hl=new WeakMap,ou=new WeakMap,lu={})}},V6=function(r,o,l){l===void 0&&(l="data-aria-hidden");var i=Array.from(Array.isArray(r)?r:[r]),u=o||$6(r);return u?(i.push.apply(i,Array.from(u.querySelectorAll("[aria-live], script"))),q6(i,u,l,"aria-hidden")):function(){return null}},Er=ce(_e(),1),m0=ce(yt(),1);function W6(r){let o=H6(r),l=Er.forwardRef((i,u)=>{let{children:d,...f}=i,h=Er.Children.toArray(d),b=h.find(K6);if(b){let g=b.props.children,v=h.map(k=>k===b?Er.Children.count(g)>1?Er.Children.only(null):Er.isValidElement(g)?g.props.children:null:k);return(0,m0.jsx)(o,{...f,ref:u,children:Er.isValidElement(g)?Er.cloneElement(g,void 0,v):null})}return(0,m0.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function H6(r){let o=Er.forwardRef((l,i)=>{let{children:u,...d}=l;if(Er.isValidElement(u)){let f=X6(u),h=J6(d,u.props);return u.type!==Er.Fragment&&(h.ref=i?Nu(i,f):f),Er.cloneElement(u,h)}return Er.Children.count(u)>1?Er.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var Q6=Symbol("radix.slottable");function K6(r){return Er.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===Q6}function J6(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function X6(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var pt=ce(yt(),1),Tu="Dialog",[Zv]=ux(Tu),[G6,un]=Zv(Tu),eb=r=>{let{__scopeDialog:o,children:l,open:i,defaultOpen:u,onOpenChange:d,modal:f=!0}=r,h=Bt.useRef(null),b=Bt.useRef(null),[g,v]=mx({prop:i,defaultProp:u??!1,onChange:d,caller:Tu});return(0,pt.jsx)(G6,{scope:o,triggerRef:h,contentRef:b,contentId:Jd(),titleId:Jd(),descriptionId:Jd(),open:g,onOpenChange:v,onOpenToggle:Bt.useCallback(()=>v(k=>!k),[v]),modal:f,children:l})};eb.displayName=Tu;var tb="DialogTrigger",Y6=Bt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(tb,l),d=ko(o,u.triggerRef);return(0,pt.jsx)(Xn.button,{type:"button","aria-haspopup":"dialog","aria-expanded":u.open,"aria-controls":u.contentId,"data-state":Tf(u.open),...i,ref:d,onClick:za(r.onClick,u.onOpenToggle)})});Y6.displayName=tb;var Pf="DialogPortal",[Z6,rb]=Zv(Pf,{forceMount:void 0}),nb=r=>{let{__scopeDialog:o,forceMount:l,children:i,container:u}=r,d=un(Pf,o);return(0,pt.jsx)(Z6,{scope:o,forceMount:l,children:Bt.Children.map(i,f=>(0,pt.jsx)(Pu,{present:l||d.open,children:(0,pt.jsx)(qv,{asChild:!0,container:u,children:f})}))})};nb.displayName=Pf;var Eu="DialogOverlay",ab=Bt.forwardRef((r,o)=>{let l=rb(Eu,r.__scopeDialog),{forceMount:i=l.forceMount,...u}=r,d=un(Eu,r.__scopeDialog);return d.modal?(0,pt.jsx)(Pu,{present:i||d.open,children:(0,pt.jsx)(tE,{...u,ref:o})}):null});ab.displayName=Eu;var eE=W6("DialogOverlay.RemoveScroll"),tE=Bt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(Eu,l);return(0,pt.jsx)(M6,{as:eE,allowPinchZoom:!0,shards:[u.contentRef],children:(0,pt.jsx)(Xn.div,{"data-state":Tf(u.open),...i,ref:o,style:{pointerEvents:"auto",...i.style}})})}),bo="DialogContent",ob=Bt.forwardRef((r,o)=>{let l=rb(bo,r.__scopeDialog),{forceMount:i=l.forceMount,...u}=r,d=un(bo,r.__scopeDialog);return(0,pt.jsx)(Pu,{present:i||d.open,children:d.modal?(0,pt.jsx)(rE,{...u,ref:o}):(0,pt.jsx)(nE,{...u,ref:o})})});ob.displayName=bo;var rE=Bt.forwardRef((r,o)=>{let l=un(bo,r.__scopeDialog),i=Bt.useRef(null),u=ko(o,l.contentRef,i);return Bt.useEffect(()=>{let d=i.current;if(d)return V6(d)},[]),(0,pt.jsx)(lb,{...r,ref:u,trapFocus:l.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:za(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=l.triggerRef.current)==null||f.focus()}),onPointerDownOutside:za(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:za(r.onFocusOutside,d=>d.preventDefault())})}),nE=Bt.forwardRef((r,o)=>{let l=un(bo,r.__scopeDialog),i=Bt.useRef(!1),u=Bt.useRef(!1);return(0,pt.jsx)(lb,{...r,ref:o,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(i.current||((h=l.triggerRef.current)==null||h.focus()),d.preventDefault()),i.current=!1,u.current=!1},onInteractOutside:d=>{var h,b;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(i.current=!0,d.detail.originalEvent.type==="pointerdown"&&(u.current=!0));let f=d.target;(b=l.triggerRef.current)!=null&&b.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&u.current&&d.preventDefault()}})}),lb=Bt.forwardRef((r,o)=>{let{__scopeDialog:l,trapFocus:i,onOpenAutoFocus:u,onCloseAutoFocus:d,...f}=r,h=un(bo,l),b=Bt.useRef(null),g=ko(o,b);return e6(),(0,pt.jsxs)(pt.Fragment,{children:[(0,pt.jsx)($v,{asChild:!0,loop:!0,trapped:i,onMountAutoFocus:u,onUnmountAutoFocus:d,children:(0,pt.jsx)(Iv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":Tf(h.open),...f,ref:g,onDismiss:()=>h.onOpenChange(!1)})}),(0,pt.jsxs)(pt.Fragment,{children:[(0,pt.jsx)(aE,{titleId:h.titleId}),(0,pt.jsx)(lE,{contentRef:b,descriptionId:h.descriptionId})]})]})}),zf="DialogTitle",ib=Bt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(zf,l);return(0,pt.jsx)(Xn.h2,{id:u.titleId,...i,ref:o})});ib.displayName=zf;var sb="DialogDescription",ub=Bt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(sb,l);return(0,pt.jsx)(Xn.p,{id:u.descriptionId,...i,ref:o})});ub.displayName=sb;var cb="DialogClose",db=Bt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=un(cb,l);return(0,pt.jsx)(Xn.button,{type:"button",...i,ref:o,onClick:za(r.onClick,()=>u.onOpenChange(!1))})});db.displayName=cb;function Tf(r){return r?"open":"closed"}var fb="DialogTitleWarning",[w7,pb]=sx(fb,{contentName:bo,titleName:zf,docsSlug:"dialog"}),aE=({titleId:r})=>{let o=pb(fb),l=`\`${o.contentName}\` requires a \`${o.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${o.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${o.docsSlug}`;return Bt.useEffect(()=>{r&&(document.getElementById(r)||console.error(l))},[l,r]),null},oE="DialogDescriptionWarning",lE=({contentRef:r,descriptionId:o})=>{let l=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${pb(oE).contentName}}.`;return Bt.useEffect(()=>{var u;let i=(u=r.current)==null?void 0:u.getAttribute("aria-describedby");o&&i&&(document.getElementById(o)||console.warn(l))},[l,r,o]),null},iE=eb,sE=nb,uE=ab,cE=ob,dE=ib,fE=ub,pE=db,Tr=ce(yt(),1);function Lu({...r}){return(0,Tr.jsx)(iE,{"data-slot":"dialog",...r})}function hE({...r}){let o=pu.useContext(Sf);return o?(0,Tr.jsx)(sE,{"data-slot":"dialog-portal",container:o,...r}):null}function mE({children:r}){let o=pu.useContext(Sf),[l,i]=pu.useState(!1);return pu.useEffect(()=>i(!0),[]),l&&o?(0,ix.createPortal)(r,o):null}function gE({className:r,...o}){return(0,Tr.jsx)(uE,{"data-slot":"dialog-overlay",className:cr("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...o})}function Iu({className:r,children:o,showCloseButton:l=!0,singleContainer:i=!1,...u}){return(0,Tr.jsxs)(i?mE:hE,{"data-slot":"dialog-portal",children:[(0,Tr.jsx)(gE,{}),(0,Tr.jsxs)(cE,{"data-slot":"dialog-content",className:cr("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...u,children:[o,l&&(0,Tr.jsxs)(pE,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Tr.jsx)(jv,{}),(0,Tr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function vE({className:r,...o}){return(0,Tr.jsx)("div",{"data-slot":"dialog-header",className:cr("flex flex-col gap-2 text-center sm:text-left",r),...o})}function Lf({className:r,...o}){return(0,Tr.jsx)("div",{"data-slot":"dialog-footer",className:cr("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...o})}function Mu({className:r,...o}){return(0,Tr.jsx)(dE,{"data-slot":"dialog-title",className:cr("text-lg leading-none font-semibold",r),...o})}function $u({className:r,...o}){return(0,Tr.jsx)(fE,{"data-slot":"dialog-description",className:cr("text-muted-foreground text-sm",r),...o})}var ml=ce(yt(),1);function bE({title:r,updatedAt:o,actions:l}){return(0,ml.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,ml.jsxs)("div",{className:"flex items-center gap-3",children:[(0,ml.jsx)(mf,{"aria-hidden":"true",className:"size-7"}),(0,ml.jsxs)("div",{children:[(0,ml.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,ml.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",o]})]})]}),l]})}var Dl="/api/inventory-management/stocktake";function g0(r,o,l){let i=new URLSearchParams({...r,id:o,variant:l,browse:"1"});return`${Dl}/photo?${i}`}async function kE(r,o,l,i,u){let d=new FormData;for(let[h,b]of Object.entries({...r,source:l,clientMutationId:i}))d.append(h,b);d.append("file",o);let{data:f}=await Gr({url:`${Dl}/photo`,method:"POST",data:d,timeout:9e4,signal:u});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==l||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function Ii(r,o){return(await Gr({url:`${Dl}/${r}`,method:"GET",params:o,timeout:2e4})).data}async function yo(r,o,l=2e4){return(await Gr({url:`${Dl}/${r}`,method:"POST",data:o,timeout:l})).data}async function yE(r){let o=await Gr({url:`${Dl}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(o.data))throw new Error("盘点人员搜索返回格式无效");return o.data}var iu=r=>Ii("overview",{month:r,browse:"1"});async function wE(r,o,l,i,u=!1){let{data:d}=await Gr.get(`${Dl}/pending-quantities`,{params:{month:r,building:o,scope:l,browse:"1",...u&&{refresh:"1"}},signal:i,timeout:3e4});if(!Array.isArray(d==null?void 0:d.rows)||!Number.isSafeInteger(d.unavailable))throw new Error("台账数据暂未读到");return d}var xE=(r,o,l)=>Ii("export",{month:r,building:o,scope:l});async function Cu(r,o,l="sample"){let i=await Ii("sheet",{browse:"1",month:r,building:o,scope:l});if(i===""||i===null)return null;if(!i||typeof i!="object"||!Array.isArray(i.lines))throw new Error("盘点清单返回格式异常，请重试");if(i.month!==r||i.building!==o||(i.scope??"sample")!==l)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return i.scope?i:{...i,scope:l}}var EE=r=>yo("generate",r);function CE(r){let o=r;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||(o==null?void 0:o.name)==="TimeoutError"}async function SE(r){let o=await yo("notify",r),l=["sent","completed","missing","pending","review","unavailable"];if(!Array.isArray(o==null?void 0:o.results)||o.results.some(i=>!i||typeof i.building!="string"||!l.includes(i.status)||!Number.isSafeInteger(i.sent)||i.sent<0))throw new Error("通知结果返回格式异常，请重试");return o}var If=r=>Ii("bulk-status",{id:r.id,month:r.month,building:r.building});async function hb(r,o){let l=Date.now()+12e4;for(;;){if(o==null||o(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let i=await Cu(r.month,r.building,"review");if(!i)throw new Error("批量确认结果读取失败，请重新查询");return i}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=l)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(i=>setTimeout(i,2e3));try{r=await If(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function FE(r,o){let l;try{l=await yo("bulk-confirm",r)}catch(i){try{l=await If({...r,id:r.clientMutationId})}catch{throw i}}return"lines"in l&&Array.isArray(l.lines)?l:hb(l,o)}var DE=r=>yo("bulk-undo",r),AE=(r,o,l)=>Ii("sync-status",{month:r,building:o,scope:l}),BE=r=>yo("retry-sync",r);async function NE(r,o){var l,i;try{return await yo(r,o,35e3)}catch(u){let d=u;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((l=d==null?void 0:d.response)==null?void 0:l.status)||0))throw u;let f=await Cu(o.month,o.building,o.scope).catch(()=>null),h=f==null?void 0:f.lines.find(b=>b.inventory.recordId===o.recordId);if(f&&(h==null?void 0:h.version)===o.expectedVersion+1&&((i=h.sync)==null?void 0:i.clientMutationId)===o.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw u}}var _E=r=>yo("complete",r);function jE(r){var o;return JSON.stringify([r.accountId||r.principalFingerprint||"",((o=r.impersonation)==null?void 0:o.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var RE="inventory-stocktake-drafts:v1:";function OE(r){let o=2166136261;for(let l=0;l<r.length;l++)o=Math.imul(o^r.charCodeAt(l),16777619);return(o>>>0).toString(16)}function Jn(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function af(r){return!Jn(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!Jn(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||Jn(r.retry)&&typeof r.retry.signature=="string"&&Jn(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function v0(r,o){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!o.retry)return!0;try{let[l,i]=JSON.parse(o.retry.signature),{clientMutationId:u,...d}=o.retry.request;return["draft","confirm","refresh-line"].includes(l)&&JSON.stringify(i)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function b0(r,o){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(r)||!Jn(o))return!1;if(o.retry!==null){if(!Jn(o.retry)||!Jn(o.retry.request)||typeof o.retry.signature!="string")return!1;let{clientMutationId:l,...i}=o.retry.request;if(typeof l!="string"||!l||!Number.isSafeInteger(i.expectedVersion)||!Array.isArray(i.lines)||!i.lines.length||i.scope!=="review"||r!==`bulk:review:${i.month}:${i.building}`||JSON.stringify(i)!==o.retry.signature)return!1}return o.accepted!==null&&(!Jn(o.accepted)||typeof o.accepted.id!="string"||!o.accepted.id||r!==`bulk:review:${o.accepted.month}:${o.accepted.building}`||!["queued","running","success","error"].includes(o.accepted.status))?!1:!!(o.retry||o.accepted)}var sr=class extends Map{constructor(r,o){var i;super(),Na(this,"errors",new Map),Na(this,"blocked",new Map),Na(this,"tasks",new Map),Na(this,"owner"),Na(this,"permission"),Na(this,"prefix"),Na(this,"storage"),Na(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((i=r.impersonation)==null?void 0:i.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let l=RE+encodeURIComponent(this.owner)+":";this.prefix=l+OE(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let u=0;u<this.storage.length;u++){let d=this.storage.key(u);if(d!=null&&d.startsWith(l))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!Jn(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&b0(f.key,f.value))this.tasks.set(f.key,f.value);else if(af(f.value)&&v0(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,o){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let l=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:o});if(l.length>2e6)throw new Error("too large");let i=this.prefix+encodeURIComponent(r);if(this.storage.setItem(i,l),this.storage.getItem(i)!==l)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,o){return!af(o)||!v0(r,o)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,o),super.set(r,o),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let o=this.blocked.get(r);if(!(o!=null&&o.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return o.every(l=>{let i=JSON.parse(this.storage.getItem(l)||"null");return(i==null?void 0:i.owner)===this.owner&&i.key===r&&af(i.value)&&i.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let o of this.blocked.get(r)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var o;try{for(let l of this.blocked.get(r)||[])(o=this.storage)==null||o.removeItem(l);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,o){if(!b0(r,o)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,o),this.tasks.set(r,o)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let o=this.issue(r);if(o)throw new Error(o);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function PE(r,o,l,i){return l||{signature:JSON.stringify([r,o]),request:{...o,clientMutationId:i()}}}function zE(r,o,l,i){if(l.status==="confirmed"){r instanceof sr?r.clearConfirmed(o):r.delete(o);return}let u=N0(l,i);u?r.set(o,{...i,baseVersion:l.version,quantityUnit:l.inventory.unit,dirty:u,retry:null}):r.delete(o)}function TE(r,o,l){var i;return!l||(i=r.get(o))!=null&&i.retry||r instanceof sr&&r.recoveryBlocked(o)?!1:(r.delete(o),!r.has(o)&&!(r instanceof sr&&r.issue(o)))}var ir=ce(_e(),1);function LE(r){return(r==null?void 0:r.status)==="error"&&r.error==="历史回执待核对，未加入灯塔同步队列"}function IE(r){var o;return LE(r.sync)?"historical":((o=r.sync)==null?void 0:o.version)===r.version?r.sync.status:"pending"}var Wn=ce(_e(),1),Hn=ce(yt(),1);function mb({value:r,onChange:o,search:l,disabled:i,label:u}){let[d,f]=(0,Wn.useState)(""),[h,b]=(0,Wn.useState)([]),[g,v]=(0,Wn.useState)("idle"),[k,y]=(0,Wn.useState)(!1),[N,L]=(0,Wn.useState)(0),C=(0,Wn.useRef)(0),$=(0,Wn.useId)();return(0,Wn.useEffect)(()=>{r&&(f(""),y(!1))},[r]),(0,Wn.useEffect)(()=>{let A=++C.current;if(!k||r||!d.trim()){v("idle");return}v("loading"),b([]);let O=window.setTimeout(()=>{l(d.trim()).then(U=>{C.current===A&&(b(U),v("ready"))}).catch(()=>{C.current===A&&v("error")})},180);return()=>{window.clearTimeout(O),C.current===A&&C.current++}},[d,k,r,l,N]),(0,Hn.jsxs)("div",{className:"stocktake-person",onBlur:A=>{A.currentTarget.contains(A.relatedTarget)||y(!1)},children:[(0,Hn.jsx)(kl,{"aria-label":u,role:"combobox","aria-expanded":k&&!r&&!!d.trim(),"aria-controls":$,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:i,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>y(!0),onKeyDown:A=>{A.key==="Escape"&&y(!1)},onChange:A=>{C.current++,f(A.target.value),y(!0),o(null)}}),k&&!r&&d.trim()&&(0,Hn.jsxs)("div",{id:$,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[g==="loading"&&(0,Hn.jsx)("p",{role:"status",children:"查找中…"}),g==="error"&&(0,Hn.jsx)("button",{type:"button",onClick:()=>L(A=>A+1),children:"搜索失败，重试"}),g==="ready"&&(h.length?h.map(A=>(0,Hn.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{C.current++,o(A),f(""),y(!1)},children:[(0,Hn.jsx)("span",{children:A.name}),(0,Hn.jsx)("small",{children:[A.employeeNo,A.building,A.position].filter(Boolean).join(" · ")})]},`${A.recordId}:${A.openId}`)):(0,Hn.jsx)("p",{children:"无匹配在职员工"}))]})]})}var wr=ce(_e(),1),We=ce(yt(),1),of="image/jpeg,image/png,image/webp",ME={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function $E(r){var l,i,u;let o=r;return((l=o==null?void 0:o.response)==null?void 0:l.status)===400&&((i=o.response.data)==null?void 0:i.detail)==="Bad Request"?"照片请求格式未被接收，请重新选择 JPEG、PNG 或 WebP 图片":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||[502,504].includes(((u=o==null?void 0:o.response)==null?void 0:u.status)||0)?"暂未收到照片保存回执，可点击重试上传。":Zt(r)}function UE({target:r,name:o,photos:l=[],canUpload:i,onBusy:u,onPhotoSaved:d,children:f}){let h=(0,wr.useRef)(null),b=(0,wr.useRef)(null),g=(0,wr.useRef)(null),[v,k]=(0,wr.useState)(!1),[y,N]=(0,wr.useState)(!1),[L,C]=(0,wr.useState)([]),[$,A]=(0,wr.useState)(""),[O,U]=(0,wr.useState)(""),[I,S]=(0,wr.useState)(null),de=l.length>=6,oe=de?"已达到每条 6 张照片上限":void 0,X=!i||v||de||L.length>0;(0,wr.useEffect)(()=>()=>{var te;return(te=g.current)==null?void 0:te.abort()},[]);async function Ce(te){if(!i||g.current||!te.length)return;let fe=new AbortController;g.current=fe,k(!0),A(""),U(""),C([]),u(!0);let be=0;try{for(;be<te.length;be++){let H=te[be],Q=await kE(r,H.file,H.source,H.id,fe.signal);d(r,Q)}U(`已保存 ${te.length} 张`)}catch(H){fe.signal.aborted||(C(te.slice(be)),A(`${te[be].file.name}：${$E(H)}`))}finally{g.current=null,k(!1),u(!1)}}function xe(te,fe){if(!te.length||X||g.current)return;if(U(""),te.length+l.length>6){A(`每条记录最多 6 张，还可添加 ${6-l.length} 张。`);return}let be=te.find(H=>!of.split(",").includes(H.type)||!H.size||H.size>10485760);if(be){A(`${be.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}Ce(te.map(H=>({file:H,source:fe,id:fo()})))}function ue(te){if(!te.currentTarget.contains(te.target))return;let fe=Array.from(te.clipboardData.files),be=fe.length?fe:Array.from(te.clipboardData.items).filter(H=>H.kind==="file").map(H=>H.getAsFile()).filter(H=>H!==null);be.length&&!X&&(te.preventDefault(),xe(be,"paste"))}function Fe(te){te.dataTransfer.types.includes("Files")&&(te.preventDefault(),N(!1),te.currentTarget.contains(te.target)&&xe(Array.from(te.dataTransfer.files),"drop"))}return(0,We.jsxs)("article",{className:`stocktake-row stocktake-photo-row${y?" is-dragging":""}`,"aria-label":`${o}盘点`,tabIndex:i?0:void 0,onPaste:ue,onDrop:Fe,onDragOver:te=>{!te.dataTransfer.types.includes("Files")||!te.currentTarget.contains(te.target)||(te.preventDefault(),te.dataTransfer.dropEffect=X?"none":"copy",X||N(!0))},onDragLeave:te=>{(!(te.relatedTarget instanceof Node)||!te.currentTarget.contains(te.relatedTarget))&&N(!1)},children:[f(i&&(0,We.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${o}核验照片上传`,title:oe,children:[(0,We.jsx)("input",{ref:h,type:"file",hidden:!0,accept:of,capture:"environment",disabled:X,"aria-label":`拍摄${o}核验照片`,onChange:te=>{let fe=Array.from(te.target.files||[]);te.target.value="",xe(fe,"camera")}}),(0,We.jsx)("input",{ref:b,type:"file",hidden:!0,accept:of,multiple:!0,disabled:X,"aria-label":`选择${o}核验照片`,onChange:te=>{let fe=Array.from(te.target.files||[]);te.target.value="",xe(fe,"album")}}),L.length>0?(0,We.jsxs)(We.Fragment,{children:[(0,We.jsx)(Pe,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void Ce(L),children:(0,We.jsx)(G2,{})}),(0,We.jsx)(Pe,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{C([]),A("")},children:(0,We.jsx)(jv,{})})]}):(0,We.jsxs)(We.Fragment,{children:[(0,We.jsx)(Pe,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":oe,title:oe||"拍摄核验照片",disabled:X,onClick:()=>{var te;return(te=h.current)==null?void 0:te.click()},children:v?(0,We.jsx)(Ra,{className:"animate-spin","aria-hidden":"true"}):(0,We.jsx)(P2,{"aria-hidden":"true"})}),(0,We.jsx)(Pe,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选择相册","aria-description":oe,title:oe||"从相册或文件选择照片",disabled:X,onClick:()=>{var te;return(te=b.current)==null?void 0:te.click()},children:(0,We.jsx)(V2,{"aria-hidden":"true"})})]}),(0,We.jsx)("span",{role:"status",className:"sr-only",children:v?"保存照片中":O})]}),l.length>0&&(0,We.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${o}核验照片`,children:l.map((te,fe)=>(0,We.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${o}第 ${fe+1} 张核验照片`,onClick:()=>S(te),children:[(0,We.jsx)(k0,{url:g0(r,te.id,"thumbnail"),thumbnail:!0}),fe===0&&l.length>1&&(0,We.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:l.length})]},te.id))})),$&&(0,We.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:$}),I&&(0,We.jsx)(Lu,{open:!0,onOpenChange:te=>{te||S(null)},children:(0,We.jsxs)(Iu,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,We.jsxs)(vE,{children:[(0,We.jsxs)(Mu,{children:[o," · 核验照片"]}),(0,We.jsxs)($u,{children:[ME[I.source]," · ",I.uploadedBy," · 登记于 ",new Date(I.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,We.jsx)(k0,{url:g0(r,I.id,"original")})]})})]})}function k0({url:r,thumbnail:o=!1}){var b;let l=(b=(0,wr.useContext)(Cf))==null?void 0:b.stocktakeImpersonating,[i,u]=(0,wr.useState)(!1),[d,f]=(0,wr.useState)();if((0,wr.useEffect)(()=>{if(!l||i)return;let g=new AbortController,v="";return Gr.get(r,{responseType:"blob",signal:g.signal}).then(({data:k})=>{g.signal.aborted||(v=URL.createObjectURL(k),f({url:r,src:v}))}).catch(()=>{g.signal.aborted||u(!0)}),()=>{g.abort(),v&&URL.revokeObjectURL(v)}},[i,l,r]),i)return o?(0,We.jsx)(U2,{"aria-hidden":"true"}):(0,We.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,We.jsx)(Pe,{variant:"outline",onClick:()=>{f(void 0),u(!1)},children:"重新加载"})]});let h=l?(d==null?void 0:d.url)===r?d.src:"":r;return h?(0,We.jsx)("img",{src:h,alt:o?"":"带水印的盘点核验照片",loading:o?"lazy":void 0,decoding:"async",onError:()=>u(!0),className:o?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,We.jsx)(Ra,{className:"animate-spin","aria-label":"正在读取照片"})}var De=ce(yt(),1),qE=(0,ir.memo)(function({line:r,inventoryIssue:o,month:l,scope:i="sample",readOnly:u,syncState:d,syncWorkerEnabled:f,searchPeople:h,onSaved:b,onPhotoSaved:g,onBusy:v,drafts:k}){let y=d??IE(r),N=Bu(),L=vo(N,"update",r.inventory),C=vo(N,"confirm",r.inventory),$=`${i}:${l}:${r.inventory.building}:${r.inventory.recordId}`,A=(0,ir.useId)(),O=r.status==="confirmed"||u||!L&&!C?void 0:k.get($),U=r.inventory.unit,I=O&&!O.retry&&cf(r,O)?{...O,baseVersion:r.version,quantityUnit:U,quantity:""}:O,[S,de]=(0,ir.useState)((I==null?void 0:I.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[oe,X]=(0,ir.useState)(I?I.person:r.confirmer),[Ce,xe]=(0,ir.useState)(!1),[ue,Fe]=(0,ir.useState)((I==null?void 0:I.note)??r.note),[,te]=(0,ir.useState)(0),[fe,be]=(0,ir.useState)(I!=null&&I.retry?"error":"ready"),[H,Q]=(0,ir.useState)(null),[M,ke]=(0,ir.useState)(I!=null&&I.retry?"上次保存结果待核对，请使用原请求重试。":""),ye=N0(r,{quantity:S,person:oe,note:ue}),re=(0,ir.useRef)(!1),w=(0,ir.useRef)((I==null?void 0:I.retry)??null),[z,J]=(0,ir.useState)(r.version);z!==r.version&&(J(r.version),!I&&!w.current&&(de(r.actualQuantity===null?"":String(r.actualQuantity)),X(r.confirmer),Fe(r.note))),(0,ir.useEffect)(()=>{if(u||!L&&!C)return;if(!ye&&!w.current){k.delete($);return}k.set($,{baseVersion:(I==null?void 0:I.baseVersion)??r.version,quantityUnit:w.current?I==null?void 0:I.quantityUnit:U,quantity:S,person:oe,note:ue,dirty:ye,retry:w.current});let Be=k instanceof sr?k.issue($):"";Be&&(ke(Be),be("error"))},[k,$,S,oe,ue,ye,U,u,L,C]),(0,ir.useEffect)(()=>{r.status==="confirmed"&&(de(String(r.actualQuantity)),X(r.confirmer),Fe(r.note),k instanceof sr?k.clearConfirmed($):k.delete($))},[r.status,r.actualQuantity,r.confirmer,r.note,k,$]);let G=!!w.current,Z;try{Z=w.current?JSON.parse(w.current.signature)[0]:void 0}catch{}let ee=k instanceof sr?k.issue($):"",Ee=i==="review"&&k instanceof sr&&!!k.readTask(`bulk:review:${l}:${r.inventory.building}`),Qe=(I==null?void 0:I.baseVersion)!==void 0&&I.baseVersion!==r.version&&!G,Te=Ce||!!Ee||u||!L&&!C||r.status==="confirmed"||fe==="submitting"||k instanceof sr&&k.recoveryBlocked($)||Qe,Re=!u&&(L||C)&&!Ee&&!G&&fe!=="submitting"&&!(k instanceof sr&&k.recoveryBlocked($)),Le=!!Ee||G||Qe||!!ee||u||!L&&!C||r.status==="confirmed"||fe==="submitting",st=S.trim()&&Number.isFinite(Number(S))?Math.round((Number(S)-r.inventory.quantity)*1e3)/1e3:null,Et=()=>{be("ready"),ke("")};async function qe(Be){var et;if(re.current||Te||w.current&&Z!==Be)return;let ht=!!w.current;if(Be==="confirm"?!C:!L)return;let He;try{if(He=w.current?w.current.request.actualQuantity:_0(S),Be==="confirm"&&!w.current){if(He===null)throw new Error("请填写实际数量");if(!oe)throw new Error("请从在职员工中选择确认人");if(st!==0&&!ue.trim())throw new Error("请填写差异说明")}}catch(Ke){be("error"),ke(Zt(Ke));return}let Ze={scope:i,month:l,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,...Be==="confirm"?{expectedBookQuantity:r.inventory.quantity}:{},actualQuantity:He,confirmer:oe,note:ue};w.current=PE(Be,Ze,w.current,()=>fo()),k.set($,{quantityUnit:ht?I==null?void 0:I.quantityUnit:U,quantity:S,person:oe,note:ue,dirty:ye,retry:w.current});try{k instanceof sr&&k.assertSaved($)}catch(Ke){ht||(w.current=null,k.set($,{baseVersion:r.version,quantityUnit:U,quantity:S,person:oe,note:ue,dirty:ye,retry:null})),be("error"),ke(Zt(Ke));return}re.current=!0,be("submitting"),Q(Be),ke(""),v(r.inventory.recordId,!0);try{let Ke=await NE(Be,w.current.request);w.current=null,zE(k,$,Ke.line,{quantity:Ke.line.inventory.unit===U?S:"",person:oe,note:ue}),b(Ke.line,Ke.sheetVersion);let Ut=k instanceof sr?k.issue($):"";ke(Ut),be(Ut?"error":"success")}catch(Ke){let Ut=(et=Ke==null?void 0:Ke.response)==null?void 0:et.status;!ht&&Ut&&[400,403,404,409,422].includes(Ut)&&(w.current=null,k.set($,{baseVersion:r.version,quantityUnit:U,quantity:S,person:oe,note:ue,dirty:ye,retry:null})),be("error"),ke(Zt(Ke))}finally{re.current=!1,Q(null),v(r.inventory.recordId,!1)}}let se=(Be,ht)=>{var He;return(0,De.jsxs)(De.Fragment,{children:[(0,De.jsxs)("div",{className:"stocktake-item",children:[(0,De.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),(0,De.jsx)("small",{children:[r.inventory.sku,r.inventory.specification,r.inventory.specialty||"未填专业"].filter(Boolean).join(" · ")}),(0,De.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location}),ht]}),(0,De.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,De.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(Ze=>(0,De.jsx)(Bi,{variant:"outline",className:Ze==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Ze==="random"?"抽查":"变动"},Ze))}),(0,De.jsxs)("div",{className:"stocktake-number",children:[(0,De.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),o?(0,De.jsx)("small",{title:"请核对库存台账",children:o}):r.inventory.quantity,(0,De.jsx)("small",{children:r.inventory.unit})]}),(0,De.jsxs)("div",{className:"stocktake-actual",children:[(0,De.jsxs)("label",{children:[(0,De.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,De.jsxs)("small",{children:["单位已变更，请按",U||"新单位","重新填写数量"]}),(0,De.jsx)(kl,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:S,placeholder:"数量",disabled:Le,onChange:Ze=>{de(Ze.target.value),Et()}})]}),Be]}),(0,De.jsxs)("div",{className:`stocktake-number ${st?"stocktake-difference":""}`,children:[(0,De.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),st===null?"—":st>0?`+${st}`:st]}),(0,De.jsxs)("div",{className:"stocktake-confirmer",children:[(0,De.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,De.jsxs)("span",{children:[(He=r.confirmer)==null?void 0:He.name,(0,De.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,De.jsx)(mb,{label:`${r.inventory.name}确认人`,value:oe,disabled:Le,search:h,onChange:Ze=>{X(Ze),Et()}})]}),(0,De.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?f&&y==="error"?(0,De.jsx)(Bi,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):f&&(y==="pending"||y==="syncing")?(0,De.jsx)(Bi,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,De.jsx)(Bi,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,De.jsxs)(De.Fragment,{children:[L&&(0,De.jsx)(Pe,{size:"sm",variant:"ghost",disabled:Te||!L||G&&Z!=="draft",onClick:()=>void qe("draft"),children:fe==="submitting"&&H==="draft"?"暂存中":G&&Z==="draft"?"核对原暂存":"暂存"}),C&&(0,De.jsx)(Pe,{size:"sm",disabled:Te||!C||G&&Z!=="confirm",onClick:()=>void qe("confirm"),children:fe==="submitting"&&H==="confirm"?"确认中":G&&Z==="confirm"?"核对原确认":"确认"})]})}),(ue.length>0||st!==null&&st!==0)&&(0,De.jsxs)("label",{className:"stocktake-line-note",children:[(0,De.jsx)("span",{children:"差异说明"}),(0,De.jsx)(kl,{"aria-label":`${r.inventory.name}差异说明`,value:ue,disabled:Le,maxLength:1e3,onChange:Ze=>{Fe(Ze.target.value),Et()}})]}),Ee&&(0,De.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),G&&Z==="refresh-line"&&(0,De.jsx)(Pe,{size:"sm",variant:"outline",disabled:Te||!L,onClick:()=>void qe("refresh-line"),children:"核对原台账刷新"}),ee&&(0,De.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[ee,k instanceof sr&&k.canDiscardObsoleteDraft($)&&(0,De.jsx)(Pe,{size:"sm",variant:"outline",disabled:u||!L&&!C||!!Ee||G||fe==="submitting",onClick:()=>{if(!(u||!L&&!C||Ee||G||fe==="submitting")){if(!k.discardObsoleteDraft($)){ke("旧草稿未能清理，原记录已保留"),be("error");return}de(r.actualQuantity===null?"":String(r.actualQuantity)),X(r.confirmer),Fe(r.note),ke(""),be("ready"),te(Ze=>Ze+1)}},children:"放弃旧草稿，重新核对"})]}),Qe&&(0,De.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,De.jsx)(Pe,{variant:"outline",size:"sm",disabled:!Re,onClick:()=>{if(!TE(k,$,Re)){ke("原草稿未能清理，内容已保留，请重试"),be("error");return}de(r.actualQuantity===null?"":String(r.actualQuantity)),X(r.confirmer),Fe(r.note),ke(""),be("ready")},children:"使用服务器最新数据"})]}),(ye||fe==="error"||fe==="success")&&r.status!=="confirmed"&&(0,De.jsx)("div",{className:"stocktake-line-feedback",role:fe==="error"?"alert":"status",children:fe==="error"?(0,De.jsxs)(De.Fragment,{children:[(0,De.jsx)("span",{children:M}),L&&!G&&M.includes("库存已变化")&&(0,De.jsx)(Pe,{size:"sm",variant:"outline",onClick:()=>void qe("refresh-line"),children:"更新台账数量"})]}):fe==="success"&&!ye?"草稿已保存":ye?"未保存":null})]})};return(0,De.jsx)(UE,{target:{month:l,building:r.inventory.building,recordId:r.inventory.recordId,scope:i},name:r.inventory.name,photos:r.photos,canUpload:!Le&&L,onBusy:Be=>{xe(Be),v(`photo:${$}:${A}`,Be)},onPhotoSaved:g,children:se})}),gl=ce(yt(),1);function VE({month:r,onChange:o,label:l,disabled:i=!1}){let u=Ef();return(0,gl.jsxs)("div",{role:"group","aria-label":`${l}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,gl.jsx)(Pe,{variant:"ghost",size:"icon-sm","aria-label":`${l}上个月`,disabled:i||r<="2000-01",onClick:()=>o(Eg(r,-1)),children:(0,gl.jsx)(Nv,{})}),(0,gl.jsx)(kl,{"aria-label":l,type:"month",value:r,min:"2000-01",max:u,disabled:i,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&B0(f,u)===f&&o(f)}}),(0,gl.jsx)(Pe,{variant:"ghost",size:"icon-sm","aria-label":`${l}下个月`,disabled:i||r>=u,onClick:()=>o(Eg(r,1)),children:(0,gl.jsx)(_v,{})})]})}var Qn=ce(_e(),1),it=ce(yt(),1);function WE({open:r,onOpenChange:o,sheet:l,pending:i,currentMatches:u,profession:d,search:f,drafts:h,searchPeople:b,onSubmitting:g,onSaved:v,onAccepted:k}){var G,Z,ee,Ee,Qe,Te;let y=h instanceof sr?h:null,N=`bulk:review:${l.month}:${l.building}`,L=y==null?void 0:y.readTask(N),C=(G=L==null?void 0:L.retry)==null?void 0:G.request,$=!L||!!(C&&C.month===l.month&&C.building===l.building&&C.scope==="review"&&typeof C.clientMutationId=="string"&&Array.isArray(C.lines)||!C&&((Z=L.accepted)==null?void 0:Z.month)===l.month&&((ee=L.accepted)==null?void 0:ee.building)===l.building&&typeof((Ee=L.accepted)==null?void 0:Ee.id)=="string"),[A,O]=(0,Qn.useState)($&&(C==null?void 0:C.confirmer)||null),[U,I]=(0,Qn.useState)("ready"),[S,de]=(0,Qn.useState)(""),[oe,X]=(0,Qn.useState)([]),Ce=(0,Qn.useRef)(!1),xe=(0,Qn.useRef)($&&(L==null?void 0:L.accepted)||null),ue=(0,Qn.useRef)($&&(L==null?void 0:L.retry)||null),[Fe,te]=(0,Qn.useState)(0),fe=(Qe=ue.current)==null?void 0:Qe.request,be=!!(fe||xe.current),H=(fe==null?void 0:fe.lines.length)??((Te=xe.current)==null?void 0:Te.count)??i.length,Q=Bu(),M=Q.specialties||[],ke=co(Q,"confirm",i),ye=d==="unassigned"?"未填专业":d==="all"||d==="own"?M.join("、")||"全部专业":d;(0,Qn.useEffect)(()=>{var Re;r&&(I("ready"),de(""),l.bulkTask&&["queued","running"].includes(l.bulkTask.status)?(xe.current=l.bulkTask,O(l.bulkTask.confirmer||null),z()):(Re=l.bulkTask)!=null&&Re.confirmer&&O(l.bulkTask.confirmer))},[r]);let re=Re=>`review:${l.month}:${l.building}:${Re}`,w=Re=>{var Et,qe,se,Be,ht;let Le=((Et=xe.current)==null?void 0:Et.status)==="success"?xe.current.failures??[]:((qe=Re.latestBulk)==null?void 0:qe.failures)??[],st=((se=ue.current)==null?void 0:se.request.lines.map(He=>He.recordId))??((Be=Re.latestBulk)==null?void 0:Be.recordIds)??[];te(((ht=xe.current)==null?void 0:ht.confirmedCount)??st.length-Le.length);for(let He of $y(Re.lines,st,Le))h.delete(re(He));ue.current=null,xe.current=null,y==null||y.deleteTask(N),v(Re),X(Le),I("success")};async function z(){var Le,st,Et;if(Ce.current)return;if(!$||y!=null&&y.recoveryBlocked(N)){de((y==null?void 0:y.issue(N))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),I("error");return}let Re=!!(ue.current||xe.current);de("");try{let qe=ut=>{xe.current=ut.status==="error"?null:ut,y==null||y.saveTask(N,{retry:ue.current,accepted:xe.current}),I("accepted"),k==null||k(ut)},se=(Le=ue.current)==null?void 0:Le.request,Be=(se==null?void 0:se.lines)??i.map(ut=>({recordId:ut.inventory.recordId,expectedVersion:ut.version})),ht=new Map(u.map(ut=>[ut.inventory.recordId,ut.version])),He=Be.length===ht.size&&Be.every(ut=>ht.get(ut.recordId)===ut.expectedVersion);if(se&&!xe.current&&!He){Ce.current=!0,I("accepted"),g(!0);let ut=await If({...se,id:se.clientMutationId});if(ut.status==="error")throw new Error("原批次未完成，请恢复原筛选范围后重试。");xe.current=ut}if(xe.current){Ce.current=!0,I("accepted"),g(!0);let ut=await hb(xe.current,qe);w(ut);return}if(!He||!i.length)throw new Error("筛选结果已变化，请关闭后重新核对。");if(!ue.current&&i.some(ut=>{var Pt;return(Pt=h.get(re(ut.inventory.recordId)))==null?void 0:Pt.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!ke)throw new Error("当前权限不能确认所选盘点条目");if(!A)throw new Error("请从在职员工中选择确认人");let Ze=((st=ue.current)==null?void 0:st.request.lines)||Qy({...l,lines:i},h),et={scope:"review",month:l.month,building:l.building,expectedVersion:l.version,confirmer:A,lines:Ze},Ke=JSON.stringify(et);ue.current||(ue.current={signature:Ke,request:{...et,clientMutationId:fo()}}),y==null||y.saveTask(N,{retry:ue.current,accepted:xe.current}),y==null||y.assertSaved(N),Ce.current=!0,I("submitting"),g(!0);let Ut=await FE(ue.current.request,qe);w(Ut)}catch(qe){let se=(Et=qe==null?void 0:qe.response)==null?void 0:Et.status;ue.current&&!Re&&!xe.current&&(!Ce.current||se&&[400,403,404,409,422].includes(se))&&(ue.current=null,y==null||y.deleteTask(N)),de(Zt(qe)),I("error")}finally{Ce.current=!1,g(!1)}}let J=Re=>{U==="submitting"||U==="accepted"||(Re&&(I("ready"),de("")),o(Re))};return(0,it.jsx)(Lu,{open:r,onOpenChange:J,children:(0,it.jsxs)(Iu,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,it.jsx)(Mu,{children:U==="success"?oe.length?"核盘部分确认":"核盘已确认":"一键确认库存核盘"}),(0,it.jsx)($u,{className:"sr-only",children:be?"核对上次批量确认的结果":"确认当前筛选范围内所有分页的待盘条目"}),U==="success"?oe.length?(0,it.jsxs)("div",{className:"space-y-2",children:[(0,it.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[l.building,"本次已确认 ",Fe," 项，",oe.length," 项未确认，已保留草稿供重试。"]}),(0,it.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:oe.map(Re=>(0,it.jsxs)("li",{children:[Re.name,"：",Re.reason]},Re.recordId))})]}):(0,it.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[l.building,"库存核盘已确认 ",Fe," 项，飞书同步中"]}):(0,it.jsxs)(it.Fragment,{children:[(0,it.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,it.jsxs)("span",{children:[l.month," · ",l.building]}),(0,it.jsx)("strong",{children:be?`原批次 ${H} 项`:`${H} 项待确认`})]}),be?(0,it.jsx)("p",{className:"text-sm text-slate-600",children:"正在核对原批次。筛选范围变化后只查询原结果，不提交新记录。"}):(0,it.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,it.jsxs)("p",{className:"break-all",children:[ye,f&&` · 搜索“${f}”`]}),(0,it.jsx)("p",{children:"仅确认当前筛选命中的可办理待盘项，包含其他分页。已盘和筛选外的记录保持不变。"}),(0,it.jsx)("p",{children:"保留手填数量，空白数量按台账补齐。"})]}),(0,it.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,it.jsx)("span",{children:"批量确认人"}),(0,it.jsx)(mb,{label:"批量确认人",value:A,onChange:O,search:b,disabled:U==="submitting"||U==="accepted"||!!ue.current})]}),U==="accepted"&&(0,it.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),S&&(0,it.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:S})]}),(0,it.jsxs)(Lf,{children:[(0,it.jsx)(Pe,{variant:"outline",disabled:U==="submitting"||U==="accepted",onClick:()=>J(!1),children:U==="success"?"关闭":"取消"}),U!=="success"&&(0,it.jsx)(Pe,{disabled:U==="submitting"||U==="accepted"||!be&&!ke||!i.length&&!xe.current&&!ue.current,onClick:()=>void z(),children:U==="accepted"?"处理中…":U==="submitting"?"正在提交…":xe.current?"查询处理结果":ue.current?"核对原批量请求":`确认这 ${H} 项`})]})]})})}var Ai=ce(_e(),1),Yt=ce(yt(),1);function HE({open:r,onOpenChange:o,sheet:l,onSubmitting:i,onSaved:u}){let d=Av(Bu(),l),[f,h]=(0,Ai.useState)("ready"),[b,g]=(0,Ai.useState)(""),v=(0,Ai.useRef)(!1),k=(0,Ai.useRef)(null);(0,Ai.useEffect)(()=>{r&&(h("ready"),g(""))},[r]);let y=l.latestBulk;async function N(){if(!(!d||v.current||!y||y.status!=="confirmed")){v.current=!0,h("submitting"),g(""),i(!0);try{(!k.current||k.current.batchId!==y.id||k.current.expectedVersion!==l.version)&&(k.current={month:l.month,building:l.building,scope:"review",expectedVersion:l.version,batchId:y.id,clientMutationId:fo()}),u(await DE(k.current)),k.current=null,h("success")}catch(L){g(Zt(L)),h("error")}finally{v.current=!1,i(!1)}}}return(0,Yt.jsx)(Lu,{open:r,onOpenChange:L=>{v.current||o(L)},children:(0,Yt.jsxs)(Iu,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Yt.jsx)(Mu,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,Yt.jsx)($u,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,Yt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,Yt.jsxs)(Yt.Fragment,{children:[(0,Yt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Yt.jsxs)("span",{children:[l.month," · ",l.building]}),(0,Yt.jsxs)("strong",{children:[(y==null?void 0:y.count)||0," 项"]})]}),(0,Yt.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",y==null?void 0:y.confirmer.name," ·"," ",y!=null&&y.confirmedAt?new Date(y.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,Yt.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),b&&(0,Yt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:b})]}),(0,Yt.jsxs)(Lf,{children:[(0,Yt.jsx)(Pe,{variant:"outline",disabled:f==="submitting",onClick:()=>o(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,Yt.jsx)(Pe,{disabled:!d||f==="submitting"||(y==null?void 0:y.status)!=="confirmed",onClick:()=>void N(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var P=ce(yt(),1),y0=50,QE={sent:"已发送通知",completed:"已完成，未发送",missing:"未生成，未发送",pending:"发送结果待确认，请勿重复发送",review:"回执待核对，请勿重复发送",unavailable:"未能发送，请核对责任人和通知配置"},KE=r=>`${QE[r.status]}${r.sent>0?` · 已通知库房责任人 ${r.sent} 人`:""}`,su=Ef;function JE({onBack:r,allowedBuildings:o=R0,month:l,onMonthChange:i,scope:u,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:b,drafts:g,readOnlyReason:v}){var ia,Ur,_o,Dn,nn,jo;let k=Bu(),y=k.specialties||[],[N,L]=(0,le.useState)(()=>y.length?"own":"all"),C=(0,le.useCallback)(E=>My(E,N,k.specialties||[]),[N,k.specialties]),$=k.stocktakeReadOnly===!0,A=vo(k,"create"),O=f&&o.includes(f)?f:o[0],[U,I]=(0,le.useState)(null),[S,de]=(0,le.useState)(null),oe=!!S&&(S.lines.length>0?S.lines.every(E=>C(E.inventory.specialty)):!y.length&&N==="all"),X=co(k,"confirm",(S==null?void 0:S.lines)||[]),Ce=co(k,"update",(S==null?void 0:S.lines)||[]),xe=Av(k,S),[ue,Fe]=(0,le.useState)("loading"),[te,fe]=(0,le.useState)(""),[be,H]=(0,le.useState)(!1),[Q,M]=(0,le.useState)(null),ke=(0,le.useRef)(!1),ye=(0,le.useRef)(!0);(0,le.useEffect)(()=>(ye.current=!0,()=>{ye.current=!1}),[]);let[re,w]=(0,le.useState)(null),[z,J]=(0,le.useState)("idle"),[G,Z]=(0,le.useState)(""),[ee,Ee]=(0,le.useState)(!1),[Qe,Te]=(0,le.useState)(0),[Re,Le]=(0,le.useState)(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),[st,Et]=(0,le.useState)(""),[qe,se]=(0,le.useState)(1),[Be,ht]=(0,le.useState)(new Set),He=(0,le.useRef)(0),Ze=(0,le.useRef)(!1),et=(0,le.useRef)(new Map),Ke=(0,le.useRef)(new Map),Ut=(0,le.useRef)(new Map),ut=(0,le.useRef)(new Map),[Pt,Al]=(0,le.useState)(null),[Mi,wo]=(0,le.useState)(!1),[cn,$i]=(0,le.useState)(null),[Ia,Ma]=(0,le.useState)(""),[Ui,Gn]=(0,le.useState)(!1),[tr,Sr]=(0,le.useState)(0),[rr,Bl]=(0,le.useState)(0),Nl=(0,le.useRef)(""),[xo,$a]=(0,le.useState)(),kn=(0,le.useRef)(0),Yn=(0,le.useRef)(!1),Ir=(0,le.useRef)(null),Ct=(0,le.useRef)(""),Oe=`${u}:${l}:${O}`,[Ua,Eo]=(0,le.useState)(!1),[pr,Zn]=(0,le.useState)(l),[ea,ta]=(0,le.useState)([]),[zt,dn]=(0,le.useState)("ready"),[ra,Fr]=(0,le.useState)(""),[_l,yn]=(0,le.useState)(null),Jt=(0,le.useRef)(!1),mt=(0,le.useRef)(!0),gt=(0,le.useRef)(null),Dr=(E,V)=>JSON.stringify([E,[...V].sort()]),[jl,Co]=(0,le.useState)("");(0,le.useEffect)(()=>(mt.current=!0,()=>{mt.current=!1}),[]);let na=Ua&&(U==null?void 0:U.month)===pr&&jl===pr,Rl=(0,le.useMemo)(()=>o.map(E=>{let V=na?U==null?void 0:U.buildings.find(ne=>ne.building===E):void 0,Y=V==null?void 0:V.review,ae=na?!V||V.status==="not_started"||!Y||Y.status==="not_started"?"missing":Y.status==="completed"&&V.status==="completed"?"completed":"open":void 0;return{building:E,status:ae,disabled:ae!=="open",progress:V&&Y&&ae==="open"?`抽盘 ${V.confirmed}/${V.total} · 核盘 ${Y.confirmed}/${Y.total}`:void 0}}),[o,na,U,pr]),Mr=Rl.filter(E=>!E.disabled);(0,le.useEffect)(()=>{if(Ua&&zt==="done"||!Ua||Jt.current)return;let E=!1;return Zn(l),Co(""),dn("ready"),Fr(""),yn(null),ta([]),iu(l).then(V=>{E||(Ke.current.set(l,V),I(V),Co(l))}).catch(V=>{E||Fr(`盘点范围读取失败，请重试：${Zt(V)}`)}),()=>{E=!0}},[Ua,l]);let Ae=(cn==null?void 0:cn.key)===Oe&&cn.version===(S==null?void 0:S.version)?cn.status:null,aa=(0,le.useMemo)(()=>{var E;return new Map((E=Ae==null?void 0:Ae.lineStates)==null?void 0:E.map(V=>[V[0],V]))},[Ae]),wn=Ae?Ae.pending+Ae.syncing+Ae.success+Ae.error:0,Zr=Ni(S),hr=JSON.stringify([k.accountId,Zr,Oe]),kt=!$&&!!S&&(S.browseStatus||S.status)==="open"&&S.month===l&&S.building===O&&S.scope===u&&l===su()&&(S.lines.some(E=>E.status==="draft")||!!((ia=S.browseLines)!=null&&ia.some(E=>E.status==="draft"))),vt=kt&&(xo==null?void 0:xo.key)===hr?xo:void 0,mr=(0,le.useMemo)(()=>{var Y,ae;if(!S||!((Y=vt==null?void 0:vt.value)!=null&&Y.rows.length))return S;let E=new Map(vt.value.rows.map(ne=>[ne.recordId,ne])),V=ne=>{let ie=E.get(ne.inventory.recordId);return ne.status==="draft"&&ie&&ie.stockFingerprint===ne.stockFingerprint&&Number.isFinite(ie.quantity)&&ie.quantity>=0&&ie.quantity!==ne.inventory.quantity?{...ne,inventory:{...ne.inventory,quantity:ie.quantity}}:ne};return{...S,lines:S.lines.map(V),browseLines:(ae=S.browseLines)==null?void 0:ae.map(V)}},[S,vt==null?void 0:vt.value]);Ct.current=Oe,(0,le.useEffect)(()=>M(null),[Oe]),(0,le.useEffect)(()=>{if(!kt)return;let E=new AbortController,V=!1;async function Y(){if(V||E.signal.aborted||document.visibilityState==="hidden")return;V=!0;let ne=Nl.current===hr;Nl.current="";try{let ie=await wE(l,O,u,E.signal,ne);if(!E.signal.aborted&&ie.sheetVersion&&ie.sheetVersion!==(S==null?void 0:S.version)){await fn(!0);return}E.signal.aborted||$a({key:hr,value:ie,unavailable:!1})}catch{E.signal.aborted||$a(ie=>({key:hr,value:(ie==null?void 0:ie.key)===hr?ie.value:null,unavailable:!0}))}finally{V=!1}}Y();let ae=setInterval(()=>void Y(),3e4);return document.addEventListener("visibilitychange",Y),()=>{E.abort(),clearInterval(ae),document.removeEventListener("visibilitychange",Y)}},[kt,hr,rr,l,O,u,S==null?void 0:S.version]),(0,le.useEffect)(()=>{let E=!1,V,Y=Date.now();if(Ma(""),$||!S||S.month!==l||S.building!==O||S.scope!==u||l<"2026-10")return;let ae=S.version;async function ne(){try{let ie=await AE(l,O,u);if(E)return;$i({key:Oe,version:ae,status:ie}),Ma("");let Ye=Date.now()-Y,Ft=ie.pending+ie.syncing>0;if(ie.workerEnabled!==!1&&(Ft||Ye<12e4&&ie.error>0)){let Xt=Ft&&Date.now()<kn.current?250:Ft&&Ye<12e3?1200:Ye<12e4?5e3:3e4;V=setTimeout(()=>void ne(),Xt)}}catch(ie){if(E)return;Ma(Zt(ie)),Date.now()-Y<12e4&&(V=setTimeout(()=>void ne(),5e3))}}return ne(),()=>{E=!0,V&&clearTimeout(V)}},[l,O,u,S==null?void 0:S.month,S==null?void 0:S.building,S==null?void 0:S.scope,S==null?void 0:S.version,tr,$]);async function xn(){var V;if($||!Ce||!S||!(Ae!=null&&Ae.error)||Ae.workerEnabled===!1||Yn.current)return;Yn.current=!0;let E=Oe;((V=Ir.current)==null?void 0:V.key)!==E&&(Ir.current={key:E,id:fo()}),Gn(!0),Ma("");try{let Y=await BE({month:l,building:O,scope:u,clientMutationId:Ir.current.id});Ir.current=null,Ct.current===E&&(kn.current=Date.now()+3e3,$i({key:E,version:S.version,status:Y}),Sr(ae=>ae+1))}catch(Y){Ct.current===E&&Ma(Zt(Y))}finally{Gn(!1),Yn.current=!1}}let en=u==="review"?"库存核盘":"重点抽盘",nr=l===su(),fn=(0,le.useCallback)(async(E=!1)=>{var ae;let V=++He.current;E&&(Te(ne=>ne+1),Sr(ne=>ne+1),Bl(ne=>ne+1)),fe("");let Y=`${u}:${l}:${O}`;if(!E&&et.current.get(Y)){de(et.current.get(Y)),I(Ke.current.get(l)||null),w(((ae=Ke.current.get(l))==null?void 0:ae.generation)||null),Fe("ready");return}et.current.get(Y)||(de(null),Fe("loading"));try{let[ne,ie]=await Promise.all([Cu(l,O,u),iu(l)]);if(V!==He.current)return;let Ye=et.current.get(Y),Ft=xg(ne,Ye);et.current.set(Y,Ft),Ke.current.set(l,ie),de(Ft),I(ie),w(ie.generation||null),Ee(!1),Fe("ready")}catch(ne){V===He.current&&(fe(Zt(ne)),Fe("error"))}},[l,O,u]);(0,le.useEffect)(()=>(fn(),()=>{He.current++}),[fn]),(0,le.useEffect)(()=>{se(1),Et(""),Le(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),Al(null),wo(!1)},[u,l,O,b]),(0,le.useEffect)(()=>{Z(""),J("idle"),Ee(!1)},[l]),(0,le.useEffect)(()=>{if(!re||re.month!==l||ee||!(re.status==="queued"||re.status==="running"||re.status==="error"&&re.retryAt))return;let E=!1,V,Y=He.current,ae=Date.now()+12e4,ne=async()=>{try{let ie=await iu(l);if(E||Y!==He.current)return;if(Ke.current.set(l,ie),I(ie),Z(""),!et.current.get(Oe)&&ie.buildings.some(Ft=>{var Xt;return Ft.building===O&&(u==="review"?(Xt=Ft.review)==null?void 0:Xt.status:Ft.status)!=="not_started"})){let Ft=await Cu(l,O,u);if(E||Y!==He.current)return;let Xt=xg(Ft,et.current.get(Oe));et.current.set(Oe,Xt),de(Xt),Fe("ready")}w(ie.generation||null);let Ye=ie.generation;if(!Ye||!(Ye.status==="queued"||Ye.status==="running"||Ye.status==="error"&&Ye.retryAt))return;if(Date.now()>=ae){Ee(!0);return}V=setTimeout(()=>void ne(),2e3)}catch(ie){!E&&Y===He.current&&(Z(`生成状态读取失败：${Zt(ie)}`),Ee(!0))}};return V=setTimeout(()=>void ne(),500),()=>{E=!0,clearTimeout(V)}},[re==null?void 0:re.id,re==null?void 0:re.status,re==null?void 0:re.retryAt,l,O,Oe,u,ee,Qe]);let Ol=(0,le.useCallback)(E=>{let V=E.toLocaleLowerCase(),Y=Ut.current.get(V);if(!Y){Y=yE(E),Ut.current.set(V,Y);let ae=Y;ae.finally(()=>{Ut.current.get(V)===ae&&Ut.current.delete(V)}).catch(()=>{}),Ut.current.size>100&&Ut.current.delete(Ut.current.keys().next().value)}return Y},[]),Uu=(0,le.useCallback)((E,V)=>{let Y=et.current.get(Oe);if(!Y||Ni(Y)!==Zr)return;fe(ne=>ne==="仍有未确认条目"?"":ne);let ae={...Y,version:Math.max(Y.version,V),lines:Y.lines.map(ne=>ne.inventory.recordId!==E.inventory.recordId||ne.inventory.building!==E.inventory.building||ne.inventory.specialty!==E.inventory.specialty?ne:ne.version>E.version?vu(ne,E):vu(E,ne))};et.current.set(Oe,ae),Ct.current===Oe&&(E.status==="confirmed"&&(kn.current=Date.now()+3e3),E.status==="draft"&&Y.lines.some(ne=>ne.inventory.recordId===E.inventory.recordId&&ne.stockFingerprint!==E.stockFingerprint)&&Bl(ne=>ne+1),de(ae))},[Oe,Zr]),So=(0,le.useCallback)((E,V)=>{let Y=`${E.scope}:${E.month}:${E.building}`,ae=et.current.get(Y);if(Y!==Oe||!ae||Ni(ae)!==Zr)return;let ne={...ae,lines:ae.lines.map(ie=>{var Ye;return ie.inventory.recordId===E.recordId&&!((Ye=ie.photos)!=null&&Ye.some(Ft=>Ft.id===V.id))?{...ie,photos:[...ie.photos||[],V]}:ie})};et.current.set(Y,ne),Ct.current===Y&&de(ne)},[Oe,Zr]),Fo=(0,le.useCallback)((E,V)=>ht(Y=>{let ae=new Set(Y);return V?ae.add(E):ae.delete(E),ae}),[]),$r=(0,le.useMemo)(()=>({filter:Re,search:st}),[Re,st]),Mt=(0,le.useDeferredValue)($r),qa=Mt!==$r,ar=(0,le.useMemo)(()=>[...(mr==null?void 0:mr.lines)||[],...(mr==null?void 0:mr.browseLines)||[]].filter(E=>C(E.inventory.specialty)),[mr,C]),Va=(0,le.useMemo)(()=>ar.filter(E=>E.status==="confirmed").length,[ar]),Pl=(0,le.useMemo)(()=>ar.filter(j0).length,[ar]),Ar=(0,le.useMemo)(()=>Ky(ar,Mt.filter,Mt.search),[ar,Mt]),Do=(0,le.useMemo)(()=>{if(u!=="review"||!mr)return[];let E=new Set(Ar);return mr.lines.filter(V=>V.status==="draft"&&E.has(V))},[u,mr,Ar]),or=u==="review"&&(((Ur=S==null?void 0:S.bulkTask)==null?void 0:Ur.status)==="queued"||((_o=S==null?void 0:S.bulkTask)==null?void 0:_o.status)==="running"||g instanceof sr&&!!g.readTask(`bulk:${Oe}`)),zl=(0,le.useMemo)(()=>{var Y;let E=(Y=S==null?void 0:S.latestBulk)==null?void 0:Y.recordIds;if(oe||!(E!=null&&E.length))return oe;let V=new Set(ar.map(ae=>ae.inventory.recordId));return E.every(ae=>V.has(ae))},[oe,S==null?void 0:S.latestBulk,ar]),Ao=Math.max(1,Math.ceil(Ar.length/y0)),tn=Math.min(qe,Ao),En=(0,le.useMemo)(()=>Wy(Ar),[Ar]),qi=(0,le.useMemo)(()=>Hy(En,tn,y0),[En,tn]),Vi=(S==null?void 0:S.lines.filter(E=>E.status==="confirmed").length)||0,Cn=E=>{let V=ut.current.get(E);return V||(V=fo(),ut.current.set(E,V)),V};async function qu(){if(!(!A||Ze.current||!nr)){Ze.current=!0,J("submitting"),Z("");try{let E=await EE({month:l,clientMutationId:Cn(`generate:${l}`)});if(ut.current.delete(`generate:${l}`),J("idle"),Ct.current!==Oe)return;w(E),Ee(!1),(E.status==="success"||E.status==="error"&&!E.retryAt)&&await fn(!0)}catch(E){if(Ct.current!==Oe){J("idle");return}Z(`生成请求未确认，请刷新状态或重试：${Zt(E)}`),J("error")}finally{Ze.current=!1}}}function Wi(E,V){if(Jt.current||pr!==l||!nr||!A||zt==="done")return;let Y=V?[...new Set([...ea,E])].filter(ne=>Mr.some(ie=>ie.building===ne)):ea.filter(ne=>ne!==E),ae=o.filter(ne=>Y.includes(ne));ta(ae),gt.current&&Dr(pr,gt.current.buildings)!==Dr(l,ae)&&(dn("ready"),Fr(""),yn(null))}async function Hi(){if(!nr||!A||l!==su()||Jt.current||zt==="submitting"||zt==="done"||!na||!U||U.month!==l)return;let E=o.filter(ne=>ea.includes(ne)&&Mr.some(ie=>ie.building===ne));if(!E.length)return;let V=Dr(l,E),Y=gt.current,ae=Y&&Dr(Y.month,Y.buildings)===V?Y:{month:l,buildings:E,clientMutationId:fo()};gt.current=ae,Jt.current=!0,dn("submitting"),Fr(""),yn(null);try{let ne=await SE(ae),ie=new Map(ne.results.map(Ye=>[Ye.building,Ye]));if(ie.size!==ne.results.length||E.some(Ye=>!ie.has(Ye)))throw new Error("返回的楼栋与本次选择不一致");if(!mt.current)return;gt.current=null,yn(ne.results),ta([]),dn("done")}catch(ne){if(!mt.current)return;let ie=CE(ne);Fr(ie?"请求超时，发送结果未确认。对相同楼栋重试会沿用本次请求编号。":`发送结果未确认或请求失败：${Zt(ne)}`),dn("error")}finally{Jt.current=!1}}let Tl=!!Mr.length&&Mr.every(E=>ea.includes(E.building)),Ll=o.filter(E=>ea.includes(E)),Qi=!!gt.current&&Dr(gt.current.month,gt.current.buildings)!==Dr(l,Ll),Bo=nr&&A&&l===su()&&na&&(U==null?void 0:U.month)===l&&Ll.length>0;async function rn(){if(!(!X||!S||Ze.current||Be.size)){if(Vi!==S.lines.length){Le("pending"),Et(""),se(1),fe("仍有未确认条目");return}Ze.current=!0,Fe("submitting"),fe("");try{let E=await _E({scope:u,month:l,building:O,expectedVersion:S.version,clientMutationId:Cn(`finish:${Oe}:${S.version}`)}),V={...S,...E};et.current.set(Oe,V),Ct.current===Oe&&(de(V),Fe("ready"))}catch(E){Ct.current===Oe&&(fe(Zt(E)),Fe("error"))}finally{Ze.current=!1}}}let St=Be.size>0||ue==="submitting"||z==="submitting",No=co(k,"export",(S==null?void 0:S.lines)||[]),Sn=!!(S&&S.month===l&&S.building===O&&S.scope===u&&S.lines.length&&o.includes(O)&&co(k,"read",S.lines)&&No);async function oa(){if(!Sn||!S||ke.current||St||ue==="loading")return;ke.current=!0,H(!0),M(null);let E=Oe;try{let[V,{downloadStocktakeExport:Y}]=await Promise.all([xE(l,O,u),my(()=>import("./part-v2-DUVcDiK2.js"),__vite__mapDeps([0,1,2]))]);if(!ye.current||Ct.current!==E)return;if(!V||V.month!==l||V.building!==O||V.scope!==u)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let ae=Y(V);M({error:!1,text:`已生成 ${O}${en}表格，共 ${ae} 条记录`})}catch(V){ye.current&&Ct.current===E&&M({error:!0,text:`导出失败：${Zt(V)}`})}finally{ke.current=!1,ye.current&&H(!1)}}let la=(re==null?void 0:re.month)===l&&(re.status==="queued"||re.status==="running"),Fn=(re==null?void 0:re.month)===l?re.buildings.filter(E=>E.status==="error")||[]:[],Il=(0,le.useMemo)(()=>{if(!S)return null;let E=S.createdAt;S.completedAt&&S.completedAt>E&&(E=S.completedAt);for(let V of[S.lines,S.browseLines??[]])for(let Y of V)Y.updatedAt>E&&(E=Y.updatedAt);return E},[S]);return(0,P.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,P.jsx)(bE,{title:en,updatedAt:Il?new Date(Il).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,P.jsxs)(Pe,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:St,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,P.jsx)(_2,{className:"h-4 w-4"}),"返回工作台"]})}),(0,P.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[k.stocktakeImpersonating&&(0,P.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"代登录 · 只读"}),v==="unverified-ledger"&&(0,P.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,P.jsxs)(Rv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,P.jsxs)(Ov,{className:"stocktake-command border-b border-blue-100",children:[(0,P.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map(E=>(0,P.jsx)(Pe,{variant:u===E?"secondary":"ghost","aria-current":u===E?"page":void 0,disabled:St,onClick:()=>{E!==u&&(de(null),Fe("loading"),d(E))},children:E==="sample"?"重点抽盘":"库存核盘"},E))}),(0,P.jsxs)("div",{className:"stocktake-title",children:[(0,P.jsxs)("div",{className:"stocktake-title-left",children:[(0,P.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,P.jsx)(mf,{className:"h-5 w-5 text-blue-600"}),en,"清单"]}),!!ar.length&&Va===ar.length&&(0,P.jsx)(Bi,{variant:"secondary",children:"已完成"})]}),(0,P.jsxs)("div",{className:"stocktake-command-actions",children:[(0,P.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["专业",(0,P.jsxs)("select",{"aria-label":"盘点专业",value:N,disabled:St,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:E=>{L(E.target.value),se(1)},children:[!!y.length&&(0,P.jsxs)("option",{value:"own",children:["本专业（",y.join("、"),"）及未填专业"]}),(0,P.jsx)("option",{value:"all",children:"全部专业"}),Pi.map(E=>(0,P.jsx)("option",{value:E,children:E},E)),(0,P.jsx)("option",{value:"unassigned",children:"未填专业"})]})]}),No&&(0,P.jsxs)(Pe,{variant:"outline",size:"sm",disabled:!Sn||be||St||ue==="loading",onClick:()=>void oa(),title:"导出当前楼栋有导出权限的全部记录",children:[be?(0,P.jsx)(Ra,{className:"h-4 w-4 animate-spin"}):(0,P.jsx)(M2,{className:"h-4 w-4"}),be?"导出中…":`导出${O}${y.length?"本专业":"全部"}记录`]}),(0,P.jsx)(VE,{label:"盘点月份",month:l,disabled:St,onChange:E=>{i(E),se(1),Le("all")}}),(0,P.jsxs)(Pe,{variant:"outline",size:"sm",disabled:St||ue==="loading",onClick:()=>{Sr(E=>E+1),kt&&(Nl.current=hr,Bl(E=>E+1)),fn(!0)},"aria-label":"刷新盘点状态",children:[(0,P.jsx)(J2,{className:"h-4 w-4"}),"刷新"]}),nr&&A&&(0,P.jsxs)(Pe,{size:"sm",disabled:St||la||ue==="loading",onClick:()=>void qu(),children:[(0,P.jsx)(H2,{className:"h-4 w-4"}),z==="submitting"?"提交中…":la?"生成中":"生成本月清单"]}),nr&&A&&(0,P.jsxs)(Pe,{size:"sm",variant:"outline",disabled:St||ue==="loading",onClick:()=>{Zn(l),ta([]),dn("ready"),Fr(""),yn(null),Eo(!0)},children:[(0,P.jsx)(R2,{className:"h-4 w-4"}),"发送盘点通知"]})]})]}),(0,P.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:o.map(E=>{var Xt;let V=et.current.get(`${u}:${l}:${E}`),Y=(U==null?void 0:U.month)===l?U.buildings.find(Br=>Br.building===E):null,ae=u==="review"?Y==null?void 0:Y.review:Y,ne=V&&[...V.lines,...V.browseLines||[]].filter(Br=>C(Br.inventory.specialty)),ie=(Xt=ae==null?void 0:ae.professionCounts)==null?void 0:Xt.filter(Br=>C(Br.specialty)),Ye=(ne==null?void 0:ne.length)??(ie==null?void 0:ie.reduce((Br,Wa)=>Br+Wa.total,0))??(N==="all"?ae==null?void 0:ae.total:void 0),Ft=(ne==null?void 0:ne.filter(Br=>Br.status==="confirmed").length)??(ie==null?void 0:ie.reduce((Br,Wa)=>Br+Wa.confirmed,0))??(ae==null?void 0:ae.confirmed)??0;return(0,P.jsxs)(Pe,{disabled:St,"aria-pressed":E===O,variant:"ghost",onClick:()=>{h(E),se(1),Le("all")},children:[E,(0,P.jsx)("span",{children:(ae==null?void 0:ae.status)==="not_started"&&!V?"未生成":Ye===void 0?"—":`${Ft}/${Ye}`})]},E)})})]}),(z==="submitting"||la||Fn.length>0||G||(re==null?void 0:re.month)===l&&re.status==="success")&&(0,P.jsxs)("div",{className:`stocktake-generation ${Fn.length||G?"stocktake-generation-error":""}`,role:Fn.length||G?"alert":"status",children:[z==="submitting"?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ra,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):G?(0,P.jsx)("span",{children:G}):la?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ra,{className:`h-4 w-4 ${ee?"":"animate-spin"}`}),(0,P.jsx)("span",{children:ee?"后台仍在生成，可离开页面":`正在生成 · ${(re==null?void 0:re.buildings.filter(E=>E.status==="done").length)||0}/${(re==null?void 0:re.buildings.length)||0} 栋`})]}):Fn.length?(0,P.jsxs)("span",{children:[Uy(Fn),re!=null&&re.retryAt?" · 将自动重试":""]}):(0,P.jsx)("span",{children:"本月清单已生成"}),ee&&(0,P.jsx)(Pe,{size:"sm",variant:"outline",onClick:()=>void fn(!0),children:"查看进度"})]}),Q&&(0,P.jsx)("div",{className:Q.error?"stocktake-error":"stocktake-generation",role:Q.error?"alert":"status",children:Q.text}),te&&(0,P.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,P.jsx)("span",{children:te}),(0,P.jsx)(Pe,{size:"sm",variant:"outline",disabled:St,onClick:()=>void fn(!0),children:"重新加载"})]}),ue==="loading"&&(0,P.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,P.jsx)(Ra,{className:"animate-spin"}),"加载中"]}),ue!=="loading"&&!S&&ue!=="error"&&(0,P.jsxs)("div",{className:"stocktake-empty",children:[(0,P.jsx)(mf,{className:"h-7 w-7 text-slate-300"}),(0,P.jsxs)("span",{children:[O," ·"," ",la?"清单生成中":nr?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),S&&S.scope===u&&S.month===l&&S.building===O&&(0,P.jsxs)("section",{"aria-busy":qa,className:"stocktake-list",children:[S.bulkTask&&(0,P.jsx)("div",{className:"stocktake-generation",role:S.bulkTask.status==="error"?"alert":"status",children:S.bulkTask.status==="error"?S.bulkTask.error:"批量确认处理中，草稿已保留"}),!$&&(Ia||wn>0)&&(0,P.jsxs)("div",{className:"stocktake-generation",role:Ia||Ae!=null&&Ae.error?"alert":"status",children:[(0,P.jsx)("span",{children:(Ae==null?void 0:Ae.workerEnabled)===!1?"飞书结果同步未启用":Ia||(Ae!=null&&Ae.error?`飞书同步失败 ${Ae.error} 项 · ${Ae.message}`:Ae&&Ae.pending+Ae.syncing>0?`飞书同步中 · 已同步 ${Ae.success}/${wn}`:"飞书已同步")}),Ce&&(Ae==null?void 0:Ae.workerEnabled)!==!1&&!!(Ae!=null&&Ae.error)&&(0,P.jsx)(Pe,{size:"sm",variant:"outline",disabled:Ui||!Ce,onClick:()=>void xn(),children:Ui?"提交中…":"重试同步"}),Ia&&!(Ae!=null&&Ae.error)&&(0,P.jsx)(Pe,{size:"sm",variant:"outline",onClick:()=>Sr(E=>E+1),children:"重新查询同步状态"})]}),(0,P.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,P.jsxs)("div",{className:"stocktake-list-title",children:[O,en,"清单",(0,P.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,P.jsx)("b",{children:Va})," / ",ar.length]}),(0,P.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,P.jsx)("b",{children:ar.length-Va})]}),(0,P.jsxs)("span",{className:`stocktake-progress ${Pl?"stocktake-difference":""}`,children:["差异 ",(0,P.jsx)("b",{children:Pl})]}),qa&&(0,P.jsx)(Ra,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,P.jsxs)("div",{className:"stocktake-toolbar",children:[(0,P.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([E,V])=>(0,P.jsx)(Pe,{size:"sm",variant:Re===E?"secondary":"ghost","aria-pressed":Re===E,onClick:()=>{Le(E),se(1)},children:V},E))}),u==="review"&&X&&nr&&(or||S.status==="open"&&(oe||Do.length>0))&&(0,P.jsx)(Pe,{size:"sm",disabled:St||ue==="loading"||qa||!or&&!Do.length,onClick:()=>Al(Do),children:or?"查看处理结果":y.length?"一键确认本专业":"一键确认"}),u==="review"&&xe&&zl&&nr&&((Dn=S.latestBulk)==null?void 0:Dn.status)==="confirmed"&&(0,P.jsx)(Pe,{size:"sm",variant:"outline",disabled:St,onClick:()=>wo(!0),children:"一键撤销"}),(0,P.jsxs)("div",{className:"stocktake-search",children:[(0,P.jsx)(Z2,{"aria-hidden":"true"}),(0,P.jsx)(kl,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位等",title:"可按名称、类别号、规格、品牌、库位、专业、确认人或工号组合搜索，关键词用空格分隔",value:st,onChange:E=>{Et(E.target.value),se(1)}})]})]}),(Re!=="all"||st.trim())&&(0,P.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,P.jsx)("span",{role:"status",children:qa?"筛选中…":`筛选结果 ${Ar.length} / ${ar.length} 项`}),(0,P.jsx)(Pe,{size:"sm",variant:"ghost",onClick:()=>{Et(""),Le("all"),se(1)},children:"清除搜索和状态筛选"})]})]}),S.shortfall>0&&(0,P.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",S.shortfall," 项，近期已盘条目未重复抽取。"]}),nr&&S.status!=="completed"&&vo(k,"update")&&(0,P.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(vt==null?void 0:vt.unavailable)&&(0,P.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"台账暂未更新，显示最近可用的数量。"}),!(vt!=null&&vt.unavailable)&&!!((nn=vt==null?void 0:vt.value)!=null&&nn.unavailable)&&(0,P.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[vt.value.unavailable," 项待核对",Object.entries(vt.value.reasons||{}).map(([E,V])=>` · ${E} ${V} 项`)]}),(0,P.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,P.jsx)("span",{children:"物品 / 类别号"}),(0,P.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,P.jsx)("span",{children:"来源"}),(0,P.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,P.jsx)("span",{children:"实盘数量"}),(0,P.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,P.jsx)("span",{children:"确认人"}),(0,P.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),qi.map(E=>(0,P.jsxs)("section",{"aria-label":`${E.name}盘点分组`,children:[(0,P.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,P.jsx)("span",{children:E.name}),(0,P.jsxs)("small",{children:["已盘 ",E.confirmed," / ",E.total]})]}),E.lines.map(V=>{var ae,ne;let Y=aa.get(V.inventory.recordId);return(0,P.jsx)(qE,{line:V,inventoryIssue:V.status==="draft"?(ne=(ae=vt==null?void 0:vt.value)==null?void 0:ae.issues)==null?void 0:ne[V.inventory.recordId]:void 0,scope:u,month:l,syncState:(Y==null?void 0:Y[1])===V.version?Y[2]:void 0,syncWorkerEnabled:(Ae==null?void 0:Ae.workerEnabled)!==!1&&!$,readOnly:!nr||S.status==="completed"||!!(S.bulkTask&&["queued","running"].includes(S.bulkTask.status))||ue==="submitting",searchPeople:Ol,onSaved:Uu,onPhotoSaved:So,onBusy:Fo,drafts:g},`${u}:${S.month}:${S.building}:${V.inventory.recordId}:${V.inventory.unit}:${V.lastUndoneAt||""}`)})]},E.name)),!Ar.length&&(0,P.jsx)("div",{className:"stocktake-empty",children:S.lines.length||(jo=S.browseLines)!=null&&jo.length?"当前筛选下没有匹配条目":"本楼本月无盘点条目"}),(0,P.jsxs)("div",{className:"stocktake-footer",children:[(0,P.jsxs)("span",{children:["第 ",tn," / ",Ao," 页 · 共 ",Ar.length," 项"]}),(0,P.jsxs)("div",{children:[(0,P.jsx)(Pe,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:tn<=1||St,onClick:()=>se(tn-1),children:(0,P.jsx)(Nv,{})}),(0,P.jsx)(Pe,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:tn>=Ao||St,onClick:()=>se(tn+1),children:(0,P.jsx)(_v,{})}),X&&oe&&(0,P.jsx)(Pe,{disabled:!nr||St||S.status==="completed",onClick:()=>void rn(),children:S.status==="completed"?"已完成":ue==="submitting"?"保存中…":y.length?"完成本专业盘点":"完成本楼盘点"})]})]})]})]})]}),u==="review"&&(S==null?void 0:S.scope)===u&&S.month===l&&S.building===O&&(0,P.jsx)(WE,{open:Pt!==null,onOpenChange:E=>{E||Al(null)},sheet:mr||S,pending:Pt??[],currentMatches:Do,profession:N,search:Mt.search.trim(),drafts:g,searchPeople:Ol,onSubmitting:E=>{Ct.current===Oe&&Fe(E?"submitting":"ready")},onAccepted:E=>{let V={...S,bulkTask:E};et.current.set(Oe,V),Ct.current===Oe&&de(V)},onSaved:E=>{let V={...E,browseLines:E.browseLines??S.browseLines,browseStatus:E.browseStatus??S.browseStatus};et.current.set(Oe,V),Ct.current===Oe&&(kn.current=Date.now()+3e3,de(V),fe(""))}},Oe),Ua&&nr&&A&&(0,P.jsx)(Lu,{open:!0,onOpenChange:E=>{!E&&!Jt.current&&Eo(!1)},children:(0,P.jsxs)(Iu,{className:"max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white",children:[(0,P.jsx)(Mu,{className:"break-words",children:"发送盘点通知"}),(0,P.jsxs)($u,{className:"text-sm text-slate-600",children:["选择 ",pr," 的已授权楼栋，向所选楼栋的",(0,P.jsx)("strong",{children:"库房责任人"}),"发送盘点通知。"]}),na?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsxs)("div",{className:"flex flex-wrap items-center justify-between gap-2 text-sm",children:[(0,P.jsxs)("label",{className:"flex items-center gap-2",children:[(0,P.jsx)("input",{type:"checkbox",checked:Tl,disabled:!Mr.length||zt==="submitting"||zt==="done",onChange:E=>{if(Jt.current||zt==="done")return;let V=E.target.checked?Mr.map(ae=>ae.building):[],Y=o.filter(ae=>V.includes(ae));ta(Y),Qi&&(dn("ready"),Fr(""),yn(null))}}),"全选可通知楼栋"]}),(0,P.jsxs)("span",{role:"status",children:["已选 ",Ll.length," 栋"]})]}),(0,P.jsx)("div",{className:"max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100",children:Rl.map(E=>{let V=E.status==="open"?"未完成":E.status==="completed"?"两项均已完成":E.status==="missing"?"尚未生成完整清单":"正在读取盘点状态";return(0,P.jsxs)("div",{className:"flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0",children:[(0,P.jsx)("input",{type:"checkbox","aria-label":`选择${E.building}`,checked:ea.includes(E.building),disabled:E.disabled||zt==="submitting"||zt==="done",onChange:Y=>Wi(E.building,Y.target.checked)}),(0,P.jsxs)("span",{className:"min-w-0 flex-1 break-words text-sm",children:[(0,P.jsx)("strong",{className:"mr-2",children:E.building}),(0,P.jsxs)("span",{className:"text-slate-600",children:[V,E.progress?` · ${E.progress}`:""]})]})]},E.building)})}),zt==="done"&&_l&&(0,P.jsxs)("div",{role:"status",className:"rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm",children:[(0,P.jsx)("p",{className:"mb-2 font-medium",children:"本次实际发送结果（按楼栋）"}),(0,P.jsx)("ul",{className:"space-y-1",children:_l.map(E=>(0,P.jsxs)("li",{className:"break-words",children:[(0,P.jsx)("strong",{children:E.building}),"：",KE(E)]},E.building))})]}),ra&&(0,P.jsx)("p",{role:"alert",className:"break-words text-sm text-red-600",children:ra})]}):(0,P.jsx)("div",{role:"status",className:"flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm",children:ra?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)("span",{role:"alert",className:"break-words",children:ra}),(0,P.jsx)(Pe,{size:"sm",variant:"outline",onClick:()=>{if((U==null?void 0:U.month)!==pr)return;Fr(""),Co("");let E=pr;iu(E).then(V=>{!mt.current||pr!==E||(Ke.current.set(E,V),I(V),Co(E))}).catch(V=>{mt.current&&pr===E&&Fr(`盘点范围读取失败，请重试：${Zt(V)}`)})},children:"重试读取"})]}):(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ra,{className:"h-4 w-4 animate-spin"}),"正在读取楼栋盘点范围…"]})}),(0,P.jsxs)(Lf,{className:"flex flex-wrap gap-2",children:[(0,P.jsx)(Pe,{variant:"outline",disabled:zt==="submitting",onClick:()=>Eo(!1),children:zt==="done"?"关闭":"取消"}),zt!=="done"&&(0,P.jsx)(Pe,{disabled:!Bo||zt==="submitting"||St,onClick:()=>void Hi(),children:zt==="submitting"?"发送中…":zt==="error"&&gt.current&&!Qi?"使用相同楼栋重试":"发送通知"})]})]})}),u==="review"&&(S==null?void 0:S.scope)===u&&S.month===l&&S.building===O&&(0,P.jsx)(HE,{open:Mi,onOpenChange:wo,sheet:S,onSubmitting:E=>{Ct.current===Oe&&Fe(E?"submitting":"ready")},onSaved:E=>{let V={...E,browseLines:E.browseLines??S.browseLines,browseStatus:E.browseStatus??S.browseStatus},Y=new Set(S.lines.filter(ae=>ae.status==="confirmed").map(ae=>ae.inventory.recordId));V.lines.filter(ae=>ae.status==="draft"&&Y.has(ae.inventory.recordId)).forEach(ae=>g.delete(`review:${l}:${O}:${ae.inventory.recordId}`)),et.current.set(Oe,V),Ct.current===Oe&&(de(V),fe(""))}},`undo:${Oe}`)]})}var XE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`,ft=ce(yt(),1);function GE(r,o){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(f=>!R0.includes(f)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let i=[...new Set(r.allowedBuildings)];if(!vo(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!i.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:u,readOnlyReason:d}=r;return{principal:{...l,stocktakeReadOnly:o||u!=="active"&&u!=="fixture"||d==="unverified-ledger",stocktakeImpersonating:o},allowedBuildings:i,mode:u,readOnlyReason:d,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:u==="readonly"&&r.canImportHistory===!0}}function YE({canImport:r,reload:o}){let[l,i]=(0,er.useState)(null),[u,d]=(0,er.useState)(""),[f,h]=(0,er.useState)(!1),b=(0,er.useRef)(null);(0,er.useEffect)(()=>()=>{var v;return(v=b.current)==null?void 0:v.abort()},[]);async function g(){var k;if(!r||!l||b.current)return;let v=new AbortController;b.current=v,h(!0),d("");try{await Gr.post("/api/inventory-management/stocktake/history-snapshot",l,{headers:{"Content-Type":"application/octet-stream"},signal:v.signal,timeout:9e4}),v.signal.aborted||await o(!0)}catch(y){if(v.signal.aborted)return;let N=y==null?void 0:y.response,L=(k=N==null?void 0:N.data)==null?void 0:k.message;d(typeof L=="string"&&L?L:"未能确认上传结果，请刷新状态后重试"),(N==null?void 0:N.status)===403&&await o()}finally{b.current=null,v.signal.aborted||h(!1)}}return(0,ft.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,ft.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,ft.jsxs)(ft.Fragment,{children:[(0,ft.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,ft.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,ft.jsx)(kl,{type:"file",accept:".json,application/json",disabled:f,onChange:v=>{var k;i(((k=v.currentTarget.files)==null?void 0:k[0])??null),d("")}})]}),(0,ft.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,ft.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),u&&(0,ft.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:u}),(0,ft.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,ft.jsx)(Pe,{type:"button",size:"sm",disabled:!l||f,onClick:g,children:f?"正在上传…":"上传历史快照"}),(0,ft.jsx)(Pe,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void o(),children:"刷新状态"})]})]})}function ZE({options:r,session:o}){let[l,i]=(0,er.useState)(r.readUrl);(0,er.useEffect)(()=>{let C=()=>i(r.readUrl());return window.addEventListener("popstate",C),()=>window.removeEventListener("popstate",C)},[r]);let u=(0,er.useMemo)(()=>new URL(l,window.location.origin),[l]),d=u.searchParams.get("scope"),f=d==="review"?"review":"sample",h=u.searchParams.get("month"),b=B0(h),g=u.searchParams.get("building"),v=g&&o.allowedBuildings.includes(g)?g:o.allowedBuildings[0],k=u.searchParams.get("filter"),[y]=(0,er.useState)(()=>new sr(o.principal,o.principal.stocktakeReadOnly?null:void 0));(0,er.useEffect)(()=>{function C($){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...y.values()].some(A=>A.dirty)&&($.preventDefault(),$.returnValue="")}return window.addEventListener("beforeunload",C),()=>window.removeEventListener("beforeunload",C)},[y]);function N(C,$=!1){let A=new URL(r.readUrl(),window.location.origin);A.searchParams.set("scope",f==="sample"?"focus":"review"),A.searchParams.set("month",b),A.searchParams.set("building",v),A.searchParams.delete("filter");for(let[O,U]of Object.entries(C))A.searchParams.set(O,U);r.navigate("/stocktake?"+A.searchParams.toString(),$),i(r.readUrl())}let L=g!==null&&!o.allowedBuildings.includes(g)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==b?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return L?(0,ft.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,ft.jsx)("p",{role:"alert",children:L}),(0,ft.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>N({},!0),children:["打开",b," · ",v,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,ft.jsx)(Cf.Provider,{value:o.principal,children:(0,ft.jsx)(JE,{month:b,scope:f,initialBuilding:v,initialFilter:k,allowedBuildings:o.allowedBuildings,drafts:y,onBack:r.onBack,readOnlyReason:o.readOnlyReason,onBuildingChange:C=>N({building:C}),onMonthChange:C=>N({month:C}),onScopeChange:C=>N({scope:C==="sample"?"focus":"review"})})})}function e7({options:r}){let o=!!r.impersonationId,[l,i]=(0,er.useState)(null),[u,d]=(0,er.useState)(""),f=(0,er.useRef)(null),h=(0,er.useCallback)(async(g=!1)=>{var k,y;(k=f.current)==null||k.abort();let v=new AbortController;f.current=v,g&&i(null);try{let{data:N}=await Gr.get("/api/inventory-management/stocktake/session",{signal:v.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(v.signal.aborted)return;let L=GE(N,o);i(L),d("")}catch(N){if(v.signal.aborted)return;i(null);let L=(y=N==null?void 0:N.response)==null?void 0:y.status;d(L===401?"请先登录灯塔":L===403?"当前账号没有库存盘点权限":L===409?"页面登录身份已变化，请刷新后重试":N instanceof Error&&!L&&!("isAxiosError"in N)?N.message:"盘点身份读取失败，请重试")}},[o]);if((0,er.useEffect)(()=>{h(!0);let g=()=>{document.visibilityState!=="hidden"&&h()},v=k=>{var y;(y=f.current)==null||y.abort(),i(null),d(k.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",g),window.addEventListener("pageshow",g),document.addEventListener("visibilitychange",g),window.addEventListener("lighthouse-stocktake-access",v),()=>{var k;(k=f.current)==null||k.abort(),window.removeEventListener("focus",g),window.removeEventListener("pageshow",g),document.removeEventListener("visibilitychange",g),window.removeEventListener("lighthouse-stocktake-access",v)}},[h]),(0,er.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let g=window.setTimeout(()=>void h(),1200);return()=>window.clearTimeout(g)},[l,h]),!l)return(0,ft.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:u?"alert":"status",children:[u||"正在核对盘点权限…"," ",u&&(0,ft.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void h(!0),children:"重新读取"})]});let b=jE(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,ft.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,ft.jsx)(YE,{canImport:l.canImportHistory===!0,reload:h},b+l.canImportHistory):(0,ft.jsx)(ZE,{options:r,session:l},b)}function t7(r,o){let l=document.createElement("style");l.textContent=XE;let i=document.createElement("div");i.className="lh-stocktake";let u=document.createElement("div");u.className="lh-stocktake",r.append(l,i),document.body.append(u);let d=Gr.interceptors.request.use(h=>(h.headers.set("X-Clipflow-Impersonation",o.impersonationId||""),h)),f=(0,rw.createRoot)(i);return f.render((0,ft.jsx)(Sf.Provider,{value:u,children:(0,ft.jsx)(e7,{options:o})})),()=>{f.unmount(),Gr.interceptors.request.eject(d),u.remove(),l.remove(),i.remove()}}/*! Bundled license information:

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
*/const x7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:t7},Symbol.toStringTag,{value:"Module"}));export{ce as I,n7 as O,Wy as d,x7 as s,bn as x};
