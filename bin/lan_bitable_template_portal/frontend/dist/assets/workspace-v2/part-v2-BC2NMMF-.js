const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-kJFa0fqy.js","part-v2-7Zr1ZI9_.js","res-v2-C_i1CszZ.css"])))=>i.map(i=>d[i]);
import{bn as hk}from"./part-v2-7Zr1ZI9_.js";var mk=Object.create,su=Object.defineProperty,gk=Object.getOwnPropertyDescriptor,vk=Object.getOwnPropertyNames,bk=Object.getPrototypeOf,yk=Object.prototype.hasOwnProperty,kk=(r,o,l)=>o in r?su(r,o,{enumerable:!0,configurable:!0,writable:!0,value:l}):r[o]=l,XE=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(o,l)=>(typeof require<"u"?require:o)[l]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),on=(r,o)=>()=>(o||r((o={exports:{}}).exports,o),o.exports),wk=(r,o)=>{for(var l in o)su(r,l,{get:o[l],enumerable:!0})},xk=(r,o,l,s)=>{if(o&&typeof o=="object"||typeof o=="function")for(let u of vk(o))!yk.call(r,u)&&u!==l&&su(r,u,{get:()=>o[u],enumerable:!(s=gk(o,u))||s.enumerable});return r},oe=(r,o,l)=>(l=r!=null?mk(bk(r)):{},xk(o||!r||!r.__esModule?su(l,"default",{value:r,enumerable:!0}):l,r)),pa=(r,o,l)=>kk(r,typeof o!="symbol"?o+"":o,l);function Ek(r){var u;let o=r.trim().replace(/\s+/g," ");if(!o)return"未配置库房";let l=o.split(/\s*[·|｜]\s*/)[0];if(l!==o)return l;let s=o.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return s?s[1]:((u=o.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:u[1])||o}var Sk=["A楼","B楼","C楼","D楼","E楼","H楼"],uu=["A楼","B楼","C楼","D楼","E楼","H楼","110站"];function m0(r){return r==="building_admin"||r==="professional_engineer"?uu:r==="inventory_admin"||r==="purchase_applicant"?Sk:null}function Ck(r,o,l){let s=m0(r);return s?s.includes(o)?l===void 0?!0:Array.isArray(l)&&l.length>0&&l.length<=s.length&&l[0]===o&&new Set(l).size===l.length&&l.every(u=>s.includes(u)):!1:l===void 0&&o===null}var Fk=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],g0="/risk-inspection-dashboard/cross",Dk=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:g0,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],Ys="/exhaust-valve-map",Wd=Dk.map(r=>r.path),ig=new Set([...Wd,Ys]);function Vd(r){return Array.isArray(r)&&r.length<=ig.size&&r.every(o=>typeof o=="string"&&ig.has(o))&&new Set(r).size===r.length}function Ak(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var Bk="/purchase-inventory-management";function _k(r){return r==="/purchase-inventory-management/apply/new"}var Nk=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),sg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),Rk="/monthly-schedule",v0=[Rk,"/today-operations-panorama",g0],Ok="/construction-management",$o="/contract-management",ug="/inventory-management",cg="/operations-tools-management";function b0(r,o){let l=Ak(o);if(l===Ys||l.startsWith(Ys+"/"))return!1;if(r==="site_member")return v0.some(d=>l===d||l.startsWith(`${d}/`))||b0("guest",o);if(r==="admin")return!0;if(r==="guest"&&l.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>l===d||l.startsWith(`${d}/`))||l==="/system-configuration"||l.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return sg.has(l)||[...Nk].some(d=>l===d||l.startsWith(`${d}/`));if(l===Ok)return r!=="guest";let s=sg.has(l),u=l===Bk||_k(l);return r==="editor"?!(l===$o||l.startsWith(`${$o}/`)):r==="inventory_admin"?s||l===ug||l===cg:r==="building_admin"?s||l===ug||l===cg||l==="/equipment-ledger-management"||l==="/equipment-lifecycle-dashboard"||u||l==="/training-certification-management"||l==="/risk-inspection-dashboard"||l==="/quality-assessment"||l==="/monthly-alarm-overview":r==="purchase_admin"?s||u||l===$o||l.startsWith(`${$o}/`):r==="purchase_applicant"?s||u:r==="duty_editor"?s:r==="supply_chain_admin"?s||u||l===$o||l.startsWith(`${$o}/`):s}function y0(r,o){return r==="site_member"&&(o==null?void 0:o.site_member)===void 0?[...new Set([...y0("guest",o),...v0])]:r==="admin"?[...Wd]:((o==null?void 0:o[r])??Wd.filter(l=>b0(r,l))).filter(l=>l!==Ys)}var Uo=["read","export","refresh"],Tr=["read","create","update","delete","export","refresh"],rf=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:Tr},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[...Tr,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[...Tr,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[...Tr,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:Uo},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...Uo,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:Uo},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:Uo},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:Uo},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[...Tr,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[...Tr,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[...Tr,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:Uo},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[...Tr,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:Tr},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:Tr},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:Tr},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[...Tr,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function ka(r){return rf.find(o=>o.id===r)}function Hd(r,o){return r===null||Array.isArray(r)&&r.length>0&&r.length<=o.length&&r.every(l=>typeof l=="string"&&o.includes(l))&&new Set(r).size===r.length}function cu(r){if(!Array.isArray(r)||r.length>100)return!1;let o=new Set;return r.every(l=>{if(!l||typeof l!="object"||Array.isArray(l)||Object.keys(l).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof l.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(l.id)||o.has(l.id)||!["allow","deny"].includes(l.effect))return!1;o.add(l.id);let s=rf.find(u=>u.id===l.module);return!!s&&Array.isArray(l.actions)&&l.actions.length>0&&l.actions.length<=s.actions.length&&l.actions.every(u=>typeof u=="string"&&s.actions.includes(u))&&new Set(l.actions).size===l.actions.length&&Hd(l.buildings,uu)&&Hd(l.specialties,hi)&&(s.scoped||l.buildings===null&&l.specialties===null)})}function wa(r){let o=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(l=>typeof l=="string"?l.trim().replace(/^([abcdeh])楼$/i,(s,u)=>`${u.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return o.length&&o.every(l=>uu.includes(l))?[...new Set(o)]:[]}function Ja(r){let o=x0(r),l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return o.length&&o.length===l.length?o:[]}function Xo(r,o){if(r.module!==o.module||!r.actions.includes(o.action))return!1;let l=wa(o.building),s=Ja(o.specialty);return(r.buildings===null||l.length>0&&l.every(u=>r.buildings.includes(u)))&&(r.specialties===null||s.length>0&&s.every(u=>r.specialties.includes(u)))}function nf(r,o){if(r.effect!=="deny"||r.module!==o.module||!r.actions.includes(o.action))return!1;let l=wa(o.building),s=Ja(o.specialty);return(r.buildings===null||!l.length||l.some(u=>r.buildings.includes(u)))&&(r.specialties===null||!s.length||s.some(u=>r.specialties.includes(u)))}function ci(r,o){if(r.role==="admin")return!0;if(o.module==="file_publication_table")return!1;if(o.module==="file_publication")return o.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(o.module==="organization_profile")return r.role==="editor";if(o.module==="personnel_time_insights")return!1;if(o.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(o.module==="change_requests")return o.action==="create"&&r.role!=="site_member";if(o.module==="personality"&&o.action==="create")return r.role!=="site_member";if(o.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(o.module==="change_management"&&o.action==="delete")return["editor","duty_editor"].includes(r.role);if(o.module==="personnel_schedule")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="non_duty_schedule")return r.role==="editor"||o.action==="read"&&r.role==="site_member";if(o.module==="schedule_diagnostics")return r.role==="editor";if(o.module==="attendance")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="schedule_assignments"&&o.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let l=ka(o.module);if(!l)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(o.module))return o.action==="read"?y0(r.role).includes(l.page):o.action==="create"&&["leave_requests","overtime_requests"].includes(o.module)?!0:o.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&o.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(o.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!l.scoped)return!0;let u=Ja(o.specialty);if(!u.length||!u.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=wa(o.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let s=["purchase","inventory","stocktake","contracts","tools"].includes(o.module);if(r.role==="editor")return o.module!=="contracts"&&(o.module==="purchase"&&o.action==="delete"||!["delete","approve","order"].includes(o.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return s;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(o.action))return!1;let u=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=wa(o.building);return u.includes(o.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function jk(r,o){return af(r,o,!1)}function Pk(r){let o=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),l=(o.personalRules===void 0||cu(o.personalRules))&&(!o.effectiveAuthorization||of(o.effectiveAuthorization,o.role==="admin"));return s=>l?af(o,s,!0):{allowed:!1,source:"none"}}function af(r,o,l){let s=rf.find(v=>v.id===o.module);if(!s||!s.actions.includes(o.action)||!l&&r.personalRules!==void 0&&!cu(r.personalRules))return{allowed:!1,source:"none"};if(o.module==="inventory"&&o.action==="borrow"){let v=r.effectiveAuthorization;if(v&&!l&&!of(v,r.role==="admin"))return{allowed:!1,source:"none"};let m=(v?[...v.overrides.rules,...v.baseline.rules,...(v.baseline.grantSnapshots||[]).flatMap(B=>[...B.baseline.rules,...B.overrides.rules,...(B.overrideLayers||[]).flatMap(I=>I.rules)])]:r.personalRules||[]).filter(B=>B.module==="inventory"&&B.actions.includes("borrow")),y=wa(o.building),k=Ja(o.specialty);if(m.length&&y.length&&k.length&&y.length*k.length>1){let B=y.flatMap(I=>k.map(w=>af(r,{...o,building:I,specialty:w},!0)));return B.find(I=>!I.allowed)||B[0]}m.some(B=>Xo(B,o)||nf(B,o))||(o={...o,action:"create"})}if(r.effectiveAuthorization)return zk(r,o,l);let u=r.personalRules||[],d=u.filter(v=>Xo(v,o)),f=wa(o.building),h=Ja(o.specialty);if(s.scoped&&u.some(v=>v.module===o.module&&v.actions.includes(o.action)&&(v.buildings!==null&&!f.length||v.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let b=s.scoped&&f.length&&h.length?f.flatMap(v=>h.map(m=>({...o,building:v,specialty:m}))):[o];return b.some(v=>u.some(m=>m.effect==="deny"&&Xo(m,v)))?{allowed:!1,source:"deny"}:b.every(v=>ci(r,v)||u.some(m=>m.effect==="allow"&&Xo(m,v)))?{allowed:!0,source:d.some(v=>v.effect==="allow")||!ci(r,o)?"allow":"role"}:{allowed:!1,source:"none"}}function zk(r,o,l=!1){let s=r.effectiveAuthorization,u=ka(o.module);if(!l&&!of(s,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=wa(o.building),f=Ja(o.specialty),h=s.baseline.grantSnapshots||[],b=(u.scoped&&d.length&&f.length?d.flatMap(v=>f.map(m=>({...o,building:v,specialty:m}))):[o]).map(v=>{let m=fg(s.overrides,v,r,s.baseline);if(m)return m;let y=[pg(s.baseline,r,v),...h.map(k=>{let B={...r,purchaseBuilding:k.scope.building,buildings:k.scope.buildings,specialties:k.scope.specialties};for(let I of[...k.overrideLayers||[]].reverse().concat([k.overrides])){let w=fg(I,v,B,k.baseline);if(w)return w}return pg(k.baseline,B,v)})];return y.find(k=>k.allowed)||y.find(k=>k.source==="deny")||{allowed:!1,source:"none"}});return b.some(v=>!v.allowed)?{allowed:!1,source:b.some(v=>v.source==="deny")?"deny":"none"}:{allowed:!0,source:b.some(v=>v.source==="allow")?"allow":"role"}}function dg(r,o){return!!r&&cu(r.rules)&&Vd(r.pages)&&(r.nativeRole===null||Fk.includes(r.nativeRole))&&(o||r.nativeRole!=="admin")}function Ed(r){return!!r&&cu(r.rules)&&Vd(r.allowPages)&&Vd(r.denyPages)}function of(r,o=!1){if(!r||!["follow","independent"].includes(r.mode)||!dg(r.baseline,o)||!Ed(r.overrides))return!1;let l=r.baseline.grantSnapshots;return l===void 0||Array.isArray(l)&&l.length<=8&&l.every(s=>{var u;return!!s&&dg(s.baseline,o)&&!("grantSnapshots"in s.baseline)&&Ed(s.overrides)&&(s.overrideLayers===void 0||Array.isArray(s.overrideLayers)&&s.overrideLayers.length<=8&&s.overrideLayers.every(Ed))&&!!s.scope&&Ck(s.baseline.nativeRole||"guest",s.scope.building,s.scope.buildings)&&(s.scope.specialties===void 0||Hd(s.scope.specialties,hi))&&(!["professional_admin","professional_engineer"].includes(s.baseline.nativeRole||"")||!!((u=s.scope.specialties)!=null&&u.length))})}function k0(r,o,l){let s=ka(l.module);return l.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(l.module)?r.nativeRole!==null&&ci({...o,role:r.nativeRole},l):!s.scoped||l.module==="exhaust_valves"?!0:r.nativeRole===null?!1:w0(r,o,l)}function w0(r,o,l){if(r.nativeRole===null||!ka(l.module).scoped)return!0;let s=o.buildings||(o.purchaseBuilding?[o.purchaseBuilding]:[]),u=wa(l.building),d=Ja(l.specialty);return(!m0(r.nativeRole)||u.length>0&&u.every(f=>s.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=o.specialties)==null?void 0:h.includes(f)}))}function fg(r,o,l,s){let u=ka(o.module).page,d=r.rules.filter(f=>Xo(f,o));if(r.denyPages.includes(u)||r.rules.some(f=>nf(f,o)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(o.action==="read"&&r.allowPages.includes(u)&&k0(s,l,o))return{allowed:!0,source:"allow"}}function pg(r,o,l){let s=r.rules.filter(d=>Xo(d,l));if(r.rules.some(d=>nf(d,l)))return{allowed:!1,source:"deny"};if(s.some(d=>d.effect==="allow")&&w0(r,o,l))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(l.module)){let d=r.nativeRole!==null&&ci({...o,role:r.nativeRole},l);return{allowed:d,source:d?"role":"none"}}let u=l.action==="read"?r.pages.includes(ka(l.module).page)&&k0(r,o,l):r.nativeRole!==null&&ci({...o,role:r.nativeRole},l);return{allowed:u,source:u?"role":"none"}}function Tk(r,o){return Lk(Pk(r),o)}function Lk(r,o){return ka(o.module)?ka(o.module).scoped?uu.some(l=>hi.some(s=>r({...o,building:l,specialty:s}).allowed)):r(o).allowed:!1}var hi=["电气","暖通","弱电","消防","EHS","土建"];function x0(r){let o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],l=s=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[s]||s;return hi.filter(s=>o.some(u=>typeof u=="string"&&l(u.trim().toUpperCase())===s))}function Ik(r,o,l){if(o==="all")return!0;let s=!(r!=null&&r.trim());if(o==="unassigned")return s;let u=x0(r);return o==="own"?s||u.some(d=>l.includes(d)):u.some(d=>d===o)}function ui(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function eu(r,o){var u,d;if(!((u=o==null?void 0:o.photos)!=null&&u.length)||o.inventory.recordId!==r.inventory.recordId||o.inventory.building!==r.inventory.building||o.inventory.specialty!==r.inventory.specialty)return r;let l=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),s=o.photos.filter(f=>!l.has(f.id));return s.length?{...r,photos:[...r.photos||[],...s]}:r}function hg(r,o){if(!r||!o||ui(r)!==ui(o))return r;let l=new Map(o.lines.map(d=>[d.inventory.recordId,d])),s=o.version>r.version&&o.lines.length===r.lines.length&&r.lines.every(d=>{let f=l.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty}),u=r.lines.map(d=>{let f=l.get(d.inventory.recordId);return f&&s&&f.version>=d.version?eu(f,d):eu(d,f)});return{...s?o:r,browseLines:r.browseLines,browseStatus:r.browseStatus,lines:u}}function Mk(r,o,l){let s=new Set(l.map(d=>d.recordId)),u=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return o.filter(d=>u.has(d)&&!s.has(d))}var lf=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function $k(r){let o=new Map;for(let l of r){let s=o.get(l.error)||[];s.push(l.building),o.set(l.error,s)}return[...o].map(([l,s])=>`${s.join("、")}：${l}`).join("；")}function mg(r,o){let[l,s]=r.split("-").map(Number);return new Date(Date.UTC(l,s-1+o,1)).toISOString().slice(0,7)}function E0(r,o=lf()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=o?r:o}function Uk(r){return Ek(r)}var qk=new Intl.Collator("zh-CN",{numeric:!0});function Wk(r){let o=new Map;for(let s of r){let u=Uk(s.inventory.location),d=o.get(u)||[];d.push(s),o.set(u,d)}let l=qk.compare;return[...o].sort(([s],[u])=>l(s,u)).map(([s,u])=>({name:s,total:u.length,confirmed:u.filter(d=>d.status==="confirmed").length,lines:u.sort((d,f)=>l(d.inventory.location,f.inventory.location)||l(d.inventory.sku,f.inventory.sku)||l(d.inventory.recordId,f.inventory.recordId))}))}function Vk(r,o,l){let s=0,u=(o-1)*l,d=u+l;return r.flatMap(f=>{let h=Math.max(0,u-s),b=Math.min(f.lines.length,d-s);return s+=f.lines.length,b>h?[{...f,lines:f.lines.slice(h,b)}]:[]})}function S0(r,o){var l,s,u,d;return o.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((l=o.person)==null?void 0:l.recordId)!==((s=r.confirmer)==null?void 0:s.recordId)||((u=o.person)==null?void 0:u.openId)!==((d=r.confirmer)==null?void 0:d.openId)||o.note!==r.note}function Qd(r,o){return o.quantityUnit===void 0?!!r.quantityReviewRequired:o.quantityUnit!==r.inventory.unit}function Hk(r,o){return r.lines.filter(l=>l.status==="draft").map(l=>{let s=o.get(`review:${r.month}:${r.building}:${l.inventory.recordId}`);if(s&&!Qd(l,s)&&s.baseVersion!==void 0&&s.baseVersion!==l.version)throw new Error(`${l.inventory.name}：草稿版本已变化，请先核对该条记录`);let u=s&&!Qd(l,s)?C0(s.quantity)??l.actualQuantity:l.actualQuantity,d=(s==null?void 0:s.note)??l.note;if(u!==null&&Math.abs(u-l.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${l.inventory.name}：请填写差异说明`);return{recordId:l.inventory.recordId,expectedVersion:l.version,expectedBookQuantity:l.inventory.quantity,actualQuantity:u,confirmer:s?s.person:l.confirmer,note:d}})}function C0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function Qk(r,o,l){let s=l.trim().toLocaleLowerCase();return r.filter(u=>{var d;if(o==="pending"&&u.status!=="draft"||o==="confirmed"&&u.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(o)){if(u.status!=="confirmed"||u.actualQuantity===null)return!1;let f=u.actualQuantity-u.inventory.quantity;if(o==="surplus"&&f<=1e-6||o==="shortage"&&f>=-1e-6||o==="matched"&&Math.abs(f)>1e-6)return!1}return o==="difference"&&(u.actualQuantity===null||Math.abs(u.actualQuantity-u.inventory.quantity)<1e-6)?!1:!s||[u.inventory.name,u.inventory.sku,u.inventory.location,u.inventory.specification,(d=u.confirmer)==null?void 0:d.name].join(" ").toLocaleLowerCase().includes(s)})}function Cr(r){var u,d,f,h,b;let o=r||{},l=(d=(u=o.response)==null?void 0:u.data)==null?void 0:d.message;if(typeof l=="string")return l;if(Array.isArray(l))return l.join("；");let s=(h=(f=o.response)==null?void 0:f.data)==null?void 0:h.detail;return typeof s=="string"&&s!=="Bad Request"?s:((b=o.response)==null?void 0:b.status)===400?"盘点请求格式未被接收，请刷新清单后重试":["ECONNABORTED","ETIMEDOUT"].includes(o.code||"")||o.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":o.message||"未能确认保存结果，请保留草稿并重试"}var Gk=on(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.portal"),s=Symbol.for("react.fragment"),u=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),b=Symbol.for("react.forward_ref"),v=Symbol.for("react.suspense"),m=Symbol.for("react.memo"),y=Symbol.for("react.lazy"),k=Symbol.for("react.activity"),B=Symbol.iterator;function I(E){return E===null||typeof E!="object"?null:(E=B&&E[B]||E["@@iterator"],typeof E=="function"?E:null)}var w={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},V=Object.assign,D={};function O(E,z,$){this.props=E,this.context=z,this.refs=D,this.updater=$||w}O.prototype.isReactComponent={},O.prototype.setState=function(E,z){if(typeof E!="object"&&typeof E!="function"&&E!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,E,z,"setState")},O.prototype.forceUpdate=function(E){this.updater.enqueueForceUpdate(this,E,"forceUpdate")};function M(){}M.prototype=O.prototype;function J(E,z,$){this.props=E,this.context=z,this.refs=D,this.updater=$||w}var F=J.prototype=new M;F.constructor=J,V(F,O.prototype),F.isPureReactComponent=!0;var ne=Array.isArray;function te(){}var Q={H:null,A:null,T:null,S:null},we=Object.prototype.hasOwnProperty;function xe(E,z,$){var ee=$.ref;return{$$typeof:o,type:E,key:z,ref:ee!==void 0?ee:null,props:$}}function Ce(E,z){return xe(E.type,z,E.props)}function Fe(E){return typeof E=="object"&&E!==null&&E.$$typeof===o}function Z(E){var z={"=":"=0",":":"=2"};return"$"+E.replace(/[=:]/g,function($){return z[$]})}var ce=/\/+/g;function De(E,z){return typeof E=="object"&&E!==null&&E.key!=null?Z(""+E.key):z.toString(36)}function W(E){switch(E.status){case"fulfilled":return E.value;case"rejected":throw E.reason;default:switch(typeof E.status=="string"?E.then(te,te):(E.status="pending",E.then(function(z){E.status==="pending"&&(E.status="fulfilled",E.value=z)},function(z){E.status==="pending"&&(E.status="rejected",E.reason=z)})),E.status){case"fulfilled":return E.value;case"rejected":throw E.reason}}throw E}function q(E,z,$,ee,K){var Y=typeof E;(Y==="undefined"||Y==="boolean")&&(E=null);var Ee=!1;if(E===null)Ee=!0;else switch(Y){case"bigint":case"string":case"number":Ee=!0;break;case"object":switch(E.$$typeof){case o:case l:Ee=!0;break;case y:return Ee=E._init,q(Ee(E._payload),z,$,ee,K)}}if(Ee)return K=K(E),Ee=ee===""?"."+De(E,0):ee,ne(K)?($="",Ee!=null&&($=Ee.replace(ce,"$&/")+"/"),q(K,z,$,"",function(ct){return ct})):K!=null&&(Fe(K)&&(K=Ce(K,$+(K.key==null||E&&E.key===K.key?"":(""+K.key).replace(ce,"$&/")+"/")+Ee)),z.push(K)),1;Ee=0;var Ge=ee===""?".":ee+":";if(ne(E))for(var qe=0;qe<E.length;qe++)ee=E[qe],Y=Ge+De(ee,qe),Ee+=q(ee,z,$,Y,K);else if(qe=I(E),typeof qe=="function")for(E=qe.call(E),qe=0;!(ee=E.next()).done;)ee=ee.value,Y=Ge+De(ee,qe++),Ee+=q(ee,z,$,Y,K);else if(Y==="object"){if(typeof E.then=="function")return q(W(E),z,$,ee,K);throw z=String(E),Error("Objects are not valid as a React child (found: "+(z==="[object Object]"?"object with keys {"+Object.keys(E).join(", ")+"}":z)+"). If you meant to render a collection of children, use an array instead.")}return Ee}function _(E,z,$){if(E==null)return E;var ee=[],K=0;return q(E,ee,"","",function(Y){return z.call($,Y,K++)}),ee}function ge(E){if(E._status===-1){var z=E._result;z=z(),z.then(function($){(E._status===0||E._status===-1)&&(E._status=1,E._result=$)},function($){(E._status===0||E._status===-1)&&(E._status=2,E._result=$)}),E._status===-1&&(E._status=0,E._result=z)}if(E._status===1)return E._result.default;throw E._result}var be=typeof reportError=="function"?reportError:function(E){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var z=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof E=="object"&&E!==null&&typeof E.message=="string"?String(E.message):String(E),error:E});if(!window.dispatchEvent(z))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",E);return}console.error(E)},X={map:_,forEach:function(E,z,$){_(E,function(){z.apply(this,arguments)},$)},count:function(E){var z=0;return _(E,function(){z++}),z},toArray:function(E){return _(E,function(z){return z})||[]},only:function(E){if(!Fe(E))throw Error("React.Children.only expected to receive a single React element child.");return E}};r.Activity=k,r.Children=X,r.Component=O,r.Fragment=s,r.Profiler=d,r.PureComponent=J,r.StrictMode=u,r.Suspense=v,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=Q,r.__COMPILER_RUNTIME={__proto__:null,c:function(E){return Q.H.useMemoCache(E)}},r.cache=function(E){return function(){return E.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(E,z,$){if(E==null)throw Error("The argument must be a React element, but you passed "+E+".");var ee=V({},E.props),K=E.key;if(z!=null)for(Y in z.key!==void 0&&(K=""+z.key),z)!we.call(z,Y)||Y==="key"||Y==="__self"||Y==="__source"||Y==="ref"&&z.ref===void 0||(ee[Y]=z[Y]);var Y=arguments.length-2;if(Y===1)ee.children=$;else if(1<Y){for(var Ee=Array(Y),Ge=0;Ge<Y;Ge++)Ee[Ge]=arguments[Ge+2];ee.children=Ee}return xe(E.type,K,ee)},r.createContext=function(E){return E={$$typeof:h,_currentValue:E,_currentValue2:E,_threadCount:0,Provider:null,Consumer:null},E.Provider=E,E.Consumer={$$typeof:f,_context:E},E},r.createElement=function(E,z,$){var ee,K={},Y=null;if(z!=null)for(ee in z.key!==void 0&&(Y=""+z.key),z)we.call(z,ee)&&ee!=="key"&&ee!=="__self"&&ee!=="__source"&&(K[ee]=z[ee]);var Ee=arguments.length-2;if(Ee===1)K.children=$;else if(1<Ee){for(var Ge=Array(Ee),qe=0;qe<Ee;qe++)Ge[qe]=arguments[qe+2];K.children=Ge}if(E&&E.defaultProps)for(ee in Ee=E.defaultProps,Ee)K[ee]===void 0&&(K[ee]=Ee[ee]);return xe(E,Y,K)},r.createRef=function(){return{current:null}},r.forwardRef=function(E){return{$$typeof:b,render:E}},r.isValidElement=Fe,r.lazy=function(E){return{$$typeof:y,_payload:{_status:-1,_result:E},_init:ge}},r.memo=function(E,z){return{$$typeof:m,type:E,compare:z===void 0?null:z}},r.startTransition=function(E){var z=Q.T,$={};Q.T=$;try{var ee=E(),K=Q.S;K!==null&&K($,ee),typeof ee=="object"&&ee!==null&&typeof ee.then=="function"&&ee.then(te,be)}catch(Y){be(Y)}finally{z!==null&&$.types!==null&&(z.types=$.types),Q.T=z}},r.unstable_useCacheRefresh=function(){return Q.H.useCacheRefresh()},r.use=function(E){return Q.H.use(E)},r.useActionState=function(E,z,$){return Q.H.useActionState(E,z,$)},r.useCallback=function(E,z){return Q.H.useCallback(E,z)},r.useContext=function(E){return Q.H.useContext(E)},r.useDebugValue=function(){},r.useDeferredValue=function(E,z){return Q.H.useDeferredValue(E,z)},r.useEffect=function(E,z){return Q.H.useEffect(E,z)},r.useEffectEvent=function(E){return Q.H.useEffectEvent(E)},r.useId=function(){return Q.H.useId()},r.useImperativeHandle=function(E,z,$){return Q.H.useImperativeHandle(E,z,$)},r.useInsertionEffect=function(E,z){return Q.H.useInsertionEffect(E,z)},r.useLayoutEffect=function(E,z){return Q.H.useLayoutEffect(E,z)},r.useMemo=function(E,z){return Q.H.useMemo(E,z)},r.useOptimistic=function(E,z){return Q.H.useOptimistic(E,z)},r.useReducer=function(E,z,$){return Q.H.useReducer(E,z,$)},r.useRef=function(E){return Q.H.useRef(E)},r.useState=function(E){return Q.H.useState(E)},r.useSyncExternalStore=function(E,z,$){return Q.H.useSyncExternalStore(E,z,$)},r.useTransition=function(){return Q.H.useTransition()},r.version="19.2.4"}),_e=on((r,o)=>{o.exports=Gk()}),Jk=on(r=>{function o(W,q){var _=W.length;W.push(q);e:for(;0<_;){var ge=_-1>>>1,be=W[ge];if(0<u(be,q))W[ge]=q,W[_]=be,_=ge;else break e}}function l(W){return W.length===0?null:W[0]}function s(W){if(W.length===0)return null;var q=W[0],_=W.pop();if(_!==q){W[0]=_;e:for(var ge=0,be=W.length,X=be>>>1;ge<X;){var E=2*(ge+1)-1,z=W[E],$=E+1,ee=W[$];if(0>u(z,_))$<be&&0>u(ee,z)?(W[ge]=ee,W[$]=_,ge=$):(W[ge]=z,W[E]=_,ge=E);else if($<be&&0>u(ee,_))W[ge]=ee,W[$]=_,ge=$;else break e}}return q}function u(W,q){var _=W.sortIndex-q.sortIndex;return _!==0?_:W.id-q.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,b=[],v=[],m=1,y=null,k=3,B=!1,I=!1,w=!1,V=!1,D=typeof setTimeout=="function"?setTimeout:null,O=typeof clearTimeout=="function"?clearTimeout:null,M=typeof setImmediate<"u"?setImmediate:null;function J(W){for(var q=l(v);q!==null;){if(q.callback===null)s(v);else if(q.startTime<=W)s(v),q.sortIndex=q.expirationTime,o(b,q);else break;q=l(v)}}function F(W){if(w=!1,J(W),!I)if(l(b)!==null)I=!0,ne||(ne=!0,Fe());else{var q=l(v);q!==null&&De(F,q.startTime-W)}}var ne=!1,te=-1,Q=5,we=-1;function xe(){return V?!0:!(r.unstable_now()-we<Q)}function Ce(){if(V=!1,ne){var W=r.unstable_now();we=W;var q=!0;try{e:{I=!1,w&&(w=!1,O(te),te=-1),B=!0;var _=k;try{t:{for(J(W),y=l(b);y!==null&&!(y.expirationTime>W&&xe());){var ge=y.callback;if(typeof ge=="function"){y.callback=null,k=y.priorityLevel;var be=ge(y.expirationTime<=W);if(W=r.unstable_now(),typeof be=="function"){y.callback=be,J(W),q=!0;break t}y===l(b)&&s(b),J(W)}else s(b);y=l(b)}if(y!==null)q=!0;else{var X=l(v);X!==null&&De(F,X.startTime-W),q=!1}}break e}finally{y=null,k=_,B=!1}q=void 0}}finally{q?Fe():ne=!1}}}var Fe;typeof M=="function"?Fe=function(){M(Ce)}:typeof MessageChannel<"u"?(Z=new MessageChannel,ce=Z.port2,Z.port1.onmessage=Ce,Fe=function(){ce.postMessage(null)}):Fe=function(){D(Ce,0)};var Z,ce;function De(W,q){te=D(function(){W(r.unstable_now())},q)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(W){W.callback=null},r.unstable_forceFrameRate=function(W){0>W||125<W?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):Q=0<W?Math.floor(1e3/W):5},r.unstable_getCurrentPriorityLevel=function(){return k},r.unstable_next=function(W){switch(k){case 1:case 2:case 3:var q=3;break;default:q=k}var _=k;k=q;try{return W()}finally{k=_}},r.unstable_requestPaint=function(){V=!0},r.unstable_runWithPriority=function(W,q){switch(W){case 1:case 2:case 3:case 4:case 5:break;default:W=3}var _=k;k=W;try{return q()}finally{k=_}},r.unstable_scheduleCallback=function(W,q,_){var ge=r.unstable_now();switch(typeof _=="object"&&_!==null?(_=_.delay,_=typeof _=="number"&&0<_?ge+_:ge):_=ge,W){case 1:var be=-1;break;case 2:be=250;break;case 5:be=1073741823;break;case 4:be=1e4;break;default:be=5e3}return be=_+be,W={id:m++,callback:q,priorityLevel:W,startTime:_,expirationTime:be,sortIndex:-1},_>ge?(W.sortIndex=_,o(v,W),l(b)===null&&W===l(v)&&(w?(O(te),te=-1):w=!0,De(F,_-ge))):(W.sortIndex=be,o(b,W),I||B||(I=!0,ne||(ne=!0,Fe()))),W},r.unstable_shouldYield=xe,r.unstable_wrapCallback=function(W){var q=k;return function(){var _=k;k=q;try{return W.apply(this,arguments)}finally{k=_}}}}),Xk=on((r,o)=>{o.exports=Jk()}),Zk=on(r=>{var o=_e();function l(v){var m="https://react.dev/errors/"+v;if(1<arguments.length){m+="?args[]="+encodeURIComponent(arguments[1]);for(var y=2;y<arguments.length;y++)m+="&args[]="+encodeURIComponent(arguments[y])}return"Minified React error #"+v+"; visit "+m+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function s(){}var u={d:{f:s,r:function(){throw Error(l(522))},D:s,C:s,L:s,m:s,X:s,S:s,M:s},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(v,m,y){var k=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:k==null?null:""+k,children:v,containerInfo:m,implementation:y}}var h=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function b(v,m){if(v==="font")return"";if(typeof m=="string")return m==="use-credentials"?m:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=u,r.createPortal=function(v,m){var y=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!m||m.nodeType!==1&&m.nodeType!==9&&m.nodeType!==11)throw Error(l(299));return f(v,m,null,y)},r.flushSync=function(v){var m=h.T,y=u.p;try{if(h.T=null,u.p=2,v)return v()}finally{h.T=m,u.p=y,u.d.f()}},r.preconnect=function(v,m){typeof v=="string"&&(m?(m=m.crossOrigin,m=typeof m=="string"?m==="use-credentials"?m:"":void 0):m=null,u.d.C(v,m))},r.prefetchDNS=function(v){typeof v=="string"&&u.d.D(v)},r.preinit=function(v,m){if(typeof v=="string"&&m&&typeof m.as=="string"){var y=m.as,k=b(y,m.crossOrigin),B=typeof m.integrity=="string"?m.integrity:void 0,I=typeof m.fetchPriority=="string"?m.fetchPriority:void 0;y==="style"?u.d.S(v,typeof m.precedence=="string"?m.precedence:void 0,{crossOrigin:k,integrity:B,fetchPriority:I}):y==="script"&&u.d.X(v,{crossOrigin:k,integrity:B,fetchPriority:I,nonce:typeof m.nonce=="string"?m.nonce:void 0})}},r.preinitModule=function(v,m){if(typeof v=="string")if(typeof m=="object"&&m!==null){if(m.as==null||m.as==="script"){var y=b(m.as,m.crossOrigin);u.d.M(v,{crossOrigin:y,integrity:typeof m.integrity=="string"?m.integrity:void 0,nonce:typeof m.nonce=="string"?m.nonce:void 0})}}else m==null&&u.d.M(v)},r.preload=function(v,m){if(typeof v=="string"&&typeof m=="object"&&m!==null&&typeof m.as=="string"){var y=m.as,k=b(y,m.crossOrigin);u.d.L(v,y,{crossOrigin:k,integrity:typeof m.integrity=="string"?m.integrity:void 0,nonce:typeof m.nonce=="string"?m.nonce:void 0,type:typeof m.type=="string"?m.type:void 0,fetchPriority:typeof m.fetchPriority=="string"?m.fetchPriority:void 0,referrerPolicy:typeof m.referrerPolicy=="string"?m.referrerPolicy:void 0,imageSrcSet:typeof m.imageSrcSet=="string"?m.imageSrcSet:void 0,imageSizes:typeof m.imageSizes=="string"?m.imageSizes:void 0,media:typeof m.media=="string"?m.media:void 0})}},r.preloadModule=function(v,m){if(typeof v=="string")if(m){var y=b(m.as,m.crossOrigin);u.d.m(v,{as:typeof m.as=="string"&&m.as!=="script"?m.as:void 0,crossOrigin:y,integrity:typeof m.integrity=="string"?m.integrity:void 0})}else u.d.m(v)},r.requestFormReset=function(v){u.d.r(v)},r.unstable_batchedUpdates=function(v,m){return v(m)},r.useFormState=function(v,m,y){return h.H.useFormState(v,m,y)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),du=on((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(s){console.error(s)}}l(),o.exports=Zk()}),Kk=on(r=>{var o=Xk(),l=_e(),s=du();function u(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function v(e){if(f(e)!==e)throw Error(u(188))}function m(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(u(188));return t!==e?null:e}for(var n=e,a=t;;){var i=n.return;if(i===null)break;var c=i.alternate;if(c===null){if(a=i.return,a!==null){n=a;continue}break}if(i.child===c.child){for(c=i.child;c;){if(c===n)return v(i),e;if(c===a)return v(i),t;c=c.sibling}throw Error(u(188))}if(n.return!==a.return)n=i,a=c;else{for(var p=!1,g=i.child;g;){if(g===n){p=!0,n=i,a=c;break}if(g===a){p=!0,a=i,n=c;break}g=g.sibling}if(!p){for(g=c.child;g;){if(g===n){p=!0,n=c,a=i;break}if(g===a){p=!0,a=c,n=i;break}g=g.sibling}if(!p)throw Error(u(189))}}if(n.alternate!==a)throw Error(u(190))}if(n.tag!==3)throw Error(u(188));return n.stateNode.current===n?e:t}function y(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=y(e),t!==null)return t;e=e.sibling}return null}var k=Object.assign,B=Symbol.for("react.element"),I=Symbol.for("react.transitional.element"),w=Symbol.for("react.portal"),V=Symbol.for("react.fragment"),D=Symbol.for("react.strict_mode"),O=Symbol.for("react.profiler"),M=Symbol.for("react.consumer"),J=Symbol.for("react.context"),F=Symbol.for("react.forward_ref"),ne=Symbol.for("react.suspense"),te=Symbol.for("react.suspense_list"),Q=Symbol.for("react.memo"),we=Symbol.for("react.lazy"),xe=Symbol.for("react.activity"),Ce=Symbol.for("react.memo_cache_sentinel"),Fe=Symbol.iterator;function Z(e){return e===null||typeof e!="object"?null:(e=Fe&&e[Fe]||e["@@iterator"],typeof e=="function"?e:null)}var ce=Symbol.for("react.client.reference");function De(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===ce?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case V:return"Fragment";case O:return"Profiler";case D:return"StrictMode";case ne:return"Suspense";case te:return"SuspenseList";case xe:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case w:return"Portal";case J:return e.displayName||"Context";case M:return(e._context.displayName||"Context")+".Consumer";case F:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case Q:return t=e.displayName||null,t!==null?t:De(e.type)||"Memo";case we:t=e._payload,e=e._init;try{return De(e(t))}catch{}}return null}var W=Array.isArray,q=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,_=s.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ge={pending:!1,data:null,method:null,action:null},be=[],X=-1;function E(e){return{current:e}}function z(e){0>X||(e.current=be[X],be[X]=null,X--)}function $(e,t){X++,be[X]=e.current,e.current=t}var ee=E(null),K=E(null),Y=E(null),Ee=E(null);function Ge(e,t){switch($(Y,t),$(K,e),$(ee,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?_m(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=_m(t),e=Nm(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}z(ee),$(ee,e)}function qe(){z(ee),z(K),z(Y)}function ct(e){e.memoizedState!==null&&$(Ee,e);var t=ee.current,n=Nm(t,e.type);t!==n&&($(K,e),$(ee,n))}function $e(e){K.current===e&&(z(ee),z(K)),Ee.current===e&&(z(Ee),Yl._currentValue=ge)}var er,tr;function ht(e){if(er===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);er=t&&t[1]||"",tr=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+er+e+tr}var ae=!1;function tt(e,t){if(!e||ae)return"";ae=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var H=function(){throw Error()};if(Object.defineProperty(H.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(H,[])}catch(T){var j=T}Reflect.construct(e,[],H)}else{try{H.call()}catch(T){j=T}e.call(H.prototype)}}else{try{throw Error()}catch(T){j=T}(H=e())&&typeof H.catch=="function"&&H.catch(function(){})}}catch(T){if(T&&j&&typeof T.stack=="string")return[T.stack,j.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var i=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");i&&i.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var c=a.DetermineComponentFrameRoot(),p=c[0],g=c[1];if(p&&g){var x=p.split(`
`),R=g.split(`
`);for(i=a=0;a<x.length&&!x[a].includes("DetermineComponentFrameRoot");)a++;for(;i<R.length&&!R[i].includes("DetermineComponentFrameRoot");)i++;if(a===x.length||i===R.length)for(a=x.length-1,i=R.length-1;1<=a&&0<=i&&x[a]!==R[i];)i--;for(;1<=a&&0<=i;a--,i--)if(x[a]!==R[i]){if(a!==1||i!==1)do if(a--,i--,0>i||x[a]!==R[i]){var L=`
`+x[a].replace(" at new "," at ");return e.displayName&&L.includes("<anonymous>")&&(L=L.replace("<anonymous>",e.displayName)),L}while(1<=a&&0<=i);break}}}finally{ae=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?ht(n):""}function At(e,t){switch(e.tag){case 26:case 27:case 5:return ht(e.type);case 16:return ht("Lazy");case 13:return e.child!==t&&t!==null?ht("Suspense Fallback"):ht("Suspense");case 19:return ht("SuspenseList");case 0:case 15:return tt(e.type,!1);case 11:return tt(e.type.render,!1);case 1:return tt(e.type,!0);case 31:return ht("Activity");default:return""}}function We(e){try{var t="",n=null;do t+=At(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var Mt=Object.prototype.hasOwnProperty,je=o.unstable_scheduleCallback,wt=o.unstable_cancelCallback,ln=o.unstable_shouldYield,ul=o.unstable_requestPaint,Vt=o.unstable_now,cl=o.unstable_getCurrentPriorityLevel,yi=o.unstable_ImmediatePriority,ro=o.unstable_UserBlockingPriority,Xr=o.unstable_NormalPriority,ki=o.unstable_LowPriority,xa=o.unstable_IdlePriority,Ea=o.log,wi=o.unstable_setDisableYieldValue,Ln=null,Ht=null;function gr(e){if(typeof Ea=="function"&&wi(e),Ht&&typeof Ht.setStrictMode=="function")try{Ht.setStrictMode(Ln,e)}catch{}}var Qt=Math.clz32?Math.clz32:no,dl=Math.log,fl=Math.LN2;function no(e){return e>>>=0,e===0?32:31-(dl(e)/fl|0)|0}var Sa=256,sn=262144,In=4194304;function Ar(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function mt(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var i=0,c=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var g=a&134217727;return g!==0?(a=g&~c,a!==0?i=Ar(a):(p&=g,p!==0?i=Ar(p):n||(n=g&~e,n!==0&&(i=Ar(n))))):(g=a&~c,g!==0?i=Ar(g):p!==0?i=Ar(p):n||(n=a&~e,n!==0&&(i=Ar(n)))),i===0?0:t!==0&&t!==i&&(t&c)===0&&(c=i&-i,n=t&-t,c>=n||c===32&&(n&4194048)!==0)?t:i}function Re(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function Ae(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function xi(){var e=In;return In<<=1,(In&62914560)===0&&(In=4194304),e}function ao(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function Mr(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function un(e,t,n,a,i,c){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var g=e.entanglements,x=e.expirationTimes,R=e.hiddenUpdates;for(n=p&~n;0<n;){var L=31-Qt(n),H=1<<L;g[L]=0,x[L]=-1;var j=R[L];if(j!==null)for(R[L]=null,L=0;L<j.length;L++){var T=j[L];T!==null&&(T.lane&=-536870913)}n&=~H}a!==0&&Ca(e,a,0),c!==0&&i===0&&e.tag!==0&&(e.suspendedLanes|=c&~(p&~t))}function Ca(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-Qt(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function xt(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-Qt(n),i=1<<a;i&t|e[a]&t&&(e[a]|=t),n&=~i}}function $r(e,t){var n=t&-t;return n=(n&42)!==0?1:pl(n),(n&(e.suspendedLanes|t))!==0?0:n}function pl(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Mn(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function Ur(){var e=_.p;return e!==0?e:(e=window.event,e===void 0?32:eg(e.type))}function cn(e,t){var n=_.p;try{return _.p=e,t()}finally{_.p=n}}var qr=Math.random().toString(36).slice(2),Bt="__reactFiber$"+qr,$t="__reactProps$"+qr,$n="__reactContainer$"+qr,oo="__reactEvents$"+qr,lo="__reactListeners$"+qr,Ei="__reactHandles$"+qr,Wr="__reactResources$"+qr,dn="__reactMarker$"+qr;function fn(e){delete e[Bt],delete e[$t],delete e[oo],delete e[lo],delete e[Ei]}function Zr(e){var t=e[Bt];if(t)return t;for(var n=e.parentNode;n;){if(t=n[$n]||n[Bt]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=Lm(e);e!==null;){if(n=e[Bt])return n;e=Lm(e)}return t}e=n,n=e.parentNode}return null}function rr(e){if(e=e[Bt]||e[$n]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function Un(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(u(33))}function qn(e){var t=e[Wr];return t||(t=e[Wr]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function gt(e){e[dn]=!0}var hl=new Set,Si={};function pn(e,t){dt(e,t),dt(e+"Capture",t)}function dt(e,t){for(Si[e]=t,e=0;e<t.length;e++)hl.add(t[e])}var Ci=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),ml={},Fi={};function Fa(e){return Mt.call(Fi,e)?!0:Mt.call(ml,e)?!1:Ci.test(e)?Fi[e]=!0:(ml[e]=!0,!1)}function Kr(e,t,n){if(Fa(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function Da(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function Br(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function Gt(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function gl(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function Di(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var i=a.get,c=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return i.call(this)},set:function(p){n=""+p,c.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function io(e){if(!e._valueTracker){var t=gl(e)?"checked":"value";e._valueTracker=Di(e,t,""+e[t])}}function P(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=gl(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function re(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var pe=/[\n"\\]/g;function ie(e){return e.replace(pe,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function he(e,t,n,a,i,c,p,g){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+Gt(t)):e.value!==""+Gt(t)&&(e.value=""+Gt(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?vt(e,p,Gt(t)):n!=null?vt(e,p,Gt(n)):a!=null&&e.removeAttribute("value"),i==null&&c!=null&&(e.defaultChecked=!!c),i!=null&&(e.checked=i&&typeof i!="function"&&typeof i!="symbol"),g!=null&&typeof g!="function"&&typeof g!="symbol"&&typeof g!="boolean"?e.name=""+Gt(g):e.removeAttribute("name")}function ke(e,t,n,a,i,c,p,g){if(c!=null&&typeof c!="function"&&typeof c!="symbol"&&typeof c!="boolean"&&(e.type=c),t!=null||n!=null){if(!(c!=="submit"&&c!=="reset"||t!=null)){io(e);return}n=n!=null?""+Gt(n):"",t=t!=null?""+Gt(t):n,g||t===e.value||(e.value=t),e.defaultValue=t}a=a??i,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=g?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),io(e)}function vt(e,t,n){t==="number"&&re(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function it(e,t,n,a){if(e=e.options,t){t={};for(var i=0;i<n.length;i++)t["$"+n[i]]=!0;for(n=0;n<e.length;n++)i=t.hasOwnProperty("$"+e[n].value),e[n].selected!==i&&(e[n].selected=i),i&&a&&(e[n].defaultSelected=!0)}else{for(n=""+Gt(n),t=null,i=0;i<e.length;i++){if(e[i].value===n){e[i].selected=!0,a&&(e[i].defaultSelected=!0);return}t!==null||e[i].disabled||(t=e[i])}t!==null&&(t.selected=!0)}}function vr(e,t,n){if(t!=null&&(t=""+Gt(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+Gt(n):""}function nr(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(u(92));if(W(a)){if(1<a.length)throw Error(u(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=Gt(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),io(e)}function Yr(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var db=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Ff(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||db.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function Df(e,t,n){if(t!=null&&typeof t!="object")throw Error(u(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var i in t)a=t[i],t.hasOwnProperty(i)&&n[i]!==a&&Ff(e,i,a)}else for(var c in t)t.hasOwnProperty(c)&&Ff(e,c,t[c])}function wu(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var fb=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),pb=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function Ai(e){return pb.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function hn(){}var xu=null;function Eu(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var so=null,uo=null;function Af(e){var t=rr(e);if(t&&(e=t.stateNode)){var n=e[$t]||null;e:switch(e=t.stateNode,t.type){case"input":if(he(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+ie(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var i=a[$t]||null;if(!i)throw Error(u(90));he(a,i.value,i.defaultValue,i.defaultValue,i.checked,i.defaultChecked,i.type,i.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&P(a)}break e;case"textarea":vr(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&it(e,!!n.multiple,t,!1)}}}var Su=!1;function Bf(e,t,n){if(Su)return e(t,n);Su=!0;try{var a=e(t);return a}finally{if(Su=!1,(so!==null||uo!==null)&&(gs(),so&&(t=so,e=uo,uo=so=null,Af(t),e)))for(t=0;t<e.length;t++)Af(e[t])}}function vl(e,t){var n=e.stateNode;if(n===null)return null;var a=n[$t]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(u(231,t,typeof n));return n}var mn=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Cu=!1;if(mn)try{co={},Object.defineProperty(co,"passive",{get:function(){Cu=!0}}),window.addEventListener("test",co,co),window.removeEventListener("test",co,co)}catch{Cu=!1}var co,Wn=null,Fu=null,Bi=null;function _f(){if(Bi)return Bi;var e,t=Fu,n=t.length,a,i="value"in Wn?Wn.value:Wn.textContent,c=i.length;for(e=0;e<n&&t[e]===i[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===i[c-a];a++);return Bi=i.slice(e,1<a?1-a:void 0)}function _i(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Ni(){return!0}function Nf(){return!1}function ar(e){function t(n,a,i,c,p){this._reactName=n,this._targetInst=i,this.type=a,this.nativeEvent=c,this.target=p,this.currentTarget=null;for(var g in e)e.hasOwnProperty(g)&&(n=e[g],this[g]=n?n(c):c[g]);return this.isDefaultPrevented=(c.defaultPrevented!=null?c.defaultPrevented:c.returnValue===!1)?Ni:Nf,this.isPropagationStopped=Nf,this}return k(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=Ni)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=Ni)},persist:function(){},isPersistent:Ni}),t}var Aa={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Ri=ar(Aa),bl=k({},Aa,{view:0,detail:0}),hb=ar(bl),Du,Au,yl,Oi=k({},bl,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:_u,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==yl&&(yl&&e.type==="mousemove"?(Du=e.screenX-yl.screenX,Au=e.screenY-yl.screenY):Au=Du=0,yl=e),Du)},movementY:function(e){return"movementY"in e?e.movementY:Au}}),Rf=ar(Oi),mb=k({},Oi,{dataTransfer:0}),gb=ar(mb),vb=k({},bl,{relatedTarget:0}),Bu=ar(vb),bb=k({},Aa,{animationName:0,elapsedTime:0,pseudoElement:0}),yb=ar(bb),kb=k({},Aa,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),wb=ar(kb),xb=k({},Aa,{data:0}),Of=ar(xb),Eb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},Sb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Cb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Fb(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Cb[e])?!!t[e]:!1}function _u(){return Fb}var Db=k({},bl,{key:function(e){if(e.key){var t=Eb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=_i(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?Sb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:_u,charCode:function(e){return e.type==="keypress"?_i(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?_i(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Ab=ar(Db),Bb=k({},Oi,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),jf=ar(Bb),_b=k({},bl,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:_u}),Nb=ar(_b),Rb=k({},Aa,{propertyName:0,elapsedTime:0,pseudoElement:0}),Ob=ar(Rb),jb=k({},Oi,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),Pb=ar(jb),zb=k({},Aa,{newState:0,oldState:0}),Tb=ar(zb),Lb=[9,13,27,32],Nu=mn&&"CompositionEvent"in window,kl=null;mn&&"documentMode"in document&&(kl=document.documentMode);var Ib=mn&&"TextEvent"in window&&!kl,Pf=mn&&(!Nu||kl&&8<kl&&11>=kl),zf=" ",Tf=!1;function Lf(e,t){switch(e){case"keyup":return Lb.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function If(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var fo=!1;function Mb(e,t){switch(e){case"compositionend":return If(t);case"keypress":return t.which!==32?null:(Tf=!0,zf);case"textInput":return e=t.data,e===zf&&Tf?null:e;default:return null}}function $b(e,t){if(fo)return e==="compositionend"||!Nu&&Lf(e,t)?(e=_f(),Bi=Fu=Wn=null,fo=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return Pf&&t.locale!=="ko"?null:t.data;default:return null}}var Ub={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Mf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!Ub[e.type]:t==="textarea"}function $f(e,t,n,a){so?uo?uo.push(a):uo=[a]:so=a,t=Cs(t,"onChange"),0<t.length&&(n=new Ri("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var wl=null,xl=null;function qb(e){Sm(e,0)}function ji(e){var t=Un(e);if(P(t))return e}function Uf(e,t){if(e==="change")return t}var qf=!1;mn&&(mn?(Pi="oninput"in document,Pi||(Ou=document.createElement("div"),Ou.setAttribute("oninput","return;"),Pi=typeof Ou.oninput=="function"),Ru=Pi):Ru=!1,qf=Ru&&(!document.documentMode||9<document.documentMode));var Ru,Pi,Ou;function Wf(){wl&&(wl.detachEvent("onpropertychange",Vf),xl=wl=null)}function Vf(e){if(e.propertyName==="value"&&ji(xl)){var t=[];$f(t,xl,e,Eu(e)),Bf(qb,t)}}function Wb(e,t,n){e==="focusin"?(Wf(),wl=t,xl=n,wl.attachEvent("onpropertychange",Vf)):e==="focusout"&&Wf()}function Vb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return ji(xl)}function Hb(e,t){if(e==="click")return ji(t)}function Qb(e,t){if(e==="input"||e==="change")return ji(t)}function Gb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var br=typeof Object.is=="function"?Object.is:Gb;function El(e,t){if(br(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var i=n[a];if(!Mt.call(t,i)||!br(e[i],t[i]))return!1}return!0}function Hf(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Qf(e,t){var n=Hf(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=Hf(n)}}function Gf(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Gf(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function Jf(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=re(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=re(e.document)}return t}function ju(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Jb=mn&&"documentMode"in document&&11>=document.documentMode,po=null,Pu=null,Sl=null,zu=!1;function Xf(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;zu||po==null||po!==re(a)||(a=po,"selectionStart"in a&&ju(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),Sl&&El(Sl,a)||(Sl=a,a=Cs(Pu,"onSelect"),0<a.length&&(t=new Ri("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=po)))}function Ba(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var ho={animationend:Ba("Animation","AnimationEnd"),animationiteration:Ba("Animation","AnimationIteration"),animationstart:Ba("Animation","AnimationStart"),transitionrun:Ba("Transition","TransitionRun"),transitionstart:Ba("Transition","TransitionStart"),transitioncancel:Ba("Transition","TransitionCancel"),transitionend:Ba("Transition","TransitionEnd")},Tu={},Zf={};mn&&(Zf=document.createElement("div").style,"AnimationEvent"in window||(delete ho.animationend.animation,delete ho.animationiteration.animation,delete ho.animationstart.animation),"TransitionEvent"in window||delete ho.transitionend.transition);function _a(e){if(Tu[e])return Tu[e];if(!ho[e])return e;var t=ho[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in Zf)return Tu[e]=t[n];return e}var Kf=_a("animationend"),Yf=_a("animationiteration"),ep=_a("animationstart"),Xb=_a("transitionrun"),Zb=_a("transitionstart"),Kb=_a("transitioncancel"),tp=_a("transitionend"),rp=new Map,Lu="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");Lu.push("scrollEnd");function Vr(e,t){rp.set(e,t),pn(t,[e])}var zi=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},_r=[],mo=0,Iu=0;function Ti(){for(var e=mo,t=Iu=mo=0;t<e;){var n=_r[t];_r[t++]=null;var a=_r[t];_r[t++]=null;var i=_r[t];_r[t++]=null;var c=_r[t];if(_r[t++]=null,a!==null&&i!==null){var p=a.pending;p===null?i.next=i:(i.next=p.next,p.next=i),a.pending=i}c!==0&&np(n,i,c)}}function Li(e,t,n,a){_r[mo++]=e,_r[mo++]=t,_r[mo++]=n,_r[mo++]=a,Iu|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function Mu(e,t,n,a){return Li(e,t,n,a),Ii(e)}function Na(e,t){return Li(e,null,null,t),Ii(e)}function np(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var i=!1,c=e.return;c!==null;)c.childLanes|=n,a=c.alternate,a!==null&&(a.childLanes|=n),c.tag===22&&(e=c.stateNode,e===null||e._visibility&1||(i=!0)),e=c,c=c.return;return e.tag===3?(c=e.stateNode,i&&t!==null&&(i=31-Qt(n),e=c.hiddenUpdates,a=e[i],a===null?e[i]=[t]:a.push(t),t.lane=n|536870912),c):null}function Ii(e){if(50<Hl)throw Hl=0,Jc=null,Error(u(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var go={};function Yb(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function yr(e,t,n,a){return new Yb(e,t,n,a)}function $u(e){return e=e.prototype,!(!e||!e.isReactComponent)}function gn(e,t){var n=e.alternate;return n===null?(n=yr(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function ap(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function Mi(e,t,n,a,i,c){var p=0;if(a=e,typeof e=="function")$u(e)&&(p=1);else if(typeof e=="string")p=rk(e,n,ee.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case xe:return e=yr(31,n,t,i),e.elementType=xe,e.lanes=c,e;case V:return Ra(n.children,i,c,t);case D:p=8,i|=24;break;case O:return e=yr(12,n,t,i|2),e.elementType=O,e.lanes=c,e;case ne:return e=yr(13,n,t,i),e.elementType=ne,e.lanes=c,e;case te:return e=yr(19,n,t,i),e.elementType=te,e.lanes=c,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case J:p=10;break e;case M:p=9;break e;case F:p=11;break e;case Q:p=14;break e;case we:p=16,a=null;break e}p=29,n=Error(u(130,e===null?"null":typeof e,"")),a=null}return t=yr(p,n,t,i),t.elementType=e,t.type=a,t.lanes=c,t}function Ra(e,t,n,a){return e=yr(7,e,a,t),e.lanes=n,e}function Uu(e,t,n){return e=yr(6,e,null,t),e.lanes=n,e}function op(e){var t=yr(18,null,null,0);return t.stateNode=e,t}function qu(e,t,n){return t=yr(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var lp=new WeakMap;function Nr(e,t){if(typeof e=="object"&&e!==null){var n=lp.get(e);return n!==void 0?n:(t={value:e,source:t,stack:We(t)},lp.set(e,t),t)}return{value:e,source:t,stack:We(t)}}var vo=[],bo=0,$i=null,Cl=0,Rr=[],Or=0,Vn=null,en=1,tn="";function vn(e,t){vo[bo++]=Cl,vo[bo++]=$i,$i=e,Cl=t}function ip(e,t,n){Rr[Or++]=en,Rr[Or++]=tn,Rr[Or++]=Vn,Vn=e;var a=en;e=tn;var i=32-Qt(a)-1;a&=~(1<<i),n+=1;var c=32-Qt(t)+i;if(30<c){var p=i-i%5;c=(a&(1<<p)-1).toString(32),a>>=p,i-=p,en=1<<32-Qt(t)+i|n<<i|a,tn=c+e}else en=1<<c|n<<i|a,tn=e}function Wu(e){e.return!==null&&(vn(e,1),ip(e,1,0))}function Vu(e){for(;e===$i;)$i=vo[--bo],vo[bo]=null,Cl=vo[--bo],vo[bo]=null;for(;e===Vn;)Vn=Rr[--Or],Rr[Or]=null,tn=Rr[--Or],Rr[Or]=null,en=Rr[--Or],Rr[Or]=null}function sp(e,t){Rr[Or++]=en,Rr[Or++]=tn,Rr[Or++]=Vn,en=t.id,tn=t.overflow,Vn=e}var jt=null,rt=null,Ie=!1,Hn=null,jr=!1,Hu=Error(u(519));function Qn(e){var t=Error(u(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw Fl(Nr(t,e)),Hu}function up(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[Bt]=e,t[$t]=a,n){case"dialog":ze("cancel",t),ze("close",t);break;case"iframe":case"object":case"embed":ze("load",t);break;case"video":case"audio":for(n=0;n<Gl.length;n++)ze(Gl[n],t);break;case"source":ze("error",t);break;case"img":case"image":case"link":ze("error",t),ze("load",t);break;case"details":ze("toggle",t);break;case"input":ze("invalid",t),ke(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":ze("invalid",t);break;case"textarea":ze("invalid",t),nr(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||Am(t.textContent,n)?(a.popover!=null&&(ze("beforetoggle",t),ze("toggle",t)),a.onScroll!=null&&ze("scroll",t),a.onScrollEnd!=null&&ze("scrollend",t),a.onClick!=null&&(t.onclick=hn),t=!0):t=!1,t||Qn(e,!0)}function cp(e){for(jt=e.return;jt;)switch(jt.tag){case 5:case 31:case 13:jr=!1;return;case 27:case 3:jr=!0;return;default:jt=jt.return}}function yo(e){if(e!==jt)return!1;if(!Ie)return cp(e),Ie=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||sd(e.type,e.memoizedProps)),n=!n),n&&rt&&Qn(e),cp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));rt=Tm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));rt=Tm(e)}else t===27?(t=rt,ia(e.type)?(e=pd,pd=null,rt=e):rt=t):rt=jt?Pr(e.stateNode.nextSibling):null;return!0}function Oa(){rt=jt=null,Ie=!1}function Qu(){var e=Hn;return e!==null&&(sr===null?sr=e:sr.push.apply(sr,e),Hn=null),e}function Fl(e){Hn===null?Hn=[e]:Hn.push(e)}var Gu=E(null),ja=null,bn=null;function Gn(e,t,n){$(Gu,t._currentValue),t._currentValue=n}function yn(e){e._currentValue=Gu.current,z(Gu)}function Ju(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function Xu(e,t,n,a){var i=e.child;for(i!==null&&(i.return=e);i!==null;){var c=i.dependencies;if(c!==null){var p=i.child;c=c.firstContext;e:for(;c!==null;){var g=c;c=i;for(var x=0;x<t.length;x++)if(g.context===t[x]){c.lanes|=n,g=c.alternate,g!==null&&(g.lanes|=n),Ju(c.return,n,e),a||(p=null);break e}c=g.next}}else if(i.tag===18){if(p=i.return,p===null)throw Error(u(341));p.lanes|=n,c=p.alternate,c!==null&&(c.lanes|=n),Ju(p,n,e),p=null}else p=i.child;if(p!==null)p.return=i;else for(p=i;p!==null;){if(p===e){p=null;break}if(i=p.sibling,i!==null){i.return=p.return,p=i;break}p=p.return}i=p}}function ko(e,t,n,a){e=null;for(var i=t,c=!1;i!==null;){if(!c){if((i.flags&524288)!==0)c=!0;else if((i.flags&262144)!==0)break}if(i.tag===10){var p=i.alternate;if(p===null)throw Error(u(387));if(p=p.memoizedProps,p!==null){var g=i.type;br(i.pendingProps.value,p.value)||(e!==null?e.push(g):e=[g])}}else if(i===Ee.current){if(p=i.alternate,p===null)throw Error(u(387));p.memoizedState.memoizedState!==i.memoizedState.memoizedState&&(e!==null?e.push(Yl):e=[Yl])}i=i.return}e!==null&&Xu(t,e,n,a),t.flags|=262144}function Ui(e){for(e=e.firstContext;e!==null;){if(!br(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Pa(e){ja=e,bn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Pt(e){return dp(ja,e)}function qi(e,t){return ja===null&&Pa(e),dp(e,t)}function dp(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},bn===null){if(e===null)throw Error(u(308));bn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else bn=bn.next=t;return n}var ey=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},ty=o.unstable_scheduleCallback,ry=o.unstable_NormalPriority,Et={$$typeof:J,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function Zu(){return{controller:new ey,data:new Map,refCount:0}}function Dl(e){e.refCount--,e.refCount===0&&ty(ry,function(){e.controller.abort()})}var Al=null,Ku=0,wo=0,xo=null;function ny(e,t){if(Al===null){var n=Al=[];Ku=0,wo=td(),xo={status:"pending",value:void 0,then:function(a){n.push(a)}}}return Ku++,t.then(fp,fp),t}function fp(){if(--Ku===0&&Al!==null){xo!==null&&(xo.status="fulfilled");var e=Al;Al=null,wo=0,xo=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function ay(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(i){n.push(i)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var i=0;i<n.length;i++)(0,n[i])(t)},function(i){for(a.status="rejected",a.reason=i,i=0;i<n.length;i++)(0,n[i])(void 0)}),a}var pp=q.S;q.S=function(e,t){Xh=Vt(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ny(e,t),pp!==null&&pp(e,t)};var za=E(null);function Yu(){var e=za.current;return e!==null?e:et.pooledCache}function Wi(e,t){t===null?$(za,za.current):$(za,t.pool)}function hp(){var e=Yu();return e===null?null:{parent:Et._currentValue,pool:e}}var Eo=Error(u(460)),ec=Error(u(474)),Vi=Error(u(542)),Hi={then:function(){}};function mp(e){return e=e.status,e==="fulfilled"||e==="rejected"}function gp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(hn,hn),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,bp(e),e;default:if(typeof t.status=="string")t.then(hn,hn);else{if(e=et,e!==null&&100<e.shellSuspendCounter)throw Error(u(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var i=t;i.status="fulfilled",i.value=a}},function(a){if(t.status==="pending"){var i=t;i.status="rejected",i.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,bp(e),e}throw La=t,Eo}}function Ta(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(La=n,Eo):n}}var La=null;function vp(){if(La===null)throw Error(u(459));var e=La;return La=null,e}function bp(e){if(e===Eo||e===Vi)throw Error(u(483))}var So=null,Bl=0;function Qi(e){var t=Bl;return Bl+=1,So===null&&(So=[]),gp(So,e,t)}function _l(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Gi(e,t){throw t.$$typeof===B?Error(u(525)):(e=Object.prototype.toString.call(t),Error(u(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function yp(e){function t(A,S){if(e){var N=A.deletions;N===null?(A.deletions=[S],A.flags|=16):N.push(S)}}function n(A,S){if(!e)return null;for(;S!==null;)t(A,S),S=S.sibling;return null}function a(A){for(var S=new Map;A!==null;)A.key!==null?S.set(A.key,A):S.set(A.index,A),A=A.sibling;return S}function i(A,S){return A=gn(A,S),A.index=0,A.sibling=null,A}function c(A,S,N){return A.index=N,e?(N=A.alternate,N!==null?(N=N.index,N<S?(A.flags|=67108866,S):N):(A.flags|=67108866,S)):(A.flags|=1048576,S)}function p(A){return e&&A.alternate===null&&(A.flags|=67108866),A}function g(A,S,N,U){return S===null||S.tag!==6?(S=Uu(N,A.mode,U),S.return=A,S):(S=i(S,N),S.return=A,S)}function x(A,S,N,U){var ve=N.type;return ve===V?L(A,S,N.props.children,U,N.key):S!==null&&(S.elementType===ve||typeof ve=="object"&&ve!==null&&ve.$$typeof===we&&Ta(ve)===S.type)?(S=i(S,N.props),_l(S,N),S.return=A,S):(S=Mi(N.type,N.key,N.props,null,A.mode,U),_l(S,N),S.return=A,S)}function R(A,S,N,U){return S===null||S.tag!==4||S.stateNode.containerInfo!==N.containerInfo||S.stateNode.implementation!==N.implementation?(S=qu(N,A.mode,U),S.return=A,S):(S=i(S,N.children||[]),S.return=A,S)}function L(A,S,N,U,ve){return S===null||S.tag!==7?(S=Ra(N,A.mode,U,ve),S.return=A,S):(S=i(S,N),S.return=A,S)}function H(A,S,N){if(typeof S=="string"&&S!==""||typeof S=="number"||typeof S=="bigint")return S=Uu(""+S,A.mode,N),S.return=A,S;if(typeof S=="object"&&S!==null){switch(S.$$typeof){case I:return N=Mi(S.type,S.key,S.props,null,A.mode,N),_l(N,S),N.return=A,N;case w:return S=qu(S,A.mode,N),S.return=A,S;case we:return S=Ta(S),H(A,S,N)}if(W(S)||Z(S))return S=Ra(S,A.mode,N,null),S.return=A,S;if(typeof S.then=="function")return H(A,Qi(S),N);if(S.$$typeof===J)return H(A,qi(A,S),N);Gi(A,S)}return null}function j(A,S,N,U){var ve=S!==null?S.key:null;if(typeof N=="string"&&N!==""||typeof N=="number"||typeof N=="bigint")return ve!==null?null:g(A,S,""+N,U);if(typeof N=="object"&&N!==null){switch(N.$$typeof){case I:return N.key===ve?x(A,S,N,U):null;case w:return N.key===ve?R(A,S,N,U):null;case we:return N=Ta(N),j(A,S,N,U)}if(W(N)||Z(N))return ve!==null?null:L(A,S,N,U,null);if(typeof N.then=="function")return j(A,S,Qi(N),U);if(N.$$typeof===J)return j(A,S,qi(A,N),U);Gi(A,N)}return null}function T(A,S,N,U,ve){if(typeof U=="string"&&U!==""||typeof U=="number"||typeof U=="bigint")return A=A.get(N)||null,g(S,A,""+U,ve);if(typeof U=="object"&&U!==null){switch(U.$$typeof){case I:return A=A.get(U.key===null?N:U.key)||null,x(S,A,U,ve);case w:return A=A.get(U.key===null?N:U.key)||null,R(S,A,U,ve);case we:return U=Ta(U),T(A,S,N,U,ve)}if(W(U)||Z(U))return A=A.get(N)||null,L(S,A,U,ve,null);if(typeof U.then=="function")return T(A,S,N,Qi(U),ve);if(U.$$typeof===J)return T(A,S,N,qi(S,U),ve);Gi(S,U)}return null}function le(A,S,N,U){for(var ve=null,Ve=null,de=S,Ne=S=0,Le=null;de!==null&&Ne<N.length;Ne++){de.index>Ne?(Le=de,de=null):Le=de.sibling;var He=j(A,de,N[Ne],U);if(He===null){de===null&&(de=Le);break}e&&de&&He.alternate===null&&t(A,de),S=c(He,S,Ne),Ve===null?ve=He:Ve.sibling=He,Ve=He,de=Le}if(Ne===N.length)return n(A,de),Ie&&vn(A,Ne),ve;if(de===null){for(;Ne<N.length;Ne++)de=H(A,N[Ne],U),de!==null&&(S=c(de,S,Ne),Ve===null?ve=de:Ve.sibling=de,Ve=de);return Ie&&vn(A,Ne),ve}for(de=a(de);Ne<N.length;Ne++)Le=T(de,A,Ne,N[Ne],U),Le!==null&&(e&&Le.alternate!==null&&de.delete(Le.key===null?Ne:Le.key),S=c(Le,S,Ne),Ve===null?ve=Le:Ve.sibling=Le,Ve=Le);return e&&de.forEach(function(fa){return t(A,fa)}),Ie&&vn(A,Ne),ve}function ye(A,S,N,U){if(N==null)throw Error(u(151));for(var ve=null,Ve=null,de=S,Ne=S=0,Le=null,He=N.next();de!==null&&!He.done;Ne++,He=N.next()){de.index>Ne?(Le=de,de=null):Le=de.sibling;var fa=j(A,de,He.value,U);if(fa===null){de===null&&(de=Le);break}e&&de&&fa.alternate===null&&t(A,de),S=c(fa,S,Ne),Ve===null?ve=fa:Ve.sibling=fa,Ve=fa,de=Le}if(He.done)return n(A,de),Ie&&vn(A,Ne),ve;if(de===null){for(;!He.done;Ne++,He=N.next())He=H(A,He.value,U),He!==null&&(S=c(He,S,Ne),Ve===null?ve=He:Ve.sibling=He,Ve=He);return Ie&&vn(A,Ne),ve}for(de=a(de);!He.done;Ne++,He=N.next())He=T(de,A,Ne,He.value,U),He!==null&&(e&&He.alternate!==null&&de.delete(He.key===null?Ne:He.key),S=c(He,S,Ne),Ve===null?ve=He:Ve.sibling=He,Ve=He);return e&&de.forEach(function(pk){return t(A,pk)}),Ie&&vn(A,Ne),ve}function Ye(A,S,N,U){if(typeof N=="object"&&N!==null&&N.type===V&&N.key===null&&(N=N.props.children),typeof N=="object"&&N!==null){switch(N.$$typeof){case I:e:{for(var ve=N.key;S!==null;){if(S.key===ve){if(ve=N.type,ve===V){if(S.tag===7){n(A,S.sibling),U=i(S,N.props.children),U.return=A,A=U;break e}}else if(S.elementType===ve||typeof ve=="object"&&ve!==null&&ve.$$typeof===we&&Ta(ve)===S.type){n(A,S.sibling),U=i(S,N.props),_l(U,N),U.return=A,A=U;break e}n(A,S);break}else t(A,S);S=S.sibling}N.type===V?(U=Ra(N.props.children,A.mode,U,N.key),U.return=A,A=U):(U=Mi(N.type,N.key,N.props,null,A.mode,U),_l(U,N),U.return=A,A=U)}return p(A);case w:e:{for(ve=N.key;S!==null;){if(S.key===ve)if(S.tag===4&&S.stateNode.containerInfo===N.containerInfo&&S.stateNode.implementation===N.implementation){n(A,S.sibling),U=i(S,N.children||[]),U.return=A,A=U;break e}else{n(A,S);break}else t(A,S);S=S.sibling}U=qu(N,A.mode,U),U.return=A,A=U}return p(A);case we:return N=Ta(N),Ye(A,S,N,U)}if(W(N))return le(A,S,N,U);if(Z(N)){if(ve=Z(N),typeof ve!="function")throw Error(u(150));return N=ve.call(N),ye(A,S,N,U)}if(typeof N.then=="function")return Ye(A,S,Qi(N),U);if(N.$$typeof===J)return Ye(A,S,qi(A,N),U);Gi(A,N)}return typeof N=="string"&&N!==""||typeof N=="number"||typeof N=="bigint"?(N=""+N,S!==null&&S.tag===6?(n(A,S.sibling),U=i(S,N),U.return=A,A=U):(n(A,S),U=Uu(N,A.mode,U),U.return=A,A=U),p(A)):n(A,S)}return function(A,S,N,U){try{Bl=0;var ve=Ye(A,S,N,U);return So=null,ve}catch(de){if(de===Eo||de===Vi)throw de;var Ve=yr(29,de,null,A.mode);return Ve.lanes=U,Ve.return=A,Ve}finally{}}}var Ia=yp(!0),kp=yp(!1),Jn=!1;function tc(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function rc(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Xn(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function Zn(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(Qe&2)!==0){var i=a.pending;return i===null?t.next=t:(t.next=i.next,i.next=t),a.pending=t,t=Ii(e),np(e,null,n),t}return Li(e,a,t,n),Ii(e)}function Nl(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,xt(e,n)}}function nc(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var i=null,c=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};c===null?i=c=p:c=c.next=p,n=n.next}while(n!==null);c===null?i=c=t:c=c.next=t}else i=c=t;n={baseState:a.baseState,firstBaseUpdate:i,lastBaseUpdate:c,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var ac=!1;function Rl(){if(ac){var e=xo;if(e!==null)throw e}}function Ol(e,t,n,a){ac=!1;var i=e.updateQueue;Jn=!1;var c=i.firstBaseUpdate,p=i.lastBaseUpdate,g=i.shared.pending;if(g!==null){i.shared.pending=null;var x=g,R=x.next;x.next=null,p===null?c=R:p.next=R,p=x;var L=e.alternate;L!==null&&(L=L.updateQueue,g=L.lastBaseUpdate,g!==p&&(g===null?L.firstBaseUpdate=R:g.next=R,L.lastBaseUpdate=x))}if(c!==null){var H=i.baseState;p=0,L=R=x=null,g=c;do{var j=g.lane&-536870913,T=j!==g.lane;if(T?(Te&j)===j:(a&j)===j){j!==0&&j===wo&&(ac=!0),L!==null&&(L=L.next={lane:0,tag:g.tag,payload:g.payload,callback:null,next:null});e:{var le=e,ye=g;j=t;var Ye=n;switch(ye.tag){case 1:if(le=ye.payload,typeof le=="function"){H=le.call(Ye,H,j);break e}H=le;break e;case 3:le.flags=le.flags&-65537|128;case 0:if(le=ye.payload,j=typeof le=="function"?le.call(Ye,H,j):le,j==null)break e;H=k({},H,j);break e;case 2:Jn=!0}}j=g.callback,j!==null&&(e.flags|=64,T&&(e.flags|=8192),T=i.callbacks,T===null?i.callbacks=[j]:T.push(j))}else T={lane:j,tag:g.tag,payload:g.payload,callback:g.callback,next:null},L===null?(R=L=T,x=H):L=L.next=T,p|=j;if(g=g.next,g===null){if(g=i.shared.pending,g===null)break;T=g,g=T.next,T.next=null,i.lastBaseUpdate=T,i.shared.pending=null}}while(!0);L===null&&(x=H),i.baseState=x,i.firstBaseUpdate=R,i.lastBaseUpdate=L,c===null&&(i.shared.lanes=0),ra|=p,e.lanes=p,e.memoizedState=H}}function wp(e,t){if(typeof e!="function")throw Error(u(191,e));e.call(t)}function xp(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)wp(n[e],t)}var Co=E(null),Ji=E(0);function Ep(e,t){e=An,$(Ji,e),$(Co,t),An=e|t.baseLanes}function oc(){$(Ji,An),$(Co,Co.current)}function lc(){An=Ji.current,z(Co),z(Ji)}var kr=E(null),Hr=null;function Kn(e){var t=e.alternate;$(bt,bt.current&1),$(kr,e),Hr===null&&(t===null||Co.current!==null||t.memoizedState!==null)&&(Hr=e)}function ic(e){$(bt,bt.current),$(kr,e),Hr===null&&(Hr=e)}function Sp(e){e.tag===22?($(bt,bt.current),$(kr,e),Hr===null&&(Hr=e)):Yn()}function Yn(){$(bt,bt.current),$(kr,kr.current)}function wr(e){z(kr),Hr===e&&(Hr=null),z(bt)}var bt=E(0);function Xi(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||dd(n)||fd(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var kn=0,Be=null,Ze=null,St=null,Zi=!1,Fo=!1,Ma=!1,Ki=0,jl=0,Do=null,oy=0;function ft(){throw Error(u(321))}function sc(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!br(e[n],t[n]))return!1;return!0}function uc(e,t,n,a,i,c){return kn=c,Be=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,q.H=e===null||e.memoizedState===null?ih:Sc,Ma=!1,c=n(a,i),Ma=!1,Fo&&(c=Fp(t,n,a,i)),Cp(e),c}function Cp(e){q.H=Tl;var t=Ze!==null&&Ze.next!==null;if(kn=0,St=Ze=Be=null,Zi=!1,jl=0,Do=null,t)throw Error(u(300));e===null||Ct||(e=e.dependencies,e!==null&&Ui(e)&&(Ct=!0))}function Fp(e,t,n,a){Be=e;var i=0;do{if(Fo&&(Do=null),jl=0,Fo=!1,25<=i)throw Error(u(301));if(i+=1,St=Ze=null,e.updateQueue!=null){var c=e.updateQueue;c.lastEffect=null,c.events=null,c.stores=null,c.memoCache!=null&&(c.memoCache.index=0)}q.H=sh,c=t(n,a)}while(Fo);return c}function ly(){var e=q.H,t=e.useState()[0];return t=typeof t.then=="function"?Pl(t):t,e=e.useState()[0],(Ze!==null?Ze.memoizedState:null)!==e&&(Be.flags|=1024),t}function cc(){var e=Ki!==0;return Ki=0,e}function dc(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function fc(e){if(Zi){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}Zi=!1}kn=0,St=Ze=Be=null,Fo=!1,jl=Ki=0,Do=null}function Jt(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return St===null?Be.memoizedState=St=e:St=St.next=e,St}function yt(){if(Ze===null){var e=Be.alternate;e=e!==null?e.memoizedState:null}else e=Ze.next;var t=St===null?Be.memoizedState:St.next;if(t!==null)St=t,Ze=e;else{if(e===null)throw Be.alternate===null?Error(u(467)):Error(u(310));Ze=e,e={memoizedState:Ze.memoizedState,baseState:Ze.baseState,baseQueue:Ze.baseQueue,queue:Ze.queue,next:null},St===null?Be.memoizedState=St=e:St=St.next=e}return St}function Yi(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function Pl(e){var t=jl;return jl+=1,Do===null&&(Do=[]),e=gp(Do,e,t),t=Be,(St===null?t.memoizedState:St.next)===null&&(t=t.alternate,q.H=t===null||t.memoizedState===null?ih:Sc),e}function es(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return Pl(e);if(e.$$typeof===J)return Pt(e)}throw Error(u(438,String(e)))}function pc(e){var t=null,n=Be.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=Be.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(i){return i.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=Yi(),Be.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=Ce;return t.index++,n}function wn(e,t){return typeof t=="function"?t(e):t}function ts(e){var t=yt();return hc(t,Ze,e)}function hc(e,t,n){var a=e.queue;if(a===null)throw Error(u(311));a.lastRenderedReducer=n;var i=e.baseQueue,c=a.pending;if(c!==null){if(i!==null){var p=i.next;i.next=c.next,c.next=p}t.baseQueue=i=c,a.pending=null}if(c=e.baseState,i===null)e.memoizedState=c;else{t=i.next;var g=p=null,x=null,R=t,L=!1;do{var H=R.lane&-536870913;if(H!==R.lane?(Te&H)===H:(kn&H)===H){var j=R.revertLane;if(j===0)x!==null&&(x=x.next={lane:0,revertLane:0,gesture:null,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null}),H===wo&&(L=!0);else if((kn&j)===j){R=R.next,j===wo&&(L=!0);continue}else H={lane:0,revertLane:R.revertLane,gesture:null,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null},x===null?(g=x=H,p=c):x=x.next=H,Be.lanes|=j,ra|=j;H=R.action,Ma&&n(c,H),c=R.hasEagerState?R.eagerState:n(c,H)}else j={lane:H,revertLane:R.revertLane,gesture:R.gesture,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null},x===null?(g=x=j,p=c):x=x.next=j,Be.lanes|=H,ra|=H;R=R.next}while(R!==null&&R!==t);if(x===null?p=c:x.next=g,!br(c,e.memoizedState)&&(Ct=!0,L&&(n=xo,n!==null)))throw n;e.memoizedState=c,e.baseState=p,e.baseQueue=x,a.lastRenderedState=c}return i===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function mc(e){var t=yt(),n=t.queue;if(n===null)throw Error(u(311));n.lastRenderedReducer=e;var a=n.dispatch,i=n.pending,c=t.memoizedState;if(i!==null){n.pending=null;var p=i=i.next;do c=e(c,p.action),p=p.next;while(p!==i);br(c,t.memoizedState)||(Ct=!0),t.memoizedState=c,t.baseQueue===null&&(t.baseState=c),n.lastRenderedState=c}return[c,a]}function Dp(e,t,n){var a=Be,i=yt(),c=Ie;if(c){if(n===void 0)throw Error(u(407));n=n()}else n=t();var p=!br((Ze||i).memoizedState,n);if(p&&(i.memoizedState=n,Ct=!0),i=i.queue,bc(_p.bind(null,a,i,e),[e]),i.getSnapshot!==t||p||St!==null&&St.memoizedState.tag&1){if(a.flags|=2048,Ao(9,{destroy:void 0},Bp.bind(null,a,i,n,t),null),et===null)throw Error(u(349));c||(kn&127)!==0||Ap(a,t,n)}return n}function Ap(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=Be.updateQueue,t===null?(t=Yi(),Be.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Bp(e,t,n,a){t.value=n,t.getSnapshot=a,Np(t)&&Rp(e)}function _p(e,t,n){return n(function(){Np(t)&&Rp(e)})}function Np(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!br(e,n)}catch{return!0}}function Rp(e){var t=Na(e,2);t!==null&&ur(t,e,2)}function gc(e){var t=Jt();if(typeof e=="function"){var n=e;if(e=n(),Ma){gr(!0);try{n()}finally{gr(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:wn,lastRenderedState:e},t}function Op(e,t,n,a){return e.baseState=n,hc(e,Ze,typeof a=="function"?a:wn)}function iy(e,t,n,a,i){if(as(e))throw Error(u(485));if(e=t.action,e!==null){var c={payload:i,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){c.listeners.push(p)}};q.T!==null?n(!0):c.isTransition=!1,a(c),n=t.pending,n===null?(c.next=t.pending=c,jp(t,c)):(c.next=n.next,t.pending=n.next=c)}}function jp(e,t){var n=t.action,a=t.payload,i=e.state;if(t.isTransition){var c=q.T,p={};q.T=p;try{var g=n(i,a),x=q.S;x!==null&&x(p,g),Pp(e,t,g)}catch(R){vc(e,t,R)}finally{c!==null&&p.types!==null&&(c.types=p.types),q.T=c}}else try{c=n(i,a),Pp(e,t,c)}catch(R){vc(e,t,R)}}function Pp(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){zp(e,t,a)},function(a){return vc(e,t,a)}):zp(e,t,n)}function zp(e,t,n){t.status="fulfilled",t.value=n,Tp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,jp(e,n)))}function vc(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Tp(t),t=t.next;while(t!==a)}e.action=null}function Tp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Lp(e,t){return t}function Ip(e,t){if(Ie){var n=et.formState;if(n!==null){e:{var a=Be;if(Ie){if(rt){t:{for(var i=rt,c=jr;i.nodeType!==8;){if(!c){i=null;break t}if(i=Pr(i.nextSibling),i===null){i=null;break t}}c=i.data,i=c==="F!"||c==="F"?i:null}if(i){rt=Pr(i.nextSibling),a=i.data==="F!";break e}}Qn(a)}a=!1}a&&(t=n[0])}}return n=Jt(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Lp,lastRenderedState:t},n.queue=a,n=ah.bind(null,Be,a),a.dispatch=n,a=gc(!1),c=Ec.bind(null,Be,!1,a.queue),a=Jt(),i={state:t,dispatch:null,action:e,pending:null},a.queue=i,n=iy.bind(null,Be,i,c,n),i.dispatch=n,a.memoizedState=e,[t,n,!1]}function Mp(e){var t=yt();return $p(t,Ze,e)}function $p(e,t,n){if(t=hc(e,t,Lp)[0],e=ts(wn)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=Pl(t)}catch(p){throw p===Eo?Vi:p}else a=t;t=yt();var i=t.queue,c=i.dispatch;return n!==t.memoizedState&&(Be.flags|=2048,Ao(9,{destroy:void 0},sy.bind(null,i,n),null)),[a,c,e]}function sy(e,t){e.action=t}function Up(e){var t=yt(),n=Ze;if(n!==null)return $p(t,n,e);yt(),t=t.memoizedState,n=yt();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function Ao(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=Be.updateQueue,t===null&&(t=Yi(),Be.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function qp(){return yt().memoizedState}function rs(e,t,n,a){var i=Jt();Be.flags|=e,i.memoizedState=Ao(1|t,{destroy:void 0},n,a===void 0?null:a)}function ns(e,t,n,a){var i=yt();a=a===void 0?null:a;var c=i.memoizedState.inst;Ze!==null&&a!==null&&sc(a,Ze.memoizedState.deps)?i.memoizedState=Ao(t,c,n,a):(Be.flags|=e,i.memoizedState=Ao(1|t,c,n,a))}function Wp(e,t){rs(8390656,8,e,t)}function bc(e,t){ns(2048,8,e,t)}function uy(e){Be.flags|=4;var t=Be.updateQueue;if(t===null)t=Yi(),Be.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function Vp(e){var t=yt().memoizedState;return uy({ref:t,nextImpl:e}),function(){if((Qe&2)!==0)throw Error(u(440));return t.impl.apply(void 0,arguments)}}function Hp(e,t){return ns(4,2,e,t)}function Qp(e,t){return ns(4,4,e,t)}function Gp(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function Jp(e,t,n){n=n!=null?n.concat([e]):null,ns(4,4,Gp.bind(null,t,e),n)}function yc(){}function Xp(e,t){var n=yt();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&sc(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function Zp(e,t){var n=yt();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&sc(t,a[1]))return a[0];if(a=e(),Ma){gr(!0);try{e()}finally{gr(!1)}}return n.memoizedState=[a,t],a}function kc(e,t,n){return n===void 0||(kn&1073741824)!==0&&(Te&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=Kh(),Be.lanes|=e,ra|=e,n)}function Kp(e,t,n,a){return br(n,t)?n:Co.current!==null?(e=kc(e,n,a),br(e,t)||(Ct=!0),e):(kn&42)===0||(kn&1073741824)!==0&&(Te&261930)===0?(Ct=!0,e.memoizedState=n):(e=Kh(),Be.lanes|=e,ra|=e,t)}function Yp(e,t,n,a,i){var c=_.p;_.p=c!==0&&8>c?c:8;var p=q.T,g={};q.T=g,Ec(e,!1,t,n);try{var x=i(),R=q.S;if(R!==null&&R(g,x),x!==null&&typeof x=="object"&&typeof x.then=="function"){var L=ay(x,a);zl(e,t,L,Sr(e))}else zl(e,t,a,Sr(e))}catch(H){zl(e,t,{then:function(){},status:"rejected",reason:H},Sr())}finally{_.p=c,p!==null&&g.types!==null&&(p.types=g.types),q.T=p}}function cy(){}function wc(e,t,n,a){if(e.tag!==5)throw Error(u(476));var i=eh(e).queue;Yp(e,i,t,ge,n===null?cy:function(){return th(e),n(a)})}function eh(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:ge,baseState:ge,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:wn,lastRenderedState:ge},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:wn,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function th(e){var t=eh(e);t.next===null&&(t=e.alternate.memoizedState),zl(e,t.next.queue,{},Sr())}function xc(){return Pt(Yl)}function rh(){return yt().memoizedState}function nh(){return yt().memoizedState}function dy(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=Sr();e=Xn(n);var a=Zn(t,e,n);a!==null&&(ur(a,t,n),Nl(a,t,n)),t={cache:Zu()},e.payload=t;return}t=t.return}}function fy(e,t,n){var a=Sr();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},as(e)?oh(t,n):(n=Mu(e,t,n,a),n!==null&&(ur(n,e,a),lh(n,t,a)))}function ah(e,t,n){var a=Sr();zl(e,t,n,a)}function zl(e,t,n,a){var i={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(as(e))oh(t,i);else{var c=e.alternate;if(e.lanes===0&&(c===null||c.lanes===0)&&(c=t.lastRenderedReducer,c!==null))try{var p=t.lastRenderedState,g=c(p,n);if(i.hasEagerState=!0,i.eagerState=g,br(g,p))return Li(e,t,i,0),et===null&&Ti(),!1}catch{}finally{}if(n=Mu(e,t,i,a),n!==null)return ur(n,e,a),lh(n,t,a),!0}return!1}function Ec(e,t,n,a){if(a={lane:2,revertLane:td(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},as(e)){if(t)throw Error(u(479))}else t=Mu(e,n,a,2),t!==null&&ur(t,e,2)}function as(e){var t=e.alternate;return e===Be||t!==null&&t===Be}function oh(e,t){Fo=Zi=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function lh(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,xt(e,n)}}var Tl={readContext:Pt,use:es,useCallback:ft,useContext:ft,useEffect:ft,useImperativeHandle:ft,useLayoutEffect:ft,useInsertionEffect:ft,useMemo:ft,useReducer:ft,useRef:ft,useState:ft,useDebugValue:ft,useDeferredValue:ft,useTransition:ft,useSyncExternalStore:ft,useId:ft,useHostTransitionStatus:ft,useFormState:ft,useActionState:ft,useOptimistic:ft,useMemoCache:ft,useCacheRefresh:ft};Tl.useEffectEvent=ft;var ih={readContext:Pt,use:es,useCallback:function(e,t){return Jt().memoizedState=[e,t===void 0?null:t],e},useContext:Pt,useEffect:Wp,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,rs(4194308,4,Gp.bind(null,t,e),n)},useLayoutEffect:function(e,t){return rs(4194308,4,e,t)},useInsertionEffect:function(e,t){rs(4,2,e,t)},useMemo:function(e,t){var n=Jt();t=t===void 0?null:t;var a=e();if(Ma){gr(!0);try{e()}finally{gr(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=Jt();if(n!==void 0){var i=n(t);if(Ma){gr(!0);try{n(t)}finally{gr(!1)}}}else i=t;return a.memoizedState=a.baseState=i,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:i},a.queue=e,e=e.dispatch=fy.bind(null,Be,e),[a.memoizedState,e]},useRef:function(e){var t=Jt();return e={current:e},t.memoizedState=e},useState:function(e){e=gc(e);var t=e.queue,n=ah.bind(null,Be,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:yc,useDeferredValue:function(e,t){var n=Jt();return kc(n,e,t)},useTransition:function(){var e=gc(!1);return e=Yp.bind(null,Be,e.queue,!0,!1),Jt().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=Be,i=Jt();if(Ie){if(n===void 0)throw Error(u(407));n=n()}else{if(n=t(),et===null)throw Error(u(349));(Te&127)!==0||Ap(a,t,n)}i.memoizedState=n;var c={value:n,getSnapshot:t};return i.queue=c,Wp(_p.bind(null,a,c,e),[e]),a.flags|=2048,Ao(9,{destroy:void 0},Bp.bind(null,a,c,n,t),null),n},useId:function(){var e=Jt(),t=et.identifierPrefix;if(Ie){var n=tn,a=en;n=(a&~(1<<32-Qt(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=Ki++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=oy++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:xc,useFormState:Ip,useActionState:Ip,useOptimistic:function(e){var t=Jt();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=Ec.bind(null,Be,!0,n),n.dispatch=t,[e,t]},useMemoCache:pc,useCacheRefresh:function(){return Jt().memoizedState=dy.bind(null,Be)},useEffectEvent:function(e){var t=Jt(),n={impl:e};return t.memoizedState=n,function(){if((Qe&2)!==0)throw Error(u(440));return n.impl.apply(void 0,arguments)}}},Sc={readContext:Pt,use:es,useCallback:Xp,useContext:Pt,useEffect:bc,useImperativeHandle:Jp,useInsertionEffect:Hp,useLayoutEffect:Qp,useMemo:Zp,useReducer:ts,useRef:qp,useState:function(){return ts(wn)},useDebugValue:yc,useDeferredValue:function(e,t){var n=yt();return Kp(n,Ze.memoizedState,e,t)},useTransition:function(){var e=ts(wn)[0],t=yt().memoizedState;return[typeof e=="boolean"?e:Pl(e),t]},useSyncExternalStore:Dp,useId:rh,useHostTransitionStatus:xc,useFormState:Mp,useActionState:Mp,useOptimistic:function(e,t){var n=yt();return Op(n,Ze,e,t)},useMemoCache:pc,useCacheRefresh:nh};Sc.useEffectEvent=Vp;var sh={readContext:Pt,use:es,useCallback:Xp,useContext:Pt,useEffect:bc,useImperativeHandle:Jp,useInsertionEffect:Hp,useLayoutEffect:Qp,useMemo:Zp,useReducer:mc,useRef:qp,useState:function(){return mc(wn)},useDebugValue:yc,useDeferredValue:function(e,t){var n=yt();return Ze===null?kc(n,e,t):Kp(n,Ze.memoizedState,e,t)},useTransition:function(){var e=mc(wn)[0],t=yt().memoizedState;return[typeof e=="boolean"?e:Pl(e),t]},useSyncExternalStore:Dp,useId:rh,useHostTransitionStatus:xc,useFormState:Up,useActionState:Up,useOptimistic:function(e,t){var n=yt();return Ze!==null?Op(n,Ze,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:pc,useCacheRefresh:nh};sh.useEffectEvent=Vp;function Cc(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:k({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var Fc={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=Sr(),i=Xn(a);i.payload=t,n!=null&&(i.callback=n),t=Zn(e,i,a),t!==null&&(ur(t,e,a),Nl(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=Sr(),i=Xn(a);i.tag=1,i.payload=t,n!=null&&(i.callback=n),t=Zn(e,i,a),t!==null&&(ur(t,e,a),Nl(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=Sr(),a=Xn(n);a.tag=2,t!=null&&(a.callback=t),t=Zn(e,a,n),t!==null&&(ur(t,e,n),Nl(t,e,n))}};function uh(e,t,n,a,i,c,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,c,p):t.prototype&&t.prototype.isPureReactComponent?!El(n,a)||!El(i,c):!0}function ch(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&Fc.enqueueReplaceState(t,t.state,null)}function $a(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=k({},n));for(var i in e)n[i]===void 0&&(n[i]=e[i])}return n}function dh(e){zi(e)}function fh(e){console.error(e)}function ph(e){zi(e)}function os(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function hh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(i){setTimeout(function(){throw i})}}function Dc(e,t,n){return n=Xn(n),n.tag=3,n.payload={element:null},n.callback=function(){os(e,t)},n}function mh(e){return e=Xn(e),e.tag=3,e}function gh(e,t,n,a){var i=n.type.getDerivedStateFromError;if(typeof i=="function"){var c=a.value;e.payload=function(){return i(c)},e.callback=function(){hh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){hh(t,n,a),typeof i!="function"&&(na===null?na=new Set([this]):na.add(this));var g=a.stack;this.componentDidCatch(a.value,{componentStack:g!==null?g:""})})}function py(e,t,n,a,i){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&ko(t,n,i,!0),n=kr.current,n!==null){switch(n.tag){case 31:case 13:return Hr===null?vs():n.alternate===null&&pt===0&&(pt=3),n.flags&=-257,n.flags|=65536,n.lanes=i,a===Hi?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),Kc(e,a,i)),!1;case 22:return n.flags|=65536,a===Hi?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),Kc(e,a,i)),!1}throw Error(u(435,n.tag))}return Kc(e,a,i),vs(),!1}if(Ie)return t=kr.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=i,a!==Hu&&(e=Error(u(422),{cause:a}),Fl(Nr(e,n)))):(a!==Hu&&(t=Error(u(423),{cause:a}),Fl(Nr(t,n))),e=e.current.alternate,e.flags|=65536,i&=-i,e.lanes|=i,a=Nr(a,n),i=Dc(e.stateNode,a,i),nc(e,i),pt!==4&&(pt=2)),!1;var c=Error(u(520),{cause:a});if(c=Nr(c,n),Vl===null?Vl=[c]:Vl.push(c),pt!==4&&(pt=2),t===null)return!0;a=Nr(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=i&-i,n.lanes|=e,e=Dc(n.stateNode,a,e),nc(n,e),!1;case 1:if(t=n.type,c=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||c!==null&&typeof c.componentDidCatch=="function"&&(na===null||!na.has(c))))return n.flags|=65536,i&=-i,n.lanes|=i,i=mh(i),gh(i,e,n,a),nc(n,i),!1}n=n.return}while(n!==null);return!1}var Ac=Error(u(461)),Ct=!1;function zt(e,t,n,a){t.child=e===null?kp(t,null,n,a):Ia(t,e.child,n,a)}function vh(e,t,n,a,i){n=n.render;var c=t.ref;if("ref"in a){var p={};for(var g in a)g!=="ref"&&(p[g]=a[g])}else p=a;return Pa(t),a=uc(e,t,n,p,c,i),g=cc(),e!==null&&!Ct?(dc(e,t,i),xn(e,t,i)):(Ie&&g&&Wu(t),t.flags|=1,zt(e,t,a,i),t.child)}function bh(e,t,n,a,i){if(e===null){var c=n.type;return typeof c=="function"&&!$u(c)&&c.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=c,yh(e,t,c,a,i)):(e=Mi(n.type,null,a,t,t.mode,i),e.ref=t.ref,e.return=t,t.child=e)}if(c=e.child,!zc(e,i)){var p=c.memoizedProps;if(n=n.compare,n=n!==null?n:El,n(p,a)&&e.ref===t.ref)return xn(e,t,i)}return t.flags|=1,e=gn(c,a),e.ref=t.ref,e.return=t,t.child=e}function yh(e,t,n,a,i){if(e!==null){var c=e.memoizedProps;if(El(c,a)&&e.ref===t.ref)if(Ct=!1,t.pendingProps=a=c,zc(e,i))(e.flags&131072)!==0&&(Ct=!0);else return t.lanes=e.lanes,xn(e,t,i)}return Bc(e,t,n,a,i)}function kh(e,t,n,a){var i=a.children,c=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(c=c!==null?c.baseLanes|n:n,e!==null){for(a=t.child=e.child,i=0;a!==null;)i=i|a.lanes|a.childLanes,a=a.sibling;a=i&~c}else a=0,t.child=null;return wh(e,t,c,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Wi(t,c!==null?c.cachePool:null),c!==null?Ep(t,c):oc(),Sp(t);else return a=t.lanes=536870912,wh(e,t,c!==null?c.baseLanes|n:n,n,a)}else c!==null?(Wi(t,c.cachePool),Ep(t,c),Yn(),t.memoizedState=null):(e!==null&&Wi(t,null),oc(),Yn());return zt(e,t,i,n),t.child}function Ll(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function wh(e,t,n,a,i){var c=Yu();return c=c===null?null:{parent:Et._currentValue,pool:c},t.memoizedState={baseLanes:n,cachePool:c},e!==null&&Wi(t,null),oc(),Sp(t),e!==null&&ko(e,t,a,!0),t.childLanes=i,null}function ls(e,t){return t=ss({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function xh(e,t,n){return Ia(t,e.child,null,n),e=ls(t,t.pendingProps),e.flags|=2,wr(t),t.memoizedState=null,e}function hy(e,t,n){var a=t.pendingProps,i=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(Ie){if(a.mode==="hidden")return e=ls(t,a),t.lanes=536870912,Ll(null,e);if(ic(t),(e=rt)?(e=zm(e,jr),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Vn!==null?{id:en,overflow:tn}:null,retryLane:536870912,hydrationErrors:null},n=op(e),n.return=t,t.child=n,jt=t,rt=null)):e=null,e===null)throw Qn(t);return t.lanes=536870912,null}return ls(t,a)}var c=e.memoizedState;if(c!==null){var p=c.dehydrated;if(ic(t),i)if(t.flags&256)t.flags&=-257,t=xh(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(u(558));else if(Ct||ko(e,t,n,!1),i=(n&e.childLanes)!==0,Ct||i){if(a=et,a!==null&&(p=$r(a,n),p!==0&&p!==c.retryLane))throw c.retryLane=p,Na(e,p),ur(a,e,p),Ac;vs(),t=xh(e,t,n)}else e=c.treeContext,rt=Pr(p.nextSibling),jt=t,Ie=!0,Hn=null,jr=!1,e!==null&&sp(t,e),t=ls(t,a),t.flags|=4096;return t}return e=gn(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function is(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(u(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function Bc(e,t,n,a,i){return Pa(t),n=uc(e,t,n,a,void 0,i),a=cc(),e!==null&&!Ct?(dc(e,t,i),xn(e,t,i)):(Ie&&a&&Wu(t),t.flags|=1,zt(e,t,n,i),t.child)}function Eh(e,t,n,a,i,c){return Pa(t),t.updateQueue=null,n=Fp(t,a,n,i),Cp(e),a=cc(),e!==null&&!Ct?(dc(e,t,c),xn(e,t,c)):(Ie&&a&&Wu(t),t.flags|=1,zt(e,t,n,c),t.child)}function Sh(e,t,n,a,i){if(Pa(t),t.stateNode===null){var c=go,p=n.contextType;typeof p=="object"&&p!==null&&(c=Pt(p)),c=new n(a,c),t.memoizedState=c.state!==null&&c.state!==void 0?c.state:null,c.updater=Fc,t.stateNode=c,c._reactInternals=t,c=t.stateNode,c.props=a,c.state=t.memoizedState,c.refs={},tc(t),p=n.contextType,c.context=typeof p=="object"&&p!==null?Pt(p):go,c.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&(Cc(t,n,p,a),c.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof c.getSnapshotBeforeUpdate=="function"||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(p=c.state,typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount(),p!==c.state&&Fc.enqueueReplaceState(c,c.state,null),Ol(t,a,c,i),Rl(),c.state=t.memoizedState),typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){c=t.stateNode;var g=t.memoizedProps,x=$a(n,g);c.props=x;var R=c.context,L=n.contextType;p=go,typeof L=="object"&&L!==null&&(p=Pt(L));var H=n.getDerivedStateFromProps;L=typeof H=="function"||typeof c.getSnapshotBeforeUpdate=="function",g=t.pendingProps!==g,L||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(g||R!==p)&&ch(t,c,a,p),Jn=!1;var j=t.memoizedState;c.state=j,Ol(t,a,c,i),Rl(),R=t.memoizedState,g||j!==R||Jn?(typeof H=="function"&&(Cc(t,n,H,a),R=t.memoizedState),(x=Jn||uh(t,n,x,a,j,R,p))?(L||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount()),typeof c.componentDidMount=="function"&&(t.flags|=4194308)):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=R),c.props=a,c.state=R,c.context=p,a=x):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{c=t.stateNode,rc(e,t),p=t.memoizedProps,L=$a(n,p),c.props=L,H=t.pendingProps,j=c.context,R=n.contextType,x=go,typeof R=="object"&&R!==null&&(x=Pt(R)),g=n.getDerivedStateFromProps,(R=typeof g=="function"||typeof c.getSnapshotBeforeUpdate=="function")||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(p!==H||j!==x)&&ch(t,c,a,x),Jn=!1,j=t.memoizedState,c.state=j,Ol(t,a,c,i),Rl();var T=t.memoizedState;p!==H||j!==T||Jn||e!==null&&e.dependencies!==null&&Ui(e.dependencies)?(typeof g=="function"&&(Cc(t,n,g,a),T=t.memoizedState),(L=Jn||uh(t,n,L,a,j,T,x)||e!==null&&e.dependencies!==null&&Ui(e.dependencies))?(R||typeof c.UNSAFE_componentWillUpdate!="function"&&typeof c.componentWillUpdate!="function"||(typeof c.componentWillUpdate=="function"&&c.componentWillUpdate(a,T,x),typeof c.UNSAFE_componentWillUpdate=="function"&&c.UNSAFE_componentWillUpdate(a,T,x)),typeof c.componentDidUpdate=="function"&&(t.flags|=4),typeof c.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=T),c.props=a,c.state=T,c.context=x,a=L):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&j===e.memoizedState||(t.flags|=1024),a=!1)}return c=a,is(e,t),a=(t.flags&128)!==0,c||a?(c=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:c.render(),t.flags|=1,e!==null&&a?(t.child=Ia(t,e.child,null,i),t.child=Ia(t,null,n,i)):zt(e,t,n,i),t.memoizedState=c.state,e=t.child):e=xn(e,t,i),e}function Ch(e,t,n,a){return Oa(),t.flags|=256,zt(e,t,n,a),t.child}var _c={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Nc(e){return{baseLanes:e,cachePool:hp()}}function Rc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=Er),e}function Fh(e,t,n){var a=t.pendingProps,i=!1,c=(t.flags&128)!==0,p;if((p=c)||(p=e!==null&&e.memoizedState===null?!1:(bt.current&2)!==0),p&&(i=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(Ie){if(i?Kn(t):Yn(),(e=rt)?(e=zm(e,jr),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Vn!==null?{id:en,overflow:tn}:null,retryLane:536870912,hydrationErrors:null},n=op(e),n.return=t,t.child=n,jt=t,rt=null)):e=null,e===null)throw Qn(t);return fd(e)?t.lanes=32:t.lanes=536870912,null}var g=a.children;return a=a.fallback,i?(Yn(),i=t.mode,g=ss({mode:"hidden",children:g},i),a=Ra(a,i,n,null),g.return=t,a.return=t,g.sibling=a,t.child=g,a=t.child,a.memoizedState=Nc(n),a.childLanes=Rc(e,p,n),t.memoizedState=_c,Ll(null,a)):(Kn(t),Oc(t,g))}var x=e.memoizedState;if(x!==null&&(g=x.dehydrated,g!==null)){if(c)t.flags&256?(Kn(t),t.flags&=-257,t=jc(e,t,n)):t.memoizedState!==null?(Yn(),t.child=e.child,t.flags|=128,t=null):(Yn(),g=a.fallback,i=t.mode,a=ss({mode:"visible",children:a.children},i),g=Ra(g,i,n,null),g.flags|=2,a.return=t,g.return=t,a.sibling=g,t.child=a,Ia(t,e.child,null,n),a=t.child,a.memoizedState=Nc(n),a.childLanes=Rc(e,p,n),t.memoizedState=_c,t=Ll(null,a));else if(Kn(t),fd(g)){if(p=g.nextSibling&&g.nextSibling.dataset,p)var R=p.dgst;p=R,a=Error(u(419)),a.stack="",a.digest=p,Fl({value:a,source:null,stack:null}),t=jc(e,t,n)}else if(Ct||ko(e,t,n,!1),p=(n&e.childLanes)!==0,Ct||p){if(p=et,p!==null&&(a=$r(p,n),a!==0&&a!==x.retryLane))throw x.retryLane=a,Na(e,a),ur(p,e,a),Ac;dd(g)||vs(),t=jc(e,t,n)}else dd(g)?(t.flags|=192,t.child=e.child,t=null):(e=x.treeContext,rt=Pr(g.nextSibling),jt=t,Ie=!0,Hn=null,jr=!1,e!==null&&sp(t,e),t=Oc(t,a.children),t.flags|=4096);return t}return i?(Yn(),g=a.fallback,i=t.mode,x=e.child,R=x.sibling,a=gn(x,{mode:"hidden",children:a.children}),a.subtreeFlags=x.subtreeFlags&65011712,R!==null?g=gn(R,g):(g=Ra(g,i,n,null),g.flags|=2),g.return=t,a.return=t,a.sibling=g,t.child=a,Ll(null,a),a=t.child,g=e.child.memoizedState,g===null?g=Nc(n):(i=g.cachePool,i!==null?(x=Et._currentValue,i=i.parent!==x?{parent:x,pool:x}:i):i=hp(),g={baseLanes:g.baseLanes|n,cachePool:i}),a.memoizedState=g,a.childLanes=Rc(e,p,n),t.memoizedState=_c,Ll(e.child,a)):(Kn(t),n=e.child,e=n.sibling,n=gn(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function Oc(e,t){return t=ss({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function ss(e,t){return e=yr(22,e,null,t),e.lanes=0,e}function jc(e,t,n){return Ia(t,e.child,null,n),e=Oc(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function Dh(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),Ju(e.return,t,n)}function Pc(e,t,n,a,i,c){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:i,treeForkCount:c}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=i,p.treeForkCount=c)}function Ah(e,t,n){var a=t.pendingProps,i=a.revealOrder,c=a.tail;a=a.children;var p=bt.current,g=(p&2)!==0;if(g?(p=p&1|2,t.flags|=128):p&=1,$(bt,p),zt(e,t,a,n),a=Ie?Cl:0,!g&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&Dh(e,n,t);else if(e.tag===19)Dh(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(i){case"forwards":for(n=t.child,i=null;n!==null;)e=n.alternate,e!==null&&Xi(e)===null&&(i=n),n=n.sibling;n=i,n===null?(i=t.child,t.child=null):(i=n.sibling,n.sibling=null),Pc(t,!1,i,n,c,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,i=t.child,t.child=null;i!==null;){if(e=i.alternate,e!==null&&Xi(e)===null){t.child=i;break}e=i.sibling,i.sibling=n,n=i,i=e}Pc(t,!0,n,null,c,a);break;case"together":Pc(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function xn(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),ra|=t.lanes,(n&t.childLanes)===0)if(e!==null){if(ko(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(u(153));if(t.child!==null){for(e=t.child,n=gn(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=gn(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function zc(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&Ui(e)))}function my(e,t,n){switch(t.tag){case 3:Ge(t,t.stateNode.containerInfo),Gn(t,Et,e.memoizedState.cache),Oa();break;case 27:case 5:ct(t);break;case 4:Ge(t,t.stateNode.containerInfo);break;case 10:Gn(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,ic(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(Kn(t),t.flags|=128,null):(n&t.child.childLanes)!==0?Fh(e,t,n):(Kn(t),e=xn(e,t,n),e!==null?e.sibling:null);Kn(t);break;case 19:var i=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||(ko(e,t,n,!1),a=(n&t.childLanes)!==0),i){if(a)return Ah(e,t,n);t.flags|=128}if(i=t.memoizedState,i!==null&&(i.rendering=null,i.tail=null,i.lastEffect=null),$(bt,bt.current),a)break;return null;case 22:return t.lanes=0,kh(e,t,n,t.pendingProps);case 24:Gn(t,Et,e.memoizedState.cache)}return xn(e,t,n)}function Bh(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)Ct=!0;else{if(!zc(e,n)&&(t.flags&128)===0)return Ct=!1,my(e,t,n);Ct=(e.flags&131072)!==0}else Ct=!1,Ie&&(t.flags&1048576)!==0&&ip(t,Cl,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=Ta(t.elementType),t.type=e,typeof e=="function")$u(e)?(a=$a(e,a),t.tag=1,t=Sh(null,t,e,a,n)):(t.tag=0,t=Bc(null,t,e,a,n));else{if(e!=null){var i=e.$$typeof;if(i===F){t.tag=11,t=vh(null,t,e,a,n);break e}else if(i===Q){t.tag=14,t=bh(null,t,e,a,n);break e}}throw t=De(e)||e,Error(u(306,t,""))}}return t;case 0:return Bc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,i=$a(a,t.pendingProps),Sh(e,t,a,i,n);case 3:e:{if(Ge(t,t.stateNode.containerInfo),e===null)throw Error(u(387));a=t.pendingProps;var c=t.memoizedState;i=c.element,rc(e,t),Ol(t,a,null,n);var p=t.memoizedState;if(a=p.cache,Gn(t,Et,a),a!==c.cache&&Xu(t,[Et],n,!0),Rl(),a=p.element,c.isDehydrated)if(c={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=c,t.memoizedState=c,t.flags&256){t=Ch(e,t,a,n);break e}else if(a!==i){i=Nr(Error(u(424)),t),Fl(i),t=Ch(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(rt=Pr(e.firstChild),jt=t,Ie=!0,Hn=null,jr=!0,n=kp(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(Oa(),a===i){t=xn(e,t,n);break e}zt(e,t,a,n)}t=t.child}return t;case 26:return is(e,t),e===null?(n=Um(t.type,null,t.pendingProps,null))?t.memoizedState=n:Ie||(n=t.type,e=t.pendingProps,a=Fs(Y.current).createElement(n),a[Bt]=t,a[$t]=e,Tt(a,n,e),gt(a),t.stateNode=a):t.memoizedState=Um(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return ct(t),e===null&&Ie&&(a=t.stateNode=Im(t.type,t.pendingProps,Y.current),jt=t,jr=!0,i=rt,ia(t.type)?(pd=i,rt=Pr(a.firstChild)):rt=i),zt(e,t,t.pendingProps.children,n),is(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&Ie&&((i=a=rt)&&(a=qy(a,t.type,t.pendingProps,jr),a!==null?(t.stateNode=a,jt=t,rt=Pr(a.firstChild),jr=!1,i=!0):i=!1),i||Qn(t)),ct(t),i=t.type,c=t.pendingProps,p=e!==null?e.memoizedProps:null,a=c.children,sd(i,c)?a=null:p!==null&&sd(i,p)&&(t.flags|=32),t.memoizedState!==null&&(i=uc(e,t,ly,null,null,n),Yl._currentValue=i),is(e,t),zt(e,t,a,n),t.child;case 6:return e===null&&Ie&&((e=n=rt)&&(n=Wy(n,t.pendingProps,jr),n!==null?(t.stateNode=n,jt=t,rt=null,e=!0):e=!1),e||Qn(t)),null;case 13:return Fh(e,t,n);case 4:return Ge(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=Ia(t,null,a,n):zt(e,t,a,n),t.child;case 11:return vh(e,t,t.type,t.pendingProps,n);case 7:return zt(e,t,t.pendingProps,n),t.child;case 8:return zt(e,t,t.pendingProps.children,n),t.child;case 12:return zt(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,Gn(t,t.type,a.value),zt(e,t,a.children,n),t.child;case 9:return i=t.type._context,a=t.pendingProps.children,Pa(t),i=Pt(i),a=a(i),t.flags|=1,zt(e,t,a,n),t.child;case 14:return bh(e,t,t.type,t.pendingProps,n);case 15:return yh(e,t,t.type,t.pendingProps,n);case 19:return Ah(e,t,n);case 31:return hy(e,t,n);case 22:return kh(e,t,n,t.pendingProps);case 24:return Pa(t),a=Pt(Et),e===null?(i=Yu(),i===null&&(i=et,c=Zu(),i.pooledCache=c,c.refCount++,c!==null&&(i.pooledCacheLanes|=n),i=c),t.memoizedState={parent:a,cache:i},tc(t),Gn(t,Et,i)):((e.lanes&n)!==0&&(rc(e,t),Ol(t,null,null,n),Rl()),i=e.memoizedState,c=t.memoizedState,i.parent!==a?(i={parent:a,cache:a},t.memoizedState=i,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=i),Gn(t,Et,a)):(a=c.cache,Gn(t,Et,a),a!==i.cache&&Xu(t,[Et],n,!0))),zt(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(u(156,t.tag))}function En(e){e.flags|=4}function Tc(e,t,n,a,i){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(i&335544128)===i)if(e.stateNode.complete)e.flags|=8192;else if(rm())e.flags|=8192;else throw La=Hi,ec}else e.flags&=-16777217}function _h(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!Qm(t))if(rm())e.flags|=8192;else throw La=Hi,ec}function us(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?xi():536870912,e.lanes|=t,Ro|=t)}function Il(e,t){if(!Ie)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function nt(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var i=e.child;i!==null;)n|=i.lanes|i.childLanes,a|=i.subtreeFlags&65011712,a|=i.flags&65011712,i.return=e,i=i.sibling;else for(i=e.child;i!==null;)n|=i.lanes|i.childLanes,a|=i.subtreeFlags,a|=i.flags,i.return=e,i=i.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function gy(e,t,n){var a=t.pendingProps;switch(Vu(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return nt(t),null;case 1:return nt(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),yn(Et),qe(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(yo(t)?En(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Qu())),nt(t),null;case 26:var i=t.type,c=t.memoizedState;return e===null?(En(t),c!==null?(nt(t),_h(t,c)):(nt(t),Tc(t,i,null,a,n))):c?c!==e.memoizedState?(En(t),nt(t),_h(t,c)):(nt(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&En(t),nt(t),Tc(t,i,e,a,n)),null;case 27:if($e(t),n=Y.current,i=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&En(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return nt(t),null}e=ee.current,yo(t)?up(t):(e=Im(i,a,n),t.stateNode=e,En(t))}return nt(t),null;case 5:if($e(t),i=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&En(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return nt(t),null}if(c=ee.current,yo(t))up(t);else{var p=Fs(Y.current);switch(c){case 1:c=p.createElementNS("http://www.w3.org/2000/svg",i);break;case 2:c=p.createElementNS("http://www.w3.org/1998/Math/MathML",i);break;default:switch(i){case"svg":c=p.createElementNS("http://www.w3.org/2000/svg",i);break;case"math":c=p.createElementNS("http://www.w3.org/1998/Math/MathML",i);break;case"script":c=p.createElement("div"),c.innerHTML="<script><\/script>",c=c.removeChild(c.firstChild);break;case"select":c=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?c.multiple=!0:a.size&&(c.size=a.size);break;default:c=typeof a.is=="string"?p.createElement(i,{is:a.is}):p.createElement(i)}}c[Bt]=t,c[$t]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)c.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=c;e:switch(Tt(c,i,a),i){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&En(t)}}return nt(t),Tc(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&En(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(u(166));if(e=Y.current,yo(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,i=jt,i!==null)switch(i.tag){case 27:case 5:a=i.memoizedProps}e[Bt]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||Am(e.nodeValue,n)),e||Qn(t,!0)}else e=Fs(e).createTextNode(a),e[Bt]=t,t.stateNode=e}return nt(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=yo(t),n!==null){if(e===null){if(!a)throw Error(u(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(557));e[Bt]=t}else Oa(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;nt(t),e=!1}else n=Qu(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(wr(t),t):(wr(t),null);if((t.flags&128)!==0)throw Error(u(558))}return nt(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(i=yo(t),a!==null&&a.dehydrated!==null){if(e===null){if(!i)throw Error(u(318));if(i=t.memoizedState,i=i!==null?i.dehydrated:null,!i)throw Error(u(317));i[Bt]=t}else Oa(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;nt(t),i=!1}else i=Qu(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=i),i=!0;if(!i)return t.flags&256?(wr(t),t):(wr(t),null)}return wr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,i=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(i=a.alternate.memoizedState.cachePool.pool),c=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(c=a.memoizedState.cachePool.pool),c!==i&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),us(t,t.updateQueue),nt(t),null);case 4:return qe(),e===null&&nd(t.stateNode.containerInfo),nt(t),null;case 10:return yn(t.type),nt(t),null;case 19:if(z(bt),a=t.memoizedState,a===null)return nt(t),null;if(i=(t.flags&128)!==0,c=a.rendering,c===null)if(i)Il(a,!1);else{if(pt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(c=Xi(e),c!==null){for(t.flags|=128,Il(a,!1),e=c.updateQueue,t.updateQueue=e,us(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)ap(n,e),n=n.sibling;return $(bt,bt.current&1|2),Ie&&vn(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&Vt()>hs&&(t.flags|=128,i=!0,Il(a,!1),t.lanes=4194304)}else{if(!i)if(e=Xi(c),e!==null){if(t.flags|=128,i=!0,e=e.updateQueue,t.updateQueue=e,us(t,e),Il(a,!0),a.tail===null&&a.tailMode==="hidden"&&!c.alternate&&!Ie)return nt(t),null}else 2*Vt()-a.renderingStartTime>hs&&n!==536870912&&(t.flags|=128,i=!0,Il(a,!1),t.lanes=4194304);a.isBackwards?(c.sibling=t.child,t.child=c):(e=a.last,e!==null?e.sibling=c:t.child=c,a.last=c)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=Vt(),e.sibling=null,n=bt.current,$(bt,i?n&1|2:n&1),Ie&&vn(t,a.treeForkCount),e):(nt(t),null);case 22:case 23:return wr(t),lc(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(nt(t),t.subtreeFlags&6&&(t.flags|=8192)):nt(t),n=t.updateQueue,n!==null&&us(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&z(za),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),yn(Et),nt(t),null;case 25:return null;case 30:return null}throw Error(u(156,t.tag))}function vy(e,t){switch(Vu(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return yn(Et),qe(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return $e(t),null;case 31:if(t.memoizedState!==null){if(wr(t),t.alternate===null)throw Error(u(340));Oa()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(wr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(u(340));Oa()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return z(bt),null;case 4:return qe(),null;case 10:return yn(t.type),null;case 22:case 23:return wr(t),lc(),e!==null&&z(za),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return yn(Et),null;case 25:return null;default:return null}}function Nh(e,t){switch(Vu(t),t.tag){case 3:yn(Et),qe();break;case 26:case 27:case 5:$e(t);break;case 4:qe();break;case 31:t.memoizedState!==null&&wr(t);break;case 13:wr(t);break;case 19:z(bt);break;case 10:yn(t.type);break;case 22:case 23:wr(t),lc(),e!==null&&z(za);break;case 24:yn(Et)}}function Ml(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var i=a.next;n=i;do{if((n.tag&e)===e){a=void 0;var c=n.create,p=n.inst;a=c(),p.destroy=a}n=n.next}while(n!==i)}}catch(g){Xe(t,t.return,g)}}function ea(e,t,n){try{var a=t.updateQueue,i=a!==null?a.lastEffect:null;if(i!==null){var c=i.next;a=c;do{if((a.tag&e)===e){var p=a.inst,g=p.destroy;if(g!==void 0){p.destroy=void 0,i=t;var x=n,R=g;try{R()}catch(L){Xe(i,x,L)}}}a=a.next}while(a!==c)}}catch(L){Xe(t,t.return,L)}}function Rh(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{xp(t,n)}catch(a){Xe(e,e.return,a)}}}function Oh(e,t,n){n.props=$a(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){Xe(e,t,a)}}function $l(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(i){Xe(e,t,i)}}function rn(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(i){Xe(e,t,i)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(i){Xe(e,t,i)}else n.current=null}function jh(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(i){Xe(e,e.return,i)}}function Lc(e,t,n){try{var a=e.stateNode;Ty(a,e.type,n,t),a[$t]=t}catch(i){Xe(e,e.return,i)}}function Ph(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&ia(e.type)||e.tag===4}function Ic(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||Ph(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&ia(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Mc(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=hn));else if(a!==4&&(a===27&&ia(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(Mc(e,t,n),e=e.sibling;e!==null;)Mc(e,t,n),e=e.sibling}function cs(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&ia(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(cs(e,t,n),e=e.sibling;e!==null;)cs(e,t,n),e=e.sibling}function zh(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,i=t.attributes;i.length;)t.removeAttributeNode(i[0]);Tt(t,a,n),t[Bt]=e,t[$t]=n}catch(c){Xe(e,e.return,c)}}var Sn=!1,Ft=!1,$c=!1,Th=typeof WeakSet=="function"?WeakSet:Set,Ot=null;function by(e,t){if(e=e.containerInfo,ld=Os,e=Jf(e),ju(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var i=a.anchorOffset,c=a.focusNode;a=a.focusOffset;try{n.nodeType,c.nodeType}catch{n=null;break e}var p=0,g=-1,x=-1,R=0,L=0,H=e,j=null;t:for(;;){for(var T;H!==n||i!==0&&H.nodeType!==3||(g=p+i),H!==c||a!==0&&H.nodeType!==3||(x=p+a),H.nodeType===3&&(p+=H.nodeValue.length),(T=H.firstChild)!==null;)j=H,H=T;for(;;){if(H===e)break t;if(j===n&&++R===i&&(g=p),j===c&&++L===a&&(x=p),(T=H.nextSibling)!==null)break;H=j,j=H.parentNode}H=T}n=g===-1||x===-1?null:{start:g,end:x}}else n=null}n=n||{start:0,end:0}}else n=null;for(id={focusedElem:e,selectionRange:n},Os=!1,Ot=t;Ot!==null;)if(t=Ot,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Ot=e;else for(;Ot!==null;){switch(t=Ot,c=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)i=e[n],i.ref.impl=i.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&c!==null){e=void 0,n=t,i=c.memoizedProps,c=c.memoizedState,a=n.stateNode;try{var le=$a(n.type,i);e=a.getSnapshotBeforeUpdate(le,c),a.__reactInternalSnapshotBeforeUpdate=e}catch(ye){Xe(n,n.return,ye)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)cd(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":cd(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(u(163))}if(e=t.sibling,e!==null){e.return=t.return,Ot=e;break}Ot=t.return}}function Lh(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:Fn(e,n),a&4&&Ml(5,n);break;case 1:if(Fn(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){Xe(n,n.return,p)}else{var i=$a(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(i,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){Xe(n,n.return,p)}}a&64&&Rh(n),a&512&&$l(n,n.return);break;case 3:if(Fn(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{xp(e,t)}catch(p){Xe(n,n.return,p)}}break;case 27:t===null&&a&4&&zh(n);case 26:case 5:Fn(e,n),t===null&&a&4&&jh(n),a&512&&$l(n,n.return);break;case 12:Fn(e,n);break;case 31:Fn(e,n),a&4&&$h(e,n);break;case 13:Fn(e,n),a&4&&Uh(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Dy.bind(null,n),Vy(e,n))));break;case 22:if(a=n.memoizedState!==null||Sn,!a){t=t!==null&&t.memoizedState!==null||Ft,i=Sn;var c=Ft;Sn=a,(Ft=t)&&!c?Dn(e,n,(n.subtreeFlags&8772)!==0):Fn(e,n),Sn=i,Ft=c}break;case 30:break;default:Fn(e,n)}}function Ih(e){var t=e.alternate;t!==null&&(e.alternate=null,Ih(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&fn(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var lt=null,or=!1;function Cn(e,t,n){for(n=n.child;n!==null;)Mh(e,t,n),n=n.sibling}function Mh(e,t,n){if(Ht&&typeof Ht.onCommitFiberUnmount=="function")try{Ht.onCommitFiberUnmount(Ln,n)}catch{}switch(n.tag){case 26:Ft||rn(n,t),Cn(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:Ft||rn(n,t);var a=lt,i=or;ia(n.type)&&(lt=n.stateNode,or=!1),Cn(e,t,n),Xl(n.stateNode),lt=a,or=i;break;case 5:Ft||rn(n,t);case 6:if(a=lt,i=or,lt=null,Cn(e,t,n),lt=a,or=i,lt!==null)if(or)try{(lt.nodeType===9?lt.body:lt.nodeName==="HTML"?lt.ownerDocument.body:lt).removeChild(n.stateNode)}catch(c){Xe(n,t,c)}else try{lt.removeChild(n.stateNode)}catch(c){Xe(n,t,c)}break;case 18:lt!==null&&(or?(e=lt,jm(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),Mo(e)):jm(lt,n.stateNode));break;case 4:a=lt,i=or,lt=n.stateNode.containerInfo,or=!0,Cn(e,t,n),lt=a,or=i;break;case 0:case 11:case 14:case 15:ea(2,n,t),Ft||ea(4,n,t),Cn(e,t,n);break;case 1:Ft||(rn(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&Oh(n,t,a)),Cn(e,t,n);break;case 21:Cn(e,t,n);break;case 22:Ft=(a=Ft)||n.memoizedState!==null,Cn(e,t,n),Ft=a;break;default:Cn(e,t,n)}}function $h(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{Mo(e)}catch(n){Xe(t,t.return,n)}}}function Uh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{Mo(e)}catch(n){Xe(t,t.return,n)}}function yy(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Th),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Th),t;default:throw Error(u(435,e.tag))}}function ds(e,t){var n=yy(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var i=Ay.bind(null,e,a);a.then(i,i)}})}function lr(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var i=n[a],c=e,p=t,g=p;e:for(;g!==null;){switch(g.tag){case 27:if(ia(g.type)){lt=g.stateNode,or=!1;break e}break;case 5:lt=g.stateNode,or=!1;break e;case 3:case 4:lt=g.stateNode.containerInfo,or=!0;break e}g=g.return}if(lt===null)throw Error(u(160));Mh(c,p,i),lt=null,or=!1,c=i.alternate,c!==null&&(c.return=null),i.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)qh(t,e),t=t.sibling}var Qr=null;function qh(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:lr(t,e),ir(e),a&4&&(ea(3,e,e.return),Ml(3,e),ea(5,e,e.return));break;case 1:lr(t,e),ir(e),a&512&&(Ft||n===null||rn(n,n.return)),a&64&&Sn&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var i=Qr;if(lr(t,e),ir(e),a&512&&(Ft||n===null||rn(n,n.return)),a&4){var c=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,i=i.ownerDocument||i;t:switch(a){case"title":c=i.getElementsByTagName("title")[0],(!c||c[dn]||c[Bt]||c.namespaceURI==="http://www.w3.org/2000/svg"||c.hasAttribute("itemprop"))&&(c=i.createElement(a),i.head.insertBefore(c,i.querySelector("head > title"))),Tt(c,a,n),c[Bt]=e,gt(c),a=c;break e;case"link":var p=Vm("link","href",i).get(a+(n.href||""));if(p){for(var g=0;g<p.length;g++)if(c=p[g],c.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&c.getAttribute("rel")===(n.rel==null?null:n.rel)&&c.getAttribute("title")===(n.title==null?null:n.title)&&c.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(g,1);break t}}c=i.createElement(a),Tt(c,a,n),i.head.appendChild(c);break;case"meta":if(p=Vm("meta","content",i).get(a+(n.content||""))){for(g=0;g<p.length;g++)if(c=p[g],c.getAttribute("content")===(n.content==null?null:""+n.content)&&c.getAttribute("name")===(n.name==null?null:n.name)&&c.getAttribute("property")===(n.property==null?null:n.property)&&c.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&c.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(g,1);break t}}c=i.createElement(a),Tt(c,a,n),i.head.appendChild(c);break;default:throw Error(u(468,a))}c[Bt]=e,gt(c),a=c}e.stateNode=a}else Hm(i,e.type,e.stateNode);else e.stateNode=Wm(i,a,e.memoizedProps);else c!==a?(c===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):c.count--,a===null?Hm(i,e.type,e.stateNode):Wm(i,a,e.memoizedProps)):a===null&&e.stateNode!==null&&Lc(e,e.memoizedProps,n.memoizedProps)}break;case 27:lr(t,e),ir(e),a&512&&(Ft||n===null||rn(n,n.return)),n!==null&&a&4&&Lc(e,e.memoizedProps,n.memoizedProps);break;case 5:if(lr(t,e),ir(e),a&512&&(Ft||n===null||rn(n,n.return)),e.flags&32){i=e.stateNode;try{Yr(i,"")}catch(le){Xe(e,e.return,le)}}a&4&&e.stateNode!=null&&(i=e.memoizedProps,Lc(e,i,n!==null?n.memoizedProps:i)),a&1024&&($c=!0);break;case 6:if(lr(t,e),ir(e),a&4){if(e.stateNode===null)throw Error(u(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(le){Xe(e,e.return,le)}}break;case 3:if(Bs=null,i=Qr,Qr=Ds(t.containerInfo),lr(t,e),Qr=i,ir(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{Mo(t.containerInfo)}catch(le){Xe(e,e.return,le)}$c&&($c=!1,Wh(e));break;case 4:a=Qr,Qr=Ds(e.stateNode.containerInfo),lr(t,e),ir(e),Qr=a;break;case 12:lr(t,e),ir(e);break;case 31:lr(t,e),ir(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,ds(e,a)));break;case 13:lr(t,e),ir(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(ps=Vt()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,ds(e,a)));break;case 22:i=e.memoizedState!==null;var x=n!==null&&n.memoizedState!==null,R=Sn,L=Ft;if(Sn=R||i,Ft=L||x,lr(t,e),Ft=L,Sn=R,ir(e),a&8192)e:for(t=e.stateNode,t._visibility=i?t._visibility&-2:t._visibility|1,i&&(n===null||x||Sn||Ft||Ua(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){x=n=t;try{if(c=x.stateNode,i)p=c.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{g=x.stateNode;var H=x.memoizedProps.style,j=H!=null&&H.hasOwnProperty("display")?H.display:null;g.style.display=j==null||typeof j=="boolean"?"":(""+j).trim()}}catch(le){Xe(x,x.return,le)}}}else if(t.tag===6){if(n===null){x=t;try{x.stateNode.nodeValue=i?"":x.memoizedProps}catch(le){Xe(x,x.return,le)}}}else if(t.tag===18){if(n===null){x=t;try{var T=x.stateNode;i?Pm(T,!0):Pm(x.stateNode,!1)}catch(le){Xe(x,x.return,le)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,ds(e,n))));break;case 19:lr(t,e),ir(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,ds(e,a)));break;case 30:break;case 21:break;default:lr(t,e),ir(e)}}function ir(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(Ph(a)){n=a;break}a=a.return}if(n==null)throw Error(u(160));switch(n.tag){case 27:var i=n.stateNode,c=Ic(e);cs(e,c,i);break;case 5:var p=n.stateNode;n.flags&32&&(Yr(p,""),n.flags&=-33);var g=Ic(e);cs(e,g,p);break;case 3:case 4:var x=n.stateNode.containerInfo,R=Ic(e);Mc(e,R,x);break;default:throw Error(u(161))}}catch(L){Xe(e,e.return,L)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Wh(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Wh(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function Fn(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Lh(e,t.alternate,t),t=t.sibling}function Ua(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:ea(4,t,t.return),Ua(t);break;case 1:rn(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&Oh(t,t.return,n),Ua(t);break;case 27:Xl(t.stateNode);case 26:case 5:rn(t,t.return),Ua(t);break;case 22:t.memoizedState===null&&Ua(t);break;case 30:Ua(t);break;default:Ua(t)}e=e.sibling}}function Dn(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,i=e,c=t,p=c.flags;switch(c.tag){case 0:case 11:case 15:Dn(i,c,n),Ml(4,c);break;case 1:if(Dn(i,c,n),a=c,i=a.stateNode,typeof i.componentDidMount=="function")try{i.componentDidMount()}catch(R){Xe(a,a.return,R)}if(a=c,i=a.updateQueue,i!==null){var g=a.stateNode;try{var x=i.shared.hiddenCallbacks;if(x!==null)for(i.shared.hiddenCallbacks=null,i=0;i<x.length;i++)wp(x[i],g)}catch(R){Xe(a,a.return,R)}}n&&p&64&&Rh(c),$l(c,c.return);break;case 27:zh(c);case 26:case 5:Dn(i,c,n),n&&a===null&&p&4&&jh(c),$l(c,c.return);break;case 12:Dn(i,c,n);break;case 31:Dn(i,c,n),n&&p&4&&$h(i,c);break;case 13:Dn(i,c,n),n&&p&4&&Uh(i,c);break;case 22:c.memoizedState===null&&Dn(i,c,n),$l(c,c.return);break;case 30:break;default:Dn(i,c,n)}t=t.sibling}}function Uc(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&Dl(n))}function qc(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Dl(e))}function Gr(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Vh(e,t,n,a),t=t.sibling}function Vh(e,t,n,a){var i=t.flags;switch(t.tag){case 0:case 11:case 15:Gr(e,t,n,a),i&2048&&Ml(9,t);break;case 1:Gr(e,t,n,a);break;case 3:Gr(e,t,n,a),i&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Dl(e)));break;case 12:if(i&2048){Gr(e,t,n,a),e=t.stateNode;try{var c=t.memoizedProps,p=c.id,g=c.onPostCommit;typeof g=="function"&&g(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(x){Xe(t,t.return,x)}}else Gr(e,t,n,a);break;case 31:Gr(e,t,n,a);break;case 13:Gr(e,t,n,a);break;case 23:break;case 22:c=t.stateNode,p=t.alternate,t.memoizedState!==null?c._visibility&2?Gr(e,t,n,a):Ul(e,t):c._visibility&2?Gr(e,t,n,a):(c._visibility|=2,Bo(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),i&2048&&Uc(p,t);break;case 24:Gr(e,t,n,a),i&2048&&qc(t.alternate,t);break;default:Gr(e,t,n,a)}}function Bo(e,t,n,a,i){for(i=i&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var c=e,p=t,g=n,x=a,R=p.flags;switch(p.tag){case 0:case 11:case 15:Bo(c,p,g,x,i),Ml(8,p);break;case 23:break;case 22:var L=p.stateNode;p.memoizedState!==null?L._visibility&2?Bo(c,p,g,x,i):Ul(c,p):(L._visibility|=2,Bo(c,p,g,x,i)),i&&R&2048&&Uc(p.alternate,p);break;case 24:Bo(c,p,g,x,i),i&&R&2048&&qc(p.alternate,p);break;default:Bo(c,p,g,x,i)}t=t.sibling}}function Ul(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,i=a.flags;switch(a.tag){case 22:Ul(n,a),i&2048&&Uc(a.alternate,a);break;case 24:Ul(n,a),i&2048&&qc(a.alternate,a);break;default:Ul(n,a)}t=t.sibling}}var ql=8192;function _o(e,t,n){if(e.subtreeFlags&ql)for(e=e.child;e!==null;)Hh(e,t,n),e=e.sibling}function Hh(e,t,n){switch(e.tag){case 26:_o(e,t,n),e.flags&ql&&e.memoizedState!==null&&nk(n,Qr,e.memoizedState,e.memoizedProps);break;case 5:_o(e,t,n);break;case 3:case 4:var a=Qr;Qr=Ds(e.stateNode.containerInfo),_o(e,t,n),Qr=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=ql,ql=16777216,_o(e,t,n),ql=a):_o(e,t,n));break;default:_o(e,t,n)}}function Qh(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Wl(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Ot=a,Jh(a,e)}Qh(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Gh(e),e=e.sibling}function Gh(e){switch(e.tag){case 0:case 11:case 15:Wl(e),e.flags&2048&&ea(9,e,e.return);break;case 3:Wl(e);break;case 12:Wl(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,fs(e)):Wl(e);break;default:Wl(e)}}function fs(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Ot=a,Jh(a,e)}Qh(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:ea(8,t,t.return),fs(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,fs(t));break;default:fs(t)}e=e.sibling}}function Jh(e,t){for(;Ot!==null;){var n=Ot;switch(n.tag){case 0:case 11:case 15:ea(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:Dl(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,Ot=a;else e:for(n=e;Ot!==null;){a=Ot;var i=a.sibling,c=a.return;if(Ih(a),a===n){Ot=null;break e}if(i!==null){i.return=c,Ot=i;break e}Ot=c}}}var ky={getCacheForType:function(e){var t=Pt(Et),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return Pt(Et).controller.signal}},wy=typeof WeakMap=="function"?WeakMap:Map,Qe=0,et=null,Pe=null,Te=0,Je=0,xr=null,ta=!1,No=!1,Wc=!1,An=0,pt=0,ra=0,qa=0,Vc=0,Er=0,Ro=0,Vl=null,sr=null,Hc=!1,ps=0,Xh=0,hs=1/0,ms=null,na=null,_t=0,aa=null,Oo=null,Bn=0,Qc=0,Gc=null,Zh=null,Hl=0,Jc=null;function Sr(){return(Qe&2)!==0&&Te!==0?Te&-Te:q.T!==null?td():Ur()}function Kh(){if(Er===0)if((Te&536870912)===0||Ie){var e=sn;sn<<=1,(sn&3932160)===0&&(sn=262144),Er=e}else Er=536870912;return e=kr.current,e!==null&&(e.flags|=32),Er}function ur(e,t,n){(e===et&&(Je===2||Je===9)||e.cancelPendingCommit!==null)&&(jo(e,0),oa(e,Te,Er,!1)),Mr(e,n),((Qe&2)===0||e!==et)&&(e===et&&((Qe&2)===0&&(qa|=n),pt===4&&oa(e,Te,Er,!1)),nn(e))}function Yh(e,t,n){if((Qe&6)!==0)throw Error(u(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||Re(e,t),i=a?Sy(e,t):Zc(e,t,!0),c=a;do{if(i===0){No&&!a&&oa(e,t,0,!1);break}else{if(n=e.current.alternate,c&&!xy(n)){i=Zc(e,t,!1),c=!1;continue}if(i===2){if(c=t,e.errorRecoveryDisabledLanes&c)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var g=e;i=Vl;var x=g.current.memoizedState.isDehydrated;if(x&&(jo(g,p).flags|=256),p=Zc(g,p,!1),p!==2){if(Wc&&!x){g.errorRecoveryDisabledLanes|=c,qa|=c,i=4;break e}c=sr,sr=i,c!==null&&(sr===null?sr=c:sr.push.apply(sr,c))}i=p}if(c=!1,i!==2)continue}}if(i===1){jo(e,0),oa(e,t,0,!0);break}e:{switch(a=e,c=i,c){case 0:case 1:throw Error(u(345));case 4:if((t&4194048)!==t)break;case 6:oa(a,t,Er,!ta);break e;case 2:sr=null;break;case 3:case 5:break;default:throw Error(u(329))}if((t&62914560)===t&&(i=ps+300-Vt(),10<i)){if(oa(a,t,Er,!ta),mt(a,0,!0)!==0)break e;Bn=t,a.timeoutHandle=Rm(em.bind(null,a,n,sr,ms,Hc,t,Er,qa,Ro,ta,c,"Throttled",-0,0),i);break e}em(a,n,sr,ms,Hc,t,Er,qa,Ro,ta,c,null,-0,0)}}break}while(!0);nn(e)}function em(e,t,n,a,i,c,p,g,x,R,L,H,j,T){if(e.timeoutHandle=-1,H=t.subtreeFlags,H&8192||(H&16785408)===16785408){H={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:hn},Hh(t,c,H);var le=(c&62914560)===c?ps-Vt():(c&4194048)===c?Xh-Vt():0;if(le=ak(H,le),le!==null){Bn=c,e.cancelPendingCommit=le(sm.bind(null,e,t,c,n,a,i,p,g,x,L,H,null,j,T)),oa(e,c,p,!R);return}}sm(e,t,c,n,a,i,p,g,x)}function xy(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var i=n[a],c=i.getSnapshot;i=i.value;try{if(!br(c(),i))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function oa(e,t,n,a){t&=~Vc,t&=~qa,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var i=t;0<i;){var c=31-Qt(i),p=1<<c;a[c]=-1,i&=~p}n!==0&&Ca(e,n,t)}function gs(){return(Qe&6)===0?(Ql(0),!1):!0}function Xc(){if(Pe!==null){if(Je===0)var e=Pe.return;else e=Pe,bn=ja=null,fc(e),So=null,Bl=0,e=Pe;for(;e!==null;)Nh(e.alternate,e),e=e.return;Pe=null}}function jo(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,My(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),Bn=0,Xc(),et=e,Pe=n=gn(e.current,null),Te=t,Je=0,xr=null,ta=!1,No=Re(e,t),Wc=!1,Ro=Er=Vc=qa=ra=pt=0,sr=Vl=null,Hc=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var i=31-Qt(a),c=1<<i;t|=e[i],a&=~c}return An=t,Ti(),n}function tm(e,t){Be=null,q.H=Tl,t===Eo||t===Vi?(t=vp(),Je=3):t===ec?(t=vp(),Je=4):Je=t===Ac?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,xr=t,Pe===null&&(pt=1,os(e,Nr(t,e.current)))}function rm(){var e=kr.current;return e===null?!0:(Te&4194048)===Te?Hr===null:(Te&62914560)===Te||(Te&536870912)!==0?e===Hr:!1}function nm(){var e=q.H;return q.H=Tl,e===null?Tl:e}function am(){var e=q.A;return q.A=ky,e}function vs(){pt=4,ta||(Te&4194048)!==Te&&kr.current!==null||(No=!0),(ra&134217727)===0&&(qa&134217727)===0||et===null||oa(et,Te,Er,!1)}function Zc(e,t,n){var a=Qe;Qe|=2;var i=nm(),c=am();(et!==e||Te!==t)&&(ms=null,jo(e,t)),t=!1;var p=pt;e:do try{if(Je!==0&&Pe!==null){var g=Pe,x=xr;switch(Je){case 8:Xc(),p=6;break e;case 3:case 2:case 9:case 6:kr.current===null&&(t=!0);var R=Je;if(Je=0,xr=null,Po(e,g,x,R),n&&No){p=0;break e}break;default:R=Je,Je=0,xr=null,Po(e,g,x,R)}}Ey(),p=pt;break}catch(L){tm(e,L)}while(!0);return t&&e.shellSuspendCounter++,bn=ja=null,Qe=a,q.H=i,q.A=c,Pe===null&&(et=null,Te=0,Ti()),p}function Ey(){for(;Pe!==null;)om(Pe)}function Sy(e,t){var n=Qe;Qe|=2;var a=nm(),i=am();et!==e||Te!==t?(ms=null,hs=Vt()+500,jo(e,t)):No=Re(e,t);e:do try{if(Je!==0&&Pe!==null){t=Pe;var c=xr;t:switch(Je){case 1:Je=0,xr=null,Po(e,t,c,1);break;case 2:case 9:if(mp(c)){Je=0,xr=null,lm(t);break}t=function(){Je!==2&&Je!==9||et!==e||(Je=7),nn(e)},c.then(t,t);break e;case 3:Je=7;break e;case 4:Je=5;break e;case 7:mp(c)?(Je=0,xr=null,lm(t)):(Je=0,xr=null,Po(e,t,c,7));break;case 5:var p=null;switch(Pe.tag){case 26:p=Pe.memoizedState;case 5:case 27:var g=Pe;if(p?Qm(p):g.stateNode.complete){Je=0,xr=null;var x=g.sibling;if(x!==null)Pe=x;else{var R=g.return;R!==null?(Pe=R,bs(R)):Pe=null}break t}}Je=0,xr=null,Po(e,t,c,5);break;case 6:Je=0,xr=null,Po(e,t,c,6);break;case 8:Xc(),pt=6;break e;default:throw Error(u(462))}}Cy();break}catch(L){tm(e,L)}while(!0);return bn=ja=null,q.H=a,q.A=i,Qe=n,Pe!==null?0:(et=null,Te=0,Ti(),pt)}function Cy(){for(;Pe!==null&&!ln();)om(Pe)}function om(e){var t=Bh(e.alternate,e,An);e.memoizedProps=e.pendingProps,t===null?bs(e):Pe=t}function lm(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=Eh(n,t,t.pendingProps,t.type,void 0,Te);break;case 11:t=Eh(n,t,t.pendingProps,t.type.render,t.ref,Te);break;case 5:fc(t);default:Nh(n,t),t=Pe=ap(t,An),t=Bh(n,t,An)}e.memoizedProps=e.pendingProps,t===null?bs(e):Pe=t}function Po(e,t,n,a){bn=ja=null,fc(t),So=null,Bl=0;var i=t.return;try{if(py(e,i,t,n,Te)){pt=1,os(e,Nr(n,e.current)),Pe=null;return}}catch(c){if(i!==null)throw Pe=i,c;pt=1,os(e,Nr(n,e.current)),Pe=null;return}t.flags&32768?(Ie||a===1?e=!0:No||(Te&536870912)!==0?e=!1:(ta=e=!0,(a===2||a===9||a===3||a===6)&&(a=kr.current,a!==null&&a.tag===13&&(a.flags|=16384))),im(t,e)):bs(t)}function bs(e){var t=e;do{if((t.flags&32768)!==0){im(t,ta);return}e=t.return;var n=gy(t.alternate,t,An);if(n!==null){Pe=n;return}if(t=t.sibling,t!==null){Pe=t;return}Pe=t=e}while(t!==null);pt===0&&(pt=5)}function im(e,t){do{var n=vy(e.alternate,e);if(n!==null){n.flags&=32767,Pe=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Pe=e;return}Pe=e=n}while(e!==null);pt=6,Pe=null}function sm(e,t,n,a,i,c,p,g,x){e.cancelPendingCommit=null;do ys();while(_t!==0);if((Qe&6)!==0)throw Error(u(327));if(t!==null){if(t===e.current)throw Error(u(177));if(c=t.lanes|t.childLanes,c|=Iu,un(e,n,c,p,g,x),e===et&&(Pe=et=null,Te=0),Oo=t,aa=e,Bn=n,Qc=c,Gc=i,Zh=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,By(Xr,function(){return pm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=q.T,q.T=null,i=_.p,_.p=2,p=Qe,Qe|=4;try{by(e,t,n)}finally{Qe=p,_.p=i,q.T=a}}_t=1,um(),cm(),dm()}}function um(){if(_t===1){_t=0;var e=aa,t=Oo,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=q.T,q.T=null;var a=_.p;_.p=2;var i=Qe;Qe|=4;try{qh(t,e);var c=id,p=Jf(e.containerInfo),g=c.focusedElem,x=c.selectionRange;if(p!==g&&g&&g.ownerDocument&&Gf(g.ownerDocument.documentElement,g)){if(x!==null&&ju(g)){var R=x.start,L=x.end;if(L===void 0&&(L=R),"selectionStart"in g)g.selectionStart=R,g.selectionEnd=Math.min(L,g.value.length);else{var H=g.ownerDocument||document,j=H&&H.defaultView||window;if(j.getSelection){var T=j.getSelection(),le=g.textContent.length,ye=Math.min(x.start,le),Ye=x.end===void 0?ye:Math.min(x.end,le);!T.extend&&ye>Ye&&(p=Ye,Ye=ye,ye=p);var A=Qf(g,ye),S=Qf(g,Ye);if(A&&S&&(T.rangeCount!==1||T.anchorNode!==A.node||T.anchorOffset!==A.offset||T.focusNode!==S.node||T.focusOffset!==S.offset)){var N=H.createRange();N.setStart(A.node,A.offset),T.removeAllRanges(),ye>Ye?(T.addRange(N),T.extend(S.node,S.offset)):(N.setEnd(S.node,S.offset),T.addRange(N))}}}}for(H=[],T=g;T=T.parentNode;)T.nodeType===1&&H.push({element:T,left:T.scrollLeft,top:T.scrollTop});for(typeof g.focus=="function"&&g.focus(),g=0;g<H.length;g++){var U=H[g];U.element.scrollLeft=U.left,U.element.scrollTop=U.top}}Os=!!ld,id=ld=null}finally{Qe=i,_.p=a,q.T=n}}e.current=t,_t=2}}function cm(){if(_t===2){_t=0;var e=aa,t=Oo,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=q.T,q.T=null;var a=_.p;_.p=2;var i=Qe;Qe|=4;try{Lh(e,t.alternate,t)}finally{Qe=i,_.p=a,q.T=n}}_t=3}}function dm(){if(_t===4||_t===3){_t=0,ul();var e=aa,t=Oo,n=Bn,a=Zh;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?_t=5:(_t=0,Oo=aa=null,fm(e,e.pendingLanes));var i=e.pendingLanes;if(i===0&&(na=null),Mn(n),t=t.stateNode,Ht&&typeof Ht.onCommitFiberRoot=="function")try{Ht.onCommitFiberRoot(Ln,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=q.T,i=_.p,_.p=2,q.T=null;try{for(var c=e.onRecoverableError,p=0;p<a.length;p++){var g=a[p];c(g.value,{componentStack:g.stack})}}finally{q.T=t,_.p=i}}(Bn&3)!==0&&ys(),nn(e),i=e.pendingLanes,(n&261930)!==0&&(i&42)!==0?e===Jc?Hl++:(Hl=0,Jc=e):Hl=0,Ql(0)}}function fm(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Dl(t)))}function ys(){return um(),cm(),dm(),pm()}function pm(){if(_t!==5)return!1;var e=aa,t=Qc;Qc=0;var n=Mn(Bn),a=q.T,i=_.p;try{_.p=32>n?32:n,q.T=null,n=Gc,Gc=null;var c=aa,p=Bn;if(_t=0,Oo=aa=null,Bn=0,(Qe&6)!==0)throw Error(u(331));var g=Qe;if(Qe|=4,Gh(c.current),Vh(c,c.current,p,n),Qe=g,Ql(0,!1),Ht&&typeof Ht.onPostCommitFiberRoot=="function")try{Ht.onPostCommitFiberRoot(Ln,c)}catch{}return!0}finally{_.p=i,q.T=a,fm(e,t)}}function hm(e,t,n){t=Nr(n,t),t=Dc(e.stateNode,t,2),e=Zn(e,t,2),e!==null&&(Mr(e,2),nn(e))}function Xe(e,t,n){if(e.tag===3)hm(e,e,n);else for(;t!==null;){if(t.tag===3){hm(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(na===null||!na.has(a))){e=Nr(n,e),n=mh(2),a=Zn(t,n,2),a!==null&&(gh(n,a,t,e),Mr(a,2),nn(a));break}}t=t.return}}function Kc(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new wy;var i=new Set;a.set(t,i)}else i=a.get(t),i===void 0&&(i=new Set,a.set(t,i));i.has(n)||(Wc=!0,i.add(n),e=Fy.bind(null,e,t,n),t.then(e,e))}function Fy(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,et===e&&(Te&n)===n&&(pt===4||pt===3&&(Te&62914560)===Te&&300>Vt()-ps?(Qe&2)===0&&jo(e,0):Vc|=n,Ro===Te&&(Ro=0)),nn(e)}function mm(e,t){t===0&&(t=xi()),e=Na(e,t),e!==null&&(Mr(e,t),nn(e))}function Dy(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),mm(e,n)}function Ay(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,i=e.memoizedState;i!==null&&(n=i.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(u(314))}a!==null&&a.delete(t),mm(e,n)}function By(e,t){return je(e,t)}var ks=null,zo=null,Yc=!1,ws=!1,ed=!1,la=0;function nn(e){e!==zo&&e.next===null&&(zo===null?ks=zo=e:zo=zo.next=e),ws=!0,Yc||(Yc=!0,Ny())}function Ql(e,t){if(!ed&&ws){ed=!0;do for(var n=!1,a=ks;a!==null;){if(e!==0){var i=a.pendingLanes;if(i===0)var c=0;else{var p=a.suspendedLanes,g=a.pingedLanes;c=(1<<31-Qt(42|e)+1)-1,c&=i&~(p&~g),c=c&201326741?c&201326741|1:c?c|2:0}c!==0&&(n=!0,ym(a,c))}else c=Te,c=mt(a,a===et?c:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(c&3)===0||Re(a,c)||(n=!0,ym(a,c));a=a.next}while(n);ed=!1}}function _y(){gm()}function gm(){ws=Yc=!1;var e=0;la!==0&&Iy()&&(e=la);for(var t=Vt(),n=null,a=ks;a!==null;){var i=a.next,c=vm(a,t);c===0?(a.next=null,n===null?ks=i:n.next=i,i===null&&(zo=n)):(n=a,(e!==0||(c&3)!==0)&&(ws=!0)),a=i}_t!==0&&_t!==5||Ql(e),la!==0&&(la=0)}function vm(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,i=e.expirationTimes,c=e.pendingLanes&-62914561;0<c;){var p=31-Qt(c),g=1<<p,x=i[p];x===-1?((g&n)===0||(g&a)!==0)&&(i[p]=Ae(g,t)):x<=t&&(e.expiredLanes|=g),c&=~g}if(t=et,n=Te,n=mt(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(Je===2||Je===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&wt(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||Re(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&wt(a),Mn(n)){case 2:case 8:n=ro;break;case 32:n=Xr;break;case 268435456:n=xa;break;default:n=Xr}return a=bm.bind(null,e),n=je(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&wt(a),e.callbackPriority=2,e.callbackNode=null,2}function bm(e,t){if(_t!==0&&_t!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(ys()&&e.callbackNode!==n)return null;var a=Te;return a=mt(e,e===et?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(Yh(e,a,t),vm(e,Vt()),e.callbackNode!=null&&e.callbackNode===n?bm.bind(null,e):null)}function ym(e,t){if(ys())return null;Yh(e,t,!0)}function Ny(){$y(function(){(Qe&6)!==0?je(yi,_y):gm()})}function td(){if(la===0){var e=wo;e===0&&(e=Sa,Sa<<=1,(Sa&261888)===0&&(Sa=256)),la=e}return la}function km(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:Ai(""+e)}function wm(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function Ry(e,t,n,a,i){if(t==="submit"&&n&&n.stateNode===i){var c=km((i[$t]||null).action),p=a.submitter;p&&(t=(t=p[$t]||null)?km(t.formAction):p.getAttribute("formAction"),t!==null&&(c=t,p=null));var g=new Ri("action","action",null,a,i);e.push({event:g,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if(la!==0){var x=p?wm(i,p):new FormData(i);wc(n,{pending:!0,data:x,method:i.method,action:c},null,x)}}else typeof c=="function"&&(g.preventDefault(),x=p?wm(i,p):new FormData(i),wc(n,{pending:!0,data:x,method:i.method,action:c},c,x))},currentTarget:i}]})}}for(Es=0;Es<Lu.length;Es++)xs=Lu[Es],xm=xs.toLowerCase(),Em=xs[0].toUpperCase()+xs.slice(1),Vr(xm,"on"+Em);var xs,xm,Em,Es;Vr(Kf,"onAnimationEnd"),Vr(Yf,"onAnimationIteration"),Vr(ep,"onAnimationStart"),Vr("dblclick","onDoubleClick"),Vr("focusin","onFocus"),Vr("focusout","onBlur"),Vr(Xb,"onTransitionRun"),Vr(Zb,"onTransitionStart"),Vr(Kb,"onTransitionCancel"),Vr(tp,"onTransitionEnd"),dt("onMouseEnter",["mouseout","mouseover"]),dt("onMouseLeave",["mouseout","mouseover"]),dt("onPointerEnter",["pointerout","pointerover"]),dt("onPointerLeave",["pointerout","pointerover"]),pn("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),pn("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),pn("onBeforeInput",["compositionend","keypress","textInput","paste"]),pn("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),pn("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),pn("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var Gl="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Oy=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(Gl));function Sm(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],i=a.event;a=a.listeners;e:{var c=void 0;if(t)for(var p=a.length-1;0<=p;p--){var g=a[p],x=g.instance,R=g.currentTarget;if(g=g.listener,x!==c&&i.isPropagationStopped())break e;c=g,i.currentTarget=R;try{c(i)}catch(L){zi(L)}i.currentTarget=null,c=x}else for(p=0;p<a.length;p++){if(g=a[p],x=g.instance,R=g.currentTarget,g=g.listener,x!==c&&i.isPropagationStopped())break e;c=g,i.currentTarget=R;try{c(i)}catch(L){zi(L)}i.currentTarget=null,c=x}}}}function ze(e,t){var n=t[oo];n===void 0&&(n=t[oo]=new Set);var a=e+"__bubble";n.has(a)||(Cm(t,e,2,!1),n.add(a))}function rd(e,t,n){var a=0;t&&(a|=4),Cm(n,e,a,t)}var Ss="_reactListening"+Math.random().toString(36).slice(2);function nd(e){if(!e[Ss]){e[Ss]=!0,hl.forEach(function(n){n!=="selectionchange"&&(Oy.has(n)||rd(n,!1,e),rd(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Ss]||(t[Ss]=!0,rd("selectionchange",!1,t))}}function Cm(e,t,n,a){switch(eg(t)){case 2:var i=ik;break;case 8:i=sk;break;default:i=bd}n=i.bind(null,t,n,e),i=void 0,!Cu||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(i=!0),a?i!==void 0?e.addEventListener(t,n,{capture:!0,passive:i}):e.addEventListener(t,n,!0):i!==void 0?e.addEventListener(t,n,{passive:i}):e.addEventListener(t,n,!1)}function ad(e,t,n,a,i){var c=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var g=a.stateNode.containerInfo;if(g===i)break;if(p===4)for(p=a.return;p!==null;){var x=p.tag;if((x===3||x===4)&&p.stateNode.containerInfo===i)return;p=p.return}for(;g!==null;){if(p=Zr(g),p===null)return;if(x=p.tag,x===5||x===6||x===26||x===27){a=c=p;continue e}g=g.parentNode}}a=a.return}Bf(function(){var R=c,L=Eu(n),H=[];e:{var j=rp.get(e);if(j!==void 0){var T=Ri,le=e;switch(e){case"keypress":if(_i(n)===0)break e;case"keydown":case"keyup":T=Ab;break;case"focusin":le="focus",T=Bu;break;case"focusout":le="blur",T=Bu;break;case"beforeblur":case"afterblur":T=Bu;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":T=Rf;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":T=gb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":T=Nb;break;case Kf:case Yf:case ep:T=yb;break;case tp:T=Ob;break;case"scroll":case"scrollend":T=hb;break;case"wheel":T=Pb;break;case"copy":case"cut":case"paste":T=wb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":T=jf;break;case"toggle":case"beforetoggle":T=Tb}var ye=(t&4)!==0,Ye=!ye&&(e==="scroll"||e==="scrollend"),A=ye?j!==null?j+"Capture":null:j;ye=[];for(var S=R,N;S!==null;){var U=S;if(N=U.stateNode,U=U.tag,U!==5&&U!==26&&U!==27||N===null||A===null||(U=vl(S,A),U!=null&&ye.push(Jl(S,U,N))),Ye)break;S=S.return}0<ye.length&&(j=new T(j,le,null,n,L),H.push({event:j,listeners:ye}))}}if((t&7)===0){e:{if(j=e==="mouseover"||e==="pointerover",T=e==="mouseout"||e==="pointerout",j&&n!==xu&&(le=n.relatedTarget||n.fromElement)&&(Zr(le)||le[$n]))break e;if((T||j)&&(j=L.window===L?L:(j=L.ownerDocument)?j.defaultView||j.parentWindow:window,T?(le=n.relatedTarget||n.toElement,T=R,le=le?Zr(le):null,le!==null&&(Ye=f(le),ye=le.tag,le!==Ye||ye!==5&&ye!==27&&ye!==6)&&(le=null)):(T=null,le=R),T!==le)){if(ye=Rf,U="onMouseLeave",A="onMouseEnter",S="mouse",(e==="pointerout"||e==="pointerover")&&(ye=jf,U="onPointerLeave",A="onPointerEnter",S="pointer"),Ye=T==null?j:Un(T),N=le==null?j:Un(le),j=new ye(U,S+"leave",T,n,L),j.target=Ye,j.relatedTarget=N,U=null,Zr(L)===R&&(ye=new ye(A,S+"enter",le,n,L),ye.target=N,ye.relatedTarget=Ye,U=ye),Ye=U,T&&le)t:{for(ye=jy,A=T,S=le,N=0,U=A;U;U=ye(U))N++;U=0;for(var ve=S;ve;ve=ye(ve))U++;for(;0<N-U;)A=ye(A),N--;for(;0<U-N;)S=ye(S),U--;for(;N--;){if(A===S||S!==null&&A===S.alternate){ye=A;break t}A=ye(A),S=ye(S)}ye=null}else ye=null;T!==null&&Fm(H,j,T,ye,!1),le!==null&&Ye!==null&&Fm(H,Ye,le,ye,!0)}}e:{if(j=R?Un(R):window,T=j.nodeName&&j.nodeName.toLowerCase(),T==="select"||T==="input"&&j.type==="file")var Ve=Uf;else if(Mf(j))if(qf)Ve=Qb;else{Ve=Vb;var de=Wb}else T=j.nodeName,!T||T.toLowerCase()!=="input"||j.type!=="checkbox"&&j.type!=="radio"?R&&wu(R.elementType)&&(Ve=Uf):Ve=Hb;if(Ve&&(Ve=Ve(e,R))){$f(H,Ve,n,L);break e}de&&de(e,j,R),e==="focusout"&&R&&j.type==="number"&&R.memoizedProps.value!=null&&vt(j,"number",j.value)}switch(de=R?Un(R):window,e){case"focusin":(Mf(de)||de.contentEditable==="true")&&(po=de,Pu=R,Sl=null);break;case"focusout":Sl=Pu=po=null;break;case"mousedown":zu=!0;break;case"contextmenu":case"mouseup":case"dragend":zu=!1,Xf(H,n,L);break;case"selectionchange":if(Jb)break;case"keydown":case"keyup":Xf(H,n,L)}var Ne;if(Nu)e:{switch(e){case"compositionstart":var Le="onCompositionStart";break e;case"compositionend":Le="onCompositionEnd";break e;case"compositionupdate":Le="onCompositionUpdate";break e}Le=void 0}else fo?Lf(e,n)&&(Le="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(Le="onCompositionStart");Le&&(Pf&&n.locale!=="ko"&&(fo||Le!=="onCompositionStart"?Le==="onCompositionEnd"&&fo&&(Ne=_f()):(Wn=L,Fu="value"in Wn?Wn.value:Wn.textContent,fo=!0)),de=Cs(R,Le),0<de.length&&(Le=new Of(Le,e,null,n,L),H.push({event:Le,listeners:de}),Ne?Le.data=Ne:(Ne=If(n),Ne!==null&&(Le.data=Ne)))),(Ne=Ib?Mb(e,n):$b(e,n))&&(Le=Cs(R,"onBeforeInput"),0<Le.length&&(de=new Of("onBeforeInput","beforeinput",null,n,L),H.push({event:de,listeners:Le}),de.data=Ne)),Ry(H,e,R,n,L)}Sm(H,t)})}function Jl(e,t,n){return{instance:e,listener:t,currentTarget:n}}function Cs(e,t){for(var n=t+"Capture",a=[];e!==null;){var i=e,c=i.stateNode;if(i=i.tag,i!==5&&i!==26&&i!==27||c===null||(i=vl(e,n),i!=null&&a.unshift(Jl(e,i,c)),i=vl(e,t),i!=null&&a.push(Jl(e,i,c))),e.tag===3)return a;e=e.return}return[]}function jy(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Fm(e,t,n,a,i){for(var c=t._reactName,p=[];n!==null&&n!==a;){var g=n,x=g.alternate,R=g.stateNode;if(g=g.tag,x!==null&&x===a)break;g!==5&&g!==26&&g!==27||R===null||(x=R,i?(R=vl(n,c),R!=null&&p.unshift(Jl(n,R,x))):i||(R=vl(n,c),R!=null&&p.push(Jl(n,R,x)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var Py=/\r\n?/g,zy=/\u0000|\uFFFD/g;function Dm(e){return(typeof e=="string"?e:""+e).replace(Py,`
`).replace(zy,"")}function Am(e,t){return t=Dm(t),Dm(e)===t}function Ke(e,t,n,a,i,c){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||Yr(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&Yr(e,""+a);break;case"className":Da(e,"class",a);break;case"tabIndex":Da(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":Da(e,n,a);break;case"style":Df(e,a,c);break;case"data":if(t!=="object"){Da(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=Ai(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof c=="function"&&(n==="formAction"?(t!=="input"&&Ke(e,t,"name",i.name,i,null),Ke(e,t,"formEncType",i.formEncType,i,null),Ke(e,t,"formMethod",i.formMethod,i,null),Ke(e,t,"formTarget",i.formTarget,i,null)):(Ke(e,t,"encType",i.encType,i,null),Ke(e,t,"method",i.method,i,null),Ke(e,t,"target",i.target,i,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=Ai(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=hn);break;case"onScroll":a!=null&&ze("scroll",e);break;case"onScrollEnd":a!=null&&ze("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(i.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=Ai(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":ze("beforetoggle",e),ze("toggle",e),Kr(e,"popover",a);break;case"xlinkActuate":Br(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":Br(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":Br(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":Br(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":Br(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":Br(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":Br(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":Br(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":Br(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":Kr(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=fb.get(n)||n,Kr(e,n,a))}}function od(e,t,n,a,i,c){switch(n){case"style":Df(e,a,c);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(i.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"children":typeof a=="string"?Yr(e,a):(typeof a=="number"||typeof a=="bigint")&&Yr(e,""+a);break;case"onScroll":a!=null&&ze("scroll",e);break;case"onScrollEnd":a!=null&&ze("scrollend",e);break;case"onClick":a!=null&&(e.onclick=hn);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!Si.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(i=n.endsWith("Capture"),t=n.slice(2,i?n.length-7:void 0),c=e[$t]||null,c=c!=null?c[n]:null,typeof c=="function"&&e.removeEventListener(t,c,i),typeof a=="function")){typeof c!="function"&&c!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,i);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):Kr(e,n,a)}}}function Tt(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":ze("error",e),ze("load",e);var a=!1,i=!1,c;for(c in n)if(n.hasOwnProperty(c)){var p=n[c];if(p!=null)switch(c){case"src":a=!0;break;case"srcSet":i=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:Ke(e,t,c,p,n,null)}}i&&Ke(e,t,"srcSet",n.srcSet,n,null),a&&Ke(e,t,"src",n.src,n,null);return;case"input":ze("invalid",e);var g=c=p=i=null,x=null,R=null;for(a in n)if(n.hasOwnProperty(a)){var L=n[a];if(L!=null)switch(a){case"name":i=L;break;case"type":p=L;break;case"checked":x=L;break;case"defaultChecked":R=L;break;case"value":c=L;break;case"defaultValue":g=L;break;case"children":case"dangerouslySetInnerHTML":if(L!=null)throw Error(u(137,t));break;default:Ke(e,t,a,L,n,null)}}ke(e,c,g,x,R,p,i,!1);return;case"select":ze("invalid",e),a=p=c=null;for(i in n)if(n.hasOwnProperty(i)&&(g=n[i],g!=null))switch(i){case"value":c=g;break;case"defaultValue":p=g;break;case"multiple":a=g;default:Ke(e,t,i,g,n,null)}t=c,n=p,e.multiple=!!a,t!=null?it(e,!!a,t,!1):n!=null&&it(e,!!a,n,!0);return;case"textarea":ze("invalid",e),c=i=a=null;for(p in n)if(n.hasOwnProperty(p)&&(g=n[p],g!=null))switch(p){case"value":a=g;break;case"defaultValue":i=g;break;case"children":c=g;break;case"dangerouslySetInnerHTML":if(g!=null)throw Error(u(91));break;default:Ke(e,t,p,g,n,null)}nr(e,a,i,c);return;case"option":for(x in n)if(n.hasOwnProperty(x)&&(a=n[x],a!=null))switch(x){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:Ke(e,t,x,a,n,null)}return;case"dialog":ze("beforetoggle",e),ze("toggle",e),ze("cancel",e),ze("close",e);break;case"iframe":case"object":ze("load",e);break;case"video":case"audio":for(a=0;a<Gl.length;a++)ze(Gl[a],e);break;case"image":ze("error",e),ze("load",e);break;case"details":ze("toggle",e);break;case"embed":case"source":case"link":ze("error",e),ze("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(R in n)if(n.hasOwnProperty(R)&&(a=n[R],a!=null))switch(R){case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:Ke(e,t,R,a,n,null)}return;default:if(wu(t)){for(L in n)n.hasOwnProperty(L)&&(a=n[L],a!==void 0&&od(e,t,L,a,n,void 0));return}}for(g in n)n.hasOwnProperty(g)&&(a=n[g],a!=null&&Ke(e,t,g,a,n,null))}function Ty(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var i=null,c=null,p=null,g=null,x=null,R=null,L=null;for(T in n){var H=n[T];if(n.hasOwnProperty(T)&&H!=null)switch(T){case"checked":break;case"value":break;case"defaultValue":x=H;default:a.hasOwnProperty(T)||Ke(e,t,T,null,a,H)}}for(var j in a){var T=a[j];if(H=n[j],a.hasOwnProperty(j)&&(T!=null||H!=null))switch(j){case"type":c=T;break;case"name":i=T;break;case"checked":R=T;break;case"defaultChecked":L=T;break;case"value":p=T;break;case"defaultValue":g=T;break;case"children":case"dangerouslySetInnerHTML":if(T!=null)throw Error(u(137,t));break;default:T!==H&&Ke(e,t,j,T,a,H)}}he(e,p,g,x,R,L,c,i);return;case"select":T=p=g=j=null;for(c in n)if(x=n[c],n.hasOwnProperty(c)&&x!=null)switch(c){case"value":break;case"multiple":T=x;default:a.hasOwnProperty(c)||Ke(e,t,c,null,a,x)}for(i in a)if(c=a[i],x=n[i],a.hasOwnProperty(i)&&(c!=null||x!=null))switch(i){case"value":j=c;break;case"defaultValue":g=c;break;case"multiple":p=c;default:c!==x&&Ke(e,t,i,c,a,x)}t=g,n=p,a=T,j!=null?it(e,!!n,j,!1):!!a!=!!n&&(t!=null?it(e,!!n,t,!0):it(e,!!n,n?[]:"",!1));return;case"textarea":T=j=null;for(g in n)if(i=n[g],n.hasOwnProperty(g)&&i!=null&&!a.hasOwnProperty(g))switch(g){case"value":break;case"children":break;default:Ke(e,t,g,null,a,i)}for(p in a)if(i=a[p],c=n[p],a.hasOwnProperty(p)&&(i!=null||c!=null))switch(p){case"value":j=i;break;case"defaultValue":T=i;break;case"children":break;case"dangerouslySetInnerHTML":if(i!=null)throw Error(u(91));break;default:i!==c&&Ke(e,t,p,i,a,c)}vr(e,j,T);return;case"option":for(var le in n)if(j=n[le],n.hasOwnProperty(le)&&j!=null&&!a.hasOwnProperty(le))switch(le){case"selected":e.selected=!1;break;default:Ke(e,t,le,null,a,j)}for(x in a)if(j=a[x],T=n[x],a.hasOwnProperty(x)&&j!==T&&(j!=null||T!=null))switch(x){case"selected":e.selected=j&&typeof j!="function"&&typeof j!="symbol";break;default:Ke(e,t,x,j,a,T)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var ye in n)j=n[ye],n.hasOwnProperty(ye)&&j!=null&&!a.hasOwnProperty(ye)&&Ke(e,t,ye,null,a,j);for(R in a)if(j=a[R],T=n[R],a.hasOwnProperty(R)&&j!==T&&(j!=null||T!=null))switch(R){case"children":case"dangerouslySetInnerHTML":if(j!=null)throw Error(u(137,t));break;default:Ke(e,t,R,j,a,T)}return;default:if(wu(t)){for(var Ye in n)j=n[Ye],n.hasOwnProperty(Ye)&&j!==void 0&&!a.hasOwnProperty(Ye)&&od(e,t,Ye,void 0,a,j);for(L in a)j=a[L],T=n[L],!a.hasOwnProperty(L)||j===T||j===void 0&&T===void 0||od(e,t,L,j,a,T);return}}for(var A in n)j=n[A],n.hasOwnProperty(A)&&j!=null&&!a.hasOwnProperty(A)&&Ke(e,t,A,null,a,j);for(H in a)j=a[H],T=n[H],!a.hasOwnProperty(H)||j===T||j==null&&T==null||Ke(e,t,H,j,a,T)}function Bm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function Ly(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var i=n[a],c=i.transferSize,p=i.initiatorType,g=i.duration;if(c&&g&&Bm(p)){for(p=0,g=i.responseEnd,a+=1;a<n.length;a++){var x=n[a],R=x.startTime;if(R>g)break;var L=x.transferSize,H=x.initiatorType;L&&Bm(H)&&(x=x.responseEnd,p+=L*(x<g?1:(g-R)/(x-R)))}if(--a,t+=8*(c+p)/(i.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var ld=null,id=null;function Fs(e){return e.nodeType===9?e:e.ownerDocument}function _m(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Nm(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function sd(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var ud=null;function Iy(){var e=window.event;return e&&e.type==="popstate"?e===ud?!1:(ud=e,!0):(ud=null,!1)}var Rm=typeof setTimeout=="function"?setTimeout:void 0,My=typeof clearTimeout=="function"?clearTimeout:void 0,Om=typeof Promise=="function"?Promise:void 0,$y=typeof queueMicrotask=="function"?queueMicrotask:typeof Om<"u"?function(e){return Om.resolve(null).then(e).catch(Uy)}:Rm;function Uy(e){setTimeout(function(){throw e})}function ia(e){return e==="head"}function jm(e,t){var n=t,a=0;do{var i=n.nextSibling;if(e.removeChild(n),i&&i.nodeType===8)if(n=i.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(i),Mo(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")Xl(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,Xl(n);for(var c=n.firstChild;c;){var p=c.nextSibling,g=c.nodeName;c[dn]||g==="SCRIPT"||g==="STYLE"||g==="LINK"&&c.rel.toLowerCase()==="stylesheet"||n.removeChild(c),c=p}}else n==="body"&&Xl(e.ownerDocument.body);n=i}while(n);Mo(t)}function Pm(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function cd(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":cd(n),fn(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function qy(e,t,n,a){for(;e.nodeType===1;){var i=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[dn])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(c=e.getAttribute("rel"),c==="stylesheet"&&e.hasAttribute("data-precedence")||c!==i.rel||e.getAttribute("href")!==(i.href==null||i.href===""?null:i.href)||e.getAttribute("crossorigin")!==(i.crossOrigin==null?null:i.crossOrigin)||e.getAttribute("title")!==(i.title==null?null:i.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(c=e.getAttribute("src"),(c!==(i.src==null?null:i.src)||e.getAttribute("type")!==(i.type==null?null:i.type)||e.getAttribute("crossorigin")!==(i.crossOrigin==null?null:i.crossOrigin))&&c&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var c=i.name==null?null:""+i.name;if(i.type==="hidden"&&e.getAttribute("name")===c)return e}else return e;if(e=Pr(e.nextSibling),e===null)break}return null}function Wy(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Pr(e.nextSibling),e===null))return null;return e}function zm(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Pr(e.nextSibling),e===null))return null;return e}function dd(e){return e.data==="$?"||e.data==="$~"}function fd(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function Vy(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Pr(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var pd=null;function Tm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Pr(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function Lm(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function Im(e,t,n){switch(t=Fs(n),e){case"html":if(e=t.documentElement,!e)throw Error(u(452));return e;case"head":if(e=t.head,!e)throw Error(u(453));return e;case"body":if(e=t.body,!e)throw Error(u(454));return e;default:throw Error(u(451))}}function Xl(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);fn(e)}var zr=new Map,Mm=new Set;function Ds(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var _n=_.d;_.d={f:Hy,r:Qy,D:Gy,C:Jy,L:Xy,m:Zy,X:Yy,S:Ky,M:ek};function Hy(){var e=_n.f(),t=gs();return e||t}function Qy(e){var t=rr(e);t!==null&&t.tag===5&&t.type==="form"?th(t):_n.r(e)}var To=typeof document>"u"?null:document;function $m(e,t,n){var a=To;if(a&&typeof t=="string"&&t){var i=ie(t);i='link[rel="'+e+'"][href="'+i+'"]',typeof n=="string"&&(i+='[crossorigin="'+n+'"]'),Mm.has(i)||(Mm.add(i),e={rel:e,crossOrigin:n,href:t},a.querySelector(i)===null&&(t=a.createElement("link"),Tt(t,"link",e),gt(t),a.head.appendChild(t)))}}function Gy(e){_n.D(e),$m("dns-prefetch",e,null)}function Jy(e,t){_n.C(e,t),$m("preconnect",e,t)}function Xy(e,t,n){_n.L(e,t,n);var a=To;if(a&&e&&t){var i='link[rel="preload"][as="'+ie(t)+'"]';t==="image"&&n&&n.imageSrcSet?(i+='[imagesrcset="'+ie(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(i+='[imagesizes="'+ie(n.imageSizes)+'"]')):i+='[href="'+ie(e)+'"]';var c=i;switch(t){case"style":c=Lo(e);break;case"script":c=Io(e)}zr.has(c)||(e=k({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),zr.set(c,e),a.querySelector(i)!==null||t==="style"&&a.querySelector(Zl(c))||t==="script"&&a.querySelector(Kl(c))||(t=a.createElement("link"),Tt(t,"link",e),gt(t),a.head.appendChild(t)))}}function Zy(e,t){_n.m(e,t);var n=To;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",i='link[rel="modulepreload"][as="'+ie(a)+'"][href="'+ie(e)+'"]',c=i;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":c=Io(e)}if(!zr.has(c)&&(e=k({rel:"modulepreload",href:e},t),zr.set(c,e),n.querySelector(i)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(Kl(c)))return}a=n.createElement("link"),Tt(a,"link",e),gt(a),n.head.appendChild(a)}}}function Ky(e,t,n){_n.S(e,t,n);var a=To;if(a&&e){var i=qn(a).hoistableStyles,c=Lo(e);t=t||"default";var p=i.get(c);if(!p){var g={loading:0,preload:null};if(p=a.querySelector(Zl(c)))g.loading=5;else{e=k({rel:"stylesheet",href:e,"data-precedence":t},n),(n=zr.get(c))&&hd(e,n);var x=p=a.createElement("link");gt(x),Tt(x,"link",e),x._p=new Promise(function(R,L){x.onload=R,x.onerror=L}),x.addEventListener("load",function(){g.loading|=1}),x.addEventListener("error",function(){g.loading|=2}),g.loading|=4,As(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:g},i.set(c,p)}}}function Yy(e,t){_n.X(e,t);var n=To;if(n&&e){var a=qn(n).hoistableScripts,i=Io(e),c=a.get(i);c||(c=n.querySelector(Kl(i)),c||(e=k({src:e,async:!0},t),(t=zr.get(i))&&md(e,t),c=n.createElement("script"),gt(c),Tt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(i,c))}}function ek(e,t){_n.M(e,t);var n=To;if(n&&e){var a=qn(n).hoistableScripts,i=Io(e),c=a.get(i);c||(c=n.querySelector(Kl(i)),c||(e=k({src:e,async:!0,type:"module"},t),(t=zr.get(i))&&md(e,t),c=n.createElement("script"),gt(c),Tt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(i,c))}}function Um(e,t,n,a){var i=(i=Y.current)?Ds(i):null;if(!i)throw Error(u(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=Lo(n.href),n=qn(i).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=Lo(n.href);var c=qn(i).hoistableStyles,p=c.get(e);if(p||(i=i.ownerDocument||i,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},c.set(e,p),(c=i.querySelector(Zl(e)))&&!c._p&&(p.instance=c,p.state.loading=5),zr.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},zr.set(e,n),c||tk(i,e,n,p.state))),t&&a===null)throw Error(u(528,""));return p}if(t&&a!==null)throw Error(u(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=Io(n),n=qn(i).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(u(444,e))}}function Lo(e){return'href="'+ie(e)+'"'}function Zl(e){return'link[rel="stylesheet"]['+e+"]"}function qm(e){return k({},e,{"data-precedence":e.precedence,precedence:null})}function tk(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),Tt(t,"link",n),gt(t),e.head.appendChild(t))}function Io(e){return'[src="'+ie(e)+'"]'}function Kl(e){return"script[async]"+e}function Wm(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+ie(n.href)+'"]');if(a)return t.instance=a,gt(a),a;var i=k({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),gt(a),Tt(a,"style",i),As(a,n.precedence,e),t.instance=a;case"stylesheet":i=Lo(n.href);var c=e.querySelector(Zl(i));if(c)return t.state.loading|=4,t.instance=c,gt(c),c;a=qm(n),(i=zr.get(i))&&hd(a,i),c=(e.ownerDocument||e).createElement("link"),gt(c);var p=c;return p._p=new Promise(function(g,x){p.onload=g,p.onerror=x}),Tt(c,"link",a),t.state.loading|=4,As(c,n.precedence,e),t.instance=c;case"script":return c=Io(n.src),(i=e.querySelector(Kl(c)))?(t.instance=i,gt(i),i):(a=n,(i=zr.get(c))&&(a=k({},n),md(a,i)),e=e.ownerDocument||e,i=e.createElement("script"),gt(i),Tt(i,"link",a),e.head.appendChild(i),t.instance=i);case"void":return null;default:throw Error(u(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,As(a,n.precedence,e));return t.instance}function As(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),i=a.length?a[a.length-1]:null,c=i,p=0;p<a.length;p++){var g=a[p];if(g.dataset.precedence===t)c=g;else if(c!==i)break}c?c.parentNode.insertBefore(e,c.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function hd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function md(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var Bs=null;function Vm(e,t,n){if(Bs===null){var a=new Map,i=Bs=new Map;i.set(n,a)}else i=Bs,a=i.get(n),a||(a=new Map,i.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),i=0;i<n.length;i++){var c=n[i];if(!(c[dn]||c[Bt]||e==="link"&&c.getAttribute("rel")==="stylesheet")&&c.namespaceURI!=="http://www.w3.org/2000/svg"){var p=c.getAttribute(t)||"";p=e+p;var g=a.get(p);g?g.push(c):a.set(p,[c])}}return a}function Hm(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function rk(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function Qm(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function nk(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var i=Lo(a.href),c=t.querySelector(Zl(i));if(c){t=c._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=_s.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=c,gt(c);return}c=t.ownerDocument||t,a=qm(a),(i=zr.get(i))&&hd(a,i),c=c.createElement("link"),gt(c);var p=c;p._p=new Promise(function(g,x){p.onload=g,p.onerror=x}),Tt(c,"link",a),n.instance=c}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=_s.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var gd=0;function ak(e,t){return e.stylesheets&&e.count===0&&Rs(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&Rs(e,e.stylesheets),e.unsuspend){var c=e.unsuspend;e.unsuspend=null,c()}},6e4+t);0<e.imgBytes&&gd===0&&(gd=62500*Ly());var i=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Rs(e,e.stylesheets),e.unsuspend)){var c=e.unsuspend;e.unsuspend=null,c()}},(e.imgBytes>gd?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(i)}}:null}function _s(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Rs(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Ns=null;function Rs(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Ns=new Map,t.forEach(ok,e),Ns=null,_s.call(e))}function ok(e,t){if(!(t.state.loading&4)){var n=Ns.get(e);if(n)var a=n.get(null);else{n=new Map,Ns.set(e,n);for(var i=e.querySelectorAll("link[data-precedence],style[data-precedence]"),c=0;c<i.length;c++){var p=i[c];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}i=t.instance,p=i.getAttribute("data-precedence"),c=n.get(p)||a,c===a&&n.set(null,i),n.set(p,i),this.count++,a=_s.bind(this),i.addEventListener("load",a),i.addEventListener("error",a),c?c.parentNode.insertBefore(i,c.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(i,e.firstChild)),t.state.loading|=4}}var Yl={$$typeof:J,Provider:null,Consumer:null,_currentValue:ge,_currentValue2:ge,_threadCount:0};function lk(e,t,n,a,i,c,p,g,x){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=ao(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=ao(0),this.hiddenUpdates=ao(null),this.identifierPrefix=a,this.onUncaughtError=i,this.onCaughtError=c,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=x,this.incompleteTransitions=new Map}function Gm(e,t,n,a,i,c,p,g,x,R,L,H){return e=new lk(e,t,n,p,x,R,L,H,g),t=1,c===!0&&(t|=24),c=yr(3,null,null,t),e.current=c,c.stateNode=e,t=Zu(),t.refCount++,e.pooledCache=t,t.refCount++,c.memoizedState={element:a,isDehydrated:n,cache:t},tc(c),e}function Jm(e){return e?(e=go,e):go}function Xm(e,t,n,a,i,c){i=Jm(i),a.context===null?a.context=i:a.pendingContext=i,a=Xn(t),a.payload={element:n},c=c===void 0?null:c,c!==null&&(a.callback=c),n=Zn(e,a,t),n!==null&&(ur(n,e,t),Nl(n,e,t))}function Zm(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function vd(e,t){Zm(e,t),(e=e.alternate)&&Zm(e,t)}function Km(e){if(e.tag===13||e.tag===31){var t=Na(e,67108864);t!==null&&ur(t,e,67108864),vd(e,67108864)}}function Ym(e){if(e.tag===13||e.tag===31){var t=Sr();t=pl(t);var n=Na(e,t);n!==null&&ur(n,e,t),vd(e,t)}}var Os=!0;function ik(e,t,n,a){var i=q.T;q.T=null;var c=_.p;try{_.p=2,bd(e,t,n,a)}finally{_.p=c,q.T=i}}function sk(e,t,n,a){var i=q.T;q.T=null;var c=_.p;try{_.p=8,bd(e,t,n,a)}finally{_.p=c,q.T=i}}function bd(e,t,n,a){if(Os){var i=yd(a);if(i===null)ad(e,t,a,js,n),tg(e,a);else if(ck(i,e,t,n,a))a.stopPropagation();else if(tg(e,a),t&4&&-1<uk.indexOf(e)){for(;i!==null;){var c=rr(i);if(c!==null)switch(c.tag){case 3:if(c=c.stateNode,c.current.memoizedState.isDehydrated){var p=Ar(c.pendingLanes);if(p!==0){var g=c;for(g.pendingLanes|=2,g.entangledLanes|=2;p;){var x=1<<31-Qt(p);g.entanglements[1]|=x,p&=~x}nn(c),(Qe&6)===0&&(hs=Vt()+500,Ql(0))}}break;case 31:case 13:g=Na(c,2),g!==null&&ur(g,c,2),gs(),vd(c,2)}if(c=yd(a),c===null&&ad(e,t,a,js,n),c===i)break;i=c}i!==null&&a.stopPropagation()}else ad(e,t,a,null,n)}}function yd(e){return e=Eu(e),kd(e)}var js=null;function kd(e){if(js=null,e=Zr(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=b(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return js=e,null}function eg(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(cl()){case yi:return 2;case ro:return 8;case Xr:case ki:return 32;case xa:return 268435456;default:return 32}default:return 32}}var wd=!1,sa=null,ua=null,ca=null,ei=new Map,ti=new Map,da=[],uk="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function tg(e,t){switch(e){case"focusin":case"focusout":sa=null;break;case"dragenter":case"dragleave":ua=null;break;case"mouseover":case"mouseout":ca=null;break;case"pointerover":case"pointerout":ei.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":ti.delete(t.pointerId)}}function ri(e,t,n,a,i,c){return e===null||e.nativeEvent!==c?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:c,targetContainers:[i]},t!==null&&(t=rr(t),t!==null&&Km(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,i!==null&&t.indexOf(i)===-1&&t.push(i),e)}function ck(e,t,n,a,i){switch(t){case"focusin":return sa=ri(sa,e,t,n,a,i),!0;case"dragenter":return ua=ri(ua,e,t,n,a,i),!0;case"mouseover":return ca=ri(ca,e,t,n,a,i),!0;case"pointerover":var c=i.pointerId;return ei.set(c,ri(ei.get(c)||null,e,t,n,a,i)),!0;case"gotpointercapture":return c=i.pointerId,ti.set(c,ri(ti.get(c)||null,e,t,n,a,i)),!0}return!1}function rg(e){var t=Zr(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,cn(e.priority,function(){Ym(n)});return}}else if(t===31){if(t=b(n),t!==null){e.blockedOn=t,cn(e.priority,function(){Ym(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Ps(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=yd(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);xu=a,n.target.dispatchEvent(a),xu=null}else return t=rr(n),t!==null&&Km(t),e.blockedOn=n,!1;t.shift()}return!0}function ng(e,t,n){Ps(e)&&n.delete(t)}function dk(){wd=!1,sa!==null&&Ps(sa)&&(sa=null),ua!==null&&Ps(ua)&&(ua=null),ca!==null&&Ps(ca)&&(ca=null),ei.forEach(ng),ti.forEach(ng)}function zs(e,t){e.blockedOn===t&&(e.blockedOn=null,wd||(wd=!0,o.unstable_scheduleCallback(o.unstable_NormalPriority,dk)))}var Ts=null;function ag(e){Ts!==e&&(Ts=e,o.unstable_scheduleCallback(o.unstable_NormalPriority,function(){Ts===e&&(Ts=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],i=e[t+2];if(typeof a!="function"){if(kd(a||n)===null)continue;break}var c=rr(n);c!==null&&(e.splice(t,3),t-=3,wc(c,{pending:!0,data:i,method:n.method,action:a},a,i))}}))}function Mo(e){function t(x){return zs(x,e)}sa!==null&&zs(sa,e),ua!==null&&zs(ua,e),ca!==null&&zs(ca,e),ei.forEach(t),ti.forEach(t);for(var n=0;n<da.length;n++){var a=da[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<da.length&&(n=da[0],n.blockedOn===null);)rg(n),n.blockedOn===null&&da.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var i=n[a],c=n[a+1],p=i[$t]||null;if(typeof c=="function")p||ag(n);else if(p){var g=null;if(c&&c.hasAttribute("formAction")){if(i=c,p=c[$t]||null)g=p.formAction;else if(kd(i)!==null)continue}else g=p.action;typeof g=="function"?n[a+1]=g:(n.splice(a,3),a-=3),ag(n)}}}function og(){function e(c){c.canIntercept&&c.info==="react-transition"&&c.intercept({handler:function(){return new Promise(function(p){return i=p})},focusReset:"manual",scroll:"manual"})}function t(){i!==null&&(i(),i=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var c=navigation.currentEntry;c&&c.url!=null&&navigation.navigate(c.url,{state:c.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,i=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),i!==null&&(i(),i=null)}}}function xd(e){this._internalRoot=e}Ls.prototype.render=xd.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(u(409));var n=t.current,a=Sr();Xm(n,a,e,t,null,null)},Ls.prototype.unmount=xd.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Xm(e.current,2,null,e,null,null),gs(),t[$n]=null}};function Ls(e){this._internalRoot=e}Ls.prototype.unstable_scheduleHydration=function(e){if(e){var t=Ur();e={blockedOn:null,target:e,priority:t};for(var n=0;n<da.length&&t!==0&&t<da[n].priority;n++);da.splice(n,0,e),n===0&&rg(e)}};var lg=l.version;if(lg!=="19.2.4")throw Error(u(527,lg,"19.2.4"));_.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(u(188)):(e=Object.keys(e).join(","),Error(u(268,e)));return e=m(t),e=e!==null?y(e):null,e=e===null?null:e.stateNode,e};var fk={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:q,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(ni=__REACT_DEVTOOLS_GLOBAL_HOOK__,!ni.isDisabled&&ni.supportsFiber))try{Ln=ni.inject(fk),Ht=ni}catch{}var ni;r.createRoot=function(e,t){if(!d(e))throw Error(u(299));var n=!1,a="",i=dh,c=fh,p=ph;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(i=t.onUncaughtError),t.onCaughtError!==void 0&&(c=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=Gm(e,1,!1,null,null,n,a,null,i,c,p,og),e[$n]=t.current,nd(e),new xd(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(u(299));var a=!1,i="",c=dh,p=fh,g=ph,x=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(i=n.identifierPrefix),n.onUncaughtError!==void 0&&(c=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(g=n.onRecoverableError),n.formState!==void 0&&(x=n.formState)),t=Gm(e,1,!0,t,n??null,a,i,x,c,p,g,og),t.context=Jm(null),n=t.current,a=Sr(),a=pl(a),i=Xn(a),i.callback=null,Zn(n,i,a),n=a,t.current.lanes=n,Mr(t,n),nn(t),e[$n]=t.current,nd(e),new Ls(t)},r.version="19.2.4"}),Yk=on((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(s){console.error(s)}}l(),o.exports=Kk()}),ew=on(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.fragment");function s(u,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var b in d)b!=="key"&&(f[b]=d[b])}else f=d;return d=f.ref,{$$typeof:o,type:u,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=l,r.jsx=s,r.jsxs=s}),ut=on((r,o)=>{o.exports=ew()}),Wt=oe(_e(),1),tw=oe(Yk(),1),F0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],D0=oe(_e(),1),sf=(0,D0.createContext)(null);function fu(){let r=(0,D0.useContext)(sf);if(!r)throw new Error("未取得灯塔盘点身份");return r}var rw=oe(_e(),1),uf=(0,rw.createContext)(null),Zt=oe(_e(),1),nw=oe(_e(),1);function gg(r,o){if(typeof r=="function")return r(o);r!=null&&(r.current=o)}function pu(...r){return o=>{let l=!1,s=r.map(u=>{let d=gg(u,o);return!l&&typeof d=="function"&&(l=!0),d});if(l)return()=>{for(let u=0;u<s.length;u++){let d=s[u];typeof d=="function"?d():gg(r[u],null)}}}}function to(...r){return nw.useCallback(pu(...r),r)}var vg=oe(ut(),1),aw=Symbol.for("react.lazy"),tu=Zt[" use ".trim().toString()];function ow(r){return typeof r=="object"&&r!==null&&"then"in r}function A0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===aw&&"_payload"in r&&ow(r._payload)}function lw(r){let o=iw(r),l=Zt.forwardRef((s,u)=>{let{children:d,...f}=s;A0(d)&&typeof tu=="function"&&(d=tu(d._payload));let h=Zt.Children.toArray(d),b=h.find(uw);if(b){let v=b.props.children,m=h.map(y=>y===b?Zt.Children.count(v)>1?Zt.Children.only(null):Zt.isValidElement(v)?v.props.children:null:y);return(0,vg.jsx)(o,{...f,ref:u,children:Zt.isValidElement(v)?Zt.cloneElement(v,void 0,m):null})}return(0,vg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}var B0=lw("Slot");function iw(r){let o=Zt.forwardRef((l,s)=>{let{children:u,...d}=l;if(A0(u)&&typeof tu=="function"&&(u=tu(u._payload)),Zt.isValidElement(u)){let f=dw(u),h=cw(d,u.props);return u.type!==Zt.Fragment&&(h.ref=s?pu(s,f):f),Zt.cloneElement(u,h)}return Zt.Children.count(u)>1?Zt.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var sw=Symbol("radix.slottable");function uw(r){return Zt.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===sw}function cw(r,o){let l={...o};for(let s in o){let u=r[s],d=o[s];/^on[A-Z]/.test(s)?u&&d?l[s]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[s]=u):s==="style"?l[s]={...u,...d}:s==="className"&&(l[s]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function dw(r){var s,u;let o=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}function _0(r){var o,l,s="";if(typeof r=="string"||typeof r=="number")s+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=_0(r[o]))&&(s&&(s+=" "),s+=l)}else for(l in r)r[l]&&(s&&(s+=" "),s+=l);return s}function fw(){for(var r,o,l=0,s="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=_0(r))&&(s&&(s+=" "),s+=o);return s}var bg=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,yg=fw,N0=(r,o)=>l=>{var s;if((o==null?void 0:o.variants)==null)return yg(r,l==null?void 0:l.class,l==null?void 0:l.className);let{variants:u,defaultVariants:d}=o,f=Object.keys(u).map(v=>{let m=l==null?void 0:l[v],y=d==null?void 0:d[v];if(m===null)return null;let k=bg(m)||bg(y);return u[v][k]}),h=l&&Object.entries(l).reduce((v,m)=>{let[y,k]=m;return k===void 0||(v[y]=k),v},{}),b=o==null||(s=o.compoundVariants)===null||s===void 0?void 0:s.reduce((v,m)=>{let{class:y,className:k,...B}=m;return Object.entries(B).every(I=>{let[w,V]=I;return Array.isArray(V)?V.includes({...d,...h}[w]):{...d,...h}[w]===V})?[...v,y,k]:v},[]);return yg(r,f,b,l==null?void 0:l.class,l==null?void 0:l.className)};function R0(r){var o,l,s="";if(typeof r=="string"||typeof r=="number")s+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=R0(r[o]))&&(s&&(s+=" "),s+=l)}else for(l in r)r[l]&&(s&&(s+=" "),s+=l);return s}function pw(){for(var r,o,l=0,s="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=R0(r))&&(s&&(s+=" "),s+=o);return s}var hw=(r,o)=>{let l=new Array(r.length+o.length);for(let s=0;s<r.length;s++)l[s]=r[s];for(let s=0;s<o.length;s++)l[r.length+s]=o[s];return l},mw=(r,o)=>({classGroupId:r,validator:o}),O0=(r=new Map,o=null,l)=>({nextPart:r,validators:o,classGroupId:l}),kg=[],gw="arbitrary..",vw=r=>{let o=yw(r),{conflictingClassGroups:l,conflictingClassGroupModifiers:s}=r;return{getClassGroupId:u=>{if(u.startsWith("[")&&u.endsWith("]"))return bw(u);let d=u.split("-"),f=d[0]===""&&d.length>1?1:0;return j0(d,f,o)},getConflictingClassGroupIds:(u,d)=>{if(d){let f=s[u],h=l[u];return f?h?hw(h,f):f:h||kg}return l[u]||kg}}},j0=(r,o,l)=>{if(r.length-o===0)return l.classGroupId;let s=r[o],u=l.nextPart.get(s);if(u){let b=j0(r,o+1,u);if(b)return b}let d=l.validators;if(d===null)return;let f=o===0?r.join("-"):r.slice(o).join("-"),h=d.length;for(let b=0;b<h;b++){let v=d[b];if(v.validator(f))return v.classGroupId}},bw=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let o=r.slice(1,-1),l=o.indexOf(":"),s=o.slice(0,l);return s?gw+s:void 0})(),yw=r=>{let{theme:o,classGroups:l}=r;return kw(l,o)},kw=(r,o)=>{let l=O0();for(let s in r){let u=r[s];cf(u,l,s,o)}return l},cf=(r,o,l,s)=>{let u=r.length;for(let d=0;d<u;d++){let f=r[d];ww(f,o,l,s)}},ww=(r,o,l,s)=>{if(typeof r=="string"){xw(r,o,l);return}if(typeof r=="function"){Ew(r,o,l,s);return}Sw(r,o,l,s)},xw=(r,o,l)=>{let s=r===""?o:P0(o,r);s.classGroupId=l},Ew=(r,o,l,s)=>{if(Cw(r)){cf(r(s),o,l,s);return}o.validators===null&&(o.validators=[]),o.validators.push(mw(l,r))},Sw=(r,o,l,s)=>{let u=Object.entries(r),d=u.length;for(let f=0;f<d;f++){let[h,b]=u[f];cf(b,P0(o,h),l,s)}},P0=(r,o)=>{let l=r,s=o.split("-"),u=s.length;for(let d=0;d<u;d++){let f=s[d],h=l.nextPart.get(f);h||(h=O0(),l.nextPart.set(f,h)),l=h}return l},Cw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,Fw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let o=0,l=Object.create(null),s=Object.create(null),u=(d,f)=>{l[d]=f,o++,o>r&&(o=0,s=l,l=Object.create(null))};return{get(d){let f=l[d];if(f!==void 0)return f;if((f=s[d])!==void 0)return u(d,f),f},set(d,f){d in l?l[d]=f:u(d,f)}}},Dw=[],wg=(r,o,l,s,u)=>({modifiers:r,hasImportantModifier:o,baseClassName:l,maybePostfixModifierPosition:s,isExternal:u}),Aw=r=>{let{prefix:o,experimentalParseClassName:l}=r,s=u=>{let d=[],f=0,h=0,b=0,v,m=u.length;for(let w=0;w<m;w++){let V=u[w];if(f===0&&h===0){if(V===":"){d.push(u.slice(b,w)),b=w+1;continue}if(V==="/"){v=w;continue}}V==="["?f++:V==="]"?f--:V==="("?h++:V===")"&&h--}let y=d.length===0?u:u.slice(b),k=y,B=!1;y.endsWith("!")?(k=y.slice(0,-1),B=!0):y.startsWith("!")&&(k=y.slice(1),B=!0);let I=v&&v>b?v-b:void 0;return wg(d,B,k,I)};if(o){let u=o+":",d=s;s=f=>f.startsWith(u)?d(f.slice(u.length)):wg(Dw,!1,f,void 0,!0)}if(l){let u=s;s=d=>l({className:d,parseClassName:u})}return s},Bw=r=>{let o=new Map;return r.orderSensitiveModifiers.forEach((l,s)=>{o.set(l,1e6+s)}),l=>{let s=[],u=[];for(let d=0;d<l.length;d++){let f=l[d],h=f[0]==="[",b=o.has(f);h||b?(u.length>0&&(u.sort(),s.push(...u),u=[]),s.push(f)):u.push(f)}return u.length>0&&(u.sort(),s.push(...u)),s}},_w=r=>({cache:Fw(r.cacheSize),parseClassName:Aw(r),sortModifiers:Bw(r),...vw(r)}),Nw=/\s+/,Rw=(r,o)=>{let{parseClassName:l,getClassGroupId:s,getConflictingClassGroupIds:u,sortModifiers:d}=o,f=[],h=r.trim().split(Nw),b="";for(let v=h.length-1;v>=0;v-=1){let m=h[v],{isExternal:y,modifiers:k,hasImportantModifier:B,baseClassName:I,maybePostfixModifierPosition:w}=l(m);if(y){b=m+(b.length>0?" "+b:b);continue}let V=!!w,D=s(V?I.substring(0,w):I);if(!D){if(!V){b=m+(b.length>0?" "+b:b);continue}if(D=s(I),!D){b=m+(b.length>0?" "+b:b);continue}V=!1}let O=k.length===0?"":k.length===1?k[0]:d(k).join(":"),M=B?O+"!":O,J=M+D;if(f.indexOf(J)>-1)continue;f.push(J);let F=u(D,V);for(let ne=0;ne<F.length;++ne){let te=F[ne];f.push(M+te)}b=m+(b.length>0?" "+b:b)}return b},Ow=(...r)=>{let o=0,l,s,u="";for(;o<r.length;)(l=r[o++])&&(s=z0(l))&&(u&&(u+=" "),u+=s);return u},z0=r=>{if(typeof r=="string")return r;let o,l="";for(let s=0;s<r.length;s++)r[s]&&(o=z0(r[s]))&&(l&&(l+=" "),l+=o);return l},jw=(r,...o)=>{let l,s,u,d,f=b=>{let v=o.reduce((m,y)=>y(m),r());return l=_w(v),s=l.cache.get,u=l.cache.set,d=h,h(b)},h=b=>{let v=s(b);if(v)return v;let m=Rw(b,l);return u(b,m),m};return d=f,(...b)=>d(Ow(...b))},Pw=[],Nt=r=>{let o=l=>l[r]||Pw;return o.isThemeGetter=!0,o},T0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,L0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,zw=/^\d+\/\d+$/,Tw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Lw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Iw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,Mw=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,$w=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,qo=r=>zw.test(r),Oe=r=>!!r&&!Number.isNaN(Number(r)),ha=r=>!!r&&Number.isInteger(Number(r)),Sd=r=>r.endsWith("%")&&Oe(r.slice(0,-1)),Nn=r=>Tw.test(r),Uw=()=>!0,qw=r=>Lw.test(r)&&!Iw.test(r),I0=()=>!1,Ww=r=>Mw.test(r),Vw=r=>$w.test(r),Hw=r=>!se(r)&&!ue(r),Qw=r=>tl(r,U0,I0),se=r=>T0.test(r),Wa=r=>tl(r,q0,qw),Cd=r=>tl(r,Kw,Oe),xg=r=>tl(r,M0,I0),Gw=r=>tl(r,$0,Vw),Is=r=>tl(r,W0,Ww),ue=r=>L0.test(r),ai=r=>rl(r,q0),Jw=r=>rl(r,Yw),Eg=r=>rl(r,M0),Xw=r=>rl(r,U0),Zw=r=>rl(r,$0),Ms=r=>rl(r,W0,!0),tl=(r,o,l)=>{let s=T0.exec(r);return s?s[1]?o(s[1]):l(s[2]):!1},rl=(r,o,l=!1)=>{let s=L0.exec(r);return s?s[1]?o(s[1]):l:!1},M0=r=>r==="position"||r==="percentage",$0=r=>r==="image"||r==="url",U0=r=>r==="length"||r==="size"||r==="bg-size",q0=r=>r==="length",Kw=r=>r==="number",Yw=r=>r==="family-name",W0=r=>r==="shadow",e1=()=>{let r=Nt("color"),o=Nt("font"),l=Nt("text"),s=Nt("font-weight"),u=Nt("tracking"),d=Nt("leading"),f=Nt("breakpoint"),h=Nt("container"),b=Nt("spacing"),v=Nt("radius"),m=Nt("shadow"),y=Nt("inset-shadow"),k=Nt("text-shadow"),B=Nt("drop-shadow"),I=Nt("blur"),w=Nt("perspective"),V=Nt("aspect"),D=Nt("ease"),O=Nt("animate"),M=()=>["auto","avoid","all","avoid-page","page","left","right","column"],J=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],F=()=>[...J(),ue,se],ne=()=>["auto","hidden","clip","visible","scroll"],te=()=>["auto","contain","none"],Q=()=>[ue,se,b],we=()=>[qo,"full","auto",...Q()],xe=()=>[ha,"none","subgrid",ue,se],Ce=()=>["auto",{span:["full",ha,ue,se]},ha,ue,se],Fe=()=>[ha,"auto",ue,se],Z=()=>["auto","min","max","fr",ue,se],ce=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],De=()=>["start","end","center","stretch","center-safe","end-safe"],W=()=>["auto",...Q()],q=()=>[qo,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...Q()],_=()=>[r,ue,se],ge=()=>[...J(),Eg,xg,{position:[ue,se]}],be=()=>["no-repeat",{repeat:["","x","y","space","round"]}],X=()=>["auto","cover","contain",Xw,Qw,{size:[ue,se]}],E=()=>[Sd,ai,Wa],z=()=>["","none","full",v,ue,se],$=()=>["",Oe,ai,Wa],ee=()=>["solid","dashed","dotted","double"],K=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],Y=()=>[Oe,Sd,Eg,xg],Ee=()=>["","none",I,ue,se],Ge=()=>["none",Oe,ue,se],qe=()=>["none",Oe,ue,se],ct=()=>[Oe,ue,se],$e=()=>[qo,"full",...Q()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[Nn],breakpoint:[Nn],color:[Uw],container:[Nn],"drop-shadow":[Nn],ease:["in","out","in-out"],font:[Hw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[Nn],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[Nn],shadow:[Nn],spacing:["px",Oe],text:[Nn],"text-shadow":[Nn],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",qo,se,ue,V]}],container:["container"],columns:[{columns:[Oe,se,ue,h]}],"break-after":[{"break-after":M()}],"break-before":[{"break-before":M()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:F()}],overflow:[{overflow:ne()}],"overflow-x":[{"overflow-x":ne()}],"overflow-y":[{"overflow-y":ne()}],overscroll:[{overscroll:te()}],"overscroll-x":[{"overscroll-x":te()}],"overscroll-y":[{"overscroll-y":te()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:we()}],"inset-x":[{"inset-x":we()}],"inset-y":[{"inset-y":we()}],start:[{start:we()}],end:[{end:we()}],top:[{top:we()}],right:[{right:we()}],bottom:[{bottom:we()}],left:[{left:we()}],visibility:["visible","invisible","collapse"],z:[{z:[ha,"auto",ue,se]}],basis:[{basis:[qo,"full","auto",h,...Q()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[Oe,qo,"auto","initial","none",se]}],grow:[{grow:["",Oe,ue,se]}],shrink:[{shrink:["",Oe,ue,se]}],order:[{order:[ha,"first","last","none",ue,se]}],"grid-cols":[{"grid-cols":xe()}],"col-start-end":[{col:Ce()}],"col-start":[{"col-start":Fe()}],"col-end":[{"col-end":Fe()}],"grid-rows":[{"grid-rows":xe()}],"row-start-end":[{row:Ce()}],"row-start":[{"row-start":Fe()}],"row-end":[{"row-end":Fe()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":Z()}],"auto-rows":[{"auto-rows":Z()}],gap:[{gap:Q()}],"gap-x":[{"gap-x":Q()}],"gap-y":[{"gap-y":Q()}],"justify-content":[{justify:[...ce(),"normal"]}],"justify-items":[{"justify-items":[...De(),"normal"]}],"justify-self":[{"justify-self":["auto",...De()]}],"align-content":[{content:["normal",...ce()]}],"align-items":[{items:[...De(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...De(),{baseline:["","last"]}]}],"place-content":[{"place-content":ce()}],"place-items":[{"place-items":[...De(),"baseline"]}],"place-self":[{"place-self":["auto",...De()]}],p:[{p:Q()}],px:[{px:Q()}],py:[{py:Q()}],ps:[{ps:Q()}],pe:[{pe:Q()}],pt:[{pt:Q()}],pr:[{pr:Q()}],pb:[{pb:Q()}],pl:[{pl:Q()}],m:[{m:W()}],mx:[{mx:W()}],my:[{my:W()}],ms:[{ms:W()}],me:[{me:W()}],mt:[{mt:W()}],mr:[{mr:W()}],mb:[{mb:W()}],ml:[{ml:W()}],"space-x":[{"space-x":Q()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":Q()}],"space-y-reverse":["space-y-reverse"],size:[{size:q()}],w:[{w:[h,"screen",...q()]}],"min-w":[{"min-w":[h,"screen","none",...q()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...q()]}],h:[{h:["screen","lh",...q()]}],"min-h":[{"min-h":["screen","lh","none",...q()]}],"max-h":[{"max-h":["screen","lh",...q()]}],"font-size":[{text:["base",l,ai,Wa]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[s,ue,Cd]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Sd,se]}],"font-family":[{font:[Jw,se,o]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[u,ue,se]}],"line-clamp":[{"line-clamp":[Oe,"none",ue,Cd]}],leading:[{leading:[d,...Q()]}],"list-image":[{"list-image":["none",ue,se]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",ue,se]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:_()}],"text-color":[{text:_()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...ee(),"wavy"]}],"text-decoration-thickness":[{decoration:[Oe,"from-font","auto",ue,Wa]}],"text-decoration-color":[{decoration:_()}],"underline-offset":[{"underline-offset":[Oe,"auto",ue,se]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:Q()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",ue,se]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",ue,se]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ge()}],"bg-repeat":[{bg:be()}],"bg-size":[{bg:X()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},ha,ue,se],radial:["",ue,se],conic:[ha,ue,se]},Zw,Gw]}],"bg-color":[{bg:_()}],"gradient-from-pos":[{from:E()}],"gradient-via-pos":[{via:E()}],"gradient-to-pos":[{to:E()}],"gradient-from":[{from:_()}],"gradient-via":[{via:_()}],"gradient-to":[{to:_()}],rounded:[{rounded:z()}],"rounded-s":[{"rounded-s":z()}],"rounded-e":[{"rounded-e":z()}],"rounded-t":[{"rounded-t":z()}],"rounded-r":[{"rounded-r":z()}],"rounded-b":[{"rounded-b":z()}],"rounded-l":[{"rounded-l":z()}],"rounded-ss":[{"rounded-ss":z()}],"rounded-se":[{"rounded-se":z()}],"rounded-ee":[{"rounded-ee":z()}],"rounded-es":[{"rounded-es":z()}],"rounded-tl":[{"rounded-tl":z()}],"rounded-tr":[{"rounded-tr":z()}],"rounded-br":[{"rounded-br":z()}],"rounded-bl":[{"rounded-bl":z()}],"border-w":[{border:$()}],"border-w-x":[{"border-x":$()}],"border-w-y":[{"border-y":$()}],"border-w-s":[{"border-s":$()}],"border-w-e":[{"border-e":$()}],"border-w-t":[{"border-t":$()}],"border-w-r":[{"border-r":$()}],"border-w-b":[{"border-b":$()}],"border-w-l":[{"border-l":$()}],"divide-x":[{"divide-x":$()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":$()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...ee(),"hidden","none"]}],"divide-style":[{divide:[...ee(),"hidden","none"]}],"border-color":[{border:_()}],"border-color-x":[{"border-x":_()}],"border-color-y":[{"border-y":_()}],"border-color-s":[{"border-s":_()}],"border-color-e":[{"border-e":_()}],"border-color-t":[{"border-t":_()}],"border-color-r":[{"border-r":_()}],"border-color-b":[{"border-b":_()}],"border-color-l":[{"border-l":_()}],"divide-color":[{divide:_()}],"outline-style":[{outline:[...ee(),"none","hidden"]}],"outline-offset":[{"outline-offset":[Oe,ue,se]}],"outline-w":[{outline:["",Oe,ai,Wa]}],"outline-color":[{outline:_()}],shadow:[{shadow:["","none",m,Ms,Is]}],"shadow-color":[{shadow:_()}],"inset-shadow":[{"inset-shadow":["none",y,Ms,Is]}],"inset-shadow-color":[{"inset-shadow":_()}],"ring-w":[{ring:$()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:_()}],"ring-offset-w":[{"ring-offset":[Oe,Wa]}],"ring-offset-color":[{"ring-offset":_()}],"inset-ring-w":[{"inset-ring":$()}],"inset-ring-color":[{"inset-ring":_()}],"text-shadow":[{"text-shadow":["none",k,Ms,Is]}],"text-shadow-color":[{"text-shadow":_()}],opacity:[{opacity:[Oe,ue,se]}],"mix-blend":[{"mix-blend":[...K(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":K()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[Oe]}],"mask-image-linear-from-pos":[{"mask-linear-from":Y()}],"mask-image-linear-to-pos":[{"mask-linear-to":Y()}],"mask-image-linear-from-color":[{"mask-linear-from":_()}],"mask-image-linear-to-color":[{"mask-linear-to":_()}],"mask-image-t-from-pos":[{"mask-t-from":Y()}],"mask-image-t-to-pos":[{"mask-t-to":Y()}],"mask-image-t-from-color":[{"mask-t-from":_()}],"mask-image-t-to-color":[{"mask-t-to":_()}],"mask-image-r-from-pos":[{"mask-r-from":Y()}],"mask-image-r-to-pos":[{"mask-r-to":Y()}],"mask-image-r-from-color":[{"mask-r-from":_()}],"mask-image-r-to-color":[{"mask-r-to":_()}],"mask-image-b-from-pos":[{"mask-b-from":Y()}],"mask-image-b-to-pos":[{"mask-b-to":Y()}],"mask-image-b-from-color":[{"mask-b-from":_()}],"mask-image-b-to-color":[{"mask-b-to":_()}],"mask-image-l-from-pos":[{"mask-l-from":Y()}],"mask-image-l-to-pos":[{"mask-l-to":Y()}],"mask-image-l-from-color":[{"mask-l-from":_()}],"mask-image-l-to-color":[{"mask-l-to":_()}],"mask-image-x-from-pos":[{"mask-x-from":Y()}],"mask-image-x-to-pos":[{"mask-x-to":Y()}],"mask-image-x-from-color":[{"mask-x-from":_()}],"mask-image-x-to-color":[{"mask-x-to":_()}],"mask-image-y-from-pos":[{"mask-y-from":Y()}],"mask-image-y-to-pos":[{"mask-y-to":Y()}],"mask-image-y-from-color":[{"mask-y-from":_()}],"mask-image-y-to-color":[{"mask-y-to":_()}],"mask-image-radial":[{"mask-radial":[ue,se]}],"mask-image-radial-from-pos":[{"mask-radial-from":Y()}],"mask-image-radial-to-pos":[{"mask-radial-to":Y()}],"mask-image-radial-from-color":[{"mask-radial-from":_()}],"mask-image-radial-to-color":[{"mask-radial-to":_()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":J()}],"mask-image-conic-pos":[{"mask-conic":[Oe]}],"mask-image-conic-from-pos":[{"mask-conic-from":Y()}],"mask-image-conic-to-pos":[{"mask-conic-to":Y()}],"mask-image-conic-from-color":[{"mask-conic-from":_()}],"mask-image-conic-to-color":[{"mask-conic-to":_()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ge()}],"mask-repeat":[{mask:be()}],"mask-size":[{mask:X()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",ue,se]}],filter:[{filter:["","none",ue,se]}],blur:[{blur:Ee()}],brightness:[{brightness:[Oe,ue,se]}],contrast:[{contrast:[Oe,ue,se]}],"drop-shadow":[{"drop-shadow":["","none",B,Ms,Is]}],"drop-shadow-color":[{"drop-shadow":_()}],grayscale:[{grayscale:["",Oe,ue,se]}],"hue-rotate":[{"hue-rotate":[Oe,ue,se]}],invert:[{invert:["",Oe,ue,se]}],saturate:[{saturate:[Oe,ue,se]}],sepia:[{sepia:["",Oe,ue,se]}],"backdrop-filter":[{"backdrop-filter":["","none",ue,se]}],"backdrop-blur":[{"backdrop-blur":Ee()}],"backdrop-brightness":[{"backdrop-brightness":[Oe,ue,se]}],"backdrop-contrast":[{"backdrop-contrast":[Oe,ue,se]}],"backdrop-grayscale":[{"backdrop-grayscale":["",Oe,ue,se]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[Oe,ue,se]}],"backdrop-invert":[{"backdrop-invert":["",Oe,ue,se]}],"backdrop-opacity":[{"backdrop-opacity":[Oe,ue,se]}],"backdrop-saturate":[{"backdrop-saturate":[Oe,ue,se]}],"backdrop-sepia":[{"backdrop-sepia":["",Oe,ue,se]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":Q()}],"border-spacing-x":[{"border-spacing-x":Q()}],"border-spacing-y":[{"border-spacing-y":Q()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",ue,se]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[Oe,"initial",ue,se]}],ease:[{ease:["linear","initial",D,ue,se]}],delay:[{delay:[Oe,ue,se]}],animate:[{animate:["none",O,ue,se]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[w,ue,se]}],"perspective-origin":[{"perspective-origin":F()}],rotate:[{rotate:Ge()}],"rotate-x":[{"rotate-x":Ge()}],"rotate-y":[{"rotate-y":Ge()}],"rotate-z":[{"rotate-z":Ge()}],scale:[{scale:qe()}],"scale-x":[{"scale-x":qe()}],"scale-y":[{"scale-y":qe()}],"scale-z":[{"scale-z":qe()}],"scale-3d":["scale-3d"],skew:[{skew:ct()}],"skew-x":[{"skew-x":ct()}],"skew-y":[{"skew-y":ct()}],transform:[{transform:[ue,se,"","none","gpu","cpu"]}],"transform-origin":[{origin:F()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:$e()}],"translate-x":[{"translate-x":$e()}],"translate-y":[{"translate-y":$e()}],"translate-z":[{"translate-z":$e()}],"translate-none":["translate-none"],accent:[{accent:_()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:_()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",ue,se]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":Q()}],"scroll-mx":[{"scroll-mx":Q()}],"scroll-my":[{"scroll-my":Q()}],"scroll-ms":[{"scroll-ms":Q()}],"scroll-me":[{"scroll-me":Q()}],"scroll-mt":[{"scroll-mt":Q()}],"scroll-mr":[{"scroll-mr":Q()}],"scroll-mb":[{"scroll-mb":Q()}],"scroll-ml":[{"scroll-ml":Q()}],"scroll-p":[{"scroll-p":Q()}],"scroll-px":[{"scroll-px":Q()}],"scroll-py":[{"scroll-py":Q()}],"scroll-ps":[{"scroll-ps":Q()}],"scroll-pe":[{"scroll-pe":Q()}],"scroll-pt":[{"scroll-pt":Q()}],"scroll-pr":[{"scroll-pr":Q()}],"scroll-pb":[{"scroll-pb":Q()}],"scroll-pl":[{"scroll-pl":Q()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",ue,se]}],fill:[{fill:["none",..._()]}],"stroke-w":[{stroke:[Oe,ai,Wa,Cd]}],stroke:[{stroke:["none",..._()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},t1=jw(e1);function Kt(...r){return t1(pw(r))}var r1=oe(ut(),1),n1=N0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Me({className:r,variant:o,size:l,asChild:s=!1,...u}){return(0,r1.jsx)(s?B0:"button",{"data-slot":"button",className:Kt(n1({variant:o,size:l,className:r})),...u})}var a1=oe(ut(),1);function Ko({className:r,type:o,...l}){return(0,a1.jsx)("input",{type:o,"data-slot":"input",className:Kt("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...l})}function V0(r,o){return function(){return r.apply(o,arguments)}}var{toString:o1}=Object.prototype,{getPrototypeOf:Yo}=Object,{iterator:mi,toStringTag:H0}=Symbol,ru=(({hasOwnProperty:r})=>(o,l)=>r.call(o,l))(Object.prototype),di=(r,o)=>{let l=r,s=[];for(;l!=null&&l!==Object.prototype;){if(s.indexOf(l)!==-1)return!1;if(s.push(l),ru(l,o))return!0;l=Yo(l)}return!1},l1=(r,o)=>r!=null&&di(r,o)?r[o]:void 0,df=(r=>o=>{let l=o1.call(o);return r[l]||(r[l]=l.slice(8,-1).toLowerCase())})(Object.create(null)),Ir=r=>(r=r.toLowerCase(),o=>df(o)===r),hu=r=>o=>typeof o===r,{isArray:Xa}=Array,Za=hu("undefined");function nl(r){return r!==null&&!Za(r)&&r.constructor!==null&&!Za(r.constructor)&&hr(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var Q0=Ir("ArrayBuffer");function i1(r){let o;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?o=ArrayBuffer.isView(r):o=r&&r.buffer&&Q0(r.buffer),o}var s1=hu("string"),hr=hu("function"),G0=hu("number"),al=r=>r!==null&&typeof r=="object",u1=r=>r===!0||r===!1,Hs=r=>{if(!al(r))return!1;let o=Yo(r);return(o===null||o===Object.prototype||Yo(o)===null)&&!di(r,H0)&&!di(r,mi)},c1=r=>{if(!al(r)||nl(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},d1=Ir("Date"),f1=Ir("File"),p1=r=>!!(r&&typeof r.uri<"u"),h1=r=>r&&typeof r.getParts<"u",m1=Ir("Blob"),g1=Ir("FileList"),v1=Ir("Set"),b1=r=>al(r)&&hr(r.pipe);function y1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var Sg=y1(),Cg=typeof Sg.FormData<"u"?Sg.FormData:void 0,k1=r=>{if(!r)return!1;if(Cg&&r instanceof Cg)return!0;let o=Yo(r);if(!o||o===Object.prototype||!hr(r.append))return!1;let l=df(r);return l==="formdata"||l==="object"&&hr(r.toString)&&r.toString()==="[object FormData]"},w1=Ir("URLSearchParams"),[x1,E1,S1,C1]=["ReadableStream","Request","Response","Headers"].map(Ir),F1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function gi(r,o,{allOwnKeys:l=!1}={}){if(r===null||typeof r>"u")return;let s,u;if(typeof r!="object"&&(r=[r]),Xa(r))for(s=0,u=r.length;s<u;s++)o.call(null,r[s],s,r);else{if(nl(r))return;let d=l?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(s=0;s<f;s++)h=d[s],o.call(null,r[h],h,r)}}function J0(r,o){if(nl(r))return null;o=o.toLowerCase();let l=Object.keys(r),s=l.length,u;for(;s-- >0;)if(u=l[s],o===u.toLowerCase())return u;return null}var Qa=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,X0=r=>!Za(r)&&r!==Qa;function Gd(...r){let{caseless:o,skipUndefined:l}=X0(this)&&this||{},s={},u=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=o&&typeof f=="string"&&J0(s,f)||f,b=ru(s,h)?s[h]:void 0;Hs(b)&&Hs(d)?s[h]=Gd(b,d):Hs(d)?s[h]=Gd({},d):Xa(d)?s[h]=d.slice():(!l||!Za(d))&&(s[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||nl(h)||(gi(h,u),typeof h!="object"||Xa(h)))continue;let b=Object.getOwnPropertySymbols(h);for(let v=0;v<b.length;v++){let m=b[v];L1.call(h,m)&&u(h[m],m)}}return s}var D1=(r,o,l,{allOwnKeys:s}={})=>(gi(o,(u,d)=>{l&&hr(u)?Object.defineProperty(r,d,{__proto__:null,value:V0(u,l),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:u,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:s}),r),A1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),B1=(r,o,l,s)=>{r.prototype=Object.create(o.prototype,s),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:o.prototype}),l&&Object.assign(r.prototype,l)},_1=(r,o,l,s)=>{let u,d,f,h={};if(o=o||{},r==null)return o;do{for(u=Object.getOwnPropertyNames(r),d=u.length;d-- >0;)f=u[d],(!s||s(f,r,o))&&!h[f]&&(o[f]=r[f],h[f]=!0);r=l!==!1&&Yo(r)}while(r&&(!l||l(r,o))&&r!==Object.prototype);return o},N1=(r,o,l)=>{r=String(r),(l===void 0||l>r.length)&&(l=r.length),l-=o.length;let s=r.indexOf(o,l);return s!==-1&&s===l},R1=r=>{if(!r)return null;if(Xa(r))return r;let o=r.length;if(!G0(o))return null;let l=new Array(o);for(;o-- >0;)l[o]=r[o];return l},O1=(r=>o=>r&&o instanceof r)(typeof Uint8Array<"u"&&Yo(Uint8Array)),j1=(r,o)=>{let l=(r&&r[mi]).call(r),s;for(;(s=l.next())&&!s.done;){let u=s.value;o.call(r,u[0],u[1])}},P1=(r,o)=>{let l,s=[];for(;(l=r.exec(o))!==null;)s.push(l);return s},z1=Ir("HTMLFormElement"),T1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(o,l,s){return l.toUpperCase()+s}),{propertyIsEnumerable:L1}=Object.prototype,I1=Ir("RegExp"),Z0=(r,o)=>{let l=Object.getOwnPropertyDescriptors(r),s={};gi(l,(u,d)=>{let f;(f=o(u,d,r))!==!1&&(s[d]=f||u)}),Object.defineProperties(r,s)},M1=r=>{Z0(r,(o,l)=>{if(hr(r)&&["arguments","caller","callee"].includes(l))return!1;let s=r[l];if(hr(s)){if(o.enumerable=!1,"writable"in o){o.writable=!1;return}o.set||(o.set=()=>{throw Error("Can not rewrite read-only method '"+l+"'")})}})},$1=(r,o)=>{let l={},s=u=>{u.forEach(d=>{l[d]=!0})};return Xa(r)?s(r):s(String(r).split(o)),l},U1=()=>{},q1=(r,o)=>r!=null&&Number.isFinite(r=+r)?r:o;function W1(r){return!!(r&&hr(r.append)&&r[H0]==="FormData"&&r[mi])}var V1=r=>{let o=new WeakSet,l=s=>{if(al(s)){if(o.has(s))return;if(nl(s))return s;if(!("toJSON"in s)){o.add(s);let u;if(v1(s)){u=[];for(let d of s){let f=l(d);!Za(f)&&u.push(f)}}else u=Xa(s)?[]:{},gi(s,(d,f)=>{let h=l(d);!Za(h)&&(u[f]=h)});return o.delete(s),u}}return s};return l(r)},H1=Ir("AsyncFunction"),Q1=r=>r&&(al(r)||hr(r))&&hr(r.then)&&hr(r.catch),K0=((r,o)=>r?setImmediate:o?((l,s)=>(Qa.addEventListener("message",({source:u,data:d})=>{u===Qa&&d===l&&s.length&&s.shift()()},!1),u=>{s.push(u),Qa.postMessage(l,"*")}))(`axios@${Math.random()}`,[]):l=>setTimeout(l))(typeof setImmediate=="function",hr(Qa.postMessage)),G1=typeof queueMicrotask<"u"?queueMicrotask.bind(Qa):typeof process<"u"&&process.nextTick||K0,Y0=r=>r!=null&&hr(r[mi]),J1=r=>r!=null&&di(r,mi)&&Y0(r),C={isArray:Xa,isArrayBuffer:Q0,isBuffer:nl,isFormData:k1,isArrayBufferView:i1,isString:s1,isNumber:G0,isBoolean:u1,isObject:al,isPlainObject:Hs,isEmptyObject:c1,isReadableStream:x1,isRequest:E1,isResponse:S1,isHeaders:C1,isUndefined:Za,isDate:d1,isFile:f1,isReactNativeBlob:p1,isReactNative:h1,isBlob:m1,isRegExp:I1,isFunction:hr,isStream:b1,isURLSearchParams:w1,isTypedArray:O1,isFileList:g1,forEach:gi,merge:Gd,extend:D1,trim:F1,stripBOM:A1,inherits:B1,toFlatObject:_1,kindOf:df,kindOfTest:Ir,endsWith:N1,toArray:R1,forEachEntry:j1,matchAll:P1,isHTMLForm:z1,hasOwnProperty:ru,hasOwnProp:ru,hasOwnInPrototypeChain:di,getSafeProp:l1,reduceDescriptors:Z0,freezeMethods:M1,toObjectSet:$1,toCamelCase:T1,noop:U1,toFiniteNumber:q1,findKey:J0,global:Qa,isContextDefined:X0,isSpecCompliantForm:W1,toJSONObject:V1,isAsyncFn:H1,isThenable:Q1,setImmediate:K0,asap:G1,isIterable:Y0,isSafeIterable:J1},X1=C.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),Z1=r=>{let o={},l,s,u;return r&&r.split(`
`).forEach(function(d){u=d.indexOf(":"),l=d.substring(0,u).trim().toLowerCase(),s=d.substring(u+1).trim();let f=C.hasOwnProp(o,l);!l||f&&C.hasOwnProp(X1,l)||(l==="set-cookie"?f?o[l].push(s):o[l]=[s]:o[l]=f?o[l]+", "+s:s)}),o};function K1(r){let o=0,l=r.length;for(;o<l;){let s=r.charCodeAt(o);if(s!==9&&s!==32)break;o+=1}for(;l>o;){let s=r.charCodeAt(l-1);if(s!==9&&s!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}var Y1=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),e5=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function ff(r,o){return C.isArray(r)?r.map(l=>ff(l,o)):K1(String(r).replace(o,""))}var t5=r=>ff(r,Y1),r5=r=>ff(r,e5);function ev(r){let o=Object.create(null);return C.forEach(r.toJSON(),(l,s)=>{o[s]=r5(l)}),o}var Fg=Symbol("internals");function oi(r){return r&&String(r).trim().toLowerCase()}function Qs(r){return r===!1||r==null?r:C.isArray(r)?r.map(Qs):t5(String(r))}function n5(r){let o=Object.create(null),l=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,s;for(;s=l.exec(r);)o[s[1]]=s[2];return o}var a5=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function Fd(r){let o=0,l=r.length;for(;o<l;){let s=r.charCodeAt(o);if(s!==9&&s!==32)break;o+=1}for(;l>o;){let s=r.charCodeAt(l-1);if(s!==9&&s!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}function o5(r){let o=r.length-1;if(o<1||r.charCodeAt(0)!==34||r.charCodeAt(o)!==34)return r;let l="";for(let s=1;s<o;s++){let u=r.charCodeAt(s);if(u===34||u===92&&(s+=1,s>=o))return r;l+=r[s]}return l}function l5(r){let o=Object.create(null),l=String(r),s=0,u=!1,d=!1;function f(h){let b=Fd(l.slice(s,h)),v=b.indexOf("=");if(v<1)return;let m=Fd(b.slice(0,v));if(!a5.test(m))return;let y=m.toLowerCase();if(y==="__proto__"||y==="constructor"||y==="prototype")return;let k=Fd(b.slice(v+1));o[y]=o5(k)}for(let h=0;h<l.length;h++){let b=l.charCodeAt(h);u?d?d=!1:b===92?d=!0:b===34&&(u=!1):b===34?u=!0:(b===44||b===59)&&(f(h),s=h+1)}return f(l.length),o}var i5=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function Dd(r,o,l,s,u){if(C.isFunction(s))return s.call(this,o,l);if(u&&(o=l),!!C.isString(o)){if(C.isString(s))return o.indexOf(s)!==-1;if(C.isRegExp(s))return s.test(o)}}function s5(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(o,l,s)=>l.toUpperCase()+s)}function u5(r,o){let l=C.toCamelCase(" "+o);["get","set","has"].forEach(s=>{Object.defineProperty(r,s+l,{__proto__:null,value:function(u,d,f){return this[s].call(this,o,u,d,f)},configurable:!0})})}var mu=class{constructor(r){r&&this.set(r)}set(r,o,l){let s=this;function u(f,h,b){let v=oi(h);if(!v)return;let m=C.findKey(s,v);(!m||s[m]===void 0||b===!0||b===void 0&&s[m]!==!1)&&(s[m||h]=Qs(f))}let d=(f,h)=>C.forEach(f,(b,v)=>u(b,v,h));if(C.isPlainObject(r)||r instanceof this.constructor)d(r,o);else if(C.isString(r)&&(r=r.trim())&&!i5(r))d(Z1(r),o);else if(C.isObject(r)&&C.isSafeIterable(r)){let f=Object.create(null),h,b;for(let v of r){if(!C.isArray(v))throw new TypeError("Object iterator must return a key-value pair");b=v[0],C.hasOwnProp(f,b)?(h=f[b],f[b]=C.isArray(h)?[...h,v[1]]:[h,v[1]]):f[b]=v[1]}d(f,o)}else r!=null&&u(o,r,l);return this}get(r,o){if(r=oi(r),r){let l=C.findKey(this,r);if(l){let s=this[l];if(!o)return s;if(o===!0)return n5(s);if(C.isFunction(o))return o.call(this,s,l);if(C.isRegExp(o))return o.exec(s);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,o){if(r=oi(r),r){let l=C.findKey(this,r);return!!(l&&this[l]!==void 0&&(!o||Dd(this,this[l],l,o)))}return!1}delete(r,o){let l=this,s=!1;function u(d){if(d=oi(d),d){let f=C.findKey(l,d);f&&(!o||Dd(l,l[f],f,o))&&(delete l[f],s=!0)}}return C.isArray(r)?r.forEach(u):u(r),s}clear(r){let o=Object.keys(this),l=o.length,s=!1;for(;l--;){let u=o[l];(!r||Dd(this,this[u],u,r,!0))&&(delete this[u],s=!0)}return s}normalize(r){let o=this,l={};return C.forEach(this,(s,u)=>{let d=C.findKey(l,u);if(d){o[d]=Qs(s),delete o[u];return}let f=r?s5(u):String(u).trim();f!==u&&delete o[u],o[f]=Qs(s),l[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let o=Object.create(null);return C.forEach(this,(l,s)=>{l!=null&&l!==!1&&(o[s]=r&&C.isArray(l)?l.join(", "):l)}),o}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,o])=>r+": "+o).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return C.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return l5(r)}static concat(r,...o){let l=new this(r);return o.forEach(s=>l.set(s)),l}static accessor(r){let o=(this[Fg]=this[Fg]={accessors:{}}).accessors,l=this.prototype;function s(u){let d=oi(u);o[d]||(u5(l,u),o[d]=!0)}return C.isArray(r)?r.forEach(s):s(r),this}};mu.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);C.reduceDescriptors(mu.prototype,({value:r},o)=>{let l=o[0].toUpperCase()+o.slice(1);return{get:()=>r,set(s){this[l]=s}}});C.freezeMethods(mu);var Dr=mu,nu="[REDACTED ****]";function c5(r){if(C.hasOwnProp(r,"toJSON"))return!0;let o=Object.getPrototypeOf(r);for(;o&&o!==Object.prototype;){if(C.hasOwnProp(o,"toJSON"))return!0;o=Object.getPrototypeOf(o)}return!1}function d5(r,o){let l=new Set(o.map(d=>String(d).toLowerCase())),s=[],u=d=>{if(d===null||typeof d!="object"||C.isBuffer(d))return d;if(s.indexOf(d)!==-1)return;d instanceof Dr&&(d=d.toJSON()),s.push(d);let f;if(C.isArray(d))f=[],d.forEach((h,b)=>{let v=u(h);C.isUndefined(v)||(f[b]=v)});else{if(!C.isPlainObject(d)&&c5(d))return s.pop(),d;f=Object.create(null);for(let[h,b]of Object.entries(d)){let v=l.has(h.toLowerCase())?nu:u(b);C.isUndefined(v)||(f[h]=v)}}return s.pop(),f};return u(r)}function Dg(r){try{return String(r)}catch{return""}}function f5(r){return r.errors.map(o=>{try{return o&&o.message?Dg(o.message):Dg(o)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var Yt=class tv extends Error{static from(o,l,s,u,d,f){let h=o.message;!h&&C.isArray(o.errors)&&o.errors.length&&(h=f5(o));let b=new tv(h,l||o.code,s,u,d);return Object.defineProperty(b,"cause",{__proto__:null,value:o,writable:!0,enumerable:!1,configurable:!0}),b.name=o.name,o.status!=null&&b.status==null&&(b.status=o.status),f&&Object.assign(b,f),b}constructor(o,l,s,u,d){super(o),Object.defineProperty(this,"message",{__proto__:null,value:o,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,l&&(this.code=l),s&&(this.config=s),u&&(this.request=u),d&&(this.response=d,this.status=d.status)}toJSON(){let o=this.config,l=o&&C.hasOwnProp(o,"redact")?o.redact:void 0,s=C.isArray(l)&&l.length>0?d5(o,l):C.toJSONObject(o);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:s,code:this.code,status:this.status}}};Yt.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";Yt.ERR_BAD_OPTION="ERR_BAD_OPTION";Yt.ECONNABORTED="ECONNABORTED";Yt.ETIMEDOUT="ETIMEDOUT";Yt.ECONNREFUSED="ECONNREFUSED";Yt.ERR_NETWORK="ERR_NETWORK";Yt.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";Yt.ERR_DEPRECATED="ERR_DEPRECATED";Yt.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";Yt.ERR_BAD_REQUEST="ERR_BAD_REQUEST";Yt.ERR_CANCELED="ERR_CANCELED";Yt.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";Yt.ERR_INVALID_URL="ERR_INVALID_URL";Yt.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var fe=Yt,p5=null,rv=100;function Jd(r){return C.isPlainObject(r)||C.isArray(r)}function nv(r){return C.endsWith(r,"[]")?r.slice(0,-2):r}function Ad(r,o,l){return r?r.concat(o).map(function(s,u){return s=nv(s),!l&&u?"["+s+"]":s}).join(l?".":""):o}function h5(r){return C.isArray(r)&&!r.some(Jd)}var m5=C.toFlatObject(C,{},null,function(r){return/^is[A-Z]/.test(r)});function g5(r,o,l){if(!C.isObject(r))throw new TypeError("target must be an object");o=o||new FormData,l=C.toFlatObject(l,{metaTokens:!0,dots:!1,indexes:!1},!1,function(D,O){return!C.isUndefined(O[D])});let s=l.metaTokens,u=l.visitor||I,d=l.dots,f=l.indexes,h=l.Blob||typeof Blob<"u"&&Blob,b=l.maxDepth===void 0?rv:l.maxDepth,v=h&&C.isSpecCompliantForm(o),m=[];if(!C.isFunction(u))throw new TypeError("visitor must be a function");function y(D){if(D===null)return"";if(C.isDate(D))return D.toISOString();if(C.isBoolean(D))return D.toString();if(!v&&C.isBlob(D))throw new fe("Blob is not supported. Use a Buffer instead.");if(C.isArrayBuffer(D)||C.isTypedArray(D)){if(v&&typeof h=="function")return new h([D]);throw new fe("Blob is not supported. Use a Buffer instead.",fe.ERR_NOT_SUPPORT)}return D}function k(D){if(D>b)throw new fe("Object is too deeply nested ("+D+" levels). Max depth: "+b,fe.ERR_FORM_DATA_DEPTH_EXCEEDED)}function B(D,O){if(b===1/0)return JSON.stringify(D);let M=[];return JSON.stringify(D,function(J,F){if(!C.isObject(F))return F;for(;M.length&&M[M.length-1]!==this;)M.pop();return M.push(F),k(O+M.length-1),F})}function I(D,O,M){let J=D;if(C.isReactNative(o)&&C.isReactNativeBlob(D))return o.append(Ad(M,O,d),y(D)),!1;if(D&&!M&&typeof D=="object"){if(C.endsWith(O,"{}"))O=s?O:O.slice(0,-2),D=B(D,1);else if(C.isArray(D)&&h5(D)||(C.isFileList(D)||C.endsWith(O,"[]"))&&(J=C.toArray(D)))return O=nv(O),J.forEach(function(F,ne){!(C.isUndefined(F)||F===null)&&o.append(f===!0?Ad([O],ne,d):f===null?O:O+"[]",y(F))}),!1}return Jd(D)?!0:(o.append(Ad(M,O,d),y(D)),!1)}let w=Object.assign(m5,{defaultVisitor:I,convertValue:y,isVisitable:Jd});function V(D,O,M=0){if(!C.isUndefined(D)){if(k(M),m.indexOf(D)!==-1)throw new Error("Circular reference detected in "+O.join("."));m.push(D),C.forEach(D,function(J,F){(!(C.isUndefined(J)||J===null)&&u.call(o,J,C.isString(F)?F.trim():F,O,w))===!0&&V(J,O?O.concat(F):[F],M+1)}),m.pop()}}if(!C.isObject(r))throw new TypeError("data must be an object");return V(r),o}var gu=g5;function Ag(r){let o={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(l){return o[l]})}function av(r,o){this._pairs=[],r&&gu(r,this,o)}var ov=av.prototype;ov.append=function(r,o){this._pairs.push([r,o])};ov.toString=function(r){let o=r?l=>r.call(this,l,Ag):Ag;return this._pairs.map(function(l){return o(l[0])+"="+o(l[1])},"").join("&")};var lv=av;function v5(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function iv(r,o,l){if(!o)return r;r=r||"";let s=C.isFunction(l)?{serialize:l}:l,u=C.getSafeProp(s,"encode")||v5,d=C.getSafeProp(s,"serialize"),f;if(d?f=d(o,s):f=C.isURLSearchParams(o)?o.toString():new lv(o,s).toString(u),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var b5=class{constructor(){this.handlers=[]}use(r,o,l){return this.handlers.push({fulfilled:r,rejected:o,synchronous:l?l.synchronous:!1,runWhen:l?l.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){C.forEach(this.handlers,function(o){o!==null&&r(o)})}},Bg=b5,pf={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},y5=typeof URLSearchParams<"u"?URLSearchParams:lv,k5=typeof FormData<"u"?FormData:null,w5=typeof Blob<"u"?Blob:null,x5={isBrowser:!0,classes:{URLSearchParams:y5,FormData:k5,Blob:w5},protocols:["http","https","file","blob","url","data"]},sv={};wk(sv,{hasBrowserEnv:()=>hf,hasStandardBrowserEnv:()=>E5,hasStandardBrowserWebWorkerEnv:()=>S5,navigator:()=>Xd,origin:()=>C5});var hf=typeof window<"u"&&typeof document<"u",Xd=typeof navigator=="object"&&navigator||void 0,E5=hf&&(!Xd||["ReactNative","NativeScript","NS"].indexOf(Xd.product)<0),S5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",C5=hf&&window.location.href||"http://localhost",It={...sv,...x5};function F5(r,o){return gu(r,new It.classes.URLSearchParams,{visitor:function(l,s,u,d){return It.isNode&&C.isBuffer(l)?(this.append(s,l.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...o})}var _g=rv;function uv(r){if(r>_g)throw new fe("FormData field is too deeply nested ("+r+" levels). Max depth: "+_g,fe.ERR_FORM_DATA_DEPTH_EXCEEDED)}function D5(r){let o=[],l=/[^.[\]]+|\[([^.[\]]*)]/g,s;for(;(s=l.exec(r))!==null;)uv(o.length),o.push(s[0]==="[]"?"":s[1]||s[0]);return o}function A5(r){let o={},l=Object.keys(r),s,u=l.length,d;for(s=0;s<u;s++)d=l[s],o[d]=r[d];return o}function B5(r){function o(l,s,u,d){uv(d);let f=l[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),b=d>=l.length;return f=!f&&C.isArray(u)?u.length:f,b?(C.hasOwnProp(u,f)?u[f]=C.isArray(u[f])?u[f].concat(s):[u[f],s]:u[f]=s,!h):((!C.hasOwnProp(u,f)||!C.isObject(u[f]))&&(u[f]=[]),o(l,s,u[f],d)&&C.isArray(u[f])&&(u[f]=A5(u[f])),!h)}if(C.isFormData(r)&&C.isFunction(r.entries)){let l={};return C.forEachEntry(r,(s,u)=>{o(D5(s),u,l,0)}),l}return null}var cv=B5,Wo=(r,o)=>r!=null&&C.hasOwnProp(r,o)?r[o]:void 0;function _5(r,o,l){if(C.isString(r))try{return(o||JSON.parse)(r),C.trim(r)}catch(s){if(s.name!=="SyntaxError")throw s}return(l||JSON.stringify)(r)}var mf={transitional:pf,adapter:["xhr","http","fetch"],transformRequest:[function(r,o){let l=o.getContentType()||"",s=l.indexOf("application/json")>-1,u=C.isObject(r);if(u&&C.isHTMLForm(r)&&(r=new FormData(r)),C.isFormData(r))return s?JSON.stringify(cv(r)):r;if(C.isArrayBuffer(r)||C.isBuffer(r)||C.isStream(r)||C.isFile(r)||C.isBlob(r)||C.isReadableStream(r))return r;if(C.isArrayBufferView(r))return r.buffer;if(C.isURLSearchParams(r))return o.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(u){let f=Wo(this,"formSerializer");if(l.indexOf("application/x-www-form-urlencoded")>-1)return F5(r,f).toString();if((d=C.isFileList(r))||l.indexOf("multipart/form-data")>-1){let h=Wo(this,"env"),b=h&&h.FormData;return gu(d?{"files[]":r}:r,b&&new b,f)}}return u||s?(o.setContentType("application/json",!1),_5(r)):r}],transformResponse:[function(r){let o=Wo(this,"transitional")||mf.transitional,l=o&&o.forcedJSONParsing,s=Wo(this,"responseType"),u=s==="json";if(C.isResponse(r)||C.isReadableStream(r))return r;if(r&&C.isString(r)&&(l&&!s||u)){let d=!(o&&o.silentJSONParsing)&&u;try{return JSON.parse(r,Wo(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?fe.from(f,fe.ERR_BAD_RESPONSE,this,null,Wo(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:It.classes.FormData,Blob:It.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};C.forEach(["delete","get","head","post","put","patch","query"],r=>{mf.headers[r]={}});var gf=mf;function Bd(r,o){let l=this||gf,s=o||l,u=Dr.from(s.headers),d=s.data;return C.forEach(r,function(f){d=f.call(l,d,u.normalize(),o?o.status:void 0)}),u.normalize(),d}function dv(r){return!!(r&&r.__CANCEL__)}var N5=class extends fe{constructor(r,o,l){super(r??"canceled",fe.ERR_CANCELED,o,l),this.name="CanceledError",this.__CANCEL__=!0}},vi=N5;function fv(r,o,l){let s=l.config.validateStatus;!l.status||!s||s(l.status)?r(l):o(new fe("Request failed with status code "+l.status,l.status>=400&&l.status<500?fe.ERR_BAD_REQUEST:fe.ERR_BAD_RESPONSE,l.config,l.request,l))}function R5(r){let o=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return o&&o[1]||""}function O5(r,o){r=r||10;let l=new Array(r),s=new Array(r),u=0,d=0,f;return o=o!==void 0?o:1e3,function(h){let b=Date.now(),v=s[d];f||(f=b),l[u]=h,s[u]=b;let m=d,y=0;for(;m!==u;)y+=l[m++],m=m%r;if(u=(u+1)%r,u===d&&(d=(d+1)%r),b-f<o)return;let k=v&&b-v;return k?Math.round(y*1e3/k):void 0}}var j5=O5;function P5(r,o){let l=0,s=1e3/o,u,d,f=(h,b=Date.now())=>{l=b,u=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let b=Date.now(),v=b-l;v>=s?f(h,b):(u=h,d||(d=setTimeout(()=>{d=null,f(u)},s-v)))},()=>u&&f(u)]}var z5=P5,au=(r,o,l=3)=>{let s=0,u=j5(50,250);return z5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,b=Math.max(0,h!=null?Math.min(f,h):f),v=Math.max(0,b-s),m=u(v);s=Math.max(s,b);let y={loaded:b,total:h,progress:h?b/h:void 0,bytes:v,rate:m||void 0,estimated:m&&h?(h-b)/m:void 0,event:d,lengthComputable:h!=null,[o?"download":"upload"]:!0};r(y)},l)},Ng=(r,o)=>{let l=r!=null;return[s=>o[0]({lengthComputable:l,total:r,loaded:s}),o[1]]},Rg=(r,o=C.asap)=>(...l)=>o(()=>r(...l)),T5=It.hasStandardBrowserEnv?((r,o)=>l=>(l=new URL(l,It.origin),r.protocol===l.protocol&&r.host===l.host&&(o||r.port===l.port)))(new URL(It.origin),It.navigator&&/(msie|trident)/i.test(It.navigator.userAgent)):()=>!0,L5=It.hasStandardBrowserEnv?{write(r,o,l,s,u,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(o)}`];C.isNumber(l)&&h.push(`expires=${new Date(l).toUTCString()}`),C.isString(s)&&h.push(`path=${s}`),C.isString(u)&&h.push(`domain=${u}`),d===!0&&h.push("secure"),C.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let o=document.cookie.split(";");for(let l=0;l<o.length;l++){let s=o[l].replace(/^\s+/,""),u=s.indexOf("=");if(u!==-1&&s.slice(0,u)===r)try{return decodeURIComponent(s.slice(u+1))}catch{return s.slice(u+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function I5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function M5(r,o){if(!o)return r;let l=r.length;for(;l>0&&r.charCodeAt(l-1)===47;)l--;return r.slice(0,l)+"/"+o.replace(/^\/+/,"")}var $5=/^https?:(?!\/\/)/i,U5=/[\t\n\r]/g;function q5(r){let o=0;for(;o<r.length&&r.charCodeAt(o)<=32;)o++;return r.slice(o)}function W5(r){return q5(r).replace(U5,"")}function V5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(o,l,s="")=>`${l}${s}${nu}`)}function H5(r){let o=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${nu}@`),l=o.indexOf("#"),s=(l===-1?o:o.slice(0,l)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${nu}`);return l===-1?s:`${s}#${V5(o.slice(l+1))}`}function Og(r,o){if(typeof r=="string"){let l=W5(r);if($5.test(l))throw new fe(`Invalid URL ${JSON.stringify(H5(l))}: missing "//" after protocol`,fe.ERR_INVALID_URL,o)}}function pv(r,o,l,s){Og(o,s);let u=!I5(o);return r&&(u||l===!1)?(Og(r,s),M5(r,o)):o}var jg=r=>r instanceof Dr?{...r}:r,Q5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(o=>Object.getOwnPropertyDescriptor(r,o).enumerable)):Object.keys(r);function Ka(r,o){r=r||{},o=o||{};let l=Object.create(null);Object.defineProperty(l,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function s(m,y,k,B){return C.isPlainObject(m)&&C.isPlainObject(y)?C.merge.call({caseless:B},m,y):C.isPlainObject(y)?C.merge({},y):C.isArray(y)?y.slice():y}function u(m,y,k,B){if(C.isUndefined(y)){if(!C.isUndefined(m))return s(void 0,m,k,B)}else return s(m,y,k,B)}function d(m,y){if(!C.isUndefined(y))return s(void 0,y)}function f(m,y){if(C.isUndefined(y)){if(!C.isUndefined(m))return s(void 0,m)}else return s(void 0,y)}function h(m){let y=C.hasOwnProp(o,"transitional")?o.transitional:void 0;if(!C.isUndefined(y))if(C.isPlainObject(y)){if(C.hasOwnProp(y,m))return y[m]}else return;let k=C.hasOwnProp(r,"transitional")?r.transitional:void 0;if(C.isPlainObject(k)&&C.hasOwnProp(k,m))return k[m]}function b(m,y,k){if(C.hasOwnProp(o,k))return s(m,y);if(C.hasOwnProp(r,k))return s(void 0,m)}let v={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:b,headers:(m,y,k)=>u(jg(m),jg(y),k,!0)};return C.forEach(Q5({...r,...o}),function(m){if(m==="__proto__"||m==="constructor"||m==="prototype")return;let y=C.hasOwnProp(v,m)?v[m]:u,k=C.hasOwnProp(r,m)?r[m]:void 0,B=C.hasOwnProp(o,m)?o[m]:void 0,I=y(k,B,m);C.isUndefined(I)&&y!==b||(l[m]=I)}),C.hasOwnProp(o,"validateStatus")&&C.isUndefined(o.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(C.hasOwnProp(r,"validateStatus")?l.validateStatus=s(void 0,r.validateStatus):delete l.validateStatus),l}var G5=["content-type","content-length"];function J5(r,o,l){if(l!=="content-only"){r.set(o);return}Object.entries(o||{}).forEach(([s,u])=>{G5.includes(s.toLowerCase())&&r.set(s,u)})}var X5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16)));function Z5(r){let o=Ka({},r),l=k=>C.hasOwnProp(o,k)?o[k]:void 0,s=l("data"),u=l("withXSRFToken"),d=l("xsrfHeaderName"),f=l("xsrfCookieName"),h=l("headers"),b=l("auth"),v=l("baseURL"),m=l("allowAbsoluteUrls"),y=l("url");if(o.headers=h=Dr.from(h),o.url=iv(pv(v,y,m,o),l("params"),l("paramsSerializer")),b){let k=C.getSafeProp(b,"username")||"",B=C.getSafeProp(b,"password")||"";try{h.set("Authorization","Basic "+btoa(k+":"+(B?X5(B):"")))}catch(I){throw fe.from(I,fe.ERR_BAD_OPTION_VALUE,r)}}if(C.isFormData(s)&&(It.hasStandardBrowserEnv||It.hasStandardBrowserWebWorkerEnv||C.isReactNative(s)?h.setContentType(void 0):C.isFunction(s.getHeaders)&&J5(h,s.getHeaders(),l("formDataHeaderPolicy"))),It.hasStandardBrowserEnv&&(C.isFunction(u)&&(u=u(o)),u===!0||u==null&&T5(o.url))){let k=d&&f&&L5.read(f);k&&h.set(d,k)}return o}var hv=Z5,K5=typeof XMLHttpRequest<"u",Y5=K5&&function(r){return new Promise(function(o,l){let s=hv(r),u=s.data,d=Dr.from(s.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:b}=s,v,m,y,k,B;function I(){k&&k(),B&&B(),s.cancelToken&&s.cancelToken.unsubscribe(v),s.signal&&s.signal.removeEventListener("abort",v)}let w=new XMLHttpRequest;w.open(s.method.toUpperCase(),s.url,!0),w.timeout=s.timeout;function V(){if(!w)return;let O=Dr.from("getAllResponseHeaders"in w&&w.getAllResponseHeaders()),M={data:!f||f==="text"||f==="json"?w.responseText:w.response,status:w.status,statusText:w.statusText,headers:O,config:r,request:w};fv(function(J){o(J),I()},function(J){l(J),I()},M),w=null}"onloadend"in w?w.onloadend=V:w.onreadystatechange=function(){!w||w.readyState!==4||w.status===0&&!(w.responseURL&&w.responseURL.startsWith("file:"))||setTimeout(V)},w.onabort=function(){w&&(l(new fe("Request aborted",fe.ECONNABORTED,r,w)),I(),w=null)},w.onerror=function(O){let M=O&&O.message?O.message:"Network Error",J=new fe(M,fe.ERR_NETWORK,r,w);J.event=O||null,l(J),I(),w=null},w.ontimeout=function(){let O=s.timeout?"timeout of "+s.timeout+"ms exceeded":"timeout exceeded",M=s.transitional||pf;s.timeoutErrorMessage&&(O=s.timeoutErrorMessage),l(new fe(O,M.clarifyTimeoutError?fe.ETIMEDOUT:fe.ECONNABORTED,r,w)),I(),w=null},u===void 0&&d.setContentType(null),"setRequestHeader"in w&&C.forEach(ev(d),function(O,M){w.setRequestHeader(M,O)}),C.isUndefined(s.withCredentials)||(w.withCredentials=!!s.withCredentials),f&&f!=="json"&&(w.responseType=s.responseType),b&&([y,B]=au(b,!0),w.addEventListener("progress",y)),h&&w.upload&&([m,k]=au(h),w.upload.addEventListener("progress",m),w.upload.addEventListener("loadend",k)),(s.cancelToken||s.signal)&&(v=O=>{w&&(l(!O||O.type?new vi(null,r,w):O),w.abort(),I(),w=null)},s.cancelToken&&s.cancelToken.subscribe(v),s.signal&&(s.signal.aborted?v():s.signal.addEventListener("abort",v)));let D=R5(s.url);if(D&&!It.protocols.includes(D)){l(new fe("Unsupported protocol "+D+":",fe.ERR_BAD_REQUEST,r)),I();return}w.send(u||null)})},ex=(r,o)=>{if(r=r?r.filter(Boolean):[],!o&&!r.length)return;let l=new AbortController,s=!1,u=function(b){if(!s){s=!0,f();let v=b instanceof Error?b:this.reason;l.abort(v instanceof fe?v:new vi(v instanceof Error?v.message:v))}},d=o&&setTimeout(()=>{d=null,u(new fe(`timeout of ${o}ms exceeded`,fe.ETIMEDOUT))},o),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(b=>{b.unsubscribe?b.unsubscribe(u):b.removeEventListener("abort",u)}),r=null)};r.forEach(b=>{if(!s){if(b.aborted){u.call(b);return}b.addEventListener("abort",u,{once:!0})}});let{signal:h}=l;return h.unsubscribe=()=>C.asap(f),h},tx=ex,rx=function*(r,o){let l=r.byteLength;if(l<o){yield r;return}let s=0,u;for(;s<l;)u=s+o,yield r.slice(s,u),s=u},nx=async function*(r,o){for await(let l of ax(r))yield*rx(l,o)},ax=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let o=r.getReader();try{for(;;){let{done:l,value:s}=await o.read();if(l)break;yield s}}finally{await o.cancel()}},Pg=(r,o,l,s)=>{let u=nx(r,o),d=0,f,h=b=>{f||(f=!0,s&&s(b))};return new ReadableStream({async pull(b){try{let{done:v,value:m}=await u.next();if(v){h(),b.close();return}let y=m.byteLength;if(l){let k=d+=y;l(k)}b.enqueue(new Uint8Array(m))}catch(v){throw h(v),v}},cancel(b){return h(b),u.return()}},{highWaterMark:2})},zg=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,mv=(r,o,l)=>o+2<l&&zg(r.charCodeAt(o+1))&&zg(r.charCodeAt(o+2)),Tg=r=>r<=57?r-48:(r&223)-55,ox=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,lx=r=>r===9||r===10||r===12||r===13||r===32,ix=r=>{let o=Math.floor(r/4),l=r%4;return o*3+(l===2?1:l===3?2:0)},sx=r=>{let o=r.length,l=0;return o>0&&r.charCodeAt(o-1)===61&&(l++,o>1&&r.charCodeAt(o-2)===61&&l++),Math.floor((o-l)*3/4)},ux=r=>{let o=r.length,l=0,s=0,u=!1;for(let d=0;d<o;d++){let f=r.charCodeAt(d);if(f===37&&mv(r,d,o)&&(f=Tg(r.charCodeAt(d+1))*16+Tg(r.charCodeAt(d+2)),d+=2),!lx(f)){if(f===61){s++;continue}if(!ox(f)||s>0){u=!0;continue}l++}}return u||s>2||s>0&&(l+s)%4!==0||l%4===1?sx(r):ix(l)},cx=(r,o)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let l=r.indexOf(",");if(l<0)return 0;let s=r.slice(5,l),u=r.slice(l+1);if(/;base64/i.test(s))return o(u);let d=0;for(let f=0,h=u.length;f<h;f++){let b=u.charCodeAt(f);if(b===37&&mv(u,f,h))d+=1,f+=2;else if(b<128)d+=1;else if(b<2048)d+=2;else if(b>=55296&&b<=56319&&f+1<h){let v=u.charCodeAt(f+1);v>=56320&&v<=57343?(d+=4,f++):d+=3}else d+=3}return d};function dx(r){let o=typeof r=="string"?r.indexOf("#"):-1;return cx(o===-1?r:r.slice(0,o),ux)}var vf="1.19.0",Lg=64*1024,{isFunction:$s}=C,fx=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16))),Ig=r=>{if(!C.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},Mg=(r,...o)=>{try{return!!r(...o)}catch{return!1}},px=r=>{let o=r.indexOf("://"),l=r;return o!==-1&&(l=l.slice(o+3)),l.includes("@")||l.includes(":")},hx=r=>{let o=C.global!==void 0&&C.global!==null?C.global:globalThis,{ReadableStream:l,TextEncoder:s}=o;r=C.merge.call({skipUndefined:!0},{Request:o.Request,Response:o.Response},r);let{fetch:u,Request:d,Response:f}=r,h=u?$s(u):typeof fetch=="function",b=$s(d),v=$s(f);if(!h)return!1;let m=h&&$s(l),y=h&&(typeof s=="function"?(D=>O=>D.encode(O))(new s):async D=>new Uint8Array(await new d(D).arrayBuffer())),k=b&&m&&Mg(()=>{let D=!1,O=new d(It.origin,{body:new l,method:"POST",get duplex(){return D=!0,"half"}}),M=O.headers.has("Content-Type");return O.body!=null&&O.body.cancel(),D&&!M}),B=v&&m&&Mg(()=>C.isReadableStream(new f("").body)),I={stream:B&&(D=>D.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(D=>{!I[D]&&(I[D]=(O,M)=>{let J=O&&O[D];if(J)return J.call(O);throw new fe(`Response type '${D}' is not supported`,fe.ERR_NOT_SUPPORT,M)})});let w=async D=>{if(D==null)return 0;if(C.isBlob(D))return D.size;if(C.isSpecCompliantForm(D))return(await new d(It.origin,{method:"POST",body:D}).arrayBuffer()).byteLength;if(C.isArrayBufferView(D)||C.isArrayBuffer(D))return D.byteLength;if(C.isURLSearchParams(D)&&(D=D+""),C.isString(D))return(await y(D)).byteLength},V=async(D,O)=>C.toFiniteNumber(D.getContentLength())??w(O);return async D=>{let{url:O,method:M,data:J,signal:F,cancelToken:ne,timeout:te,onDownloadProgress:Q,onUploadProgress:we,responseType:xe,headers:Ce,withCredentials:Fe="same-origin",fetchOptions:Z,maxContentLength:ce,maxBodyLength:De}=hv(D),W=C.isNumber(ce)&&ce>-1,q=C.isNumber(De)&&De>-1,_=K=>C.hasOwnProp(D,K)?D[K]:void 0,ge=u||fetch;xe=xe?(xe+"").toLowerCase():"text";let be=tx([F,ne&&ne.toAbortSignal()],te),X=null,E=be&&be.unsubscribe&&(()=>{be.unsubscribe()}),z,$=null,ee=()=>new fe("Request body larger than maxBodyLength limit",fe.ERR_BAD_REQUEST,D,X);try{let K,Y=_("auth");if(Y){let ae=C.getSafeProp(Y,"username")||"",tt=C.getSafeProp(Y,"password")||"";K={username:ae,password:tt}}if(px(O)){let ae=new URL(O,It.origin);if(!K&&(ae.username||ae.password)){let tt=Ig(ae.username),At=Ig(ae.password);K={username:tt,password:At}}(ae.username||ae.password)&&(ae.username="",ae.password="",O=ae.href)}if(K&&(Ce.delete("authorization"),Ce.set("Authorization","Basic "+btoa(fx((K.username||"")+":"+(K.password||""))))),W&&typeof O=="string"&&O.startsWith("data:")&&dx(O)>ce)throw new fe("maxContentLength size of "+ce+" exceeded",fe.ERR_BAD_RESPONSE,D,X);if(q&&M!=="get"&&M!=="head"){let ae=await w(J);if(typeof ae=="number"&&isFinite(ae)&&(z=ae,ae>De))throw ee()}let Ee=q&&(C.isReadableStream(J)||C.isStream(J)),Ge=(ae,tt,At)=>Pg(ae,Lg,We=>{if(q&&We>De)throw $=ee();tt&&tt(We)},At);if(k&&M!=="get"&&M!=="head"&&(we||Ee)){if(z=z??await V(Ce,J),z!==0||Ee){let ae=new d(O,{method:"POST",body:J,duplex:"half"}),tt;if(C.isFormData(J)&&(tt=ae.headers.get("content-type"))&&Ce.setContentType(tt),ae.body){let[At,We]=we&&Ng(z,au(Rg(we)))||[];J=Ge(ae.body,At,We)}}}else if(Ee&&!b&&m&&M!=="get"&&M!=="head")J=Ge(J);else if(Ee&&b&&!k&&M!=="get"&&M!=="head")throw new fe("Stream request bodies are not supported by the current fetch implementation",fe.ERR_NOT_SUPPORT,D,X);C.isString(Fe)||(Fe=Fe?"include":"omit");let qe=b&&"credentials"in d.prototype;if(C.isFormData(J)){let ae=Ce.getContentType();ae&&/^multipart\/form-data/i.test(ae)&&!/boundary=/i.test(ae)&&Ce.delete("content-type")}Ce.set("User-Agent","axios/"+vf,!1);let ct={...Z,signal:be,method:M.toUpperCase(),headers:ev(Ce.normalize()),body:J,duplex:"half",credentials:qe?Fe:void 0};X=b&&new d(O,ct);let $e=await(b?ge(X,Z):ge(O,ct)),er=Dr.from($e.headers);if(W){let ae=C.toFiniteNumber(er.getContentLength());if(ae!=null&&ae>ce)throw new fe("maxContentLength size of "+ce+" exceeded",fe.ERR_BAD_RESPONSE,D,X)}let tr=B&&(xe==="stream"||xe==="response");if(B&&$e.body&&(Q||W||tr&&E)){let ae={};["status","statusText","headers"].forEach(wt=>{ae[wt]=$e[wt]});let tt=C.toFiniteNumber(er.getContentLength()),[At,We]=Q&&Ng(tt,au(Rg(Q),!0))||[],Mt=0,je=wt=>{if(W&&(Mt=wt,Mt>ce))throw new fe("maxContentLength size of "+ce+" exceeded",fe.ERR_BAD_RESPONSE,D,X);At&&At(wt)};$e=new f(Pg($e.body,Lg,je,()=>{We&&We(),E&&E()}),ae)}xe=xe||"text";let ht=await I[C.findKey(I,xe)||"text"]($e,D);if(W&&!B&&!tr){let ae;if(ht!=null&&(typeof ht.byteLength=="number"?ae=ht.byteLength:typeof ht.size=="number"?ae=ht.size:typeof ht=="string"&&(ae=typeof s=="function"?new s().encode(ht).byteLength:ht.length)),typeof ae=="number"&&ae>ce)throw new fe("maxContentLength size of "+ce+" exceeded",fe.ERR_BAD_RESPONSE,D,X)}return!tr&&E&&E(),await new Promise((ae,tt)=>{fv(ae,tt,{data:ht,headers:Dr.from($e.headers),status:$e.status,statusText:$e.statusText,config:D,request:X})})}catch(K){if(E&&E(),be&&be.aborted&&be.reason instanceof fe){let Y=be.reason;throw Y.config=D,X&&(Y.request=X),K!==Y&&Object.defineProperty(Y,"cause",{__proto__:null,value:K,writable:!0,enumerable:!1,configurable:!0}),Y}if($)throw X&&!$.request&&($.request=X),$;if(K instanceof fe)throw X&&!K.request&&(K.request=X),K;if(K&&K.name==="TypeError"&&/Load failed|fetch/i.test(K.message)){let Y=new fe("Network Error",fe.ERR_NETWORK,D,X,K&&K.response);throw Object.defineProperty(Y,"cause",{__proto__:null,value:K.cause||K,writable:!0,enumerable:!1,configurable:!0}),Y}throw fe.from(K,K&&K.code,D,X,K&&K.response)}}},mx=new Map,gv=r=>{let o=r&&r.env||{},{fetch:l,Request:s,Response:u}=o,d=[s,u,l],f=d.length,h=f,b,v,m=mx;for(;h--;)b=d[h],v=m.get(b),v===void 0&&m.set(b,v=h?new Map:hx(o)),m=v;return v};gv();var bf={http:p5,xhr:Y5,fetch:{get:gv}};C.forEach(bf,(r,o)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:o})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:o})}});var $g=r=>`- ${r}`,gx=r=>C.isFunction(r)||r===null||r===!1;function vx(r,o){r=C.isArray(r)?r:[r];let{length:l}=r,s,u,d={};for(let f=0;f<l;f++){s=r[f];let h;if(u=s,!gx(s)&&(u=bf[(h=String(s)).toLowerCase()],u===void 0))throw new fe(`Unknown adapter '${h}'`);if(u&&(C.isFunction(u)||(u=u.get(o))))break;d[h||"#"+f]=u}if(!u){let f=Object.entries(d).map(([b,v])=>`adapter ${b} `+(v===!1?"is not supported by the environment":"is not available in the build")),h=l?f.length>1?`since :
`+f.map($g).join(`
`):" "+$g(f[0]):"as no adapter specified";throw new fe("There is no suitable adapter to dispatch the request "+h,fe.ERR_NOT_SUPPORT)}return u}var vv={getAdapter:vx,adapters:bf};function _d(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new vi(null,r)}function Nd(r){return _d(r),r.headers=Dr.from(r.headers),r.data=Bd.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),vv.getAdapter(r.adapter||gf.adapter,r)(r).then(function(o){_d(r),r.response=o;try{o.data=Bd.call(r,r.transformResponse,o)}finally{delete r.response}return o.headers=Dr.from(o.headers),o},function(o){if(!dv(o)&&(_d(r),o&&o.response)){r.response=o.response;try{o.response.data=Bd.call(r,r.transformResponse,o.response)}finally{delete r.response}o.response.headers=Dr.from(o.response.headers)}return Promise.reject(o)})}var vu={};["object","boolean","number","function","string","symbol"].forEach((r,o)=>{vu[r]=function(l){return typeof l===r||"a"+(o<1?"n ":" ")+r}});var Ug={};vu.transitional=function(r,o,l){function s(u,d){return"[Axios v"+vf+"] Transitional option '"+u+"'"+d+(l?". "+l:"")}return(u,d,f)=>{if(r===!1)throw new fe(s(d," has been removed"+(o?" in "+o:"")),fe.ERR_DEPRECATED);return o&&!Ug[d]&&(Ug[d]=!0,console.warn(s(d," has been deprecated since v"+o+" and will be removed in the near future"))),r?r(u,d,f):!0}};vu.spelling=function(r){return(o,l)=>(console.warn(`${l} is likely a misspelling of ${r}`),!0)};function bx(r,o,l){if(typeof r!="object"||r===null)throw new fe("options must be an object",fe.ERR_BAD_OPTION_VALUE);let s=Object.keys(r),u=s.length;for(;u-- >0;){let d=s[u],f=Object.prototype.hasOwnProperty.call(o,d)?o[d]:void 0;if(f){let h=r[d],b=h===void 0||f(h,d,r);if(b!==!0)throw new fe("option "+d+" must be "+b,fe.ERR_BAD_OPTION_VALUE);continue}if(l!==!0)throw new fe("Unknown option "+d,fe.ERR_BAD_OPTION)}}var Gs={assertOptions:bx,validators:vu},Ut=Gs.validators,ou=class{constructor(r){this.defaults=r||{},this.interceptors={request:new Bg,response:new Bg}}async request(r,o){try{return await this._request(r,o)}catch(l){if(l instanceof Error){let s={};Error.captureStackTrace?Error.captureStackTrace(s):s=new Error;let u=(()=>{if(!s.stack)return"";let d=s.stack.indexOf(`
`);return d===-1?"":s.stack.slice(d+1)})();try{if(!l.stack)l.stack=u;else if(u){let d=u.indexOf(`
`),f=d===-1?-1:u.indexOf(`
`,d+1),h=f===-1?"":u.slice(f+1);String(l.stack).endsWith(h)||(l.stack+=`
`+u)}}catch{}}throw l}}_request(r,o){typeof r=="string"?(o=o||{},o.url=r):o=r||{},o=Ka(this.defaults,o);let{transitional:l,paramsSerializer:s,headers:u}=o;l!==void 0&&Gs.assertOptions(l,{silentJSONParsing:Ut.transitional(Ut.boolean),forcedJSONParsing:Ut.transitional(Ut.boolean),clarifyTimeoutError:Ut.transitional(Ut.boolean),legacyInterceptorReqResOrdering:Ut.transitional(Ut.boolean),advertiseZstdAcceptEncoding:Ut.transitional(Ut.boolean),validateStatusUndefinedResolves:Ut.transitional(Ut.boolean)},!1),s!=null&&(C.isFunction(s)?o.paramsSerializer={serialize:s}:Gs.assertOptions(s,{encode:Ut.function,serialize:Ut.function},!0)),o.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?o.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:o.allowAbsoluteUrls=!0),Gs.assertOptions(o,{baseUrl:Ut.spelling("baseURL"),withXsrfToken:Ut.spelling("withXSRFToken")},!0),o.method=(o.method||this.defaults.method||"get").toLowerCase();let d=u&&C.merge(u.common,u[o.method]);u&&C.forEach(["delete","get","head","post","put","patch","query","common"],B=>{delete u[B]}),o.headers=Dr.concat(d,u);let f=[],h=!0;this.interceptors.request.forEach(function(B){if(typeof B.runWhen=="function"&&B.runWhen(o)===!1)return;h=h&&B.synchronous;let I=o.transitional||pf;I&&I.legacyInterceptorReqResOrdering?f.unshift(B.fulfilled,B.rejected):f.push(B.fulfilled,B.rejected)});let b=[];this.interceptors.response.forEach(function(B){b.push(B.fulfilled,B.rejected)});let v,m=0,y;if(!h){let B=[Nd.bind(this),void 0];for(B.unshift(...f),B.push(...b),y=B.length,v=Promise.resolve(o);m<y;)v=v.then(B[m++],B[m++]);return v}y=f.length;let k=o;for(;m<y;){let B=f[m++],I=f[m++];try{k=B?B(k):k}catch(w){if(!I){v=Promise.reject(w);break}try{let V=I.call(this,w);C.isThenable(V)&&(v=Promise.resolve(V).then(()=>Nd.call(this,k)))}catch(V){v=Promise.reject(V)}break}}if(!v)try{v=Nd.call(this,k)}catch(B){v=Promise.reject(B)}for(m=0,y=b.length;m<y;)v=v.then(b[m++],b[m++]);return v}getUri(r){r=Ka(this.defaults,r);let o=pv(r.baseURL,r.url,r.allowAbsoluteUrls,r);return iv(o,r.params,r.paramsSerializer)}};C.forEach(["delete","get","head","options"],function(r){ou.prototype[r]=function(o,l){return this.request(Ka(l||{},{method:r,url:o,data:l&&C.hasOwnProp(l,"data")?l.data:void 0}))}});C.forEach(["post","put","patch","query"],function(r){function o(l){return function(s,u,d){return this.request(Ka(d||{},{method:r,headers:l?{"Content-Type":"multipart/form-data"}:{},url:s,data:u}))}}ou.prototype[r]=o(),r!=="query"&&(ou.prototype[r+"Form"]=o(!0))});var Js=ou,yx=class bv{constructor(o){if(typeof o!="function")throw new TypeError("executor must be a function.");let l;this.promise=new Promise(function(u){l=u});let s=this;this.promise.then(u=>{if(!s._listeners)return;let d=s._listeners.length;for(;d-- >0;)s._listeners[d](u);s._listeners=null}),this.promise.then=u=>{let d,f=new Promise(h=>{s.subscribe(h),d=h}).then(u);return f.cancel=function(){s.unsubscribe(d)},f},o(function(u,d,f){s.reason||(s.reason=new vi(u,d,f),l(s.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(o){if(this.reason){o(this.reason);return}this._listeners?this._listeners.push(o):this._listeners=[o]}unsubscribe(o){if(!this._listeners)return;let l=this._listeners.indexOf(o);l!==-1&&this._listeners.splice(l,1)}toAbortSignal(){let o=new AbortController,l=s=>{o.abort(s)};return this.subscribe(l),o.signal.unsubscribe=()=>this.unsubscribe(l),o.signal}static source(){let o;return{token:new bv(function(l){o=l}),cancel:o}}},kx=yx;function wx(r){return function(o){return r.apply(null,o)}}function xx(r){return C.isObject(r)&&r.isAxiosError===!0}var Zd={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(Zd).forEach(([r,o])=>{Zd[o]=r});var Ex=Zd;function yv(r){let o=new Js(r),l=V0(Js.prototype.request,o);return C.extend(l,Js.prototype,o,{allOwnKeys:!0}),C.extend(l,o,null,{allOwnKeys:!0}),l.create=function(s){return yv(Ka(r,s))},l}var Dt=yv(gf);Dt.Axios=Js;Dt.CanceledError=vi;Dt.CancelToken=kx;Dt.isCancel=dv;Dt.VERSION=vf;Dt.toFormData=gu;Dt.AxiosError=fe;Dt.Cancel=Dt.CanceledError;Dt.all=function(r){return Promise.all(r)};Dt.spread=wx;Dt.isAxiosError=xx;Dt.mergeConfig=Ka;Dt.AxiosHeaders=Dr;Dt.formToJSON=r=>cv(C.isHTMLForm(r)?new FormData(r):r);Dt.getAdapter=vv.getAdapter;Dt.HttpStatusCode=Ex;Dt.default=Dt;var kv=Dt,{Axios:ZE,AxiosError:KE,CanceledError:YE,isCancel:e7,CancelToken:t7,VERSION:r7,all:n7,Cancel:a7,isAxiosError:o7,spread:l7,toFormData:i7,AxiosHeaders:s7,HttpStatusCode:u7,formToJSON:c7,getAdapter:d7,mergeConfig:f7,create:p7}=kv,Lr=kv.create({baseURL:"/",withCredentials:!0,timeout:2e4});Lr.interceptors.request.use(r=>{let o=new URL(r.url??"",window.location.origin);if(o.origin!==window.location.origin||!o.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});Lr.interceptors.response.use(r=>r,r=>{var o,l,s,u;return(((o=r==null?void 0:r.response)==null?void 0:o.status)===401||((l=r==null?void 0:r.response)==null?void 0:l.status)===403&&((s=r==null?void 0:r.config)==null?void 0:s.method)==="get")&&(String((u=r==null?void 0:r.config)==null?void 0:u.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function el(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let o=Array.from(r,l=>l.toString(16).padStart(2,"0")).join("");return[o.slice(0,8),o.slice(8,12),o.slice(12,16),o.slice(16,20),o.slice(20)].join("-")}function Ya(r,o,l){return!r.effectiveAuthorization||r.stocktakeReadOnly&&o!=="read"&&o!=="export"?!1:l?jk(r,{module:"stocktake",action:o,building:l.building,specialty:l.specialty}).allowed:Tk(r,{module:"stocktake",action:o})}function Ga(r,o,l){return Ya(r,o)&&l.every(s=>Ya(r,o,s.inventory))}function wv(r,o){if(!(o!=null&&o.latestBulk))return!1;let l=o.latestBulk.recordIds;if(!l)return Ga(r,"delete",o.lines);if(l.length!==o.latestBulk.count||new Set(l).size!==l.length)return!1;let s=l.map(u=>o.lines.find(d=>d.inventory.recordId===u));return s.every(u=>!!u)&&Ga(r,"delete",s)}var me=oe(_e(),1),qg=oe(_e()),Sx=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),Cx=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(o,l,s)=>s?s.toUpperCase():l.toLowerCase()),Wg=r=>{let o=Cx(r);return o.charAt(0).toUpperCase()+o.slice(1)},xv=(...r)=>r.filter((o,l,s)=>!!o&&o.trim()!==""&&s.indexOf(o)===l).join(" ").trim(),Fx=r=>{for(let o in r)if(o.startsWith("aria-")||o==="role"||o==="title")return!0},Rd=oe(_e()),Dx={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},Ax=(0,Rd.forwardRef)(({color:r="currentColor",size:o=24,strokeWidth:l=2,absoluteStrokeWidth:s,className:u="",children:d,iconNode:f,...h},b)=>(0,Rd.createElement)("svg",{ref:b,...Dx,width:o,height:o,stroke:r,strokeWidth:s?Number(l)*24/Number(o):l,className:xv("lucide",u),...!d&&!Fx(h)&&{"aria-hidden":"true"},...h},[...f.map(([v,m])=>(0,Rd.createElement)(v,m)),...Array.isArray(d)?d:[d]])),mr=(r,o)=>{let l=(0,qg.forwardRef)(({className:s,...u},d)=>(0,qg.createElement)(Ax,{ref:d,iconNode:o,className:xv(`lucide-${Sx(Wg(r))}`,`lucide-${r}`,s),...u}));return l.displayName=Wg(r),l},Bx=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],_x=mr("arrow-left",Bx),Nx=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],Rx=mr("camera",Nx),Ox=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Ev=mr("chevron-left",Ox),jx=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],Sv=mr("chevron-right",jx),Px=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],Kd=mr("clipboard-check",Px),zx=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Tx=mr("download",zx),Lx=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Ix=mr("image-off",Lx),Mx=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],$x=mr("images",Mx),Ux=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],qx=mr("list-restart",Ux),Wx=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Ha=mr("loader-circle",Wx),Vx=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Hx=mr("refresh-cw",Vx),Qx=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Gx=mr("rotate-cw",Qx),Jx=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Xx=mr("search",Jx),Zx=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],Cv=mr("x",Zx),ol=oe(_e(),1),ll=oe(ut(),1),Fv=ol.forwardRef(({className:r,...o},l)=>(0,ll.jsx)("div",{ref:l,className:Kt("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...o}));Fv.displayName="Card";var Dv=ol.forwardRef(({className:r,...o},l)=>(0,ll.jsx)("div",{ref:l,className:Kt("flex flex-col space-y-1.5 p-6",r),...o}));Dv.displayName="CardHeader";var Kx=ol.forwardRef(({className:r,...o},l)=>(0,ll.jsx)("div",{ref:l,className:Kt("text-2xl font-semibold leading-none tracking-tight",r),...o}));Kx.displayName="CardTitle";var Yx=ol.forwardRef(({className:r,...o},l)=>(0,ll.jsx)("div",{ref:l,className:Kt("text-sm text-muted-foreground",r),...o}));Yx.displayName="CardDescription";var e2=ol.forwardRef(({className:r,...o},l)=>(0,ll.jsx)("div",{ref:l,className:Kt("p-6 pt-0",r),...o}));e2.displayName="CardContent";var t2=ol.forwardRef(({className:r,...o},l)=>(0,ll.jsx)("div",{ref:l,className:Kt("flex items-center p-6 pt-0",r),...o}));t2.displayName="CardFooter";var r2=oe(ut(),1),n2=N0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function si({className:r,variant:o,color:l,asChild:s=!1,...u}){return(0,r2.jsx)(s?B0:"span",{"data-slot":"badge",className:Kt(n2({variant:o,color:l}),r),...u})}var Vo=oe(ut(),1);function a2({title:r,updatedAt:o,actions:l}){return(0,Vo.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,Vo.jsxs)("div",{className:"flex items-center gap-3",children:[(0,Vo.jsx)(Kd,{"aria-hidden":"true",className:"size-7"}),(0,Vo.jsxs)("div",{children:[(0,Vo.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,Vo.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",o]})]})]}),l]})}var il="/api/inventory-management/stocktake";function Vg(r,o,l){let s=new URLSearchParams({...r,id:o,variant:l,browse:"1"});return`${il}/photo?${s}`}async function o2(r,o,l,s,u){let d=new FormData;for(let[h,b]of Object.entries({...r,source:l,clientMutationId:s}))d.append(h,b);d.append("file",o);let{data:f}=await Lr({url:`${il}/photo`,method:"POST",data:d,timeout:9e4,signal:u});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==l||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function bi(r,o){return(await Lr({url:`${il}/${r}`,method:"GET",params:o,timeout:2e4})).data}async function sl(r,o,l=2e4){return(await Lr({url:`${il}/${r}`,method:"POST",data:o,timeout:l})).data}async function l2(r){let o=await Lr({url:`${il}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(o.data))throw new Error("盘点人员搜索返回格式无效");return o.data}var Hg=r=>bi("overview",{month:r,browse:"1"});async function i2(r,o,l,s,u=!1){let{data:d}=await Lr.get(`${il}/pending-quantities`,{params:{month:r,building:o,scope:l,browse:"1",...u&&{refresh:"1"}},signal:s,timeout:3e4});if(!Array.isArray(d==null?void 0:d.rows)||!Number.isSafeInteger(d.unavailable))throw new Error("台账数据暂未读到");return d}var s2=(r,o,l)=>bi("export",{month:r,building:o,scope:l});async function lu(r,o,l="sample"){let s=await bi("sheet",{browse:"1",month:r,building:o,scope:l});if(s===""||s===null)return null;if(!s||typeof s!="object"||!Array.isArray(s.lines))throw new Error("盘点清单返回格式异常，请重试");if(s.month!==r||s.building!==o||(s.scope??"sample")!==l)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return s.scope?s:{...s,scope:l}}var u2=r=>sl("generate",r),Av=r=>bi("bulk-status",{id:r.id,month:r.month,building:r.building});async function Bv(r,o){let l=Date.now()+12e4;for(;;){if(o==null||o(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let s=await lu(r.month,r.building,"review");if(!s)throw new Error("批量确认结果读取失败，请重新查询");return s}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=l)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(s=>setTimeout(s,2e3));try{r=await Av(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function c2(r,o){let l;try{l=await sl("bulk-confirm",r)}catch(s){try{l=await Av({...r,id:r.clientMutationId})}catch{throw s}}return"lines"in l&&Array.isArray(l.lines)?l:Bv(l,o)}var d2=r=>sl("bulk-undo",r),f2=(r,o,l)=>bi("sync-status",{month:r,building:o,scope:l}),p2=r=>sl("retry-sync",r);async function h2(r,o){var l,s;try{return await sl(r,o,35e3)}catch(u){let d=u;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((l=d==null?void 0:d.response)==null?void 0:l.status)||0))throw u;let f=await lu(o.month,o.building,o.scope).catch(()=>null),h=f==null?void 0:f.lines.find(b=>b.inventory.recordId===o.recordId);if(f&&(h==null?void 0:h.version)===o.expectedVersion+1&&((s=h.sync)==null?void 0:s.clientMutationId)===o.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw u}}var m2=r=>sl("complete",r);function g2(r){var o;return JSON.stringify([r.accountId||r.principalFingerprint||"",((o=r.impersonation)==null?void 0:o.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var v2="inventory-stocktake-drafts:v1:";function b2(r){let o=2166136261;for(let l=0;l<r.length;l++)o=Math.imul(o^r.charCodeAt(l),16777619);return(o>>>0).toString(16)}function zn(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function Od(r){return!zn(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!zn(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||zn(r.retry)&&typeof r.retry.signature=="string"&&zn(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function Qg(r,o){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!o.retry)return!0;try{let[l,s]=JSON.parse(o.retry.signature),{clientMutationId:u,...d}=o.retry.request;return["draft","confirm","refresh-line"].includes(l)&&JSON.stringify(s)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function Gg(r,o){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(r)||!zn(o))return!1;if(o.retry!==null){if(!zn(o.retry)||!zn(o.retry.request)||typeof o.retry.signature!="string")return!1;let{clientMutationId:l,...s}=o.retry.request;if(typeof l!="string"||!l||!Number.isSafeInteger(s.expectedVersion)||!Array.isArray(s.lines)||!s.lines.length||s.scope!=="review"||r!==`bulk:review:${s.month}:${s.building}`||JSON.stringify(s)!==o.retry.signature)return!1}return o.accepted!==null&&(!zn(o.accepted)||typeof o.accepted.id!="string"||!o.accepted.id||r!==`bulk:review:${o.accepted.month}:${o.accepted.building}`||!["queued","running","success","error"].includes(o.accepted.status))?!1:!!(o.retry||o.accepted)}var dr=class extends Map{constructor(r,o){var s;super(),pa(this,"errors",new Map),pa(this,"blocked",new Map),pa(this,"tasks",new Map),pa(this,"owner"),pa(this,"permission"),pa(this,"prefix"),pa(this,"storage"),pa(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((s=r.impersonation)==null?void 0:s.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let l=v2+encodeURIComponent(this.owner)+":";this.prefix=l+b2(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let u=0;u<this.storage.length;u++){let d=this.storage.key(u);if(d!=null&&d.startsWith(l))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!zn(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&Gg(f.key,f.value))this.tasks.set(f.key,f.value);else if(Od(f.value)&&Qg(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,o){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let l=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:o});if(l.length>2e6)throw new Error("too large");let s=this.prefix+encodeURIComponent(r);if(this.storage.setItem(s,l),this.storage.getItem(s)!==l)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,o){return!Od(o)||!Qg(r,o)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,o),super.set(r,o),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let o=this.blocked.get(r);if(!(o!=null&&o.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return o.every(l=>{let s=JSON.parse(this.storage.getItem(l)||"null");return(s==null?void 0:s.owner)===this.owner&&s.key===r&&Od(s.value)&&s.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let o of this.blocked.get(r)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var o;try{for(let l of this.blocked.get(r)||[])(o=this.storage)==null||o.removeItem(l);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,o){if(!Gg(r,o)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,o),this.tasks.set(r,o)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let o=this.issue(r);if(o)throw new Error(o);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function y2(r,o,l,s){return l||{signature:JSON.stringify([r,o]),request:{...o,clientMutationId:s()}}}function k2(r,o,l,s){if(l.status==="confirmed"){r instanceof dr?r.clearConfirmed(o):r.delete(o);return}let u=S0(l,s);u?r.set(o,{...s,baseVersion:l.version,quantityUnit:l.inventory.unit,dirty:u,retry:null}):r.delete(o)}function w2(r,o,l){var s;return!l||(s=r.get(o))!=null&&s.retry||r instanceof dr&&r.recoveryBlocked(o)?!1:(r.delete(o),!r.has(o)&&!(r instanceof dr&&r.issue(o)))}var Xt=oe(_e(),1);function x2(r){return(r==null?void 0:r.status)==="error"&&r.error==="历史回执待核对，未加入灯塔同步队列"}function E2(r){var o;return x2(r.sync)?"historical":((o=r.sync)==null?void 0:o.version)===r.version?r.sync.status:"pending"}var Rn=oe(_e(),1),On=oe(ut(),1);function _v({value:r,onChange:o,search:l,disabled:s,label:u}){let[d,f]=(0,Rn.useState)(""),[h,b]=(0,Rn.useState)([]),[v,m]=(0,Rn.useState)("idle"),[y,k]=(0,Rn.useState)(!1),[B,I]=(0,Rn.useState)(0),w=(0,Rn.useRef)(0),V=(0,Rn.useId)();return(0,Rn.useEffect)(()=>{r&&(f(""),k(!1))},[r]),(0,Rn.useEffect)(()=>{let D=++w.current;if(!y||r||!d.trim()){m("idle");return}m("loading"),b([]);let O=window.setTimeout(()=>{l(d.trim()).then(M=>{w.current===D&&(b(M),m("ready"))}).catch(()=>{w.current===D&&m("error")})},180);return()=>{window.clearTimeout(O),w.current===D&&w.current++}},[d,y,r,l,B]),(0,On.jsxs)("div",{className:"stocktake-person",onBlur:D=>{D.currentTarget.contains(D.relatedTarget)||k(!1)},children:[(0,On.jsx)(Ko,{"aria-label":u,role:"combobox","aria-expanded":y&&!r&&!!d.trim(),"aria-controls":V,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:s,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>k(!0),onKeyDown:D=>{D.key==="Escape"&&k(!1)},onChange:D=>{w.current++,f(D.target.value),k(!0),o(null)}}),y&&!r&&d.trim()&&(0,On.jsxs)("div",{id:V,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[v==="loading"&&(0,On.jsx)("p",{role:"status",children:"查找中…"}),v==="error"&&(0,On.jsx)("button",{type:"button",onClick:()=>I(D=>D+1),children:"搜索失败，重试"}),v==="ready"&&(h.length?h.map(D=>(0,On.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{w.current++,o(D),f(""),k(!1)},children:[(0,On.jsx)("span",{children:D.name}),(0,On.jsx)("small",{children:[D.employeeNo,D.building,D.position].filter(Boolean).join(" · ")})]},`${D.recordId}:${D.openId}`)):(0,On.jsx)("p",{children:"无匹配在职员工"}))]})]})}var cr=oe(_e(),1),Xs=oe(_e(),1),S2=oe(du(),1),kt=oe(_e(),1);function ya(r,o,{checkForDefaultPrevented:l=!0}={}){return function(s){if(r==null||r(s),l===!1||!s.defaultPrevented)return o==null?void 0:o(s)}}var Pn=oe(_e(),1),Nv=oe(ut(),1);function C2(r,o){let l=Pn.createContext(o),s=d=>{let{children:f,...h}=d,b=Pn.useMemo(()=>h,Object.values(h));return(0,Nv.jsx)(l.Provider,{value:b,children:f})};s.displayName=r+"Provider";function u(d){let f=Pn.useContext(l);if(f)return f;if(o!==void 0)return o;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[s,u]}function F2(r,o=[]){let l=[];function s(d,f){let h=Pn.createContext(f),b=l.length;l=[...l,f];let v=y=>{var D;let{scope:k,children:B,...I}=y,w=((D=k==null?void 0:k[r])==null?void 0:D[b])||h,V=Pn.useMemo(()=>I,Object.values(I));return(0,Nv.jsx)(w.Provider,{value:V,children:B})};v.displayName=d+"Provider";function m(y,k){var w;let B=((w=k==null?void 0:k[r])==null?void 0:w[b])||h,I=Pn.useContext(B);if(I)return I;if(f!==void 0)return f;throw new Error(`\`${y}\` must be used within \`${d}\``)}return[v,m]}let u=()=>{let d=l.map(f=>Pn.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return Pn.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return u.scopeName=r,[s,D2(u,...o)]}function D2(...r){let o=r[0];if(r.length===1)return o;let l=()=>{let s=r.map(u=>({useScope:u(),scopeName:u.scopeName}));return function(u){let d=s.reduce((f,{useScope:h,scopeName:b})=>{let v=h(u)[`__scope${b}`];return{...f,...v}},{});return Pn.useMemo(()=>({[`__scope${o.scopeName}`]:d}),[d])}};return l.scopeName=o.scopeName,l}var Rv=oe(_e(),1),A2=oe(_e(),1),fi=globalThis!=null&&globalThis.document?A2.useLayoutEffect:()=>{},B2=Rv[" useId ".trim().toString()]||(()=>{}),_2=0;function jd(r){let[o,l]=Rv.useState(B2());return fi(()=>{l(s=>s??String(_2++))},[r]),r||(o?`radix-${o}`:"")}var ba=oe(_e(),1);oe(_e(),1);var N2=ba[" useInsertionEffect ".trim().toString()]||fi;function R2({prop:r,defaultProp:o,onChange:l=()=>{},caller:s}){let[u,d,f]=O2({defaultProp:o,onChange:l}),h=r!==void 0,b=h?r:u;{let m=ba.useRef(r!==void 0);ba.useEffect(()=>{let y=m.current;y!==h&&console.warn(`${s} is changing from ${y?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),m.current=h},[h,s])}let v=ba.useCallback(m=>{var y;if(h){let k=j2(m)?m(r):m;k!==r&&((y=f.current)==null||y.call(f,k))}else d(m)},[h,r,d,f]);return[b,v]}function O2({defaultProp:r,onChange:o}){let[l,s]=ba.useState(r),u=ba.useRef(l),d=ba.useRef(o);return N2(()=>{d.current=o},[o]),ba.useEffect(()=>{var f;u.current!==l&&((f=d.current)==null||f.call(d,l),u.current=l)},[l,u]),[l,s,d]}function j2(r){return typeof r=="function"}var Lt=oe(_e(),1),P2=oe(_e(),1),z2=oe(du(),1),fr=oe(_e(),1),Jg=oe(ut(),1);function T2(r){let o=L2(r),l=fr.forwardRef((s,u)=>{let{children:d,...f}=s,h=fr.Children.toArray(d),b=h.find(M2);if(b){let v=b.props.children,m=h.map(y=>y===b?fr.Children.count(v)>1?fr.Children.only(null):fr.isValidElement(v)?v.props.children:null:y);return(0,Jg.jsx)(o,{...f,ref:u,children:fr.isValidElement(v)?fr.cloneElement(v,void 0,m):null})}return(0,Jg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function L2(r){let o=fr.forwardRef((l,s)=>{let{children:u,...d}=l;if(fr.isValidElement(u)){let f=U2(u),h=$2(d,u.props);return u.type!==fr.Fragment&&(h.ref=s?pu(s,f):f),fr.cloneElement(u,h)}return fr.Children.count(u)>1?fr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var I2=Symbol("radix.slottable");function M2(r){return fr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===I2}function $2(r,o){let l={...o};for(let s in o){let u=r[s],d=o[s];/^on[A-Z]/.test(s)?u&&d?l[s]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[s]=u):s==="style"?l[s]={...u,...d}:s==="className"&&(l[s]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function U2(r){var s,u;let o=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var q2=oe(ut(),1),W2=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],Tn=W2.reduce((r,o)=>{let l=T2(`Primitive.${o}`),s=P2.forwardRef((u,d)=>{let{asChild:f,...h}=u,b=f?l:o;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,q2.jsx)(b,{...h,ref:d})});return s.displayName=`Primitive.${o}`,{...r,[o]:s}},{});function V2(r,o){r&&z2.flushSync(()=>r.dispatchEvent(o))}var Pd=oe(_e(),1);function pi(r){let o=Pd.useRef(r);return Pd.useEffect(()=>{o.current=r}),Pd.useMemo(()=>(...l)=>{var s;return(s=o.current)==null?void 0:s.call(o,...l)},[])}var H2=oe(_e(),1);function Q2(r,o=globalThis==null?void 0:globalThis.document){let l=pi(r);H2.useEffect(()=>{let s=u=>{u.key==="Escape"&&l(u)};return o.addEventListener("keydown",s,{capture:!0}),()=>o.removeEventListener("keydown",s,{capture:!0})},[l,o])}var Ov=oe(ut(),1),G2="DismissableLayer",Yd="dismissableLayer.update",J2="dismissableLayer.pointerDownOutside",X2="dismissableLayer.focusOutside",Xg,jv=Lt.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Pv=Lt.forwardRef((r,o)=>{let{disableOutsidePointerEvents:l=!1,onEscapeKeyDown:s,onPointerDownOutside:u,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...b}=r,v=Lt.useContext(jv),[m,y]=Lt.useState(null),k=(m==null?void 0:m.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,B]=Lt.useState({}),I=to(o,te=>y(te)),w=Array.from(v.layers),[V]=[...v.layersWithOutsidePointerEventsDisabled].slice(-1),D=w.indexOf(V),O=m?w.indexOf(m):-1,M=v.layersWithOutsidePointerEventsDisabled.size>0,J=O>=D,F=Y2(te=>{let Q=te.target,we=[...v.branches].some(xe=>xe.contains(Q));!J||we||(u==null||u(te),f==null||f(te),te.defaultPrevented||(h==null||h()))},k),ne=e6(te=>{let Q=te.target;[...v.branches].some(we=>we.contains(Q))||(d==null||d(te),f==null||f(te),te.defaultPrevented||(h==null||h()))},k);return Q2(te=>{O===v.layers.size-1&&(s==null||s(te),!te.defaultPrevented&&h&&(te.preventDefault(),h()))},k),Lt.useEffect(()=>{if(m)return l&&(v.layersWithOutsidePointerEventsDisabled.size===0&&(Xg=k.body.style.pointerEvents,k.body.style.pointerEvents="none"),v.layersWithOutsidePointerEventsDisabled.add(m)),v.layers.add(m),Zg(),()=>{l&&v.layersWithOutsidePointerEventsDisabled.size===1&&(k.body.style.pointerEvents=Xg)}},[m,k,l,v]),Lt.useEffect(()=>()=>{m&&(v.layers.delete(m),v.layersWithOutsidePointerEventsDisabled.delete(m),Zg())},[m,v]),Lt.useEffect(()=>{let te=()=>B({});return document.addEventListener(Yd,te),()=>document.removeEventListener(Yd,te)},[]),(0,Ov.jsx)(Tn.div,{...b,ref:I,style:{pointerEvents:M?J?"auto":"none":void 0,...r.style},onFocusCapture:ya(r.onFocusCapture,ne.onFocusCapture),onBlurCapture:ya(r.onBlurCapture,ne.onBlurCapture),onPointerDownCapture:ya(r.onPointerDownCapture,F.onPointerDownCapture)})});Pv.displayName=G2;var Z2="DismissableLayerBranch",K2=Lt.forwardRef((r,o)=>{let l=Lt.useContext(jv),s=Lt.useRef(null),u=to(o,s);return Lt.useEffect(()=>{let d=s.current;if(d)return l.branches.add(d),()=>{l.branches.delete(d)}},[l.branches]),(0,Ov.jsx)(Tn.div,{...r,ref:u})});K2.displayName=Z2;function Y2(r,o=globalThis==null?void 0:globalThis.document){let l=pi(r),s=Lt.useRef(!1),u=Lt.useRef(()=>{});return Lt.useEffect(()=>{let d=h=>{if(h.target&&!s.current){let b=function(){zv(J2,l,v,{discrete:!0})},v={originalEvent:h};h.pointerType==="touch"?(o.removeEventListener("click",u.current),u.current=b,o.addEventListener("click",u.current,{once:!0})):b()}else o.removeEventListener("click",u.current);s.current=!1},f=window.setTimeout(()=>{o.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),o.removeEventListener("pointerdown",d),o.removeEventListener("click",u.current)}},[o,l]),{onPointerDownCapture:()=>s.current=!0}}function e6(r,o=globalThis==null?void 0:globalThis.document){let l=pi(r),s=Lt.useRef(!1);return Lt.useEffect(()=>{let u=d=>{d.target&&!s.current&&zv(X2,l,{originalEvent:d},{discrete:!1})};return o.addEventListener("focusin",u),()=>o.removeEventListener("focusin",u)},[o,l]),{onFocusCapture:()=>s.current=!0,onBlurCapture:()=>s.current=!1}}function Zg(){let r=new CustomEvent(Yd);document.dispatchEvent(r)}function zv(r,o,l,{discrete:s}){let u=l.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:l});o&&u.addEventListener(r,o,{once:!0}),s?V2(u,d):u.dispatchEvent(d)}var Va=oe(_e(),1),t6=oe(ut(),1),zd="focusScope.autoFocusOnMount",Td="focusScope.autoFocusOnUnmount",Kg={bubbles:!1,cancelable:!0},r6="FocusScope",Tv=Va.forwardRef((r,o)=>{let{loop:l=!1,trapped:s=!1,onMountAutoFocus:u,onUnmountAutoFocus:d,...f}=r,[h,b]=Va.useState(null),v=pi(u),m=pi(d),y=Va.useRef(null),k=to(o,w=>b(w)),B=Va.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Va.useEffect(()=>{if(s){let w=function(M){if(B.paused||!h)return;let J=M.target;h.contains(J)?y.current=J:ga(y.current,{select:!0})},V=function(M){if(B.paused||!h)return;let J=M.relatedTarget;J!==null&&(h.contains(J)||ga(y.current,{select:!0}))},D=function(M){if(document.activeElement===document.body)for(let J of M)J.removedNodes.length>0&&ga(h)};document.addEventListener("focusin",w),document.addEventListener("focusout",V);let O=new MutationObserver(D);return h&&O.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",w),document.removeEventListener("focusout",V),O.disconnect()}}},[s,h,B.paused]),Va.useEffect(()=>{if(h){e0.add(B);let w=document.activeElement;if(!h.contains(w)){let V=new CustomEvent(zd,Kg);h.addEventListener(zd,v),h.dispatchEvent(V),V.defaultPrevented||(n6(s6(Lv(h)),{select:!0}),document.activeElement===w&&ga(h))}return()=>{h.removeEventListener(zd,v),setTimeout(()=>{let V=new CustomEvent(Td,Kg);h.addEventListener(Td,m),h.dispatchEvent(V),V.defaultPrevented||ga(w??document.body,{select:!0}),h.removeEventListener(Td,m),e0.remove(B)},0)}}},[h,v,m,B]);let I=Va.useCallback(w=>{if(!l&&!s||B.paused)return;let V=w.key==="Tab"&&!w.altKey&&!w.ctrlKey&&!w.metaKey,D=document.activeElement;if(V&&D){let O=w.currentTarget,[M,J]=a6(O);M&&J?!w.shiftKey&&D===J?(w.preventDefault(),l&&ga(M,{select:!0})):w.shiftKey&&D===M&&(w.preventDefault(),l&&ga(J,{select:!0})):D===O&&w.preventDefault()}},[l,s,B.paused]);return(0,t6.jsx)(Tn.div,{tabIndex:-1,...f,ref:k,onKeyDown:I})});Tv.displayName=r6;function n6(r,{select:o=!1}={}){let l=document.activeElement;for(let s of r)if(ga(s,{select:o}),document.activeElement!==l)return}function a6(r){let o=Lv(r),l=Yg(o,r),s=Yg(o.reverse(),r);return[l,s]}function Lv(r){let o=[],l=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:s=>{let u=s.tagName==="INPUT"&&s.type==="hidden";return s.disabled||s.hidden||u?NodeFilter.FILTER_SKIP:s.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;l.nextNode();)o.push(l.currentNode);return o}function Yg(r,o){for(let l of r)if(!o6(l,{upTo:o}))return l}function o6(r,{upTo:o}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(o!==void 0&&r===o)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function l6(r){return r instanceof HTMLInputElement&&"select"in r}function ga(r,{select:o=!1}={}){if(r&&r.focus){let l=document.activeElement;r.focus({preventScroll:!0}),r!==l&&l6(r)&&o&&r.select()}}var e0=i6();function i6(){let r=[];return{add(o){let l=r[0];o!==l&&(l==null||l.pause()),r=t0(r,o),r.unshift(o)},remove(o){var l;r=t0(r,o),(l=r[0])==null||l.resume()}}}function t0(r,o){let l=[...r],s=l.indexOf(o);return s!==-1&&l.splice(s,1),l}function s6(r){return r.filter(o=>o.tagName!=="A")}var r0=oe(_e(),1),u6=oe(du(),1),c6=oe(ut(),1),d6="Portal",Iv=r0.forwardRef((r,o)=>{var h;let{container:l,...s}=r,[u,d]=r0.useState(!1);fi(()=>d(!0),[]);let f=l||u&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?u6.default.createPortal((0,c6.jsx)(Tn.div,{...s,ref:o}),f):null});Iv.displayName=d6;var va=oe(_e(),1),f6=oe(_e(),1);function p6(r,o){return f6.useReducer((l,s)=>o[l][s]??l,r)}var bu=r=>{let{present:o,children:l}=r,s=h6(o),u=typeof l=="function"?l({present:s.isPresent}):va.Children.only(l),d=to(s.ref,m6(u));return typeof l=="function"||s.isPresent?va.cloneElement(u,{ref:d}):null};bu.displayName="Presence";function h6(r){let[o,l]=va.useState(),s=va.useRef(null),u=va.useRef(r),d=va.useRef("none"),f=r?"mounted":"unmounted",[h,b]=p6(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return va.useEffect(()=>{let v=Us(s.current);d.current=h==="mounted"?v:"none"},[h]),fi(()=>{let v=s.current,m=u.current;if(m!==r){let y=d.current,k=Us(v);r?b("MOUNT"):k==="none"||(v==null?void 0:v.display)==="none"?b("UNMOUNT"):b(m&&y!==k?"ANIMATION_OUT":"UNMOUNT"),u.current=r}},[r,b]),fi(()=>{if(o){let v,m=o.ownerDocument.defaultView??window,y=B=>{let I=Us(s.current).includes(CSS.escape(B.animationName));if(B.target===o&&I&&(b("ANIMATION_END"),!u.current)){let w=o.style.animationFillMode;o.style.animationFillMode="forwards",v=m.setTimeout(()=>{o.style.animationFillMode==="forwards"&&(o.style.animationFillMode=w)})}},k=B=>{B.target===o&&(d.current=Us(s.current))};return o.addEventListener("animationstart",k),o.addEventListener("animationcancel",y),o.addEventListener("animationend",y),()=>{m.clearTimeout(v),o.removeEventListener("animationstart",k),o.removeEventListener("animationcancel",y),o.removeEventListener("animationend",y)}}else b("ANIMATION_END")},[o,b]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:va.useCallback(v=>{s.current=v?getComputedStyle(v):null,l(v)},[])}}function Us(r){return(r==null?void 0:r.animationName)||"none"}function m6(r){var s,u;let o=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var g6=oe(_e(),1),Ld=0;function v6(){g6.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??n0()),document.body.insertAdjacentElement("beforeend",r[1]??n0()),Ld++,()=>{Ld===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(o=>o.remove()),Ld--}},[])}function n0(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var an=function(){return an=Object.assign||function(r){for(var o,l=1,s=arguments.length;l<s;l++){o=arguments[l];for(var u in o)Object.prototype.hasOwnProperty.call(o,u)&&(r[u]=o[u])}return r},an.apply(this,arguments)};function Mv(r,o){var l={};for(var s in r)Object.prototype.hasOwnProperty.call(r,s)&&o.indexOf(s)<0&&(l[s]=r[s]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var u=0,s=Object.getOwnPropertySymbols(r);u<s.length;u++)o.indexOf(s[u])<0&&Object.prototype.propertyIsEnumerable.call(r,s[u])&&(l[s[u]]=r[s[u]]);return l}function b6(r,o,l){for(var s=0,u=o.length,d;s<u;s++)(d||!(s in o))&&(d||(d=Array.prototype.slice.call(o,0,s)),d[s]=o[s]);return r.concat(d||Array.prototype.slice.call(o))}var a0=oe(_e()),jn=oe(_e()),Zs="right-scroll-bar-position",Ks="width-before-scroll-bar",y6="with-scroll-bars-hidden",k6="--removed-body-scroll-bar-size";function Id(r,o){return typeof r=="function"?r(o):r&&(r.current=o),r}var w6=oe(_e());function x6(r,o){var l=(0,w6.useState)(function(){return{value:r,callback:o,facade:{get current(){return l.value},set current(s){var u=l.value;u!==s&&(l.value=s,l.callback(s,u))}}}})[0];return l.callback=o,l.facade}var o0=oe(_e()),E6=typeof window<"u"?o0.useLayoutEffect:o0.useEffect,l0=new WeakMap;function S6(r,o){var l=x6(null,function(s){return r.forEach(function(u){return Id(u,s)})});return E6(function(){var s=l0.get(l);if(s){var u=new Set(s),d=new Set(r),f=l.current;u.forEach(function(h){d.has(h)||Id(h,null)}),d.forEach(function(h){u.has(h)||Id(h,f)})}l0.set(l,r)},[r]),l}function C6(r){return r}function F6(r,o){o===void 0&&(o=C6);var l=[],s=!1,u={read:function(){if(s)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return l.length?l[l.length-1]:r},useMedium:function(d){var f=o(d,s);return l.push(f),function(){l=l.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(s=!0;l.length;){var f=l;l=[],f.forEach(d)}l={push:function(h){return d(h)},filter:function(){return l}}},assignMedium:function(d){s=!0;var f=[];if(l.length){var h=l;l=[],h.forEach(d),f=l}var b=function(){var m=f;f=[],m.forEach(d)},v=function(){return Promise.resolve().then(b)};v(),l={push:function(m){f.push(m),v()},filter:function(m){return f=f.filter(m),l}}}};return u}function D6(r){r===void 0&&(r={});var o=F6(null);return o.options=an({async:!0,ssr:!1},r),o}var A6=oe(_e()),$v=function(r){var o=r.sideCar,l=Mv(r,["sideCar"]);if(!o)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var s=o.read();if(!s)throw new Error("Sidecar medium not found");return A6.createElement(s,an({},l))};$v.isSideCarExport=!0;function B6(r,o){return r.useMedium(o),$v}var Uv=D6(),Md=function(){},yu=jn.forwardRef(function(r,o){var l=jn.useRef(null),s=jn.useState({onScrollCapture:Md,onWheelCapture:Md,onTouchMoveCapture:Md}),u=s[0],d=s[1],f=r.forwardProps,h=r.children,b=r.className,v=r.removeScrollBar,m=r.enabled,y=r.shards,k=r.sideCar,B=r.noRelative,I=r.noIsolation,w=r.inert,V=r.allowPinchZoom,D=r.as,O=D===void 0?"div":D,M=r.gapMode,J=Mv(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),F=k,ne=S6([l,o]),te=an(an({},J),u);return jn.createElement(jn.Fragment,null,m&&jn.createElement(F,{sideCar:Uv,removeScrollBar:v,shards:y,noRelative:B,noIsolation:I,inert:w,setCallbacks:d,allowPinchZoom:!!V,lockRef:l,gapMode:M}),f?jn.cloneElement(jn.Children.only(h),an(an({},te),{ref:ne})):jn.createElement(O,an({},te,{className:b,ref:ne}),h))});yu.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};yu.classNames={fullWidth:Ks,zeroRight:Zs};var Rt=oe(_e()),ef=oe(_e()),_6=oe(_e()),N6=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function R6(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var o=N6();return o&&r.setAttribute("nonce",o),r}function O6(r,o){r.styleSheet?r.styleSheet.cssText=o:r.appendChild(document.createTextNode(o))}function j6(r){var o=document.head||document.getElementsByTagName("head")[0];o.appendChild(r)}var P6=function(){var r=0,o=null;return{add:function(l){r==0&&(o=R6())&&(O6(o,l),j6(o)),r++},remove:function(){r--,!r&&o&&(o.parentNode&&o.parentNode.removeChild(o),o=null)}}},z6=function(){var r=P6();return function(o,l){_6.useEffect(function(){return r.add(o),function(){r.remove()}},[o&&l])}},qv=function(){var r=z6(),o=function(l){var s=l.styles,u=l.dynamic;return r(s,u),null};return o},T6={left:0,top:0,right:0,gap:0},$d=function(r){return parseInt(r||"",10)||0},L6=function(r){var o=window.getComputedStyle(document.body),l=o[r==="padding"?"paddingLeft":"marginLeft"],s=o[r==="padding"?"paddingTop":"marginTop"],u=o[r==="padding"?"paddingRight":"marginRight"];return[$d(l),$d(s),$d(u)]},I6=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return T6;var o=L6(r),l=document.documentElement.clientWidth,s=window.innerWidth;return{left:o[0],top:o[1],right:o[2],gap:Math.max(0,s-l+o[2]-o[0])}},M6=qv(),Zo="data-scroll-locked",$6=function(r,o,l,s){var u=r.left,d=r.top,f=r.right,h=r.gap;return l===void 0&&(l="margin"),`
  .`.concat(y6,` {
   overflow: hidden `).concat(s,`;
   padding-right: `).concat(h,"px ").concat(s,`;
  }
  body[`).concat(Zo,`] {
    overflow: hidden `).concat(s,`;
    overscroll-behavior: contain;
    `).concat([o&&"position: relative ".concat(s,";"),l==="margin"&&`
    padding-left: `.concat(u,`px;
    padding-top: `).concat(d,`px;
    padding-right: `).concat(f,`px;
    margin-left:0;
    margin-top:0;
    margin-right: `).concat(h,"px ").concat(s,`;
    `),l==="padding"&&"padding-right: ".concat(h,"px ").concat(s,";")].filter(Boolean).join(""),`
  }
  
  .`).concat(Zs,` {
    right: `).concat(h,"px ").concat(s,`;
  }
  
  .`).concat(Ks,` {
    margin-right: `).concat(h,"px ").concat(s,`;
  }
  
  .`).concat(Zs," .").concat(Zs,` {
    right: 0 `).concat(s,`;
  }
  
  .`).concat(Ks," .").concat(Ks,` {
    margin-right: 0 `).concat(s,`;
  }
  
  body[`).concat(Zo,`] {
    `).concat(k6,": ").concat(h,`px;
  }
`)},i0=function(){var r=parseInt(document.body.getAttribute(Zo)||"0",10);return isFinite(r)?r:0},U6=function(){ef.useEffect(function(){return document.body.setAttribute(Zo,(i0()+1).toString()),function(){var r=i0()-1;r<=0?document.body.removeAttribute(Zo):document.body.setAttribute(Zo,r.toString())}},[])},q6=function(r){var o=r.noRelative,l=r.noImportant,s=r.gapMode,u=s===void 0?"margin":s;U6();var d=ef.useMemo(function(){return I6(u)},[u]);return ef.createElement(M6,{styles:$6(d,!o,u,l?"":"!important")})},tf=!1;if(typeof window<"u")try{li=Object.defineProperty({},"passive",{get:function(){return tf=!0,!0}}),window.addEventListener("test",li,li),window.removeEventListener("test",li,li)}catch{tf=!1}var li,Ho=tf?{passive:!1}:!1,W6=function(r){return r.tagName==="TEXTAREA"},Wv=function(r,o){if(!(r instanceof Element))return!1;var l=window.getComputedStyle(r);return l[o]!=="hidden"&&!(l.overflowY===l.overflowX&&!W6(r)&&l[o]==="visible")},V6=function(r){return Wv(r,"overflowY")},H6=function(r){return Wv(r,"overflowX")},s0=function(r,o){var l=o.ownerDocument,s=o;do{typeof ShadowRoot<"u"&&s instanceof ShadowRoot&&(s=s.host);var u=Vv(r,s);if(u){var d=Hv(r,s),f=d[1],h=d[2];if(f>h)return!0}s=s.parentNode}while(s&&s!==l.body);return!1},Q6=function(r){var o=r.scrollTop,l=r.scrollHeight,s=r.clientHeight;return[o,l,s]},G6=function(r){var o=r.scrollLeft,l=r.scrollWidth,s=r.clientWidth;return[o,l,s]},Vv=function(r,o){return r==="v"?V6(o):H6(o)},Hv=function(r,o){return r==="v"?Q6(o):G6(o)},J6=function(r,o){return r==="h"&&o==="rtl"?-1:1},X6=function(r,o,l,s,u){var d=J6(r,window.getComputedStyle(o).direction),f=d*s,h=l.target,b=o.contains(h),v=!1,m=f>0,y=0,k=0;do{if(!h)break;var B=Hv(r,h),I=B[0],w=B[1],V=B[2],D=w-V-d*I;(I||D)&&Vv(r,h)&&(y+=D,k+=I);var O=h.parentNode;h=O&&O.nodeType===Node.DOCUMENT_FRAGMENT_NODE?O.host:O}while(!b&&h!==document.body||b&&(o.contains(h)||o===h));return(m&&Math.abs(y)<1||!m&&Math.abs(k)<1)&&(v=!0),v},qs=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},u0=function(r){return[r.deltaX,r.deltaY]},c0=function(r){return r&&"current"in r?r.current:r},Z6=function(r,o){return r[0]===o[0]&&r[1]===o[1]},K6=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},Y6=0,Qo=[];function eE(r){var o=Rt.useRef([]),l=Rt.useRef([0,0]),s=Rt.useRef(),u=Rt.useState(Y6++)[0],d=Rt.useState(qv)[0],f=Rt.useRef(r);Rt.useEffect(function(){f.current=r},[r]),Rt.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(u));var w=b6([r.lockRef.current],(r.shards||[]).map(c0)).filter(Boolean);return w.forEach(function(V){return V.classList.add("allow-interactivity-".concat(u))}),function(){document.body.classList.remove("block-interactivity-".concat(u)),w.forEach(function(V){return V.classList.remove("allow-interactivity-".concat(u))})}}},[r.inert,r.lockRef.current,r.shards]);var h=Rt.useCallback(function(w,V){if("touches"in w&&w.touches.length===2||w.type==="wheel"&&w.ctrlKey)return!f.current.allowPinchZoom;var D=qs(w),O=l.current,M="deltaX"in w?w.deltaX:O[0]-D[0],J="deltaY"in w?w.deltaY:O[1]-D[1],F,ne=w.target,te=Math.abs(M)>Math.abs(J)?"h":"v";if("touches"in w&&te==="h"&&ne.type==="range")return!1;var Q=window.getSelection(),we=Q&&Q.anchorNode,xe=we?we===ne||we.contains(ne):!1;if(xe)return!1;var Ce=s0(te,ne);if(!Ce)return!0;if(Ce?F=te:(F=te==="v"?"h":"v",Ce=s0(te,ne)),!Ce)return!1;if(!s.current&&"changedTouches"in w&&(M||J)&&(s.current=F),!F)return!0;var Fe=s.current||F;return X6(Fe,V,w,Fe==="h"?M:J)},[]),b=Rt.useCallback(function(w){var V=w;if(!(!Qo.length||Qo[Qo.length-1]!==d)){var D="deltaY"in V?u0(V):qs(V),O=o.current.filter(function(F){return F.name===V.type&&(F.target===V.target||V.target===F.shadowParent)&&Z6(F.delta,D)})[0];if(O&&O.should){V.cancelable&&V.preventDefault();return}if(!O){var M=(f.current.shards||[]).map(c0).filter(Boolean).filter(function(F){return F.contains(V.target)}),J=M.length>0?h(V,M[0]):!f.current.noIsolation;J&&V.cancelable&&V.preventDefault()}}},[]),v=Rt.useCallback(function(w,V,D,O){var M={name:w,delta:V,target:D,should:O,shadowParent:tE(D)};o.current.push(M),setTimeout(function(){o.current=o.current.filter(function(J){return J!==M})},1)},[]),m=Rt.useCallback(function(w){l.current=qs(w),s.current=void 0},[]),y=Rt.useCallback(function(w){v(w.type,u0(w),w.target,h(w,r.lockRef.current))},[]),k=Rt.useCallback(function(w){v(w.type,qs(w),w.target,h(w,r.lockRef.current))},[]);Rt.useEffect(function(){return Qo.push(d),r.setCallbacks({onScrollCapture:y,onWheelCapture:y,onTouchMoveCapture:k}),document.addEventListener("wheel",b,Ho),document.addEventListener("touchmove",b,Ho),document.addEventListener("touchstart",m,Ho),function(){Qo=Qo.filter(function(w){return w!==d}),document.removeEventListener("wheel",b,Ho),document.removeEventListener("touchmove",b,Ho),document.removeEventListener("touchstart",m,Ho)}},[]);var B=r.removeScrollBar,I=r.inert;return Rt.createElement(Rt.Fragment,null,I?Rt.createElement(d,{styles:K6(u)}):null,B?Rt.createElement(q6,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function tE(r){for(var o=null;r!==null;)r instanceof ShadowRoot&&(o=r.host,r=r.host),r=r.parentNode;return o}var rE=B6(Uv,eE),Qv=a0.forwardRef(function(r,o){return a0.createElement(yu,an({},r,{ref:o,sideCar:rE}))});Qv.classNames=yu.classNames;var nE=Qv,aE=function(r){if(typeof document>"u")return null;var o=Array.isArray(r)?r[0]:r;return o.ownerDocument.body},Go=new WeakMap,Ws=new WeakMap,Vs={},Ud=0,Gv=function(r){return r&&(r.host||Gv(r.parentNode))},oE=function(r,o){return o.map(function(l){if(r.contains(l))return l;var s=Gv(l);return s&&r.contains(s)?s:(console.error("aria-hidden",l,"in not contained inside",r,". Doing nothing"),null)}).filter(function(l){return!!l})},lE=function(r,o,l,s){var u=oE(o,Array.isArray(r)?r:[r]);Vs[l]||(Vs[l]=new WeakMap);var d=Vs[l],f=[],h=new Set,b=new Set(u),v=function(y){!y||h.has(y)||(h.add(y),v(y.parentNode))};u.forEach(v);var m=function(y){!y||b.has(y)||Array.prototype.forEach.call(y.children,function(k){if(h.has(k))m(k);else try{var B=k.getAttribute(s),I=B!==null&&B!=="false",w=(Go.get(k)||0)+1,V=(d.get(k)||0)+1;Go.set(k,w),d.set(k,V),f.push(k),w===1&&I&&Ws.set(k,!0),V===1&&k.setAttribute(l,"true"),I||k.setAttribute(s,"true")}catch(D){console.error("aria-hidden: cannot operate on ",k,D)}})};return m(o),h.clear(),Ud++,function(){f.forEach(function(y){var k=Go.get(y)-1,B=d.get(y)-1;Go.set(y,k),d.set(y,B),k||(Ws.has(y)||y.removeAttribute(s),Ws.delete(y)),B||y.removeAttribute(l)}),Ud--,Ud||(Go=new WeakMap,Go=new WeakMap,Ws=new WeakMap,Vs={})}},iE=function(r,o,l){l===void 0&&(l="data-aria-hidden");var s=Array.from(Array.isArray(r)?r:[r]),u=o||aE(r);return u?(s.push.apply(s,Array.from(u.querySelectorAll("[aria-live], script"))),lE(s,u,l,"aria-hidden")):function(){return null}},pr=oe(_e(),1),d0=oe(ut(),1);function sE(r){let o=uE(r),l=pr.forwardRef((s,u)=>{let{children:d,...f}=s,h=pr.Children.toArray(d),b=h.find(dE);if(b){let v=b.props.children,m=h.map(y=>y===b?pr.Children.count(v)>1?pr.Children.only(null):pr.isValidElement(v)?v.props.children:null:y);return(0,d0.jsx)(o,{...f,ref:u,children:pr.isValidElement(v)?pr.cloneElement(v,void 0,m):null})}return(0,d0.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function uE(r){let o=pr.forwardRef((l,s)=>{let{children:u,...d}=l;if(pr.isValidElement(u)){let f=pE(u),h=fE(d,u.props);return u.type!==pr.Fragment&&(h.ref=s?pu(s,f):f),pr.cloneElement(u,h)}return pr.Children.count(u)>1?pr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var cE=Symbol("radix.slottable");function dE(r){return pr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===cE}function fE(r,o){let l={...o};for(let s in o){let u=r[s],d=o[s];/^on[A-Z]/.test(s)?u&&d?l[s]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[s]=u):s==="style"?l[s]={...u,...d}:s==="className"&&(l[s]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function pE(r){var s,u;let o=(s=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:s.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var ot=oe(ut(),1),ku="Dialog",[Jv]=F2(ku),[hE,Jr]=Jv(ku),Xv=r=>{let{__scopeDialog:o,children:l,open:s,defaultOpen:u,onOpenChange:d,modal:f=!0}=r,h=kt.useRef(null),b=kt.useRef(null),[v,m]=R2({prop:s,defaultProp:u??!1,onChange:d,caller:ku});return(0,ot.jsx)(hE,{scope:o,triggerRef:h,contentRef:b,contentId:jd(),titleId:jd(),descriptionId:jd(),open:v,onOpenChange:m,onOpenToggle:kt.useCallback(()=>m(y=>!y),[m]),modal:f,children:l})};Xv.displayName=ku;var Zv="DialogTrigger",mE=kt.forwardRef((r,o)=>{let{__scopeDialog:l,...s}=r,u=Jr(Zv,l),d=to(o,u.triggerRef);return(0,ot.jsx)(Tn.button,{type:"button","aria-haspopup":"dialog","aria-expanded":u.open,"aria-controls":u.contentId,"data-state":wf(u.open),...s,ref:d,onClick:ya(r.onClick,u.onOpenToggle)})});mE.displayName=Zv;var yf="DialogPortal",[gE,Kv]=Jv(yf,{forceMount:void 0}),Yv=r=>{let{__scopeDialog:o,forceMount:l,children:s,container:u}=r,d=Jr(yf,o);return(0,ot.jsx)(gE,{scope:o,forceMount:l,children:kt.Children.map(s,f=>(0,ot.jsx)(bu,{present:l||d.open,children:(0,ot.jsx)(Iv,{asChild:!0,container:u,children:f})}))})};Yv.displayName=yf;var iu="DialogOverlay",eb=kt.forwardRef((r,o)=>{let l=Kv(iu,r.__scopeDialog),{forceMount:s=l.forceMount,...u}=r,d=Jr(iu,r.__scopeDialog);return d.modal?(0,ot.jsx)(bu,{present:s||d.open,children:(0,ot.jsx)(bE,{...u,ref:o})}):null});eb.displayName=iu;var vE=sE("DialogOverlay.RemoveScroll"),bE=kt.forwardRef((r,o)=>{let{__scopeDialog:l,...s}=r,u=Jr(iu,l);return(0,ot.jsx)(nE,{as:vE,allowPinchZoom:!0,shards:[u.contentRef],children:(0,ot.jsx)(Tn.div,{"data-state":wf(u.open),...s,ref:o,style:{pointerEvents:"auto",...s.style}})})}),eo="DialogContent",tb=kt.forwardRef((r,o)=>{let l=Kv(eo,r.__scopeDialog),{forceMount:s=l.forceMount,...u}=r,d=Jr(eo,r.__scopeDialog);return(0,ot.jsx)(bu,{present:s||d.open,children:d.modal?(0,ot.jsx)(yE,{...u,ref:o}):(0,ot.jsx)(kE,{...u,ref:o})})});tb.displayName=eo;var yE=kt.forwardRef((r,o)=>{let l=Jr(eo,r.__scopeDialog),s=kt.useRef(null),u=to(o,l.contentRef,s);return kt.useEffect(()=>{let d=s.current;if(d)return iE(d)},[]),(0,ot.jsx)(rb,{...r,ref:u,trapFocus:l.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:ya(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=l.triggerRef.current)==null||f.focus()}),onPointerDownOutside:ya(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:ya(r.onFocusOutside,d=>d.preventDefault())})}),kE=kt.forwardRef((r,o)=>{let l=Jr(eo,r.__scopeDialog),s=kt.useRef(!1),u=kt.useRef(!1);return(0,ot.jsx)(rb,{...r,ref:o,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(s.current||((h=l.triggerRef.current)==null||h.focus()),d.preventDefault()),s.current=!1,u.current=!1},onInteractOutside:d=>{var h,b;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(s.current=!0,d.detail.originalEvent.type==="pointerdown"&&(u.current=!0));let f=d.target;(b=l.triggerRef.current)!=null&&b.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&u.current&&d.preventDefault()}})}),rb=kt.forwardRef((r,o)=>{let{__scopeDialog:l,trapFocus:s,onOpenAutoFocus:u,onCloseAutoFocus:d,...f}=r,h=Jr(eo,l),b=kt.useRef(null),v=to(o,b);return v6(),(0,ot.jsxs)(ot.Fragment,{children:[(0,ot.jsx)(Tv,{asChild:!0,loop:!0,trapped:s,onMountAutoFocus:u,onUnmountAutoFocus:d,children:(0,ot.jsx)(Pv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":wf(h.open),...f,ref:v,onDismiss:()=>h.onOpenChange(!1)})}),(0,ot.jsxs)(ot.Fragment,{children:[(0,ot.jsx)(wE,{titleId:h.titleId}),(0,ot.jsx)(EE,{contentRef:b,descriptionId:h.descriptionId})]})]})}),kf="DialogTitle",nb=kt.forwardRef((r,o)=>{let{__scopeDialog:l,...s}=r,u=Jr(kf,l);return(0,ot.jsx)(Tn.h2,{id:u.titleId,...s,ref:o})});nb.displayName=kf;var ab="DialogDescription",ob=kt.forwardRef((r,o)=>{let{__scopeDialog:l,...s}=r,u=Jr(ab,l);return(0,ot.jsx)(Tn.p,{id:u.descriptionId,...s,ref:o})});ob.displayName=ab;var lb="DialogClose",ib=kt.forwardRef((r,o)=>{let{__scopeDialog:l,...s}=r,u=Jr(lb,l);return(0,ot.jsx)(Tn.button,{type:"button",...s,ref:o,onClick:ya(r.onClick,()=>u.onOpenChange(!1))})});ib.displayName=lb;function wf(r){return r?"open":"closed"}var sb="DialogTitleWarning",[h7,ub]=C2(sb,{contentName:eo,titleName:kf,docsSlug:"dialog"}),wE=({titleId:r})=>{let o=ub(sb),l=`\`${o.contentName}\` requires a \`${o.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${o.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${o.docsSlug}`;return kt.useEffect(()=>{r&&(document.getElementById(r)||console.error(l))},[l,r]),null},xE="DialogDescriptionWarning",EE=({contentRef:r,descriptionId:o})=>{let l=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${ub(xE).contentName}}.`;return kt.useEffect(()=>{var u;let s=(u=r.current)==null?void 0:u.getAttribute("aria-describedby");o&&s&&(document.getElementById(o)||console.warn(l))},[l,r,o]),null},SE=Xv,CE=Yv,FE=eb,DE=tb,AE=nb,BE=ob,_E=ib,Fr=oe(ut(),1);function xf({...r}){return(0,Fr.jsx)(SE,{"data-slot":"dialog",...r})}function NE({...r}){let o=Xs.useContext(uf);return o?(0,Fr.jsx)(CE,{"data-slot":"dialog-portal",container:o,...r}):null}function RE({children:r}){let o=Xs.useContext(uf),[l,s]=Xs.useState(!1);return Xs.useEffect(()=>s(!0),[]),l&&o?(0,S2.createPortal)(r,o):null}function OE({className:r,...o}){return(0,Fr.jsx)(FE,{"data-slot":"dialog-overlay",className:Kt("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...o})}function Ef({className:r,children:o,showCloseButton:l=!0,singleContainer:s=!1,...u}){return(0,Fr.jsxs)(s?RE:NE,{"data-slot":"dialog-portal",children:[(0,Fr.jsx)(OE,{}),(0,Fr.jsxs)(DE,{"data-slot":"dialog-content",className:Kt("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...u,children:[o,l&&(0,Fr.jsxs)(_E,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Fr.jsx)(Cv,{}),(0,Fr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function jE({className:r,...o}){return(0,Fr.jsx)("div",{"data-slot":"dialog-header",className:Kt("flex flex-col gap-2 text-center sm:text-left",r),...o})}function cb({className:r,...o}){return(0,Fr.jsx)("div",{"data-slot":"dialog-footer",className:Kt("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...o})}function Sf({className:r,...o}){return(0,Fr.jsx)(AE,{"data-slot":"dialog-title",className:Kt("text-lg leading-none font-semibold",r),...o})}function Cf({className:r,...o}){return(0,Fr.jsx)(BE,{"data-slot":"dialog-description",className:Kt("text-muted-foreground text-sm",r),...o})}var Ue=oe(ut(),1),qd="image/jpeg,image/png,image/webp",PE={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function zE(r){var l,s,u;let o=r;return((l=o==null?void 0:o.response)==null?void 0:l.status)===400&&((s=o.response.data)==null?void 0:s.detail)==="Bad Request"?"照片请求格式未被接收，请重新选择 JPEG、PNG 或 WebP 图片":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||[502,504].includes(((u=o==null?void 0:o.response)==null?void 0:u.status)||0)?"暂未收到照片保存回执，可点击重试上传。":Cr(r)}function TE({target:r,name:o,photos:l=[],canUpload:s,onBusy:u,onPhotoSaved:d,children:f}){let h=(0,cr.useRef)(null),b=(0,cr.useRef)(null),v=(0,cr.useRef)(null),[m,y]=(0,cr.useState)(!1),[k,B]=(0,cr.useState)(!1),[I,w]=(0,cr.useState)([]),[V,D]=(0,cr.useState)(""),[O,M]=(0,cr.useState)(""),[J,F]=(0,cr.useState)(null),ne=l.length>=6,te=ne?"已达到每条 6 张照片上限":void 0,Q=!s||m||ne||I.length>0;(0,cr.useEffect)(()=>()=>{var Z;return(Z=v.current)==null?void 0:Z.abort()},[]);async function we(Z){if(!s||v.current||!Z.length)return;let ce=new AbortController;v.current=ce,y(!0),D(""),M(""),w([]),u(!0);let De=0;try{for(;De<Z.length;De++){let W=Z[De],q=await o2(r,W.file,W.source,W.id,ce.signal);d(r,q)}M(`已保存 ${Z.length} 张`)}catch(W){ce.signal.aborted||(w(Z.slice(De)),D(`${Z[De].file.name}：${zE(W)}`))}finally{v.current=null,y(!1),u(!1)}}function xe(Z,ce){if(!Z.length||Q||v.current)return;if(M(""),Z.length+l.length>6){D(`每条记录最多 6 张，还可添加 ${6-l.length} 张。`);return}let De=Z.find(W=>!qd.split(",").includes(W.type)||!W.size||W.size>10485760);if(De){D(`${De.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}we(Z.map(W=>({file:W,source:ce,id:el()})))}function Ce(Z){if(!Z.currentTarget.contains(Z.target))return;let ce=Array.from(Z.clipboardData.files),De=ce.length?ce:Array.from(Z.clipboardData.items).filter(W=>W.kind==="file").map(W=>W.getAsFile()).filter(W=>W!==null);De.length&&!Q&&(Z.preventDefault(),xe(De,"paste"))}function Fe(Z){Z.dataTransfer.types.includes("Files")&&(Z.preventDefault(),B(!1),Z.currentTarget.contains(Z.target)&&xe(Array.from(Z.dataTransfer.files),"drop"))}return(0,Ue.jsxs)("article",{className:`stocktake-row stocktake-photo-row${k?" is-dragging":""}`,"aria-label":`${o}盘点`,tabIndex:s?0:void 0,onPaste:Ce,onDrop:Fe,onDragOver:Z=>{!Z.dataTransfer.types.includes("Files")||!Z.currentTarget.contains(Z.target)||(Z.preventDefault(),Z.dataTransfer.dropEffect=Q?"none":"copy",Q||B(!0))},onDragLeave:Z=>{(!(Z.relatedTarget instanceof Node)||!Z.currentTarget.contains(Z.relatedTarget))&&B(!1)},children:[f(s&&(0,Ue.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${o}核验照片上传`,title:te,children:[(0,Ue.jsx)("input",{ref:h,type:"file",hidden:!0,accept:qd,capture:"environment",disabled:Q,"aria-label":`拍摄${o}核验照片`,onChange:Z=>{let ce=Array.from(Z.target.files||[]);Z.target.value="",xe(ce,"camera")}}),(0,Ue.jsx)("input",{ref:b,type:"file",hidden:!0,accept:qd,multiple:!0,disabled:Q,"aria-label":`选择${o}核验照片`,onChange:Z=>{let ce=Array.from(Z.target.files||[]);Z.target.value="",xe(ce,"album")}}),I.length>0?(0,Ue.jsxs)(Ue.Fragment,{children:[(0,Ue.jsx)(Me,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void we(I),children:(0,Ue.jsx)(Gx,{})}),(0,Ue.jsx)(Me,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{w([]),D("")},children:(0,Ue.jsx)(Cv,{})})]}):(0,Ue.jsxs)(Ue.Fragment,{children:[(0,Ue.jsx)(Me,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":te,title:te||"拍摄核验照片",disabled:Q,onClick:()=>{var Z;return(Z=h.current)==null?void 0:Z.click()},children:m?(0,Ue.jsx)(Ha,{className:"animate-spin","aria-hidden":"true"}):(0,Ue.jsx)(Rx,{"aria-hidden":"true"})}),(0,Ue.jsx)(Me,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选择相册","aria-description":te,title:te||"从相册或文件选择照片",disabled:Q,onClick:()=>{var Z;return(Z=b.current)==null?void 0:Z.click()},children:(0,Ue.jsx)($x,{"aria-hidden":"true"})})]}),(0,Ue.jsx)("span",{role:"status",className:"sr-only",children:m?"保存照片中":O})]}),l.length>0&&(0,Ue.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${o}核验照片`,children:l.map((Z,ce)=>(0,Ue.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${o}第 ${ce+1} 张核验照片`,onClick:()=>F(Z),children:[(0,Ue.jsx)(f0,{url:Vg(r,Z.id,"thumbnail"),thumbnail:!0}),ce===0&&l.length>1&&(0,Ue.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:l.length})]},Z.id))})),V&&(0,Ue.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:V}),J&&(0,Ue.jsx)(xf,{open:!0,onOpenChange:Z=>{Z||F(null)},children:(0,Ue.jsxs)(Ef,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,Ue.jsxs)(jE,{children:[(0,Ue.jsxs)(Sf,{children:[o," · 核验照片"]}),(0,Ue.jsxs)(Cf,{children:[PE[J.source]," · ",J.uploadedBy," · 登记于 ",new Date(J.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,Ue.jsx)(f0,{url:Vg(r,J.id,"original")})]})})]})}function f0({url:r,thumbnail:o=!1}){var b;let l=(b=(0,cr.useContext)(sf))==null?void 0:b.stocktakeImpersonating,[s,u]=(0,cr.useState)(!1),[d,f]=(0,cr.useState)();if((0,cr.useEffect)(()=>{if(!l||s)return;let v=new AbortController,m="";return Lr.get(r,{responseType:"blob",signal:v.signal}).then(({data:y})=>{v.signal.aborted||(m=URL.createObjectURL(y),f({url:r,src:m}))}).catch(()=>{v.signal.aborted||u(!0)}),()=>{v.abort(),m&&URL.revokeObjectURL(m)}},[s,l,r]),s)return o?(0,Ue.jsx)(Ix,{"aria-hidden":"true"}):(0,Ue.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,Ue.jsx)(Me,{variant:"outline",onClick:()=>{f(void 0),u(!1)},children:"重新加载"})]});let h=l?(d==null?void 0:d.url)===r?d.src:"":r;return h?(0,Ue.jsx)("img",{src:h,alt:o?"":"带水印的盘点核验照片",loading:o?"lazy":void 0,decoding:"async",onError:()=>u(!0),className:o?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,Ue.jsx)(Ha,{className:"animate-spin","aria-label":"正在读取照片"})}var Se=oe(ut(),1),LE=(0,Xt.memo)(function({line:r,month:o,scope:l="sample",readOnly:s,syncState:u,syncWorkerEnabled:d,searchPeople:f,onSaved:h,onPhotoSaved:b,onBusy:v,drafts:m}){let y=u??E2(r),k=fu(),B=Ya(k,"update",r.inventory),I=Ya(k,"confirm",r.inventory),w=`${l}:${o}:${r.inventory.building}:${r.inventory.recordId}`,V=(0,Xt.useId)(),D=r.status==="confirmed"||s||!B&&!I?void 0:m.get(w),O=r.inventory.unit,M=D&&!D.retry&&Qd(r,D)?{...D,baseVersion:r.version,quantityUnit:O,quantity:""}:D,[J,F]=(0,Xt.useState)((M==null?void 0:M.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[ne,te]=(0,Xt.useState)(M?M.person:r.confirmer),[Q,we]=(0,Xt.useState)(!1),[xe,Ce]=(0,Xt.useState)((M==null?void 0:M.note)??r.note),[,Fe]=(0,Xt.useState)(0),[Z,ce]=(0,Xt.useState)(M!=null&&M.retry?"error":"ready"),[De,W]=(0,Xt.useState)(null),[q,_]=(0,Xt.useState)(M!=null&&M.retry?"上次保存结果待核对，请使用原请求重试。":""),ge=S0(r,{quantity:J,person:ne,note:xe}),be=(0,Xt.useRef)(!1),X=(0,Xt.useRef)((M==null?void 0:M.retry)??null),[E,z]=(0,Xt.useState)(r.version);E!==r.version&&(z(r.version),!M&&!X.current&&(F(r.actualQuantity===null?"":String(r.actualQuantity)),te(r.confirmer),Ce(r.note))),(0,Xt.useEffect)(()=>{if(s||!B&&!I)return;if(!ge&&!X.current){m.delete(w);return}m.set(w,{baseVersion:(M==null?void 0:M.baseVersion)??r.version,quantityUnit:X.current?M==null?void 0:M.quantityUnit:O,quantity:J,person:ne,note:xe,dirty:ge,retry:X.current});let ae=m instanceof dr?m.issue(w):"";ae&&(_(ae),ce("error"))},[m,w,J,ne,xe,ge,O,s,B,I]),(0,Xt.useEffect)(()=>{r.status==="confirmed"&&(F(String(r.actualQuantity)),te(r.confirmer),Ce(r.note),m instanceof dr?m.clearConfirmed(w):m.delete(w))},[r.status,r.actualQuantity,r.confirmer,r.note,m,w]);let $=!!X.current,ee;try{ee=X.current?JSON.parse(X.current.signature)[0]:void 0}catch{}let K=m instanceof dr?m.issue(w):"",Y=l==="review"&&m instanceof dr&&!!m.readTask(`bulk:review:${o}:${r.inventory.building}`),Ee=(M==null?void 0:M.baseVersion)!==void 0&&M.baseVersion!==r.version&&!$,Ge=Q||!!Y||s||!B&&!I||r.status==="confirmed"||Z==="submitting"||m instanceof dr&&m.recoveryBlocked(w)||Ee,qe=!s&&(B||I)&&!Y&&!$&&Z!=="submitting"&&!(m instanceof dr&&m.recoveryBlocked(w)),ct=!!Y||$||Ee||!!K||s||!B&&!I||r.status==="confirmed"||Z==="submitting",$e=J.trim()&&Number.isFinite(Number(J))?Math.round((Number(J)-r.inventory.quantity)*1e3)/1e3:null,er=()=>{ce("ready"),_("")};async function tr(ae){var Mt;if(be.current||Ge||X.current&&ee!==ae)return;let tt=!!X.current;if(ae==="confirm"?!I:!B)return;let At;try{if(At=X.current?X.current.request.actualQuantity:C0(J),ae==="confirm"&&!X.current){if(At===null)throw new Error("请填写实际数量");if(!ne)throw new Error("请从在职员工中选择确认人");if($e!==0&&!xe.trim())throw new Error("请填写差异说明")}}catch(je){ce("error"),_(Cr(je));return}let We={scope:l,month:o,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,...ae==="confirm"?{expectedBookQuantity:r.inventory.quantity}:{},actualQuantity:At,confirmer:ne,note:xe};X.current=y2(ae,We,X.current,()=>el()),m.set(w,{quantityUnit:tt?M==null?void 0:M.quantityUnit:O,quantity:J,person:ne,note:xe,dirty:ge,retry:X.current});try{m instanceof dr&&m.assertSaved(w)}catch(je){tt||(X.current=null,m.set(w,{baseVersion:r.version,quantityUnit:O,quantity:J,person:ne,note:xe,dirty:ge,retry:null})),ce("error"),_(Cr(je));return}be.current=!0,ce("submitting"),W(ae),_(""),v(r.inventory.recordId,!0);try{let je=await h2(ae,X.current.request);X.current=null,k2(m,w,je.line,{quantity:je.line.inventory.unit===O?J:"",person:ne,note:xe}),h(je.line,je.sheetVersion);let wt=m instanceof dr?m.issue(w):"";_(wt),ce(wt?"error":"success")}catch(je){let wt=(Mt=je==null?void 0:je.response)==null?void 0:Mt.status;!tt&&wt&&[400,403,404,409,422].includes(wt)&&(X.current=null,m.set(w,{baseVersion:r.version,quantityUnit:O,quantity:J,person:ne,note:xe,dirty:ge,retry:null})),ce("error"),_(Cr(je))}finally{be.current=!1,W(null),v(r.inventory.recordId,!1)}}let ht=(ae,tt)=>{var At;return(0,Se.jsxs)(Se.Fragment,{children:[(0,Se.jsxs)("div",{className:"stocktake-item",children:[(0,Se.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),(0,Se.jsx)("small",{children:[r.inventory.sku,r.inventory.specification,r.inventory.specialty||"未填专业"].filter(Boolean).join(" · ")}),(0,Se.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location}),tt]}),(0,Se.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,Se.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(We=>(0,Se.jsx)(si,{variant:"outline",className:We==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:We==="random"?"抽查":"变动"},We))}),(0,Se.jsxs)("div",{className:"stocktake-number",children:[(0,Se.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),r.inventory.quantity,(0,Se.jsx)("small",{children:r.inventory.unit})]}),(0,Se.jsxs)("div",{className:"stocktake-actual",children:[(0,Se.jsxs)("label",{children:[(0,Se.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,Se.jsxs)("small",{children:["单位已变更，请按",O||"新单位","重新填写数量"]}),(0,Se.jsx)(Ko,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:J,placeholder:"数量",disabled:ct,onChange:We=>{F(We.target.value),er()}})]}),ae]}),(0,Se.jsxs)("div",{className:`stocktake-number ${$e?"stocktake-difference":""}`,children:[(0,Se.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),$e===null?"—":$e>0?`+${$e}`:$e]}),(0,Se.jsxs)("div",{className:"stocktake-confirmer",children:[(0,Se.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,Se.jsxs)("span",{children:[(At=r.confirmer)==null?void 0:At.name,(0,Se.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,Se.jsx)(_v,{label:`${r.inventory.name}确认人`,value:ne,disabled:ct,search:f,onChange:We=>{te(We),er()}})]}),(0,Se.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?d&&y==="error"?(0,Se.jsx)(si,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):d&&(y==="pending"||y==="syncing")?(0,Se.jsx)(si,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,Se.jsx)(si,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,Se.jsxs)(Se.Fragment,{children:[B&&(0,Se.jsx)(Me,{size:"sm",variant:"ghost",disabled:Ge||!B||$&&ee!=="draft",onClick:()=>void tr("draft"),children:Z==="submitting"&&De==="draft"?"暂存中":$&&ee==="draft"?"核对原暂存":"暂存"}),I&&(0,Se.jsx)(Me,{size:"sm",disabled:Ge||!I||$&&ee!=="confirm",onClick:()=>void tr("confirm"),children:Z==="submitting"&&De==="confirm"?"确认中":$&&ee==="confirm"?"核对原确认":"确认"})]})}),(xe.length>0||$e!==null&&$e!==0)&&(0,Se.jsxs)("label",{className:"stocktake-line-note",children:[(0,Se.jsx)("span",{children:"差异说明"}),(0,Se.jsx)(Ko,{"aria-label":`${r.inventory.name}差异说明`,value:xe,disabled:ct,maxLength:1e3,onChange:We=>{Ce(We.target.value),er()}})]}),Y&&(0,Se.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),$&&ee==="refresh-line"&&(0,Se.jsx)(Me,{size:"sm",variant:"outline",disabled:Ge||!B,onClick:()=>void tr("refresh-line"),children:"核对原台账刷新"}),K&&(0,Se.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[K,m instanceof dr&&m.canDiscardObsoleteDraft(w)&&(0,Se.jsx)(Me,{size:"sm",variant:"outline",disabled:s||!B&&!I||!!Y||$||Z==="submitting",onClick:()=>{if(!(s||!B&&!I||Y||$||Z==="submitting")){if(!m.discardObsoleteDraft(w)){_("旧草稿未能清理，原记录已保留"),ce("error");return}F(r.actualQuantity===null?"":String(r.actualQuantity)),te(r.confirmer),Ce(r.note),_(""),ce("ready"),Fe(We=>We+1)}},children:"放弃旧草稿，重新核对"})]}),Ee&&(0,Se.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,Se.jsx)(Me,{variant:"outline",size:"sm",disabled:!qe,onClick:()=>{if(!w2(m,w,qe)){_("原草稿未能清理，内容已保留，请重试"),ce("error");return}F(r.actualQuantity===null?"":String(r.actualQuantity)),te(r.confirmer),Ce(r.note),_(""),ce("ready")},children:"使用服务器最新数据"})]}),(ge||Z==="error"||Z==="success")&&r.status!=="confirmed"&&(0,Se.jsx)("div",{className:"stocktake-line-feedback",role:Z==="error"?"alert":"status",children:Z==="error"?(0,Se.jsxs)(Se.Fragment,{children:[(0,Se.jsx)("span",{children:q}),B&&!$&&q.includes("库存已变化")&&(0,Se.jsx)(Me,{size:"sm",variant:"outline",onClick:()=>void tr("refresh-line"),children:"更新台账数量"})]}):Z==="success"&&!ge?"草稿已保存":ge?"未保存":null})]})};return(0,Se.jsx)(TE,{target:{month:o,building:r.inventory.building,recordId:r.inventory.recordId,scope:l},name:r.inventory.name,photos:r.photos,canUpload:!ct&&B,onBusy:ae=>{we(ae),v(`photo:${w}:${V}`,ae)},onPhotoSaved:b,children:ht})}),Jo=oe(ut(),1);function IE({month:r,onChange:o,label:l,disabled:s=!1}){let u=lf();return(0,Jo.jsxs)("div",{role:"group","aria-label":`${l}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,Jo.jsx)(Me,{variant:"ghost",size:"icon-sm","aria-label":`${l}上个月`,disabled:s||r<="2000-01",onClick:()=>o(mg(r,-1)),children:(0,Jo.jsx)(Ev,{})}),(0,Jo.jsx)(Ko,{"aria-label":l,type:"month",value:r,min:"2000-01",max:u,disabled:s,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&E0(f,u)===f&&o(f)}}),(0,Jo.jsx)(Me,{variant:"ghost",size:"icon-sm","aria-label":`${l}下个月`,disabled:s||r>=u,onClick:()=>o(mg(r,1)),children:(0,Jo.jsx)(Sv,{})})]})}var ma=oe(_e(),1),st=oe(ut(),1);function ME({open:r,onOpenChange:o,sheet:l,drafts:s,searchPeople:u,onSubmitting:d,onSaved:f,onAccepted:h}){var ce,De,W,q;let b=s instanceof dr?s:null,v=`bulk:review:${l.month}:${l.building}`,m=b==null?void 0:b.readTask(v),y=(ce=m==null?void 0:m.retry)==null?void 0:ce.request,k=!m||!!(y&&y.month===l.month&&y.building===l.building&&y.scope==="review"&&typeof y.clientMutationId=="string"&&Array.isArray(y.lines)||!y&&((De=m.accepted)==null?void 0:De.month)===l.month&&((W=m.accepted)==null?void 0:W.building)===l.building&&typeof((q=m.accepted)==null?void 0:q.id)=="string"),[B,I]=(0,ma.useState)(k&&(y==null?void 0:y.confirmer)||null),[w,V]=(0,ma.useState)("ready"),[D,O]=(0,ma.useState)(""),[M,J]=(0,ma.useState)([]),F=(0,ma.useRef)(!1),ne=(0,ma.useRef)(k&&(m==null?void 0:m.accepted)||null),te=(0,ma.useRef)(k&&(m==null?void 0:m.retry)||null),Q=l.lines.filter(_=>_.status==="draft"),we=Ga(fu(),"confirm",Q);(0,ma.useEffect)(()=>{var _;r&&(V("ready"),O(""),l.bulkTask&&["queued","running"].includes(l.bulkTask.status)?(ne.current=l.bulkTask,I(l.bulkTask.confirmer||null),Fe()):(_=l.bulkTask)!=null&&_.confirmer&&I(l.bulkTask.confirmer))},[r]);let xe=_=>`review:${l.month}:${l.building}:${_}`,Ce=_=>{var X,E,z;let ge=((X=ne.current)==null?void 0:X.status)==="success"?ne.current.failures??[]:((E=_.latestBulk)==null?void 0:E.failures)??[],be=((z=te.current)==null?void 0:z.request.lines.map($=>$.recordId))??Q.map($=>$.inventory.recordId);for(let $ of Mk(_.lines,be,ge))s.delete(xe($));te.current=null,ne.current=null,b==null||b.deleteTask(v),f(_),J(ge),V("success")};async function Fe(){var ge,be;if(F.current)return;if(!k||b!=null&&b.recoveryBlocked(v)){O((b==null?void 0:b.issue(v))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),V("error");return}let _=!!(te.current||ne.current);O("");try{let X=K=>{ne.current=K.status==="error"?null:K,b==null||b.saveTask(v,{retry:te.current,accepted:ne.current}),V("accepted"),h==null||h(K)};if(ne.current){F.current=!0,V("accepted"),d(!0);let K=await Bv(ne.current,X);Ce(K);return}if(!te.current&&Q.some(K=>{var Y;return(Y=s.get(xe(K.inventory.recordId)))==null?void 0:Y.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!we)throw new Error("当前权限不能确认所选盘点条目");if(!B)throw new Error("请从在职员工中选择确认人");let E=((ge=te.current)==null?void 0:ge.request.lines)||Hk(l,s),z={scope:"review",month:l.month,building:l.building,expectedVersion:l.version,confirmer:B,lines:E},$=JSON.stringify(z);te.current||(te.current={signature:$,request:{...z,clientMutationId:el()}}),b==null||b.saveTask(v,{retry:te.current,accepted:ne.current}),b==null||b.assertSaved(v),F.current=!0,V("submitting"),d(!0);let ee=await c2(te.current.request,X);Ce(ee)}catch(X){let E=(be=X==null?void 0:X.response)==null?void 0:be.status;te.current&&!_&&!ne.current&&(!F.current||E&&[400,403,404,409,422].includes(E))&&(te.current=null,b==null||b.deleteTask(v)),O(Cr(X)),V("error")}finally{F.current=!1,d(!1)}}let Z=_=>{w==="submitting"||w==="accepted"||(_&&(V("ready"),O("")),o(_))};return(0,st.jsx)(xf,{open:r,onOpenChange:Z,children:(0,st.jsxs)(Ef,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,st.jsx)(Sf,{children:w==="success"?M.length?"核盘部分确认":"核盘已确认":"一键确认库存核盘"}),(0,st.jsx)(Cf,{className:"sr-only",children:"确认当前楼栋全部待确认库存条目"}),w==="success"?M.length?(0,st.jsxs)("div",{className:"space-y-2",children:[(0,st.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[l.building,"库存核盘部分确认：",M.length," 项未确认，仍为草稿可单独重试；已确认项飞书同步中"]}),(0,st.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:M.map(_=>(0,st.jsxs)("li",{children:[_.name,"：",_.reason]},_.recordId))})]}):(0,st.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[l.building,"库存核盘已确认，飞书同步中"]}):(0,st.jsxs)(st.Fragment,{children:[(0,st.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,st.jsxs)("span",{children:[l.month," · ",l.building]}),(0,st.jsxs)("strong",{children:[Q.length," 项待确认"]})]}),(0,st.jsx)("p",{className:"text-sm text-slate-600",children:"确认本楼全部待确认条目（含其他分页）。手填数量保留，空白数量按台账补齐。"}),(0,st.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,st.jsx)("span",{children:"批量确认人"}),(0,st.jsx)(_v,{label:"批量确认人",value:B,onChange:I,search:u,disabled:w==="submitting"||w==="accepted"||!!te.current})]}),w==="accepted"&&(0,st.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),D&&(0,st.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:D})]}),(0,st.jsxs)(cb,{children:[(0,st.jsx)(Me,{variant:"outline",disabled:w==="submitting"||w==="accepted",onClick:()=>Z(!1),children:w==="success"?"关闭":"取消"}),w!=="success"&&(0,st.jsx)(Me,{disabled:w==="submitting"||w==="accepted"||!ne.current&&!we||!Q.length&&!ne.current&&!te.current,onClick:()=>void Fe(),children:w==="accepted"?"处理中…":w==="submitting"?"正在提交…":ne.current?"查询处理结果":te.current?"核对原批量请求":"确认本楼全部条目"})]})]})})}var ii=oe(_e(),1),qt=oe(ut(),1);function $E({open:r,onOpenChange:o,sheet:l,onSubmitting:s,onSaved:u}){let d=wv(fu(),l),[f,h]=(0,ii.useState)("ready"),[b,v]=(0,ii.useState)(""),m=(0,ii.useRef)(!1),y=(0,ii.useRef)(null);(0,ii.useEffect)(()=>{r&&(h("ready"),v(""))},[r]);let k=l.latestBulk;async function B(){if(!(!d||m.current||!k||k.status!=="confirmed")){m.current=!0,h("submitting"),v(""),s(!0);try{(!y.current||y.current.batchId!==k.id||y.current.expectedVersion!==l.version)&&(y.current={month:l.month,building:l.building,scope:"review",expectedVersion:l.version,batchId:k.id,clientMutationId:el()}),u(await d2(y.current)),y.current=null,h("success")}catch(I){v(Cr(I)),h("error")}finally{m.current=!1,s(!1)}}}return(0,qt.jsx)(xf,{open:r,onOpenChange:I=>{m.current||o(I)},children:(0,qt.jsxs)(Ef,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,qt.jsx)(Sf,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,qt.jsx)(Cf,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,qt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,qt.jsxs)(qt.Fragment,{children:[(0,qt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,qt.jsxs)("span",{children:[l.month," · ",l.building]}),(0,qt.jsxs)("strong",{children:[(k==null?void 0:k.count)||0," 项"]})]}),(0,qt.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",k==null?void 0:k.confirmer.name," ·"," ",k!=null&&k.confirmedAt?new Date(k.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,qt.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),b&&(0,qt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:b})]}),(0,qt.jsxs)(cb,{children:[(0,qt.jsx)(Me,{variant:"outline",disabled:f==="submitting",onClick:()=>o(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,qt.jsx)(Me,{disabled:!d||f==="submitting"||(k==null?void 0:k.status)!=="confirmed",onClick:()=>void B(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var G=oe(ut(),1),p0=50,h0=lf;function UE({onBack:r,allowedBuildings:o=F0,month:l,onMonthChange:s,scope:u,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:b,drafts:v,readOnlyReason:m}){var Gt,gl,Di,io;let y=fu(),k=y.specialties||[],[B,I]=(0,me.useState)(()=>k.length?"own":"all"),w=(0,me.useCallback)(P=>Ik(P,B,y.specialties||[]),[B,y.specialties]),V=y.stocktakeReadOnly===!0,D=Ya(y,"create"),O=f&&o.includes(f)?f:o[0],[M,J]=(0,me.useState)(null),[F,ne]=(0,me.useState)(null),te=!!F&&(F.lines.length>0?F.lines.every(P=>w(P.inventory.specialty)):!k.length&&B==="all"),Q=Ga(y,"confirm",(F==null?void 0:F.lines)||[]),we=Ga(y,"update",(F==null?void 0:F.lines)||[]),xe=wv(y,F),[Ce,Fe]=(0,me.useState)("loading"),[Z,ce]=(0,me.useState)(""),[De,W]=(0,me.useState)(!1),[q,_]=(0,me.useState)(null),ge=(0,me.useRef)(!1),be=(0,me.useRef)(!0);(0,me.useEffect)(()=>(be.current=!0,()=>{be.current=!1}),[]);let[X,E]=(0,me.useState)(null),[z,$]=(0,me.useState)("idle"),[ee,K]=(0,me.useState)(""),[Y,Ee]=(0,me.useState)(!1),[Ge,qe]=(0,me.useState)(0),[ct,$e]=(0,me.useState)(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),[er,tr]=(0,me.useState)(""),[ht,ae]=(0,me.useState)(1),[tt,At]=(0,me.useState)(new Set),We=(0,me.useRef)(0),Mt=(0,me.useRef)(!1),je=(0,me.useRef)(new Map),wt=(0,me.useRef)(new Map),ln=(0,me.useRef)(new Map),ul=(0,me.useRef)(new Map),[Vt,cl]=(0,me.useState)(!1),[yi,ro]=(0,me.useState)(!1),[Xr,ki]=(0,me.useState)(null),[xa,Ea]=(0,me.useState)(""),[wi,Ln]=(0,me.useState)(!1),[Ht,gr]=(0,me.useState)(0),[Qt,dl]=(0,me.useState)(0),fl=(0,me.useRef)(""),[no,Sa]=(0,me.useState)(),sn=(0,me.useRef)(0),In=(0,me.useRef)(!1),Ar=(0,me.useRef)(null),mt=(0,me.useRef)(""),Re=`${u}:${l}:${O}`,Ae=(Xr==null?void 0:Xr.key)===Re&&Xr.version===(F==null?void 0:F.version)?Xr.status:null,xi=(0,me.useMemo)(()=>{var P;return new Map((P=Ae==null?void 0:Ae.lineStates)==null?void 0:P.map(re=>[re[0],re]))},[Ae]),ao=Ae?Ae.pending+Ae.syncing+Ae.success+Ae.error:0,Mr=ui(F),un=JSON.stringify([y.accountId,Mr,Re]),Ca=!V&&!!F&&(F.browseStatus||F.status)==="open"&&F.month===l&&F.building===O&&F.scope===u&&l===h0()&&(F.lines.some(P=>P.status==="draft")||!!((Gt=F.browseLines)!=null&&Gt.some(P=>P.status==="draft"))),xt=Ca&&(no==null?void 0:no.key)===un?no:void 0,$r=(0,me.useMemo)(()=>{var pe,ie;if(!F||!((pe=xt==null?void 0:xt.value)!=null&&pe.rows.length))return F;let P=new Map(xt.value.rows.map(he=>[he.recordId,he])),re=he=>{let ke=P.get(he.inventory.recordId);return he.status==="draft"&&ke&&ke.stockFingerprint===he.stockFingerprint&&Number.isFinite(ke.quantity)&&ke.quantity>=0&&ke.quantity!==he.inventory.quantity?{...he,inventory:{...he.inventory,quantity:ke.quantity}}:he};return{...F,lines:F.lines.map(re),browseLines:(ie=F.browseLines)==null?void 0:ie.map(re)}},[F,xt==null?void 0:xt.value]);mt.current=Re,(0,me.useEffect)(()=>_(null),[Re]),(0,me.useEffect)(()=>{if(!Ca)return;let P=new AbortController,re=!1;async function pe(){if(re||P.signal.aborted||document.visibilityState==="hidden")return;re=!0;let he=fl.current===un;fl.current="";try{let ke=await i2(l,O,u,P.signal,he);P.signal.aborted||Sa({key:un,value:ke,unavailable:!1})}catch{P.signal.aborted||Sa(ke=>({key:un,value:(ke==null?void 0:ke.key)===un?ke.value:null,unavailable:!0}))}finally{re=!1}}pe();let ie=setInterval(()=>void pe(),3e4);return document.addEventListener("visibilitychange",pe),()=>{P.abort(),clearInterval(ie),document.removeEventListener("visibilitychange",pe)}},[Ca,un,Qt,l,O,u]),(0,me.useEffect)(()=>{let P=!1,re,pe=Date.now();if(Ea(""),V||!F||F.month!==l||F.building!==O||F.scope!==u||l<"2026-10")return;let ie=F.version;async function he(){try{let ke=await f2(l,O,u);if(P)return;ki({key:Re,version:ie,status:ke}),Ea("");let vt=Date.now()-pe,it=ke.pending+ke.syncing>0;if(ke.workerEnabled!==!1&&(it||vt<12e4&&ke.error>0)){let vr=it&&Date.now()<sn.current?250:it&&vt<12e3?1200:vt<12e4?5e3:3e4;re=setTimeout(()=>void he(),vr)}}catch(ke){if(P)return;Ea(Cr(ke)),Date.now()-pe<12e4&&(re=setTimeout(()=>void he(),5e3))}}return he(),()=>{P=!0,re&&clearTimeout(re)}},[l,O,u,F==null?void 0:F.month,F==null?void 0:F.building,F==null?void 0:F.scope,F==null?void 0:F.version,Ht,V]);async function pl(){var re;if(V||!we||!F||!(Ae!=null&&Ae.error)||Ae.workerEnabled===!1||In.current)return;In.current=!0;let P=Re;((re=Ar.current)==null?void 0:re.key)!==P&&(Ar.current={key:P,id:el()}),Ln(!0),Ea("");try{let pe=await p2({month:l,building:O,scope:u,clientMutationId:Ar.current.id});Ar.current=null,mt.current===P&&(sn.current=Date.now()+3e3,ki({key:P,version:F.version,status:pe}),gr(ie=>ie+1))}catch(pe){mt.current===P&&Ea(Cr(pe))}finally{Ln(!1),In.current=!1}}let Mn=u==="review"?"库存核盘":"重点抽盘",Ur=l===h0(),cn=(0,me.useCallback)(async(P=!1)=>{var ie;let re=++We.current;P&&(qe(he=>he+1),gr(he=>he+1),dl(he=>he+1)),ce("");let pe=`${u}:${l}:${O}`;if(!P&&je.current.get(pe)){ne(je.current.get(pe)),J(wt.current.get(l)||null),E(((ie=wt.current.get(l))==null?void 0:ie.generation)||null),Fe("ready");return}je.current.get(pe)||(ne(null),Fe("loading"));try{let[he,ke]=await Promise.all([lu(l,O,u),Hg(l)]);if(re!==We.current)return;let vt=je.current.get(pe),it=hg(he,vt);je.current.set(pe,it),wt.current.set(l,ke),ne(it),J(ke),E(ke.generation||null),Ee(!1),Fe("ready")}catch(he){re===We.current&&(ce(Cr(he)),Fe("error"))}},[l,O,u]);(0,me.useEffect)(()=>(cn(),()=>{We.current++}),[cn]),(0,me.useEffect)(()=>{ae(1),tr(""),$e(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),cl(!1),ro(!1)},[u,l,O,b]),(0,me.useEffect)(()=>{K(""),$("idle"),Ee(!1)},[l]),(0,me.useEffect)(()=>{if(!X||X.month!==l||Y||!(X.status==="queued"||X.status==="running"||X.status==="error"&&X.retryAt))return;let P=!1,re,pe=We.current,ie=Date.now()+12e4,he=async()=>{try{let ke=await Hg(l);if(P||pe!==We.current)return;if(wt.current.set(l,ke),J(ke),K(""),!je.current.get(Re)&&ke.buildings.some(it=>{var vr;return it.building===O&&(u==="review"?(vr=it.review)==null?void 0:vr.status:it.status)!=="not_started"})){let it=await lu(l,O,u);if(P||pe!==We.current)return;let vr=hg(it,je.current.get(Re));je.current.set(Re,vr),ne(vr),Fe("ready")}E(ke.generation||null);let vt=ke.generation;if(!vt||!(vt.status==="queued"||vt.status==="running"||vt.status==="error"&&vt.retryAt))return;if(Date.now()>=ie){Ee(!0);return}re=setTimeout(()=>void he(),2e3)}catch(ke){!P&&pe===We.current&&(K(`生成状态读取失败：${Cr(ke)}`),Ee(!0))}};return re=setTimeout(()=>void he(),500),()=>{P=!0,clearTimeout(re)}},[X==null?void 0:X.id,X==null?void 0:X.status,X==null?void 0:X.retryAt,l,O,Re,u,Y,Ge]);let qr=(0,me.useCallback)(P=>{let re=P.toLocaleLowerCase(),pe=ln.current.get(re);if(!pe){pe=l2(P),ln.current.set(re,pe);let ie=pe;ie.finally(()=>{ln.current.get(re)===ie&&ln.current.delete(re)}).catch(()=>{}),ln.current.size>100&&ln.current.delete(ln.current.keys().next().value)}return pe},[]),Bt=(0,me.useCallback)((P,re)=>{let pe=je.current.get(Re);if(!pe||ui(pe)!==Mr)return;ce(he=>he==="仍有未确认条目"?"":he);let ie={...pe,version:Math.max(pe.version,re),lines:pe.lines.map(he=>he.inventory.recordId!==P.inventory.recordId||he.inventory.building!==P.inventory.building||he.inventory.specialty!==P.inventory.specialty?he:he.version>P.version?eu(he,P):eu(P,he))};je.current.set(Re,ie),mt.current===Re&&(P.status==="confirmed"&&(sn.current=Date.now()+3e3),P.status==="draft"&&pe.lines.some(he=>he.inventory.recordId===P.inventory.recordId&&he.stockFingerprint!==P.stockFingerprint)&&dl(he=>he+1),ne(ie))},[Re,Mr]),$t=(0,me.useCallback)((P,re)=>{let pe=`${P.scope}:${P.month}:${P.building}`,ie=je.current.get(pe);if(pe!==Re||!ie||ui(ie)!==Mr)return;let he={...ie,lines:ie.lines.map(ke=>{var vt;return ke.inventory.recordId===P.recordId&&!((vt=ke.photos)!=null&&vt.some(it=>it.id===re.id))?{...ke,photos:[...ke.photos||[],re]}:ke})};je.current.set(pe,he),mt.current===pe&&ne(he)},[Re,Mr]),$n=(0,me.useCallback)((P,re)=>At(pe=>{let ie=new Set(pe);return re?ie.add(P):ie.delete(P),ie}),[]),oo=(0,me.useMemo)(()=>({filter:ct,search:er}),[ct,er]),lo=(0,me.useDeferredValue)(oo),Ei=lo!==oo,Wr=(0,me.useMemo)(()=>[...($r==null?void 0:$r.lines)||[],...($r==null?void 0:$r.browseLines)||[]].filter(P=>w(P.inventory.specialty)),[$r,w]),dn=Wr.filter(P=>P.status==="confirmed").length,fn=(0,me.useMemo)(()=>Qk(Wr,lo.filter,lo.search),[Wr,lo]),Zr=Math.max(1,Math.ceil(fn.length/p0)),rr=Math.min(ht,Zr),Un=(0,me.useMemo)(()=>Wk(fn),[fn]),qn=(0,me.useMemo)(()=>Vk(Un,rr,p0),[Un,rr]),gt=(F==null?void 0:F.lines.filter(P=>P.status==="confirmed").length)||0,hl=P=>{let re=ul.current.get(P);return re||(re=el(),ul.current.set(P,re)),re};async function Si(){if(!(!D||Mt.current||!Ur)){Mt.current=!0,$("submitting"),K("");try{let P=await u2({month:l,clientMutationId:hl(`generate:${l}`)});if(ul.current.delete(`generate:${l}`),$("idle"),mt.current!==Re)return;E(P),Ee(!1),(P.status==="success"||P.status==="error"&&!P.retryAt)&&await cn(!0)}catch(P){if(mt.current!==Re){$("idle");return}K(`生成请求未确认，请刷新状态或重试：${Cr(P)}`),$("error")}finally{Mt.current=!1}}}async function pn(){if(!(!Q||!F||Mt.current||tt.size)){if(gt!==F.lines.length){$e("pending"),ae(1),ce("仍有未确认条目");return}Mt.current=!0,Fe("submitting"),ce("");try{let P=await m2({scope:u,month:l,building:O,expectedVersion:F.version,clientMutationId:hl(`finish:${Re}:${F.version}`)}),re={...F,...P};je.current.set(Re,re),mt.current===Re&&(ne(re),Fe("ready"))}catch(P){mt.current===Re&&(ce(Cr(P)),Fe("error"))}finally{Mt.current=!1}}}let dt=tt.size>0||Ce==="submitting"||z==="submitting",Ci=Ga(y,"export",(F==null?void 0:F.lines)||[]),ml=!!(F&&F.month===l&&F.building===O&&F.scope===u&&F.lines.length&&o.includes(O)&&Ga(y,"read",F.lines)&&Ci);async function Fi(){if(!ml||!F||ge.current||dt||Ce==="loading")return;ge.current=!0,W(!0),_(null);let P=Re;try{let[re,{downloadStocktakeExport:pe}]=await Promise.all([s2(l,O,u),hk(()=>import("./part-v2-kJFa0fqy.js"),__vite__mapDeps([0,1,2]))]);if(!be.current||mt.current!==P)return;if(!re||re.month!==l||re.building!==O||re.scope!==u)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let ie=pe(re);_({error:!1,text:`已生成 ${O}${Mn}表格，共 ${ie} 条记录`})}catch(re){be.current&&mt.current===P&&_({error:!0,text:`导出失败：${Cr(re)}`})}finally{ge.current=!1,be.current&&W(!1)}}let Fa=(X==null?void 0:X.month)===l&&(X.status==="queued"||X.status==="running"),Kr=(X==null?void 0:X.month)===l?X.buildings.filter(P=>P.status==="error")||[]:[],Da=Wr.filter(P=>P.actualQuantity!==null&&P.actualQuantity!==P.inventory.quantity).length||0,Br=F?[F.createdAt,F.completedAt||"",...F.lines.map(P=>P.updatedAt)].sort().at(-1):null;return(0,G.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,G.jsx)(a2,{title:Mn,updatedAt:Br?new Date(Br).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,G.jsxs)(Me,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:dt,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,G.jsx)(_x,{className:"h-4 w-4"}),"返回工作台"]})}),(0,G.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[y.stocktakeImpersonating&&(0,G.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"代登录 · 只读"}),m==="unverified-ledger"&&(0,G.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,G.jsxs)(Fv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,G.jsxs)(Dv,{className:"stocktake-command border-b border-blue-100",children:[(0,G.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map(P=>(0,G.jsx)(Me,{variant:u===P?"secondary":"ghost","aria-current":u===P?"page":void 0,disabled:dt,onClick:()=>{P!==u&&(ne(null),Fe("loading"),d(P))},children:P==="sample"?"重点抽盘":"库存核盘"},P))}),(0,G.jsxs)("div",{className:"stocktake-title",children:[(0,G.jsxs)("div",{className:"stocktake-title-left",children:[(0,G.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,G.jsx)(Kd,{className:"h-5 w-5 text-blue-600"}),Mn,"清单"]}),!!Wr.length&&dn===Wr.length&&(0,G.jsx)(si,{variant:"secondary",children:"已完成"})]}),(0,G.jsxs)("div",{className:"stocktake-command-actions",children:[(0,G.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["专业",(0,G.jsxs)("select",{"aria-label":"盘点专业",value:B,disabled:dt,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:P=>{I(P.target.value),ae(1)},children:[!!k.length&&(0,G.jsxs)("option",{value:"own",children:["本专业（",k.join("、"),"）及未填专业"]}),(0,G.jsx)("option",{value:"all",children:"全部专业"}),hi.map(P=>(0,G.jsx)("option",{value:P,children:P},P)),(0,G.jsx)("option",{value:"unassigned",children:"未填专业"})]})]}),Ci&&(0,G.jsxs)(Me,{variant:"outline",size:"sm",disabled:!ml||De||dt||Ce==="loading",onClick:()=>void Fi(),title:"导出当前楼栋有导出权限的全部记录",children:[De?(0,G.jsx)(Ha,{className:"h-4 w-4 animate-spin"}):(0,G.jsx)(Tx,{className:"h-4 w-4"}),De?"导出中…":`导出${O}${k.length?"本专业":"全部"}记录`]}),(0,G.jsx)(IE,{label:"盘点月份",month:l,disabled:dt,onChange:P=>{s(P),ae(1),$e("all")}}),(0,G.jsxs)(Me,{variant:"outline",size:"sm",disabled:dt||Ce==="loading",onClick:()=>{gr(P=>P+1),Ca&&(fl.current=un,dl(P=>P+1)),cn(!0)},"aria-label":"刷新盘点状态",children:[(0,G.jsx)(Hx,{className:"h-4 w-4"}),"刷新"]}),Ur&&D&&(0,G.jsxs)(Me,{size:"sm",disabled:dt||Fa||Ce==="loading",onClick:()=>void Si(),children:[(0,G.jsx)(qx,{className:"h-4 w-4"}),z==="submitting"?"提交中…":Fa?"生成中":"生成本月清单"]})]})]}),(0,G.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:o.map(P=>{var vr;let re=je.current.get(`${u}:${l}:${P}`),pe=(M==null?void 0:M.month)===l?M.buildings.find(nr=>nr.building===P):null,ie=u==="review"?pe==null?void 0:pe.review:pe,he=re&&[...re.lines,...re.browseLines||[]].filter(nr=>w(nr.inventory.specialty)),ke=(vr=ie==null?void 0:ie.professionCounts)==null?void 0:vr.filter(nr=>w(nr.specialty)),vt=(he==null?void 0:he.length)??(ke==null?void 0:ke.reduce((nr,Yr)=>nr+Yr.total,0))??(B==="all"?ie==null?void 0:ie.total:void 0),it=(he==null?void 0:he.filter(nr=>nr.status==="confirmed").length)??(ke==null?void 0:ke.reduce((nr,Yr)=>nr+Yr.confirmed,0))??(ie==null?void 0:ie.confirmed)??0;return(0,G.jsxs)(Me,{disabled:dt,"aria-pressed":P===O,variant:"ghost",onClick:()=>{h(P),ae(1),$e("all")},children:[P,(0,G.jsx)("span",{children:(ie==null?void 0:ie.status)==="not_started"&&!re?"未生成":vt===void 0?"—":`${it}/${vt}`})]},P)})})]}),(z==="submitting"||Fa||Kr.length>0||ee||(X==null?void 0:X.month)===l&&X.status==="success")&&(0,G.jsxs)("div",{className:`stocktake-generation ${Kr.length||ee?"stocktake-generation-error":""}`,role:Kr.length||ee?"alert":"status",children:[z==="submitting"?(0,G.jsxs)(G.Fragment,{children:[(0,G.jsx)(Ha,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):ee?(0,G.jsx)("span",{children:ee}):Fa?(0,G.jsxs)(G.Fragment,{children:[(0,G.jsx)(Ha,{className:`h-4 w-4 ${Y?"":"animate-spin"}`}),(0,G.jsx)("span",{children:Y?"后台仍在生成，可离开页面":`正在生成 · ${(X==null?void 0:X.buildings.filter(P=>P.status==="done").length)||0}/${(X==null?void 0:X.buildings.length)||0} 栋`})]}):Kr.length?(0,G.jsxs)("span",{children:[$k(Kr),X!=null&&X.retryAt?" · 将自动重试":""]}):(0,G.jsx)("span",{children:"本月清单已生成"}),Y&&(0,G.jsx)(Me,{size:"sm",variant:"outline",onClick:()=>void cn(!0),children:"查看进度"})]}),q&&(0,G.jsx)("div",{className:q.error?"stocktake-error":"stocktake-generation",role:q.error?"alert":"status",children:q.text}),Z&&(0,G.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,G.jsx)("span",{children:Z}),(0,G.jsx)(Me,{size:"sm",variant:"outline",disabled:dt,onClick:()=>void cn(!0),children:"重新加载"})]}),Ce==="loading"&&(0,G.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,G.jsx)(Ha,{className:"animate-spin"}),"加载中"]}),Ce!=="loading"&&!F&&Ce!=="error"&&(0,G.jsxs)("div",{className:"stocktake-empty",children:[(0,G.jsx)(Kd,{className:"h-7 w-7 text-slate-300"}),(0,G.jsxs)("span",{children:[O," ·"," ",Fa?"清单生成中":Ur?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),F&&F.scope===u&&F.month===l&&F.building===O&&(0,G.jsxs)("section",{"aria-busy":Ei,className:"stocktake-list",children:[F.bulkTask&&(0,G.jsx)("div",{className:"stocktake-generation",role:F.bulkTask.status==="error"?"alert":"status",children:F.bulkTask.status==="error"?F.bulkTask.error:"批量确认处理中，草稿已保留"}),!V&&(xa||ao>0)&&(0,G.jsxs)("div",{className:"stocktake-generation",role:xa||Ae!=null&&Ae.error?"alert":"status",children:[(0,G.jsx)("span",{children:(Ae==null?void 0:Ae.workerEnabled)===!1?"飞书结果同步未启用":xa||(Ae!=null&&Ae.error?`飞书同步失败 ${Ae.error} 项 · ${Ae.message}`:Ae&&Ae.pending+Ae.syncing>0?`飞书同步中 · 已同步 ${Ae.success}/${ao}`:"飞书已同步")}),we&&(Ae==null?void 0:Ae.workerEnabled)!==!1&&!!(Ae!=null&&Ae.error)&&(0,G.jsx)(Me,{size:"sm",variant:"outline",disabled:wi||!we,onClick:()=>void pl(),children:wi?"提交中…":"重试同步"}),xa&&!(Ae!=null&&Ae.error)&&(0,G.jsx)(Me,{size:"sm",variant:"outline",onClick:()=>gr(P=>P+1),children:"重新查询同步状态"})]}),(0,G.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,G.jsxs)("div",{className:"stocktake-list-title",children:[O,Mn,"清单",(0,G.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,G.jsx)("b",{children:dn})," / ",Wr.length]}),(0,G.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,G.jsx)("b",{children:Wr.length-dn})]}),(0,G.jsxs)("span",{className:`stocktake-progress ${Da?"stocktake-difference":""}`,children:["差异 ",(0,G.jsx)("b",{children:Da})]}),Ei&&(0,G.jsx)(Ha,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,G.jsxs)("div",{className:"stocktake-toolbar",children:[(0,G.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([P,re])=>(0,G.jsx)(Me,{size:"sm",variant:ct===P?"secondary":"ghost","aria-pressed":ct===P,onClick:()=>{$e(P),ae(1)},children:re},P))}),u==="review"&&Q&&te&&Ur&&F.status==="open"&&(0,G.jsx)(Me,{size:"sm",disabled:dt||gt===F.lines.length,onClick:()=>cl(!0),children:F.bulkTask&&["queued","running"].includes(F.bulkTask.status)?"查看处理结果":k.length?"一键确认本专业":"一键确认"}),u==="review"&&xe&&te&&Ur&&((gl=F.latestBulk)==null?void 0:gl.status)==="confirmed"&&(0,G.jsx)(Me,{size:"sm",variant:"outline",disabled:dt,onClick:()=>ro(!0),children:"一键撤销"}),(0,G.jsxs)("div",{className:"stocktake-search",children:[(0,G.jsx)(Xx,{"aria-hidden":"true"}),(0,G.jsx)(Ko,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位",value:er,onChange:P=>{tr(P.target.value),ae(1)}})]})]})]}),F.shortfall>0&&(0,G.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",F.shortfall," 项，近期已盘条目未重复抽取。"]}),Ur&&F.status!=="completed"&&Ya(y,"update")&&(0,G.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(xt==null?void 0:xt.unavailable)&&(0,G.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"台账暂未更新，显示最近可用的数量。"}),!(xt!=null&&xt.unavailable)&&!!((Di=xt==null?void 0:xt.value)!=null&&Di.unavailable)&&(0,G.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[xt.value.unavailable," 项暂未取得可用的剩余库存，请核对库存条目或单位。"]}),(0,G.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,G.jsx)("span",{children:"物品 / 类别号"}),(0,G.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,G.jsx)("span",{children:"来源"}),(0,G.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,G.jsx)("span",{children:"实盘数量"}),(0,G.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,G.jsx)("span",{children:"确认人"}),(0,G.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),qn.map(P=>(0,G.jsxs)("section",{"aria-label":`${P.name}盘点分组`,children:[(0,G.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,G.jsx)("span",{children:P.name}),(0,G.jsxs)("small",{children:["已盘 ",P.confirmed," / ",P.total]})]}),P.lines.map(re=>{let pe=xi.get(re.inventory.recordId);return(0,G.jsx)(LE,{line:re,scope:u,month:l,syncState:(pe==null?void 0:pe[1])===re.version?pe[2]:void 0,syncWorkerEnabled:(Ae==null?void 0:Ae.workerEnabled)!==!1&&!V,readOnly:!Ur||F.status==="completed"||!!(F.bulkTask&&["queued","running"].includes(F.bulkTask.status))||Ce==="submitting",searchPeople:qr,onSaved:Bt,onPhotoSaved:$t,onBusy:$n,drafts:v},`${u}:${F.month}:${F.building}:${re.inventory.recordId}:${re.inventory.unit}:${re.lastUndoneAt||""}`)})]},P.name)),!fn.length&&(0,G.jsx)("div",{className:"stocktake-empty",children:F.lines.length||(io=F.browseLines)!=null&&io.length?"当前筛选下没有匹配条目":"本楼本月无盘点条目"}),(0,G.jsxs)("div",{className:"stocktake-footer",children:[(0,G.jsxs)("span",{children:["第 ",rr," / ",Zr," 页 · 共 ",fn.length," 项"]}),(0,G.jsxs)("div",{children:[(0,G.jsx)(Me,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:rr<=1||dt,onClick:()=>ae(rr-1),children:(0,G.jsx)(Ev,{})}),(0,G.jsx)(Me,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:rr>=Zr||dt,onClick:()=>ae(rr+1),children:(0,G.jsx)(Sv,{})}),Q&&te&&(0,G.jsx)(Me,{disabled:!Ur||dt||F.status==="completed",onClick:()=>void pn(),children:F.status==="completed"?"已完成":Ce==="submitting"?"保存中…":k.length?"完成本专业盘点":"完成本楼盘点"})]})]})]})]})]}),u==="review"&&(F==null?void 0:F.scope)===u&&F.month===l&&F.building===O&&(0,G.jsx)(ME,{open:Vt,onOpenChange:cl,sheet:$r||F,drafts:v,searchPeople:qr,onSubmitting:P=>{mt.current===Re&&Fe(P?"submitting":"ready")},onAccepted:P=>{let re={...F,bulkTask:P};je.current.set(Re,re),mt.current===Re&&ne(re)},onSaved:P=>{let re={...P,browseLines:P.browseLines??F.browseLines,browseStatus:P.browseStatus??F.browseStatus};je.current.set(Re,re),mt.current===Re&&(sn.current=Date.now()+3e3,ne(re),ce(""))}},Re),u==="review"&&(F==null?void 0:F.scope)===u&&F.month===l&&F.building===O&&(0,G.jsx)($E,{open:yi,onOpenChange:ro,sheet:F,onSubmitting:P=>{mt.current===Re&&Fe(P?"submitting":"ready")},onSaved:P=>{let re={...P,browseLines:P.browseLines??F.browseLines,browseStatus:P.browseStatus??F.browseStatus},pe=new Set(F.lines.filter(ie=>ie.status==="confirmed").map(ie=>ie.inventory.recordId));re.lines.filter(ie=>ie.status==="draft"&&pe.has(ie.inventory.recordId)).forEach(ie=>v.delete(`review:${l}:${O}:${ie.inventory.recordId}`)),je.current.set(Re,re),mt.current===Re&&(ne(re),ce(""))}},`undo:${Re}`)]})}var qE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`,at=oe(ut(),1);function WE(r,o){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(f=>!F0.includes(f)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let s=[...new Set(r.allowedBuildings)];if(!Ya(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!s.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:u,readOnlyReason:d}=r;return{principal:{...l,stocktakeReadOnly:o||u!=="active"&&u!=="fixture"||d==="unverified-ledger",stocktakeImpersonating:o},allowedBuildings:s,mode:u,readOnlyReason:d,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:u==="readonly"&&r.canImportHistory===!0}}function VE({canImport:r,reload:o}){let[l,s]=(0,Wt.useState)(null),[u,d]=(0,Wt.useState)(""),[f,h]=(0,Wt.useState)(!1),b=(0,Wt.useRef)(null);(0,Wt.useEffect)(()=>()=>{var m;return(m=b.current)==null?void 0:m.abort()},[]);async function v(){var y;if(!r||!l||b.current)return;let m=new AbortController;b.current=m,h(!0),d("");try{await Lr.post("/api/inventory-management/stocktake/history-snapshot",l,{headers:{"Content-Type":"application/octet-stream"},signal:m.signal,timeout:9e4}),m.signal.aborted||await o(!0)}catch(k){if(m.signal.aborted)return;let B=k==null?void 0:k.response,I=(y=B==null?void 0:B.data)==null?void 0:y.message;d(typeof I=="string"&&I?I:"未能确认上传结果，请刷新状态后重试"),(B==null?void 0:B.status)===403&&await o()}finally{b.current=null,m.signal.aborted||h(!1)}}return(0,at.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,at.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,at.jsxs)(at.Fragment,{children:[(0,at.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,at.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,at.jsx)(Ko,{type:"file",accept:".json,application/json",disabled:f,onChange:m=>{var y;s(((y=m.currentTarget.files)==null?void 0:y[0])??null),d("")}})]}),(0,at.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,at.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),u&&(0,at.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:u}),(0,at.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,at.jsx)(Me,{type:"button",size:"sm",disabled:!l||f,onClick:v,children:f?"正在上传…":"上传历史快照"}),(0,at.jsx)(Me,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void o(),children:"刷新状态"})]})]})}function HE({options:r,session:o}){let[l,s]=(0,Wt.useState)(r.readUrl);(0,Wt.useEffect)(()=>{let w=()=>s(r.readUrl());return window.addEventListener("popstate",w),()=>window.removeEventListener("popstate",w)},[r]);let u=(0,Wt.useMemo)(()=>new URL(l,window.location.origin),[l]),d=u.searchParams.get("scope"),f=d==="review"?"review":"sample",h=u.searchParams.get("month"),b=E0(h),v=u.searchParams.get("building"),m=v&&o.allowedBuildings.includes(v)?v:o.allowedBuildings[0],y=u.searchParams.get("filter"),[k]=(0,Wt.useState)(()=>new dr(o.principal,o.principal.stocktakeReadOnly?null:void 0));(0,Wt.useEffect)(()=>{function w(V){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...k.values()].some(D=>D.dirty)&&(V.preventDefault(),V.returnValue="")}return window.addEventListener("beforeunload",w),()=>window.removeEventListener("beforeunload",w)},[k]);function B(w,V=!1){let D=new URL(r.readUrl(),window.location.origin);D.searchParams.set("scope",f==="sample"?"focus":"review"),D.searchParams.set("month",b),D.searchParams.set("building",m),D.searchParams.delete("filter");for(let[O,M]of Object.entries(w))D.searchParams.set(O,M);r.navigate("/stocktake?"+D.searchParams.toString(),V),s(r.readUrl())}let I=v!==null&&!o.allowedBuildings.includes(v)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==b?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return I?(0,at.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,at.jsx)("p",{role:"alert",children:I}),(0,at.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>B({},!0),children:["打开",b," · ",m,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,at.jsx)(sf.Provider,{value:o.principal,children:(0,at.jsx)(UE,{month:b,scope:f,initialBuilding:m,initialFilter:y,allowedBuildings:o.allowedBuildings,drafts:k,onBack:r.onBack,readOnlyReason:o.readOnlyReason,onBuildingChange:w=>B({building:w}),onMonthChange:w=>B({month:w}),onScopeChange:w=>B({scope:w==="sample"?"focus":"review"})})})}function QE({options:r}){let o=!!r.impersonationId,[l,s]=(0,Wt.useState)(null),[u,d]=(0,Wt.useState)(""),f=(0,Wt.useRef)(null),h=(0,Wt.useCallback)(async(v=!1)=>{var y,k;(y=f.current)==null||y.abort();let m=new AbortController;f.current=m,v&&s(null);try{let{data:B}=await Lr.get("/api/inventory-management/stocktake/session",{signal:m.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(m.signal.aborted)return;let I=WE(B,o);s(I),d("")}catch(B){if(m.signal.aborted)return;s(null);let I=(k=B==null?void 0:B.response)==null?void 0:k.status;d(I===401?"请先登录灯塔":I===403?"当前账号没有库存盘点权限":I===409?"页面登录身份已变化，请刷新后重试":B instanceof Error&&!I&&!("isAxiosError"in B)?B.message:"盘点身份读取失败，请重试")}},[o]);if((0,Wt.useEffect)(()=>{h(!0);let v=()=>{document.visibilityState!=="hidden"&&h()},m=y=>{var k;(k=f.current)==null||k.abort(),s(null),d(y.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",v),window.addEventListener("pageshow",v),document.addEventListener("visibilitychange",v),window.addEventListener("lighthouse-stocktake-access",m),()=>{var y;(y=f.current)==null||y.abort(),window.removeEventListener("focus",v),window.removeEventListener("pageshow",v),document.removeEventListener("visibilitychange",v),window.removeEventListener("lighthouse-stocktake-access",m)}},[h]),(0,Wt.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let v=window.setTimeout(()=>void h(),1200);return()=>window.clearTimeout(v)},[l,h]),!l)return(0,at.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:u?"alert":"status",children:[u||"正在核对盘点权限…"," ",u&&(0,at.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void h(!0),children:"重新读取"})]});let b=g2(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,at.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,at.jsx)(VE,{canImport:l.canImportHistory===!0,reload:h},b+l.canImportHistory):(0,at.jsx)(HE,{options:r,session:l},b)}function GE(r,o){let l=document.createElement("style");l.textContent=qE;let s=document.createElement("div");s.className="lh-stocktake";let u=document.createElement("div");u.className="lh-stocktake",r.append(l,s),document.body.append(u);let d=Lr.interceptors.request.use(h=>(h.headers.set("X-Clipflow-Impersonation",o.impersonationId||""),h)),f=(0,tw.createRoot)(s);return f.render((0,at.jsx)(uf.Provider,{value:u,children:(0,at.jsx)(QE,{options:o})})),()=>{f.unmount(),Lr.interceptors.request.eject(d),u.remove(),l.remove(),s.remove()}}/*! Bundled license information:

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
*/const m7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:GE},Symbol.toStringTag,{value:"Module"}));export{XE as E,oe as G,on as O,Wk as l,m7 as s};
