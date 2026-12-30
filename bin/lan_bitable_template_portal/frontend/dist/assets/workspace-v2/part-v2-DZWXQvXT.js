const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-DoI7mtzI.js","part-v2-CAgKgO-J.js","res-v2-CiRzgx6G.css"])))=>i.map(i=>d[i]);
import{br as mk}from"./part-v2-CAgKgO-J.js";var gk=Object.create,Cu=Object.defineProperty,vk=Object.getOwnPropertyDescriptor,bk=Object.getOwnPropertyNames,yk=Object.getPrototypeOf,kk=Object.prototype.hasOwnProperty,wk=(r,o,l)=>o in r?Cu(r,o,{enumerable:!0,configurable:!0,writable:!0,value:l}):r[o]=l,n7=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(o,l)=>(typeof require<"u"?require:o)[l]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),En=(r,o)=>()=>(o||r((o={exports:{}}).exports,o),o.exports),xk=(r,o)=>{for(var l in o)Cu(r,l,{get:o[l],enumerable:!0})},Ek=(r,o,l,i)=>{if(o&&typeof o=="object"||typeof o=="function")for(let u of bk(o))!kk.call(r,u)&&u!==l&&Cu(r,u,{get:()=>o[u],enumerable:!(i=vk(o,u))||i.enumerable});return r},se=(r,o,l)=>(l=r!=null?gk(yk(r)):{},Ek(o||!r||!r.__esModule?Cu(l,"default",{value:r,enumerable:!0}):l,r)),za=(r,o,l)=>wk(r,typeof o!="symbol"?o+"":o,l);function Ck(r){var u;let o=r.trim().replace(/\s+/g," ");if(!o)return"未配置库房";let l=o.split(/\s*[·|｜]\s*/)[0];if(l!==o)return l;let i=o.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return i?i[1]:((u=o.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:u[1])||o}var Fk=["A楼","B楼","C楼","D楼","E楼","H楼"],Fu=["A楼","B楼","C楼","D楼","E楼","H楼","110站"];function w0(r){return r==="building_admin"||r==="professional_engineer"?Fu:r==="inventory_admin"||r==="purchase_applicant"?Fk:null}function Sk(r,o,l){let i=w0(r);return i?i.includes(o)?l===void 0?!0:Array.isArray(l)&&l.length>0&&l.length<=i.length&&l[0]===o&&new Set(l).size===l.length&&l.every(u=>i.includes(u)):!1:l===void 0&&o===null}var Dk=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],x0="/risk-inspection-dashboard/cross",Ak=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:x0,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],mu="/exhaust-valve-map",sf=Ak.map(r=>r.path),mg=new Set([...sf,mu]);function uf(r){return Array.isArray(r)&&r.length<=mg.size&&r.every(o=>typeof o=="string"&&mg.has(o))&&new Set(r).size===r.length}function Bk(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var Nk="/purchase-inventory-management";function _k(r){return r==="/purchase-inventory-management/apply/new"}var jk=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),gg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),Rk="/monthly-schedule",E0=[Rk,"/today-operations-panorama",x0],Ok="/construction-management",ml="/contract-management",vg="/inventory-management",bg="/operations-tools-management";function C0(r,o){let l=Bk(o);if(l===mu||l.startsWith(mu+"/"))return!1;if(r==="site_member")return E0.some(d=>l===d||l.startsWith(`${d}/`))||C0("guest",o);if(r==="admin")return!0;if(r==="guest"&&l.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>l===d||l.startsWith(`${d}/`))||l==="/system-configuration"||l.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return gg.has(l)||[...jk].some(d=>l===d||l.startsWith(`${d}/`));if(l===Ok)return r!=="guest";let i=gg.has(l),u=l===Nk||_k(l);return r==="editor"?!(l===ml||l.startsWith(`${ml}/`)):r==="inventory_admin"?i||l===vg||l===bg:r==="building_admin"?i||l===vg||l===bg||l==="/equipment-ledger-management"||l==="/equipment-lifecycle-dashboard"||u||l==="/training-certification-management"||l==="/risk-inspection-dashboard"||l==="/quality-assessment"||l==="/monthly-alarm-overview":r==="purchase_admin"?i||u||l===ml||l.startsWith(`${ml}/`):r==="purchase_applicant"?i||u:r==="duty_editor"?i:r==="supply_chain_admin"?i||u||l===ml||l.startsWith(`${ml}/`):i}function F0(r,o){return r==="site_member"&&(o==null?void 0:o.site_member)===void 0?[...new Set([...F0("guest",o),...E0])]:r==="admin"?[...sf]:((o==null?void 0:o[r])??sf.filter(l=>C0(r,l))).filter(l=>l!==mu)}var gl=["read","export","refresh"],Jr=["read","create","update","delete","export","refresh"],kf=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:Jr},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[...Jr,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[...Jr,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[...Jr,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:gl},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...gl,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:gl},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:gl},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:gl},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[...Jr,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[...Jr,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[...Jr,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:gl},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[...Jr,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:Jr},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:Jr},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:Jr},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[...Jr,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function Ua(r){return kf.find(o=>o.id===r)}function cf(r,o){return r===null||Array.isArray(r)&&r.length>0&&r.length<=o.length&&r.every(l=>typeof l=="string"&&o.includes(l))&&new Set(r).size===r.length}function Su(r){if(!Array.isArray(r)||r.length>100)return!1;let o=new Set;return r.every(l=>{if(!l||typeof l!="object"||Array.isArray(l)||Object.keys(l).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof l.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(l.id)||o.has(l.id)||!["allow","deny"].includes(l.effect))return!1;o.add(l.id);let i=kf.find(u=>u.id===l.module);return!!i&&Array.isArray(l.actions)&&l.actions.length>0&&l.actions.length<=i.actions.length&&l.actions.every(u=>typeof u=="string"&&i.actions.includes(u))&&new Set(l.actions).size===l.actions.length&&cf(l.buildings,Fu)&&cf(l.specialties,Oi)&&(i.scoped||l.buildings===null&&l.specialties===null)})}function qa(r){let o=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(l=>typeof l=="string"?l.trim().replace(/^([abcdeh])楼$/i,(i,u)=>`${u.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return o.length&&o.every(l=>Fu.includes(l))?[...new Set(o)]:[]}function xo(r){let o=A0(r),l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return o.length&&o.length===l.length?o:[]}function Cl(r,o){if(r.module!==o.module||!r.actions.includes(o.action))return!1;let l=qa(o.building),i=xo(o.specialty),u=r.id==="lighthouse-stocktake-manage"&&r.module==="stocktake"&&r.effect==="allow"&&typeof o.specialty=="string"&&!o.specialty.trim();return(r.buildings===null||l.length>0&&l.every(d=>r.buildings.includes(d)))&&(r.specialties===null||u||i.length>0&&i.every(d=>r.specialties.includes(d)))}function wf(r,o){if(r.effect!=="deny"||r.module!==o.module||!r.actions.includes(o.action))return!1;let l=qa(o.building),i=xo(o.specialty);return(r.buildings===null||!l.length||l.some(u=>r.buildings.includes(u)))&&(r.specialties===null||!i.length||i.some(u=>r.specialties.includes(u)))}function Ni(r,o){if(r.role==="admin")return!0;if(o.module==="file_publication_table")return!1;if(o.module==="file_publication")return o.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(o.module==="organization_profile")return r.role==="editor";if(o.module==="personnel_time_insights")return!1;if(o.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(o.module==="change_requests")return o.action==="create"&&r.role!=="site_member";if(o.module==="personality"&&o.action==="create")return r.role!=="site_member";if(o.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(o.module==="change_management"&&o.action==="delete")return["editor","duty_editor"].includes(r.role);if(o.module==="personnel_schedule")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="non_duty_schedule")return r.role==="editor"||o.action==="read"&&r.role==="site_member";if(o.module==="schedule_diagnostics")return r.role==="editor";if(o.module==="attendance")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="schedule_assignments"&&o.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let l=Ua(o.module);if(!l)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(o.module))return o.action==="read"?F0(r.role).includes(l.page):o.action==="create"&&["leave_requests","overtime_requests"].includes(o.module)?!0:o.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&o.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(o.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!l.scoped)return!0;let u=xo(o.specialty);if(!u.length||!u.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=qa(o.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let i=["purchase","inventory","stocktake","contracts","tools"].includes(o.module);if(r.role==="editor")return o.module!=="contracts"&&(o.module==="purchase"&&o.action==="delete"||!["delete","approve","order"].includes(o.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return i;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(o.action))return!1;let u=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=qa(o.building);return u.includes(o.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function zk(r,o){return xf(r,o,!1)}function Pk(r){let o=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),l=(o.personalRules===void 0||Su(o.personalRules))&&(!o.effectiveAuthorization||Ef(o.effectiveAuthorization,o.role==="admin"));return i=>l?xf(o,i,!0):{allowed:!1,source:"none"}}function xf(r,o,l){let i=kf.find(g=>g.id===o.module);if(!i||!i.actions.includes(o.action)||!l&&r.personalRules!==void 0&&!Su(r.personalRules))return{allowed:!1,source:"none"};if(o.module==="inventory"&&o.action==="borrow"){let g=r.effectiveAuthorization;if(g&&!l&&!Ef(g,r.role==="admin"))return{allowed:!1,source:"none"};let v=(g?[...g.overrides.rules,...g.baseline.rules,...(g.baseline.grantSnapshots||[]).flatMap(B=>[...B.baseline.rules,...B.overrides.rules,...(B.overrideLayers||[]).flatMap($=>$.rules)])]:r.personalRules||[]).filter(B=>B.module==="inventory"&&B.actions.includes("borrow")),y=qa(o.building),k=xo(o.specialty);if(v.length&&y.length&&k.length&&y.length*k.length>1){let B=y.flatMap($=>k.map(F=>xf(r,{...o,building:$,specialty:F},!0)));return B.find($=>!$.allowed)||B[0]}v.some(B=>Cl(B,o)||wf(B,o))||(o={...o,action:"create"})}if(r.effectiveAuthorization)return Tk(r,o,l);let u=r.personalRules||[],d=u.filter(g=>Cl(g,o)),f=qa(o.building),h=xo(o.specialty);if(i.scoped&&u.some(g=>g.module===o.module&&g.actions.includes(o.action)&&(g.buildings!==null&&!f.length||g.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let b=i.scoped&&f.length&&h.length?f.flatMap(g=>h.map(v=>({...o,building:g,specialty:v}))):[o];return b.some(g=>u.some(v=>v.effect==="deny"&&Cl(v,g)))?{allowed:!1,source:"deny"}:b.every(g=>Ni(r,g)||u.some(v=>v.effect==="allow"&&Cl(v,g)))?{allowed:!0,source:d.some(g=>g.effect==="allow")||!Ni(r,o)?"allow":"role"}:{allowed:!1,source:"none"}}function Tk(r,o,l=!1){let i=r.effectiveAuthorization,u=Ua(o.module);if(!l&&!Ef(i,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=qa(o.building),f=xo(o.specialty),h=i.baseline.grantSnapshots||[],b=(u.scoped&&d.length&&f.length?d.flatMap(g=>f.map(v=>({...o,building:g,specialty:v}))):[o]).map(g=>{let v=kg(i.overrides,g,r,i.baseline);if(v)return v;let y=[wg(i.baseline,r,g),...h.map(k=>{let B={...r,purchaseBuilding:k.scope.building,buildings:k.scope.buildings,specialties:k.scope.specialties};for(let $ of[...k.overrideLayers||[]].reverse().concat([k.overrides])){let F=kg($,g,B,k.baseline);if(F)return F}return wg(k.baseline,B,g)})];return y.find(k=>k.allowed)||y.find(k=>k.source==="deny")||{allowed:!1,source:"none"}});return b.some(g=>!g.allowed)?{allowed:!1,source:b.some(g=>g.source==="deny")?"deny":"none"}:{allowed:!0,source:b.some(g=>g.source==="allow")?"allow":"role"}}function yg(r,o){return!!r&&Su(r.rules)&&uf(r.pages)&&(r.nativeRole===null||Dk.includes(r.nativeRole))&&(o||r.nativeRole!=="admin")}function Md(r){return!!r&&Su(r.rules)&&uf(r.allowPages)&&uf(r.denyPages)}function Ef(r,o=!1){if(!r||!["follow","independent"].includes(r.mode)||!yg(r.baseline,o)||!Md(r.overrides))return!1;let l=r.baseline.grantSnapshots;return l===void 0||Array.isArray(l)&&l.length<=8&&l.every(i=>{var u;return!!i&&yg(i.baseline,o)&&!("grantSnapshots"in i.baseline)&&Md(i.overrides)&&(i.overrideLayers===void 0||Array.isArray(i.overrideLayers)&&i.overrideLayers.length<=8&&i.overrideLayers.every(Md))&&!!i.scope&&Sk(i.baseline.nativeRole||"guest",i.scope.building,i.scope.buildings)&&(i.scope.specialties===void 0||cf(i.scope.specialties,Oi))&&(!["professional_admin","professional_engineer"].includes(i.baseline.nativeRole||"")||!!((u=i.scope.specialties)!=null&&u.length))})}function S0(r,o,l){let i=Ua(l.module);return l.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(l.module)?r.nativeRole!==null&&Ni({...o,role:r.nativeRole},l):!i.scoped||l.module==="exhaust_valves"?!0:r.nativeRole===null?!1:D0(r,o,l)}function D0(r,o,l){if(r.nativeRole===null||!Ua(l.module).scoped)return!0;let i=o.buildings||(o.purchaseBuilding?[o.purchaseBuilding]:[]),u=qa(l.building),d=xo(l.specialty);return(!w0(r.nativeRole)||u.length>0&&u.every(f=>i.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=o.specialties)==null?void 0:h.includes(f)}))}function kg(r,o,l,i){let u=Ua(o.module).page,d=r.rules.filter(f=>Cl(f,o));if(r.denyPages.includes(u)||r.rules.some(f=>wf(f,o)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(o.action==="read"&&r.allowPages.includes(u)&&S0(i,l,o))return{allowed:!0,source:"allow"}}function wg(r,o,l){let i=r.rules.filter(d=>Cl(d,l));if(r.rules.some(d=>wf(d,l)))return{allowed:!1,source:"deny"};if(i.some(d=>d.effect==="allow")&&D0(r,o,l))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(l.module)){let d=r.nativeRole!==null&&Ni({...o,role:r.nativeRole},l);return{allowed:d,source:d?"role":"none"}}let u=l.action==="read"?r.pages.includes(Ua(l.module).page)&&S0(r,o,l):r.nativeRole!==null&&Ni({...o,role:r.nativeRole},l);return{allowed:u,source:u?"role":"none"}}function Lk(r,o){return Ik(Pk(r),o)}function Ik(r,o){return Ua(o.module)?Ua(o.module).scoped?Fu.some(l=>Oi.some(i=>r({...o,building:l,specialty:i}).allowed)):r(o).allowed:!1}var Oi=["电气","暖通","弱电","消防","EHS","土建"];function A0(r){let o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],l=i=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[i]||i;return Oi.filter(i=>o.some(u=>typeof u=="string"&&l(u.trim().toUpperCase())===i))}function Mk(r,o,l){if(o==="all")return!0;let i=!(r!=null&&r.trim());if(o==="unassigned")return i;let u=A0(r);return o==="own"?i||u.some(d=>l.includes(d)):u.some(d=>d===o)}function Bi(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function gu(r,o){var u,d;if(!((u=o==null?void 0:o.photos)!=null&&u.length)||o.inventory.recordId!==r.inventory.recordId||o.inventory.building!==r.inventory.building||o.inventory.specialty!==r.inventory.specialty)return r;let l=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),i=o.photos.filter(f=>!l.has(f.id));return i.length?{...r,photos:[...r.photos||[],...i]}:r}function xg(r,o){if(!r||!o||Bi(r)!==Bi(o))return r;let l=new Map(o.lines.map(d=>[d.inventory.recordId,d])),i=o.version>r.version&&o.lines.length===r.lines.length&&r.lines.every(d=>{let f=l.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty}),u=r.lines.map(d=>{let f=l.get(d.inventory.recordId);return f&&i&&f.version>=d.version?gu(f,d):gu(d,f)});return{...i?o:r,browseLines:r.browseLines,browseStatus:r.browseStatus,lines:u}}function $k(r,o,l){let i=new Set(l.map(d=>d.recordId)),u=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return o.filter(d=>u.has(d)&&!i.has(d))}var Cf=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function Uk(r){let o=new Map;for(let l of r){let i=o.get(l.error)||[];i.push(l.building),o.set(l.error,i)}return[...o].map(([l,i])=>`${i.join("、")}：${l}`).join("；")}function Eg(r,o){let[l,i]=r.split("-").map(Number);return new Date(Date.UTC(l,i-1+o,1)).toISOString().slice(0,7)}function B0(r,o=Cf()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=o?r:o}function qk(r){return Ck(r)}var Vk=new Intl.Collator("zh-CN",{numeric:!0});function Wk(r){let o=new Map;for(let i of r){let u=qk(i.inventory.location),d=o.get(u)||[];d.push(i),o.set(u,d)}let l=Vk.compare;return[...o].sort(([i],[u])=>l(i,u)).map(([i,u])=>({name:i,total:u.length,confirmed:u.filter(d=>d.status==="confirmed").length,lines:u.sort((d,f)=>l(d.inventory.location,f.inventory.location)||l(d.inventory.sku,f.inventory.sku)||l(d.inventory.recordId,f.inventory.recordId))}))}function Hk(r,o,l){let i=0,u=(o-1)*l,d=u+l;return r.flatMap(f=>{let h=Math.max(0,u-i),b=Math.min(f.lines.length,d-i);return i+=f.lines.length,b>h?[{...f,lines:f.lines.slice(h,b)}]:[]})}function N0(r,o){var l,i,u,d;return o.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((l=o.person)==null?void 0:l.recordId)!==((i=r.confirmer)==null?void 0:i.recordId)||((u=o.person)==null?void 0:u.openId)!==((d=r.confirmer)==null?void 0:d.openId)||o.note!==r.note}function df(r,o){return o.quantityUnit===void 0?!!r.quantityReviewRequired:o.quantityUnit!==r.inventory.unit}function Qk(r,o){return r.lines.filter(l=>l.status==="draft").map(l=>{let i=o.get(`${r.scope||"review"}:${r.month}:${r.building}:${l.inventory.recordId}`);if(i&&!df(l,i)&&i.baseVersion!==void 0&&i.baseVersion!==l.version)throw new Error(`${l.inventory.name}：草稿版本已变化，请先核对该条记录`);let u=i&&!df(l,i)?_0(i.quantity)??l.actualQuantity:l.actualQuantity,d=(i==null?void 0:i.note)??l.note;if(u!==null&&Math.abs(u-l.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${l.inventory.name}：请填写差异说明`);return{recordId:l.inventory.recordId,expectedVersion:l.version,expectedBookQuantity:l.inventory.quantity,actualQuantity:u,confirmer:i?i.person:l.confirmer,note:d}})}function _0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function j0(r){return r.actualQuantity!==null&&Math.abs(r.actualQuantity-r.inventory.quantity)>1e-6}function Kk(r,o,l){let i=l.normalize("NFKC").toLowerCase().trim().split(/\s+/).filter(Boolean);return r.filter(u=>{var h,b;if(o==="pending"&&u.status!=="draft"||o==="confirmed"&&u.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(o)){if(u.status!=="confirmed"||u.actualQuantity===null)return!1;let g=u.actualQuantity-u.inventory.quantity;if(o==="surplus"&&g<=1e-6||o==="shortage"&&g>=-1e-6||o==="matched"&&Math.abs(g)>1e-6)return!1}if(o==="difference"&&!j0(u))return!1;if(!i.length)return!0;let d=u.inventory,f=[d.name,d.sku,d.location,d.specification,d.brand,d.specialty,(h=u.confirmer)==null?void 0:h.name,(b=u.confirmer)==null?void 0:b.employeeNo].join(" ").normalize("NFKC").toLowerCase();return i.every(g=>f.includes(g))})}function nr(r){var u,d,f,h,b;let o=r||{},l=(d=(u=o.response)==null?void 0:u.data)==null?void 0:d.message;if(typeof l=="string")return l;if(Array.isArray(l))return l.join("；");let i=(h=(f=o.response)==null?void 0:f.data)==null?void 0:h.detail;return typeof i=="string"&&i!=="Bad Request"?i:((b=o.response)==null?void 0:b.status)===400?"盘点请求格式未被接收，请刷新清单后重试":["ECONNABORTED","ETIMEDOUT"].includes(o.code||"")||o.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":o.message||"未能确认保存结果，请保留草稿并重试"}var Xk=En(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.portal"),i=Symbol.for("react.fragment"),u=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),b=Symbol.for("react.forward_ref"),g=Symbol.for("react.suspense"),v=Symbol.for("react.memo"),y=Symbol.for("react.lazy"),k=Symbol.for("react.activity"),B=Symbol.iterator;function $(w){return w===null||typeof w!="object"?null:(w=B&&w[B]||w["@@iterator"],typeof w=="function"?w:null)}var F={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},P=Object.assign,A={};function O(w,T,J){this.props=w,this.context=T,this.refs=A,this.updater=J||F}O.prototype.isReactComponent={},O.prototype.setState=function(w,T){if(typeof w!="object"&&typeof w!="function"&&w!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,w,T,"setState")},O.prototype.forceUpdate=function(w){this.updater.enqueueForceUpdate(this,w,"forceUpdate")};function Q(){}Q.prototype=O.prototype;function U(w,T,J){this.props=w,this.context=T,this.refs=A,this.updater=J||F}var E=U.prototype=new Q;E.constructor=U,P(E,O.prototype),E.isPureReactComponent=!0;var ie=Array.isArray;function le(){}var X={H:null,A:null,T:null,S:null},Ce=Object.prototype.hasOwnProperty;function Le(w,T,J){var Z=J.ref;return{$$typeof:o,type:w,key:T,ref:Z!==void 0?Z:null,props:J}}function ve(w,T){return Le(w.type,T,w.props)}function ue(w){return typeof w=="object"&&w!==null&&w.$$typeof===o}function Y(w){var T={"=":"=0",":":"=2"};return"$"+w.replace(/[=:]/g,function(J){return T[J]})}var he=/\/+/g;function Ee(w,T){return typeof w=="object"&&w!==null&&w.key!=null?Y(""+w.key):T.toString(36)}function W(w){switch(w.status){case"fulfilled":return w.value;case"rejected":throw w.reason;default:switch(typeof w.status=="string"?w.then(le,le):(w.status="pending",w.then(function(T){w.status==="pending"&&(w.status="fulfilled",w.value=T)},function(T){w.status==="pending"&&(w.status="rejected",w.reason=T)})),w.status){case"fulfilled":return w.value;case"rejected":throw w.reason}}throw w}function V(w,T,J,Z,ee){var te=typeof w;(te==="undefined"||te==="boolean")&&(w=null);var xe=!1;if(w===null)xe=!0;else switch(te){case"bigint":case"string":case"number":xe=!0;break;case"object":switch(w.$$typeof){case o:case l:xe=!0;break;case y:return xe=w._init,V(xe(w._payload),T,J,Z,ee)}}if(xe)return ee=ee(w),xe=Z===""?"."+Ee(w,0):Z,ie(ee)?(J="",xe!=null&&(J=xe.replace(he,"$&/")+"/"),V(ee,T,J,"",function(pt){return pt})):ee!=null&&(ue(ee)&&(ee=ve(ee,J+(ee.key==null||w&&w.key===ee.key?"":(""+ee.key).replace(he,"$&/")+"/")+xe)),T.push(ee)),1;xe=0;var Xe=Z===""?".":Z+":";if(ie(w))for(var Te=0;Te<w.length;Te++)Z=w[Te],te=Xe+Ee(Z,Te),xe+=V(Z,T,J,te,ee);else if(Te=$(w),typeof Te=="function")for(w=Te.call(w),Te=0;!(Z=w.next()).done;)Z=Z.value,te=Xe+Ee(Z,Te++),xe+=V(Z,T,J,te,ee);else if(te==="object"){if(typeof w.then=="function")return V(W(w),T,J,Z,ee);throw T=String(w),Error("Objects are not valid as a React child (found: "+(T==="[object Object]"?"object with keys {"+Object.keys(w).join(", ")+"}":T)+"). If you meant to render a collection of children, use an array instead.")}return xe}function I(w,T,J){if(w==null)return w;var Z=[],ee=0;return V(w,Z,"","",function(te){return T.call(J,te,ee++)}),Z}function ye(w){if(w._status===-1){var T=w._result;T=T(),T.then(function(J){(w._status===0||w._status===-1)&&(w._status=1,w._result=J)},function(J){(w._status===0||w._status===-1)&&(w._status=2,w._result=J)}),w._status===-1&&(w._status=0,w._result=T)}if(w._status===1)return w._result.default;throw w._result}var ke=typeof reportError=="function"?reportError:function(w){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var T=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof w=="object"&&w!==null&&typeof w.message=="string"?String(w.message):String(w),error:w});if(!window.dispatchEvent(T))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",w);return}console.error(w)},ae={map:I,forEach:function(w,T,J){I(w,function(){T.apply(this,arguments)},J)},count:function(w){var T=0;return I(w,function(){T++}),T},toArray:function(w){return I(w,function(T){return T})||[]},only:function(w){if(!ue(w))throw Error("React.Children.only expected to receive a single React element child.");return w}};r.Activity=k,r.Children=ae,r.Component=O,r.Fragment=i,r.Profiler=d,r.PureComponent=U,r.StrictMode=u,r.Suspense=g,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=X,r.__COMPILER_RUNTIME={__proto__:null,c:function(w){return X.H.useMemoCache(w)}},r.cache=function(w){return function(){return w.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(w,T,J){if(w==null)throw Error("The argument must be a React element, but you passed "+w+".");var Z=P({},w.props),ee=w.key;if(T!=null)for(te in T.key!==void 0&&(ee=""+T.key),T)!Ce.call(T,te)||te==="key"||te==="__self"||te==="__source"||te==="ref"&&T.ref===void 0||(Z[te]=T[te]);var te=arguments.length-2;if(te===1)Z.children=J;else if(1<te){for(var xe=Array(te),Xe=0;Xe<te;Xe++)xe[Xe]=arguments[Xe+2];Z.children=xe}return Le(w.type,ee,Z)},r.createContext=function(w){return w={$$typeof:h,_currentValue:w,_currentValue2:w,_threadCount:0,Provider:null,Consumer:null},w.Provider=w,w.Consumer={$$typeof:f,_context:w},w},r.createElement=function(w,T,J){var Z,ee={},te=null;if(T!=null)for(Z in T.key!==void 0&&(te=""+T.key),T)Ce.call(T,Z)&&Z!=="key"&&Z!=="__self"&&Z!=="__source"&&(ee[Z]=T[Z]);var xe=arguments.length-2;if(xe===1)ee.children=J;else if(1<xe){for(var Xe=Array(xe),Te=0;Te<xe;Te++)Xe[Te]=arguments[Te+2];ee.children=Xe}if(w&&w.defaultProps)for(Z in xe=w.defaultProps,xe)ee[Z]===void 0&&(ee[Z]=xe[Z]);return Le(w,te,ee)},r.createRef=function(){return{current:null}},r.forwardRef=function(w){return{$$typeof:b,render:w}},r.isValidElement=ue,r.lazy=function(w){return{$$typeof:y,_payload:{_status:-1,_result:w},_init:ye}},r.memo=function(w,T){return{$$typeof:v,type:w,compare:T===void 0?null:T}},r.startTransition=function(w){var T=X.T,J={};X.T=J;try{var Z=w(),ee=X.S;ee!==null&&ee(J,Z),typeof Z=="object"&&Z!==null&&typeof Z.then=="function"&&Z.then(le,ke)}catch(te){ke(te)}finally{T!==null&&J.types!==null&&(T.types=J.types),X.T=T}},r.unstable_useCacheRefresh=function(){return X.H.useCacheRefresh()},r.use=function(w){return X.H.use(w)},r.useActionState=function(w,T,J){return X.H.useActionState(w,T,J)},r.useCallback=function(w,T){return X.H.useCallback(w,T)},r.useContext=function(w){return X.H.useContext(w)},r.useDebugValue=function(){},r.useDeferredValue=function(w,T){return X.H.useDeferredValue(w,T)},r.useEffect=function(w,T){return X.H.useEffect(w,T)},r.useEffectEvent=function(w){return X.H.useEffectEvent(w)},r.useId=function(){return X.H.useId()},r.useImperativeHandle=function(w,T,J){return X.H.useImperativeHandle(w,T,J)},r.useInsertionEffect=function(w,T){return X.H.useInsertionEffect(w,T)},r.useLayoutEffect=function(w,T){return X.H.useLayoutEffect(w,T)},r.useMemo=function(w,T){return X.H.useMemo(w,T)},r.useOptimistic=function(w,T){return X.H.useOptimistic(w,T)},r.useReducer=function(w,T,J){return X.H.useReducer(w,T,J)},r.useRef=function(w){return X.H.useRef(w)},r.useState=function(w){return X.H.useState(w)},r.useSyncExternalStore=function(w,T,J){return X.H.useSyncExternalStore(w,T,J)},r.useTransition=function(){return X.H.useTransition()},r.version="19.2.4"}),_e=En((r,o)=>{o.exports=Xk()}),Jk=En(r=>{function o(W,V){var I=W.length;W.push(V);e:for(;0<I;){var ye=I-1>>>1,ke=W[ye];if(0<u(ke,V))W[ye]=V,W[I]=ke,I=ye;else break e}}function l(W){return W.length===0?null:W[0]}function i(W){if(W.length===0)return null;var V=W[0],I=W.pop();if(I!==V){W[0]=I;e:for(var ye=0,ke=W.length,ae=ke>>>1;ye<ae;){var w=2*(ye+1)-1,T=W[w],J=w+1,Z=W[J];if(0>u(T,I))J<ke&&0>u(Z,T)?(W[ye]=Z,W[J]=I,ye=J):(W[ye]=T,W[w]=I,ye=w);else if(J<ke&&0>u(Z,I))W[ye]=Z,W[J]=I,ye=J;else break e}}return V}function u(W,V){var I=W.sortIndex-V.sortIndex;return I!==0?I:W.id-V.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,b=[],g=[],v=1,y=null,k=3,B=!1,$=!1,F=!1,P=!1,A=typeof setTimeout=="function"?setTimeout:null,O=typeof clearTimeout=="function"?clearTimeout:null,Q=typeof setImmediate<"u"?setImmediate:null;function U(W){for(var V=l(g);V!==null;){if(V.callback===null)i(g);else if(V.startTime<=W)i(g),V.sortIndex=V.expirationTime,o(b,V);else break;V=l(g)}}function E(W){if(F=!1,U(W),!$)if(l(b)!==null)$=!0,ie||(ie=!0,ue());else{var V=l(g);V!==null&&Ee(E,V.startTime-W)}}var ie=!1,le=-1,X=5,Ce=-1;function Le(){return P?!0:!(r.unstable_now()-Ce<X)}function ve(){if(P=!1,ie){var W=r.unstable_now();Ce=W;var V=!0;try{e:{$=!1,F&&(F=!1,O(le),le=-1),B=!0;var I=k;try{t:{for(U(W),y=l(b);y!==null&&!(y.expirationTime>W&&Le());){var ye=y.callback;if(typeof ye=="function"){y.callback=null,k=y.priorityLevel;var ke=ye(y.expirationTime<=W);if(W=r.unstable_now(),typeof ke=="function"){y.callback=ke,U(W),V=!0;break t}y===l(b)&&i(b),U(W)}else i(b);y=l(b)}if(y!==null)V=!0;else{var ae=l(g);ae!==null&&Ee(E,ae.startTime-W),V=!1}}break e}finally{y=null,k=I,B=!1}V=void 0}}finally{V?ue():ie=!1}}}var ue;typeof Q=="function"?ue=function(){Q(ve)}:typeof MessageChannel<"u"?(Y=new MessageChannel,he=Y.port2,Y.port1.onmessage=ve,ue=function(){he.postMessage(null)}):ue=function(){A(ve,0)};var Y,he;function Ee(W,V){le=A(function(){W(r.unstable_now())},V)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(W){W.callback=null},r.unstable_forceFrameRate=function(W){0>W||125<W?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):X=0<W?Math.floor(1e3/W):5},r.unstable_getCurrentPriorityLevel=function(){return k},r.unstable_next=function(W){switch(k){case 1:case 2:case 3:var V=3;break;default:V=k}var I=k;k=V;try{return W()}finally{k=I}},r.unstable_requestPaint=function(){P=!0},r.unstable_runWithPriority=function(W,V){switch(W){case 1:case 2:case 3:case 4:case 5:break;default:W=3}var I=k;k=W;try{return V()}finally{k=I}},r.unstable_scheduleCallback=function(W,V,I){var ye=r.unstable_now();switch(typeof I=="object"&&I!==null?(I=I.delay,I=typeof I=="number"&&0<I?ye+I:ye):I=ye,W){case 1:var ke=-1;break;case 2:ke=250;break;case 5:ke=1073741823;break;case 4:ke=1e4;break;default:ke=5e3}return ke=I+ke,W={id:v++,callback:V,priorityLevel:W,startTime:I,expirationTime:ke,sortIndex:-1},I>ye?(W.sortIndex=I,o(g,W),l(b)===null&&W===l(g)&&(F?(O(le),le=-1):F=!0,Ee(E,I-ye))):(W.sortIndex=ke,o(b,W),$||B||($=!0,ie||(ie=!0,ue()))),W},r.unstable_shouldYield=Le,r.unstable_wrapCallback=function(W){var V=k;return function(){var I=k;k=V;try{return W.apply(this,arguments)}finally{k=I}}}}),Yk=En((r,o)=>{o.exports=Jk()}),Gk=En(r=>{var o=_e();function l(g){var v="https://react.dev/errors/"+g;if(1<arguments.length){v+="?args[]="+encodeURIComponent(arguments[1]);for(var y=2;y<arguments.length;y++)v+="&args[]="+encodeURIComponent(arguments[y])}return"Minified React error #"+g+"; visit "+v+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function i(){}var u={d:{f:i,r:function(){throw Error(l(522))},D:i,C:i,L:i,m:i,X:i,S:i,M:i},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(g,v,y){var k=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:k==null?null:""+k,children:g,containerInfo:v,implementation:y}}var h=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function b(g,v){if(g==="font")return"";if(typeof v=="string")return v==="use-credentials"?v:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=u,r.createPortal=function(g,v){var y=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!v||v.nodeType!==1&&v.nodeType!==9&&v.nodeType!==11)throw Error(l(299));return f(g,v,null,y)},r.flushSync=function(g){var v=h.T,y=u.p;try{if(h.T=null,u.p=2,g)return g()}finally{h.T=v,u.p=y,u.d.f()}},r.preconnect=function(g,v){typeof g=="string"&&(v?(v=v.crossOrigin,v=typeof v=="string"?v==="use-credentials"?v:"":void 0):v=null,u.d.C(g,v))},r.prefetchDNS=function(g){typeof g=="string"&&u.d.D(g)},r.preinit=function(g,v){if(typeof g=="string"&&v&&typeof v.as=="string"){var y=v.as,k=b(y,v.crossOrigin),B=typeof v.integrity=="string"?v.integrity:void 0,$=typeof v.fetchPriority=="string"?v.fetchPriority:void 0;y==="style"?u.d.S(g,typeof v.precedence=="string"?v.precedence:void 0,{crossOrigin:k,integrity:B,fetchPriority:$}):y==="script"&&u.d.X(g,{crossOrigin:k,integrity:B,fetchPriority:$,nonce:typeof v.nonce=="string"?v.nonce:void 0})}},r.preinitModule=function(g,v){if(typeof g=="string")if(typeof v=="object"&&v!==null){if(v.as==null||v.as==="script"){var y=b(v.as,v.crossOrigin);u.d.M(g,{crossOrigin:y,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0})}}else v==null&&u.d.M(g)},r.preload=function(g,v){if(typeof g=="string"&&typeof v=="object"&&v!==null&&typeof v.as=="string"){var y=v.as,k=b(y,v.crossOrigin);u.d.L(g,y,{crossOrigin:k,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0,type:typeof v.type=="string"?v.type:void 0,fetchPriority:typeof v.fetchPriority=="string"?v.fetchPriority:void 0,referrerPolicy:typeof v.referrerPolicy=="string"?v.referrerPolicy:void 0,imageSrcSet:typeof v.imageSrcSet=="string"?v.imageSrcSet:void 0,imageSizes:typeof v.imageSizes=="string"?v.imageSizes:void 0,media:typeof v.media=="string"?v.media:void 0})}},r.preloadModule=function(g,v){if(typeof g=="string")if(v){var y=b(v.as,v.crossOrigin);u.d.m(g,{as:typeof v.as=="string"&&v.as!=="script"?v.as:void 0,crossOrigin:y,integrity:typeof v.integrity=="string"?v.integrity:void 0})}else u.d.m(g)},r.requestFormReset=function(g){u.d.r(g)},r.unstable_batchedUpdates=function(g,v){return g(v)},r.useFormState=function(g,v,y){return h.H.useFormState(g,v,y)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),Du=En((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Gk()}),Zk=En(r=>{var o=Yk(),l=_e(),i=Du();function u(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function g(e){if(f(e)!==e)throw Error(u(188))}function v(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(u(188));return t!==e?null:e}for(var n=e,a=t;;){var s=n.return;if(s===null)break;var c=s.alternate;if(c===null){if(a=s.return,a!==null){n=a;continue}break}if(s.child===c.child){for(c=s.child;c;){if(c===n)return g(s),e;if(c===a)return g(s),t;c=c.sibling}throw Error(u(188))}if(n.return!==a.return)n=s,a=c;else{for(var p=!1,m=s.child;m;){if(m===n){p=!0,n=s,a=c;break}if(m===a){p=!0,a=s,n=c;break}m=m.sibling}if(!p){for(m=c.child;m;){if(m===n){p=!0,n=c,a=s;break}if(m===a){p=!0,a=c,n=s;break}m=m.sibling}if(!p)throw Error(u(189))}}if(n.alternate!==a)throw Error(u(190))}if(n.tag!==3)throw Error(u(188));return n.stateNode.current===n?e:t}function y(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=y(e),t!==null)return t;e=e.sibling}return null}var k=Object.assign,B=Symbol.for("react.element"),$=Symbol.for("react.transitional.element"),F=Symbol.for("react.portal"),P=Symbol.for("react.fragment"),A=Symbol.for("react.strict_mode"),O=Symbol.for("react.profiler"),Q=Symbol.for("react.consumer"),U=Symbol.for("react.context"),E=Symbol.for("react.forward_ref"),ie=Symbol.for("react.suspense"),le=Symbol.for("react.suspense_list"),X=Symbol.for("react.memo"),Ce=Symbol.for("react.lazy"),Le=Symbol.for("react.activity"),ve=Symbol.for("react.memo_cache_sentinel"),ue=Symbol.iterator;function Y(e){return e===null||typeof e!="object"?null:(e=ue&&e[ue]||e["@@iterator"],typeof e=="function"?e:null)}var he=Symbol.for("react.client.reference");function Ee(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===he?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case P:return"Fragment";case O:return"Profiler";case A:return"StrictMode";case ie:return"Suspense";case le:return"SuspenseList";case Le:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case F:return"Portal";case U:return e.displayName||"Context";case Q:return(e._context.displayName||"Context")+".Consumer";case E:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case X:return t=e.displayName||null,t!==null?t:Ee(e.type)||"Memo";case Ce:t=e._payload,e=e._init;try{return Ee(e(t))}catch{}}return null}var W=Array.isArray,V=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,I=i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ye={pending:!1,data:null,method:null,action:null},ke=[],ae=-1;function w(e){return{current:e}}function T(e){0>ae||(e.current=ke[ae],ke[ae]=null,ae--)}function J(e,t){ae++,ke[ae]=e.current,e.current=t}var Z=w(null),ee=w(null),te=w(null),xe=w(null);function Xe(e,t){switch(J(te,t),J(ee,e),J(Z,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Lm(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Lm(t),e=Im(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}T(Z),J(Z,e)}function Te(){T(Z),T(ee),T(te)}function pt(e){e.memoizedState!==null&&J(xe,e);var t=Z.current,n=Im(t,e.type);t!==n&&(J(ee,e),J(Z,n))}function He(e){ee.current===e&&(T(Z),T(ee)),xe.current===e&&(T(xe),yi._currentValue=ye)}var gt,$t;function Ae(e){if(gt===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);gt=t&&t[1]||"",$t=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+gt+e+$t}var de=!1;function Be(e,t){if(!e||de)return"";de=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var K=function(){throw Error()};if(Object.defineProperty(K.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(K,[])}catch(L){var R=L}Reflect.construct(e,[],K)}else{try{K.call()}catch(L){R=L}e.call(K.prototype)}}else{try{throw Error()}catch(L){R=L}(K=e())&&typeof K.catch=="function"&&K.catch(function(){})}}catch(L){if(L&&R&&typeof L.stack=="string")return[L.stack,R.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var s=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");s&&s.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var c=a.DetermineComponentFrameRoot(),p=c[0],m=c[1];if(p&&m){var x=p.split(`
`),j=m.split(`
`);for(s=a=0;a<x.length&&!x[a].includes("DetermineComponentFrameRoot");)a++;for(;s<j.length&&!j[s].includes("DetermineComponentFrameRoot");)s++;if(a===x.length||s===j.length)for(a=x.length-1,s=j.length-1;1<=a&&0<=s&&x[a]!==j[s];)s--;for(;1<=a&&0<=s;a--,s--)if(x[a]!==j[s]){if(a!==1||s!==1)do if(a--,s--,0>s||x[a]!==j[s]){var q=`
`+x[a].replace(" at new "," at ");return e.displayName&&q.includes("<anonymous>")&&(q=q.replace("<anonymous>",e.displayName)),q}while(1<=a&&0<=s);break}}}finally{de=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?Ae(n):""}function ht(e,t){switch(e.tag){case 26:case 27:case 5:return Ae(e.type);case 16:return Ae("Lazy");case 13:return e.child!==t&&t!==null?Ae("Suspense Fallback"):Ae("Suspense");case 19:return Ae("SuspenseList");case 0:case 15:return Be(e.type,!1);case 11:return Be(e.type.render,!1);case 1:return Be(e.type,!0);case 31:return Ae("Activity");default:return""}}function Ie(e){try{var t="",n=null;do t+=ht(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var Oe=Object.prototype.hasOwnProperty,Je=o.unstable_scheduleCallback,Ue=o.unstable_cancelCallback,bt=o.unstable_shouldYield,Va=o.unstable_requestPaint,zt=o.unstable_now,aa=o.unstable_getCurrentPriorityLevel,Wa=o.unstable_ImmediatePriority,st=o.unstable_UserBlockingPriority,Sr=o.unstable_NormalPriority,$u=o.unstable_LowPriority,Bo=o.unstable_IdlePriority,Ha=o.log,Ii=o.unstable_setDisableYieldValue,dn=null,Pt=null;function Zr(e){if(typeof Ha=="function"&&Ii(e),Pt&&typeof Pt.setStrictMode=="function")try{Pt.setStrictMode(dn,e)}catch{}}var Yt=Math.clz32?Math.clz32:qu,Uu=Math.log,No=Math.LN2;function qu(e){return e>>>=0,e===0?32:31-(Uu(e)/No|0)|0}var oa=256,la=262144,Cn=4194304;function fn(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Fn(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var s=0,c=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var m=a&134217727;return m!==0?(a=m&~c,a!==0?s=fn(a):(p&=m,p!==0?s=fn(p):n||(n=m&~e,n!==0&&(s=fn(n))))):(m=a&~c,m!==0?s=fn(m):p!==0?s=fn(p):n||(n=a&~e,n!==0&&(s=fn(n)))),s===0?0:t!==0&&t!==s&&(t&c)===0&&(c=s&-s,n=t&-t,c>=n||c===32&&(n&4194048)!==0)?t:s}function Sn(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function _o(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Tt(){var e=Cn;return Cn<<=1,(Cn&62914560)===0&&(Cn=4194304),e}function ze(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function en(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function zl(e,t,n,a,s,c){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var m=e.entanglements,x=e.expirationTimes,j=e.hiddenUpdates;for(n=p&~n;0<n;){var q=31-Yt(n),K=1<<q;m[q]=0,x[q]=-1;var R=j[q];if(R!==null)for(j[q]=null,q=0;q<R.length;q++){var L=R[q];L!==null&&(L.lane&=-536870913)}n&=~K}a!==0&&Dr(e,a,0),c!==0&&s===0&&e.tag!==0&&(e.suspendedLanes|=c&~(p&~t))}function Dr(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-Yt(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function Pl(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-Yt(n),s=1<<a;s&t|e[a]&t&&(e[a]|=t),n&=~s}}function Dn(e,t){var n=t&-t;return n=(n&42)!==0?1:An(n),(n&(e.suspendedLanes|t))!==0?0:n}function An(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Dt(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function pn(){var e=I.p;return e!==0?e:(e=window.event,e===void 0?32:sg(e.type))}function Qa(e,t){var n=I.p;try{return I.p=e,t()}finally{I.p=n}}var Ut=Math.random().toString(36).slice(2),At="__reactFiber$"+Ut,wt="__reactProps$"+Ut,pr="__reactContainer$"+Ut,hn="__reactEvents$"+Ut,tn="__reactListeners$"+Ut,ia="__reactHandles$"+Ut,Mi="__reactResources$"+Ut,mn="__reactMarker$"+Ut;function gn(e){delete e[At],delete e[wt],delete e[hn],delete e[tn],delete e[ia]}function Bn(e){var t=e[At];if(t)return t;for(var n=e.parentNode;n;){if(t=n[pr]||n[At]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=Hm(e);e!==null;){if(n=e[At])return n;e=Hm(e)}return t}e=n,n=e.parentNode}return null}function Ar(e){if(e=e[At]||e[pr]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function De(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(u(33))}function sa(e){var t=e[Mi];return t||(t=e[Mi]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function xt(e){e[mn]=!0}var ua=new Set,vn={};function Ir(e,t){Ze(e,t),Ze(e+"Capture",t)}function Ze(e,t){for(vn[e]=t,e=0;e<t.length;e++)ua.add(t[e])}var Br=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),$i={},Ka={};function Gt(e){return Oe.call(Ka,e)?!0:Oe.call($i,e)?!1:Br.test(e)?Ka[e]=!0:($i[e]=!0,!1)}function Mr(e,t,n){if(Gt(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function Xa(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function rn(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function hr(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function Ui(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function qi(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var s=a.get,c=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return s.call(this)},set:function(p){n=""+p,c.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function Nn(e){if(!e._valueTracker){var t=Ui(e)?"checked":"value";e._valueTracker=qi(e,t,""+e[t])}}function ca(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=Ui(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function qt(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var Tl=/[\n"\\]/g;function mr(e){return e.replace(Tl,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function $r(e,t,n,a,s,c,p,m){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+hr(t)):e.value!==""+hr(t)&&(e.value=""+hr(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?jo(e,p,hr(t)):n!=null?jo(e,p,hr(n)):a!=null&&e.removeAttribute("value"),s==null&&c!=null&&(e.defaultChecked=!!c),s!=null&&(e.checked=s&&typeof s!="function"&&typeof s!="symbol"),m!=null&&typeof m!="function"&&typeof m!="symbol"&&typeof m!="boolean"?e.name=""+hr(m):e.removeAttribute("name")}function _n(e,t,n,a,s,c,p,m){if(c!=null&&typeof c!="function"&&typeof c!="symbol"&&typeof c!="boolean"&&(e.type=c),t!=null||n!=null){if(!(c!=="submit"&&c!=="reset"||t!=null)){Nn(e);return}n=n!=null?""+hr(n):"",t=t!=null?""+hr(t):n,m||t===e.value||(e.value=t),e.defaultValue=t}a=a??s,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=m?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),Nn(e)}function jo(e,t,n){t==="number"&&qt(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function Ur(e,t,n,a){if(e=e.options,t){t={};for(var s=0;s<n.length;s++)t["$"+n[s]]=!0;for(n=0;n<e.length;n++)s=t.hasOwnProperty("$"+e[n].value),e[n].selected!==s&&(e[n].selected=s),s&&a&&(e[n].defaultSelected=!0)}else{for(n=""+hr(n),t=null,s=0;s<e.length;s++){if(e[s].value===n){e[s].selected=!0,a&&(e[s].defaultSelected=!0);return}t!==null||e[s].disabled||(t=e[s])}t!==null&&(t.selected=!0)}}function Vi(e,t,n){if(t!=null&&(t=""+hr(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+hr(n):""}function Ro(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(u(92));if(W(a)){if(1<a.length)throw Error(u(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=hr(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),Nn(e)}function gr(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var Wi=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Hi(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||Wi.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function Qi(e,t,n){if(t!=null&&typeof t!="object")throw Error(u(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var s in t)a=t[s],t.hasOwnProperty(s)&&n[s]!==a&&Hi(e,s,a)}else for(var c in t)t.hasOwnProperty(c)&&Hi(e,c,t[c])}function Oo(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var Vu=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),Wu=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function zo(e){return Wu.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function nn(){}var Ja=null;function Po(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var da=null,fa=null;function Et(e){var t=Ar(e);if(t&&(e=t.stateNode)){var n=e[wt]||null;e:switch(e=t.stateNode,t.type){case"input":if($r(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+mr(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var s=a[wt]||null;if(!s)throw Error(u(90));$r(a,s.value,s.defaultValue,s.defaultValue,s.checked,s.defaultChecked,s.type,s.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&ca(a)}break e;case"textarea":Vi(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&Ur(e,!!n.multiple,t,!1)}}}var To=!1;function Ll(e,t,n){if(To)return e(t,n);To=!0;try{var a=e(t);return a}finally{if(To=!1,(da!==null||fa!==null)&&(Ns(),da&&(t=da,e=fa,fa=da=null,Et(t),e)))for(t=0;t<e.length;t++)Et(e[t])}}function Ya(e,t){var n=e.stateNode;if(n===null)return null;var a=n[wt]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(u(231,t,typeof n));return n}var lr=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),jn=!1;if(lr)try{Rn={},Object.defineProperty(Rn,"passive",{get:function(){jn=!0}}),window.addEventListener("test",Rn,Rn),window.removeEventListener("test",Rn,Rn)}catch{jn=!1}var Rn,an=null,Lo=null,Ga=null;function Il(){if(Ga)return Ga;var e,t=Lo,n=t.length,a,s="value"in an?an.value:an.textContent,c=s.length;for(e=0;e<n&&t[e]===s[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===s[c-a];a++);return Ga=s.slice(e,1<a?1-a:void 0)}function Za(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function eo(){return!0}function C(){return!1}function M(e){function t(n,a,s,c,p){this._reactName=n,this._targetInst=s,this.type=a,this.nativeEvent=c,this.target=p,this.currentTarget=null;for(var m in e)e.hasOwnProperty(m)&&(n=e[m],this[m]=n?n(c):c[m]);return this.isDefaultPrevented=(c.defaultPrevented!=null?c.defaultPrevented:c.returnValue===!1)?eo:C,this.isPropagationStopped=C,this}return k(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=eo)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=eo)},persist:function(){},isPersistent:eo}),t}var G={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},ne=M(G),re=k({},G,{view:0,detail:0}),be=M(re),it,Bt,Zt,er=k({},re,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Qu,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Zt&&(Zt&&e.type==="mousemove"?(it=e.screenX-Zt.screenX,Bt=e.screenY-Zt.screenY):Bt=it=0,Zt=e),it)},movementY:function(e){return"movementY"in e?e.movementY:Bt}}),Io=M(er),gb=k({},er,{dataTransfer:0}),vb=M(gb),bb=k({},re,{relatedTarget:0}),Hu=M(bb),yb=k({},G,{animationName:0,elapsedTime:0,pseudoElement:0}),kb=M(yb),wb=k({},G,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),xb=M(wb),Eb=k({},G,{data:0}),$f=M(Eb),Cb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},Fb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Sb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Db(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Sb[e])?!!t[e]:!1}function Qu(){return Db}var Ab=k({},re,{key:function(e){if(e.key){var t=Cb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=Za(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?Fb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Qu,charCode:function(e){return e.type==="keypress"?Za(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?Za(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Bb=M(Ab),Nb=k({},er,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Uf=M(Nb),_b=k({},re,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Qu}),jb=M(_b),Rb=k({},G,{propertyName:0,elapsedTime:0,pseudoElement:0}),Ob=M(Rb),zb=k({},er,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),Pb=M(zb),Tb=k({},G,{newState:0,oldState:0}),Lb=M(Tb),Ib=[9,13,27,32],Ku=lr&&"CompositionEvent"in window,Ml=null;lr&&"documentMode"in document&&(Ml=document.documentMode);var Mb=lr&&"TextEvent"in window&&!Ml,qf=lr&&(!Ku||Ml&&8<Ml&&11>=Ml),Vf=" ",Wf=!1;function Hf(e,t){switch(e){case"keyup":return Ib.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Qf(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var Mo=!1;function $b(e,t){switch(e){case"compositionend":return Qf(t);case"keypress":return t.which!==32?null:(Wf=!0,Vf);case"textInput":return e=t.data,e===Vf&&Wf?null:e;default:return null}}function Ub(e,t){if(Mo)return e==="compositionend"||!Ku&&Hf(e,t)?(e=Il(),Ga=Lo=an=null,Mo=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return qf&&t.locale!=="ko"?null:t.data;default:return null}}var qb={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Kf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!qb[e.type]:t==="textarea"}function Xf(e,t,n,a){da?fa?fa.push(a):fa=[a]:da=a,t=Is(t,"onChange"),0<t.length&&(n=new ne("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var $l=null,Ul=null;function Vb(e){jm(e,0)}function Ki(e){var t=De(e);if(ca(t))return e}function Jf(e,t){if(e==="change")return t}var Yf=!1;lr&&(lr?(Xi="oninput"in document,Xi||(Ju=document.createElement("div"),Ju.setAttribute("oninput","return;"),Xi=typeof Ju.oninput=="function"),Xu=Xi):Xu=!1,Yf=Xu&&(!document.documentMode||9<document.documentMode));var Xu,Xi,Ju;function Gf(){$l&&($l.detachEvent("onpropertychange",Zf),Ul=$l=null)}function Zf(e){if(e.propertyName==="value"&&Ki(Ul)){var t=[];Xf(t,Ul,e,Po(e)),Ll(Vb,t)}}function Wb(e,t,n){e==="focusin"?(Gf(),$l=t,Ul=n,$l.attachEvent("onpropertychange",Zf)):e==="focusout"&&Gf()}function Hb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ki(Ul)}function Qb(e,t){if(e==="click")return Ki(t)}function Kb(e,t){if(e==="input"||e==="change")return Ki(t)}function Xb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var Nr=typeof Object.is=="function"?Object.is:Xb;function ql(e,t){if(Nr(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var s=n[a];if(!Oe.call(t,s)||!Nr(e[s],t[s]))return!1}return!0}function ep(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function tp(e,t){var n=ep(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=ep(n)}}function rp(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?rp(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function np(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=qt(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=qt(e.document)}return t}function Yu(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Jb=lr&&"documentMode"in document&&11>=document.documentMode,$o=null,Gu=null,Vl=null,Zu=!1;function ap(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;Zu||$o==null||$o!==qt(a)||(a=$o,"selectionStart"in a&&Yu(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),Vl&&ql(Vl,a)||(Vl=a,a=Is(Gu,"onSelect"),0<a.length&&(t=new ne("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=$o)))}function to(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var Uo={animationend:to("Animation","AnimationEnd"),animationiteration:to("Animation","AnimationIteration"),animationstart:to("Animation","AnimationStart"),transitionrun:to("Transition","TransitionRun"),transitionstart:to("Transition","TransitionStart"),transitioncancel:to("Transition","TransitionCancel"),transitionend:to("Transition","TransitionEnd")},ec={},op={};lr&&(op=document.createElement("div").style,"AnimationEvent"in window||(delete Uo.animationend.animation,delete Uo.animationiteration.animation,delete Uo.animationstart.animation),"TransitionEvent"in window||delete Uo.transitionend.transition);function ro(e){if(ec[e])return ec[e];if(!Uo[e])return e;var t=Uo[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in op)return ec[e]=t[n];return e}var lp=ro("animationend"),ip=ro("animationiteration"),sp=ro("animationstart"),Yb=ro("transitionrun"),Gb=ro("transitionstart"),Zb=ro("transitioncancel"),up=ro("transitionend"),cp=new Map,tc="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");tc.push("scrollEnd");function on(e,t){cp.set(e,t),Ir(t,[e])}var Ji=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},qr=[],qo=0,rc=0;function Yi(){for(var e=qo,t=rc=qo=0;t<e;){var n=qr[t];qr[t++]=null;var a=qr[t];qr[t++]=null;var s=qr[t];qr[t++]=null;var c=qr[t];if(qr[t++]=null,a!==null&&s!==null){var p=a.pending;p===null?s.next=s:(s.next=p.next,p.next=s),a.pending=s}c!==0&&dp(n,s,c)}}function Gi(e,t,n,a){qr[qo++]=e,qr[qo++]=t,qr[qo++]=n,qr[qo++]=a,rc|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function nc(e,t,n,a){return Gi(e,t,n,a),Zi(e)}function no(e,t){return Gi(e,null,null,t),Zi(e)}function dp(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var s=!1,c=e.return;c!==null;)c.childLanes|=n,a=c.alternate,a!==null&&(a.childLanes|=n),c.tag===22&&(e=c.stateNode,e===null||e._visibility&1||(s=!0)),e=c,c=c.return;return e.tag===3?(c=e.stateNode,s&&t!==null&&(s=31-Yt(n),e=c.hiddenUpdates,a=e[s],a===null?e[s]=[t]:a.push(t),t.lane=n|536870912),c):null}function Zi(e){if(50<fi)throw fi=0,fd=null,Error(u(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var Vo={};function ey(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function _r(e,t,n,a){return new ey(e,t,n,a)}function ac(e){return e=e.prototype,!(!e||!e.isReactComponent)}function On(e,t){var n=e.alternate;return n===null?(n=_r(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function fp(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function es(e,t,n,a,s,c){var p=0;if(a=e,typeof e=="function")ac(e)&&(p=1);else if(typeof e=="string")p=nk(e,n,Z.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case Le:return e=_r(31,n,t,s),e.elementType=Le,e.lanes=c,e;case P:return ao(n.children,s,c,t);case A:p=8,s|=24;break;case O:return e=_r(12,n,t,s|2),e.elementType=O,e.lanes=c,e;case ie:return e=_r(13,n,t,s),e.elementType=ie,e.lanes=c,e;case le:return e=_r(19,n,t,s),e.elementType=le,e.lanes=c,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case U:p=10;break e;case Q:p=9;break e;case E:p=11;break e;case X:p=14;break e;case Ce:p=16,a=null;break e}p=29,n=Error(u(130,e===null?"null":typeof e,"")),a=null}return t=_r(p,n,t,s),t.elementType=e,t.type=a,t.lanes=c,t}function ao(e,t,n,a){return e=_r(7,e,a,t),e.lanes=n,e}function oc(e,t,n){return e=_r(6,e,null,t),e.lanes=n,e}function pp(e){var t=_r(18,null,null,0);return t.stateNode=e,t}function lc(e,t,n){return t=_r(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var hp=new WeakMap;function Vr(e,t){if(typeof e=="object"&&e!==null){var n=hp.get(e);return n!==void 0?n:(t={value:e,source:t,stack:Ie(t)},hp.set(e,t),t)}return{value:e,source:t,stack:Ie(t)}}var Wo=[],Ho=0,ts=null,Wl=0,Wr=[],Hr=0,pa=null,bn=1,yn="";function zn(e,t){Wo[Ho++]=Wl,Wo[Ho++]=ts,ts=e,Wl=t}function mp(e,t,n){Wr[Hr++]=bn,Wr[Hr++]=yn,Wr[Hr++]=pa,pa=e;var a=bn;e=yn;var s=32-Yt(a)-1;a&=~(1<<s),n+=1;var c=32-Yt(t)+s;if(30<c){var p=s-s%5;c=(a&(1<<p)-1).toString(32),a>>=p,s-=p,bn=1<<32-Yt(t)+s|n<<s|a,yn=c+e}else bn=1<<c|n<<s|a,yn=e}function ic(e){e.return!==null&&(zn(e,1),mp(e,1,0))}function sc(e){for(;e===ts;)ts=Wo[--Ho],Wo[Ho]=null,Wl=Wo[--Ho],Wo[Ho]=null;for(;e===pa;)pa=Wr[--Hr],Wr[Hr]=null,yn=Wr[--Hr],Wr[Hr]=null,bn=Wr[--Hr],Wr[Hr]=null}function gp(e,t){Wr[Hr++]=bn,Wr[Hr++]=yn,Wr[Hr++]=pa,bn=t.id,yn=t.overflow,pa=e}var Wt=null,ut=null,We=!1,ha=null,Qr=!1,uc=Error(u(519));function ma(e){var t=Error(u(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw Hl(Vr(t,e)),uc}function vp(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[At]=e,t[wt]=a,n){case"dialog":$e("cancel",t),$e("close",t);break;case"iframe":case"object":case"embed":$e("load",t);break;case"video":case"audio":for(n=0;n<hi.length;n++)$e(hi[n],t);break;case"source":$e("error",t);break;case"img":case"image":case"link":$e("error",t),$e("load",t);break;case"details":$e("toggle",t);break;case"input":$e("invalid",t),_n(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":$e("invalid",t);break;case"textarea":$e("invalid",t),Ro(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||Pm(t.textContent,n)?(a.popover!=null&&($e("beforetoggle",t),$e("toggle",t)),a.onScroll!=null&&$e("scroll",t),a.onScrollEnd!=null&&$e("scrollend",t),a.onClick!=null&&(t.onclick=nn),t=!0):t=!1,t||ma(e,!0)}function bp(e){for(Wt=e.return;Wt;)switch(Wt.tag){case 5:case 31:case 13:Qr=!1;return;case 27:case 3:Qr=!0;return;default:Wt=Wt.return}}function Qo(e){if(e!==Wt)return!1;if(!We)return bp(e),We=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||Fd(e.type,e.memoizedProps)),n=!n),n&&ut&&ma(e),bp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));ut=Wm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));ut=Wm(e)}else t===27?(t=ut,Ba(e.type)?(e=Nd,Nd=null,ut=e):ut=t):ut=Wt?Kr(e.stateNode.nextSibling):null;return!0}function oo(){ut=Wt=null,We=!1}function cc(){var e=ha;return e!==null&&(kr===null?kr=e:kr.push.apply(kr,e),ha=null),e}function Hl(e){ha===null?ha=[e]:ha.push(e)}var dc=w(null),lo=null,Pn=null;function ga(e,t,n){J(dc,t._currentValue),t._currentValue=n}function Tn(e){e._currentValue=dc.current,T(dc)}function fc(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function pc(e,t,n,a){var s=e.child;for(s!==null&&(s.return=e);s!==null;){var c=s.dependencies;if(c!==null){var p=s.child;c=c.firstContext;e:for(;c!==null;){var m=c;c=s;for(var x=0;x<t.length;x++)if(m.context===t[x]){c.lanes|=n,m=c.alternate,m!==null&&(m.lanes|=n),fc(c.return,n,e),a||(p=null);break e}c=m.next}}else if(s.tag===18){if(p=s.return,p===null)throw Error(u(341));p.lanes|=n,c=p.alternate,c!==null&&(c.lanes|=n),fc(p,n,e),p=null}else p=s.child;if(p!==null)p.return=s;else for(p=s;p!==null;){if(p===e){p=null;break}if(s=p.sibling,s!==null){s.return=p.return,p=s;break}p=p.return}s=p}}function Ko(e,t,n,a){e=null;for(var s=t,c=!1;s!==null;){if(!c){if((s.flags&524288)!==0)c=!0;else if((s.flags&262144)!==0)break}if(s.tag===10){var p=s.alternate;if(p===null)throw Error(u(387));if(p=p.memoizedProps,p!==null){var m=s.type;Nr(s.pendingProps.value,p.value)||(e!==null?e.push(m):e=[m])}}else if(s===xe.current){if(p=s.alternate,p===null)throw Error(u(387));p.memoizedState.memoizedState!==s.memoizedState.memoizedState&&(e!==null?e.push(yi):e=[yi])}s=s.return}e!==null&&pc(t,e,n,a),t.flags|=262144}function rs(e){for(e=e.firstContext;e!==null;){if(!Nr(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function io(e){lo=e,Pn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Ht(e){return yp(lo,e)}function ns(e,t){return lo===null&&io(e),yp(e,t)}function yp(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},Pn===null){if(e===null)throw Error(u(308));Pn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else Pn=Pn.next=t;return n}var ty=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},ry=o.unstable_scheduleCallback,ny=o.unstable_NormalPriority,Nt={$$typeof:U,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function hc(){return{controller:new ty,data:new Map,refCount:0}}function Ql(e){e.refCount--,e.refCount===0&&ry(ny,function(){e.controller.abort()})}var Kl=null,mc=0,Xo=0,Jo=null;function ay(e,t){if(Kl===null){var n=Kl=[];mc=0,Xo=bd(),Jo={status:"pending",value:void 0,then:function(a){n.push(a)}}}return mc++,t.then(kp,kp),t}function kp(){if(--mc===0&&Kl!==null){Jo!==null&&(Jo.status="fulfilled");var e=Kl;Kl=null,Xo=0,Jo=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function oy(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(s){n.push(s)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var s=0;s<n.length;s++)(0,n[s])(t)},function(s){for(a.status="rejected",a.reason=s,s=0;s<n.length;s++)(0,n[s])(void 0)}),a}var wp=V.S;V.S=function(e,t){am=zt(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ay(e,t),wp!==null&&wp(e,t)};var so=w(null);function gc(){var e=so.current;return e!==null?e:lt.pooledCache}function as(e,t){t===null?J(so,so.current):J(so,t.pool)}function xp(){var e=gc();return e===null?null:{parent:Nt._currentValue,pool:e}}var Yo=Error(u(460)),vc=Error(u(474)),os=Error(u(542)),ls={then:function(){}};function Ep(e){return e=e.status,e==="fulfilled"||e==="rejected"}function Cp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(nn,nn),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Sp(e),e;default:if(typeof t.status=="string")t.then(nn,nn);else{if(e=lt,e!==null&&100<e.shellSuspendCounter)throw Error(u(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var s=t;s.status="fulfilled",s.value=a}},function(a){if(t.status==="pending"){var s=t;s.status="rejected",s.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Sp(e),e}throw co=t,Yo}}function uo(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(co=n,Yo):n}}var co=null;function Fp(){if(co===null)throw Error(u(459));var e=co;return co=null,e}function Sp(e){if(e===Yo||e===os)throw Error(u(483))}var Go=null,Xl=0;function is(e){var t=Xl;return Xl+=1,Go===null&&(Go=[]),Cp(Go,e,t)}function Jl(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function ss(e,t){throw t.$$typeof===B?Error(u(525)):(e=Object.prototype.toString.call(t),Error(u(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function Dp(e){function t(N,S){if(e){var _=N.deletions;_===null?(N.deletions=[S],N.flags|=16):_.push(S)}}function n(N,S){if(!e)return null;for(;S!==null;)t(N,S),S=S.sibling;return null}function a(N){for(var S=new Map;N!==null;)N.key!==null?S.set(N.key,N):S.set(N.index,N),N=N.sibling;return S}function s(N,S){return N=On(N,S),N.index=0,N.sibling=null,N}function c(N,S,_){return N.index=_,e?(_=N.alternate,_!==null?(_=_.index,_<S?(N.flags|=67108866,S):_):(N.flags|=67108866,S)):(N.flags|=1048576,S)}function p(N){return e&&N.alternate===null&&(N.flags|=67108866),N}function m(N,S,_,H){return S===null||S.tag!==6?(S=oc(_,N.mode,H),S.return=N,S):(S=s(S,_),S.return=N,S)}function x(N,S,_,H){var we=_.type;return we===P?q(N,S,_.props.children,H,_.key):S!==null&&(S.elementType===we||typeof we=="object"&&we!==null&&we.$$typeof===Ce&&uo(we)===S.type)?(S=s(S,_.props),Jl(S,_),S.return=N,S):(S=es(_.type,_.key,_.props,null,N.mode,H),Jl(S,_),S.return=N,S)}function j(N,S,_,H){return S===null||S.tag!==4||S.stateNode.containerInfo!==_.containerInfo||S.stateNode.implementation!==_.implementation?(S=lc(_,N.mode,H),S.return=N,S):(S=s(S,_.children||[]),S.return=N,S)}function q(N,S,_,H,we){return S===null||S.tag!==7?(S=ao(_,N.mode,H,we),S.return=N,S):(S=s(S,_),S.return=N,S)}function K(N,S,_){if(typeof S=="string"&&S!==""||typeof S=="number"||typeof S=="bigint")return S=oc(""+S,N.mode,_),S.return=N,S;if(typeof S=="object"&&S!==null){switch(S.$$typeof){case $:return _=es(S.type,S.key,S.props,null,N.mode,_),Jl(_,S),_.return=N,_;case F:return S=lc(S,N.mode,_),S.return=N,S;case Ce:return S=uo(S),K(N,S,_)}if(W(S)||Y(S))return S=ao(S,N.mode,_,null),S.return=N,S;if(typeof S.then=="function")return K(N,is(S),_);if(S.$$typeof===U)return K(N,ns(N,S),_);ss(N,S)}return null}function R(N,S,_,H){var we=S!==null?S.key:null;if(typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint")return we!==null?null:m(N,S,""+_,H);if(typeof _=="object"&&_!==null){switch(_.$$typeof){case $:return _.key===we?x(N,S,_,H):null;case F:return _.key===we?j(N,S,_,H):null;case Ce:return _=uo(_),R(N,S,_,H)}if(W(_)||Y(_))return we!==null?null:q(N,S,_,H,null);if(typeof _.then=="function")return R(N,S,is(_),H);if(_.$$typeof===U)return R(N,S,ns(N,_),H);ss(N,_)}return null}function L(N,S,_,H,we){if(typeof H=="string"&&H!==""||typeof H=="number"||typeof H=="bigint")return N=N.get(_)||null,m(S,N,""+H,we);if(typeof H=="object"&&H!==null){switch(H.$$typeof){case $:return N=N.get(H.key===null?_:H.key)||null,x(S,N,H,we);case F:return N=N.get(H.key===null?_:H.key)||null,j(S,N,H,we);case Ce:return H=uo(H),L(N,S,_,H,we)}if(W(H)||Y(H))return N=N.get(_)||null,q(S,N,H,we,null);if(typeof H.then=="function")return L(N,S,_,is(H),we);if(H.$$typeof===U)return L(N,S,_,ns(S,H),we);ss(S,H)}return null}function ce(N,S,_,H){for(var we=null,Ye=null,me=S,je=S=0,Ve=null;me!==null&&je<_.length;je++){me.index>je?(Ve=me,me=null):Ve=me.sibling;var Ge=R(N,me,_[je],H);if(Ge===null){me===null&&(me=Ve);break}e&&me&&Ge.alternate===null&&t(N,me),S=c(Ge,S,je),Ye===null?we=Ge:Ye.sibling=Ge,Ye=Ge,me=Ve}if(je===_.length)return n(N,me),We&&zn(N,je),we;if(me===null){for(;je<_.length;je++)me=K(N,_[je],H),me!==null&&(S=c(me,S,je),Ye===null?we=me:Ye.sibling=me,Ye=me);return We&&zn(N,je),we}for(me=a(me);je<_.length;je++)Ve=L(me,N,je,_[je],H),Ve!==null&&(e&&Ve.alternate!==null&&me.delete(Ve.key===null?je:Ve.key),S=c(Ve,S,je),Ye===null?we=Ve:Ye.sibling=Ve,Ye=Ve);return e&&me.forEach(function(Oa){return t(N,Oa)}),We&&zn(N,je),we}function Fe(N,S,_,H){if(_==null)throw Error(u(151));for(var we=null,Ye=null,me=S,je=S=0,Ve=null,Ge=_.next();me!==null&&!Ge.done;je++,Ge=_.next()){me.index>je?(Ve=me,me=null):Ve=me.sibling;var Oa=R(N,me,Ge.value,H);if(Oa===null){me===null&&(me=Ve);break}e&&me&&Oa.alternate===null&&t(N,me),S=c(Oa,S,je),Ye===null?we=Oa:Ye.sibling=Oa,Ye=Oa,me=Ve}if(Ge.done)return n(N,me),We&&zn(N,je),we;if(me===null){for(;!Ge.done;je++,Ge=_.next())Ge=K(N,Ge.value,H),Ge!==null&&(S=c(Ge,S,je),Ye===null?we=Ge:Ye.sibling=Ge,Ye=Ge);return We&&zn(N,je),we}for(me=a(me);!Ge.done;je++,Ge=_.next())Ge=L(me,N,je,Ge.value,H),Ge!==null&&(e&&Ge.alternate!==null&&me.delete(Ge.key===null?je:Ge.key),S=c(Ge,S,je),Ye===null?we=Ge:Ye.sibling=Ge,Ye=Ge);return e&&me.forEach(function(hk){return t(N,hk)}),We&&zn(N,je),we}function ot(N,S,_,H){if(typeof _=="object"&&_!==null&&_.type===P&&_.key===null&&(_=_.props.children),typeof _=="object"&&_!==null){switch(_.$$typeof){case $:e:{for(var we=_.key;S!==null;){if(S.key===we){if(we=_.type,we===P){if(S.tag===7){n(N,S.sibling),H=s(S,_.props.children),H.return=N,N=H;break e}}else if(S.elementType===we||typeof we=="object"&&we!==null&&we.$$typeof===Ce&&uo(we)===S.type){n(N,S.sibling),H=s(S,_.props),Jl(H,_),H.return=N,N=H;break e}n(N,S);break}else t(N,S);S=S.sibling}_.type===P?(H=ao(_.props.children,N.mode,H,_.key),H.return=N,N=H):(H=es(_.type,_.key,_.props,null,N.mode,H),Jl(H,_),H.return=N,N=H)}return p(N);case F:e:{for(we=_.key;S!==null;){if(S.key===we)if(S.tag===4&&S.stateNode.containerInfo===_.containerInfo&&S.stateNode.implementation===_.implementation){n(N,S.sibling),H=s(S,_.children||[]),H.return=N,N=H;break e}else{n(N,S);break}else t(N,S);S=S.sibling}H=lc(_,N.mode,H),H.return=N,N=H}return p(N);case Ce:return _=uo(_),ot(N,S,_,H)}if(W(_))return ce(N,S,_,H);if(Y(_)){if(we=Y(_),typeof we!="function")throw Error(u(150));return _=we.call(_),Fe(N,S,_,H)}if(typeof _.then=="function")return ot(N,S,is(_),H);if(_.$$typeof===U)return ot(N,S,ns(N,_),H);ss(N,_)}return typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint"?(_=""+_,S!==null&&S.tag===6?(n(N,S.sibling),H=s(S,_),H.return=N,N=H):(n(N,S),H=oc(_,N.mode,H),H.return=N,N=H),p(N)):n(N,S)}return function(N,S,_,H){try{Xl=0;var we=ot(N,S,_,H);return Go=null,we}catch(me){if(me===Yo||me===os)throw me;var Ye=_r(29,me,null,N.mode);return Ye.lanes=H,Ye.return=N,Ye}finally{}}}var fo=Dp(!0),Ap=Dp(!1),va=!1;function bc(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function yc(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function ba(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function ya(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(et&2)!==0){var s=a.pending;return s===null?t.next=t:(t.next=s.next,s.next=t),a.pending=t,t=Zi(e),dp(e,null,n),t}return Gi(e,a,t,n),Zi(e)}function Yl(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,Pl(e,n)}}function kc(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var s=null,c=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};c===null?s=c=p:c=c.next=p,n=n.next}while(n!==null);c===null?s=c=t:c=c.next=t}else s=c=t;n={baseState:a.baseState,firstBaseUpdate:s,lastBaseUpdate:c,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var wc=!1;function Gl(){if(wc){var e=Jo;if(e!==null)throw e}}function Zl(e,t,n,a){wc=!1;var s=e.updateQueue;va=!1;var c=s.firstBaseUpdate,p=s.lastBaseUpdate,m=s.shared.pending;if(m!==null){s.shared.pending=null;var x=m,j=x.next;x.next=null,p===null?c=j:p.next=j,p=x;var q=e.alternate;q!==null&&(q=q.updateQueue,m=q.lastBaseUpdate,m!==p&&(m===null?q.firstBaseUpdate=j:m.next=j,q.lastBaseUpdate=x))}if(c!==null){var K=s.baseState;p=0,q=j=x=null,m=c;do{var R=m.lane&-536870913,L=R!==m.lane;if(L?(qe&R)===R:(a&R)===R){R!==0&&R===Xo&&(wc=!0),q!==null&&(q=q.next={lane:0,tag:m.tag,payload:m.payload,callback:null,next:null});e:{var ce=e,Fe=m;R=t;var ot=n;switch(Fe.tag){case 1:if(ce=Fe.payload,typeof ce=="function"){K=ce.call(ot,K,R);break e}K=ce;break e;case 3:ce.flags=ce.flags&-65537|128;case 0:if(ce=Fe.payload,R=typeof ce=="function"?ce.call(ot,K,R):ce,R==null)break e;K=k({},K,R);break e;case 2:va=!0}}R=m.callback,R!==null&&(e.flags|=64,L&&(e.flags|=8192),L=s.callbacks,L===null?s.callbacks=[R]:L.push(R))}else L={lane:R,tag:m.tag,payload:m.payload,callback:m.callback,next:null},q===null?(j=q=L,x=K):q=q.next=L,p|=R;if(m=m.next,m===null){if(m=s.shared.pending,m===null)break;L=m,m=L.next,L.next=null,s.lastBaseUpdate=L,s.shared.pending=null}}while(!0);q===null&&(x=K),s.baseState=x,s.firstBaseUpdate=j,s.lastBaseUpdate=q,c===null&&(s.shared.lanes=0),Ca|=p,e.lanes=p,e.memoizedState=K}}function Bp(e,t){if(typeof e!="function")throw Error(u(191,e));e.call(t)}function Np(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)Bp(n[e],t)}var Zo=w(null),us=w(0);function _p(e,t){e=Hn,J(us,e),J(Zo,t),Hn=e|t.baseLanes}function xc(){J(us,Hn),J(Zo,Zo.current)}function Ec(){Hn=us.current,T(Zo),T(us)}var jr=w(null),ln=null;function ka(e){var t=e.alternate;J(Ct,Ct.current&1),J(jr,e),ln===null&&(t===null||Zo.current!==null||t.memoizedState!==null)&&(ln=e)}function Cc(e){J(Ct,Ct.current),J(jr,e),ln===null&&(ln=e)}function jp(e){e.tag===22?(J(Ct,Ct.current),J(jr,e),ln===null&&(ln=e)):wa()}function wa(){J(Ct,Ct.current),J(jr,jr.current)}function Rr(e){T(jr),ln===e&&(ln=null),T(Ct)}var Ct=w(0);function cs(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||Ad(n)||Bd(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var Ln=0,Ne=null,nt=null,_t=null,ds=!1,el=!1,po=!1,fs=0,ei=0,tl=null,ly=0;function yt(){throw Error(u(321))}function Fc(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!Nr(e[n],t[n]))return!1;return!0}function Sc(e,t,n,a,s,c){return Ln=c,Ne=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,V.H=e===null||e.memoizedState===null?mh:$c,po=!1,c=n(a,s),po=!1,el&&(c=Op(t,n,a,s)),Rp(e),c}function Rp(e){V.H=ni;var t=nt!==null&&nt.next!==null;if(Ln=0,_t=nt=Ne=null,ds=!1,ei=0,tl=null,t)throw Error(u(300));e===null||jt||(e=e.dependencies,e!==null&&rs(e)&&(jt=!0))}function Op(e,t,n,a){Ne=e;var s=0;do{if(el&&(tl=null),ei=0,el=!1,25<=s)throw Error(u(301));if(s+=1,_t=nt=null,e.updateQueue!=null){var c=e.updateQueue;c.lastEffect=null,c.events=null,c.stores=null,c.memoCache!=null&&(c.memoCache.index=0)}V.H=gh,c=t(n,a)}while(el);return c}function iy(){var e=V.H,t=e.useState()[0];return t=typeof t.then=="function"?ti(t):t,e=e.useState()[0],(nt!==null?nt.memoizedState:null)!==e&&(Ne.flags|=1024),t}function Dc(){var e=fs!==0;return fs=0,e}function Ac(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function Bc(e){if(ds){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}ds=!1}Ln=0,_t=nt=Ne=null,el=!1,ei=fs=0,tl=null}function ir(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return _t===null?Ne.memoizedState=_t=e:_t=_t.next=e,_t}function Ft(){if(nt===null){var e=Ne.alternate;e=e!==null?e.memoizedState:null}else e=nt.next;var t=_t===null?Ne.memoizedState:_t.next;if(t!==null)_t=t,nt=e;else{if(e===null)throw Ne.alternate===null?Error(u(467)):Error(u(310));nt=e,e={memoizedState:nt.memoizedState,baseState:nt.baseState,baseQueue:nt.baseQueue,queue:nt.queue,next:null},_t===null?Ne.memoizedState=_t=e:_t=_t.next=e}return _t}function ps(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function ti(e){var t=ei;return ei+=1,tl===null&&(tl=[]),e=Cp(tl,e,t),t=Ne,(_t===null?t.memoizedState:_t.next)===null&&(t=t.alternate,V.H=t===null||t.memoizedState===null?mh:$c),e}function hs(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return ti(e);if(e.$$typeof===U)return Ht(e)}throw Error(u(438,String(e)))}function Nc(e){var t=null,n=Ne.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=Ne.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(s){return s.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=ps(),Ne.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=ve;return t.index++,n}function In(e,t){return typeof t=="function"?t(e):t}function ms(e){var t=Ft();return _c(t,nt,e)}function _c(e,t,n){var a=e.queue;if(a===null)throw Error(u(311));a.lastRenderedReducer=n;var s=e.baseQueue,c=a.pending;if(c!==null){if(s!==null){var p=s.next;s.next=c.next,c.next=p}t.baseQueue=s=c,a.pending=null}if(c=e.baseState,s===null)e.memoizedState=c;else{t=s.next;var m=p=null,x=null,j=t,q=!1;do{var K=j.lane&-536870913;if(K!==j.lane?(qe&K)===K:(Ln&K)===K){var R=j.revertLane;if(R===0)x!==null&&(x=x.next={lane:0,revertLane:0,gesture:null,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null}),K===Xo&&(q=!0);else if((Ln&R)===R){j=j.next,R===Xo&&(q=!0);continue}else K={lane:0,revertLane:j.revertLane,gesture:null,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null},x===null?(m=x=K,p=c):x=x.next=K,Ne.lanes|=R,Ca|=R;K=j.action,po&&n(c,K),c=j.hasEagerState?j.eagerState:n(c,K)}else R={lane:K,revertLane:j.revertLane,gesture:j.gesture,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null},x===null?(m=x=R,p=c):x=x.next=R,Ne.lanes|=K,Ca|=K;j=j.next}while(j!==null&&j!==t);if(x===null?p=c:x.next=m,!Nr(c,e.memoizedState)&&(jt=!0,q&&(n=Jo,n!==null)))throw n;e.memoizedState=c,e.baseState=p,e.baseQueue=x,a.lastRenderedState=c}return s===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function jc(e){var t=Ft(),n=t.queue;if(n===null)throw Error(u(311));n.lastRenderedReducer=e;var a=n.dispatch,s=n.pending,c=t.memoizedState;if(s!==null){n.pending=null;var p=s=s.next;do c=e(c,p.action),p=p.next;while(p!==s);Nr(c,t.memoizedState)||(jt=!0),t.memoizedState=c,t.baseQueue===null&&(t.baseState=c),n.lastRenderedState=c}return[c,a]}function zp(e,t,n){var a=Ne,s=Ft(),c=We;if(c){if(n===void 0)throw Error(u(407));n=n()}else n=t();var p=!Nr((nt||s).memoizedState,n);if(p&&(s.memoizedState=n,jt=!0),s=s.queue,zc(Lp.bind(null,a,s,e),[e]),s.getSnapshot!==t||p||_t!==null&&_t.memoizedState.tag&1){if(a.flags|=2048,rl(9,{destroy:void 0},Tp.bind(null,a,s,n,t),null),lt===null)throw Error(u(349));c||(Ln&127)!==0||Pp(a,t,n)}return n}function Pp(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=Ne.updateQueue,t===null?(t=ps(),Ne.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Tp(e,t,n,a){t.value=n,t.getSnapshot=a,Ip(t)&&Mp(e)}function Lp(e,t,n){return n(function(){Ip(t)&&Mp(e)})}function Ip(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!Nr(e,n)}catch{return!0}}function Mp(e){var t=no(e,2);t!==null&&wr(t,e,2)}function Rc(e){var t=ir();if(typeof e=="function"){var n=e;if(e=n(),po){Zr(!0);try{n()}finally{Zr(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:In,lastRenderedState:e},t}function $p(e,t,n,a){return e.baseState=n,_c(e,nt,typeof a=="function"?a:In)}function sy(e,t,n,a,s){if(bs(e))throw Error(u(485));if(e=t.action,e!==null){var c={payload:s,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){c.listeners.push(p)}};V.T!==null?n(!0):c.isTransition=!1,a(c),n=t.pending,n===null?(c.next=t.pending=c,Up(t,c)):(c.next=n.next,t.pending=n.next=c)}}function Up(e,t){var n=t.action,a=t.payload,s=e.state;if(t.isTransition){var c=V.T,p={};V.T=p;try{var m=n(s,a),x=V.S;x!==null&&x(p,m),qp(e,t,m)}catch(j){Oc(e,t,j)}finally{c!==null&&p.types!==null&&(c.types=p.types),V.T=c}}else try{c=n(s,a),qp(e,t,c)}catch(j){Oc(e,t,j)}}function qp(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){Vp(e,t,a)},function(a){return Oc(e,t,a)}):Vp(e,t,n)}function Vp(e,t,n){t.status="fulfilled",t.value=n,Wp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,Up(e,n)))}function Oc(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Wp(t),t=t.next;while(t!==a)}e.action=null}function Wp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Hp(e,t){return t}function Qp(e,t){if(We){var n=lt.formState;if(n!==null){e:{var a=Ne;if(We){if(ut){t:{for(var s=ut,c=Qr;s.nodeType!==8;){if(!c){s=null;break t}if(s=Kr(s.nextSibling),s===null){s=null;break t}}c=s.data,s=c==="F!"||c==="F"?s:null}if(s){ut=Kr(s.nextSibling),a=s.data==="F!";break e}}ma(a)}a=!1}a&&(t=n[0])}}return n=ir(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Hp,lastRenderedState:t},n.queue=a,n=fh.bind(null,Ne,a),a.dispatch=n,a=Rc(!1),c=Mc.bind(null,Ne,!1,a.queue),a=ir(),s={state:t,dispatch:null,action:e,pending:null},a.queue=s,n=sy.bind(null,Ne,s,c,n),s.dispatch=n,a.memoizedState=e,[t,n,!1]}function Kp(e){var t=Ft();return Xp(t,nt,e)}function Xp(e,t,n){if(t=_c(e,t,Hp)[0],e=ms(In)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=ti(t)}catch(p){throw p===Yo?os:p}else a=t;t=Ft();var s=t.queue,c=s.dispatch;return n!==t.memoizedState&&(Ne.flags|=2048,rl(9,{destroy:void 0},uy.bind(null,s,n),null)),[a,c,e]}function uy(e,t){e.action=t}function Jp(e){var t=Ft(),n=nt;if(n!==null)return Xp(t,n,e);Ft(),t=t.memoizedState,n=Ft();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function rl(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=Ne.updateQueue,t===null&&(t=ps(),Ne.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function Yp(){return Ft().memoizedState}function gs(e,t,n,a){var s=ir();Ne.flags|=e,s.memoizedState=rl(1|t,{destroy:void 0},n,a===void 0?null:a)}function vs(e,t,n,a){var s=Ft();a=a===void 0?null:a;var c=s.memoizedState.inst;nt!==null&&a!==null&&Fc(a,nt.memoizedState.deps)?s.memoizedState=rl(t,c,n,a):(Ne.flags|=e,s.memoizedState=rl(1|t,c,n,a))}function Gp(e,t){gs(8390656,8,e,t)}function zc(e,t){vs(2048,8,e,t)}function cy(e){Ne.flags|=4;var t=Ne.updateQueue;if(t===null)t=ps(),Ne.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function Zp(e){var t=Ft().memoizedState;return cy({ref:t,nextImpl:e}),function(){if((et&2)!==0)throw Error(u(440));return t.impl.apply(void 0,arguments)}}function eh(e,t){return vs(4,2,e,t)}function th(e,t){return vs(4,4,e,t)}function rh(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function nh(e,t,n){n=n!=null?n.concat([e]):null,vs(4,4,rh.bind(null,t,e),n)}function Pc(){}function ah(e,t){var n=Ft();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&Fc(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function oh(e,t){var n=Ft();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&Fc(t,a[1]))return a[0];if(a=e(),po){Zr(!0);try{e()}finally{Zr(!1)}}return n.memoizedState=[a,t],a}function Tc(e,t,n){return n===void 0||(Ln&1073741824)!==0&&(qe&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=lm(),Ne.lanes|=e,Ca|=e,n)}function lh(e,t,n,a){return Nr(n,t)?n:Zo.current!==null?(e=Tc(e,n,a),Nr(e,t)||(jt=!0),e):(Ln&42)===0||(Ln&1073741824)!==0&&(qe&261930)===0?(jt=!0,e.memoizedState=n):(e=lm(),Ne.lanes|=e,Ca|=e,t)}function ih(e,t,n,a,s){var c=I.p;I.p=c!==0&&8>c?c:8;var p=V.T,m={};V.T=m,Mc(e,!1,t,n);try{var x=s(),j=V.S;if(j!==null&&j(m,x),x!==null&&typeof x=="object"&&typeof x.then=="function"){var q=oy(x,a);ri(e,t,q,Pr(e))}else ri(e,t,a,Pr(e))}catch(K){ri(e,t,{then:function(){},status:"rejected",reason:K},Pr())}finally{I.p=c,p!==null&&m.types!==null&&(p.types=m.types),V.T=p}}function dy(){}function Lc(e,t,n,a){if(e.tag!==5)throw Error(u(476));var s=sh(e).queue;ih(e,s,t,ye,n===null?dy:function(){return uh(e),n(a)})}function sh(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:ye,baseState:ye,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:In,lastRenderedState:ye},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:In,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function uh(e){var t=sh(e);t.next===null&&(t=e.alternate.memoizedState),ri(e,t.next.queue,{},Pr())}function Ic(){return Ht(yi)}function ch(){return Ft().memoizedState}function dh(){return Ft().memoizedState}function fy(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=Pr();e=ba(n);var a=ya(t,e,n);a!==null&&(wr(a,t,n),Yl(a,t,n)),t={cache:hc()},e.payload=t;return}t=t.return}}function py(e,t,n){var a=Pr();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},bs(e)?ph(t,n):(n=nc(e,t,n,a),n!==null&&(wr(n,e,a),hh(n,t,a)))}function fh(e,t,n){var a=Pr();ri(e,t,n,a)}function ri(e,t,n,a){var s={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(bs(e))ph(t,s);else{var c=e.alternate;if(e.lanes===0&&(c===null||c.lanes===0)&&(c=t.lastRenderedReducer,c!==null))try{var p=t.lastRenderedState,m=c(p,n);if(s.hasEagerState=!0,s.eagerState=m,Nr(m,p))return Gi(e,t,s,0),lt===null&&Yi(),!1}catch{}finally{}if(n=nc(e,t,s,a),n!==null)return wr(n,e,a),hh(n,t,a),!0}return!1}function Mc(e,t,n,a){if(a={lane:2,revertLane:bd(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},bs(e)){if(t)throw Error(u(479))}else t=nc(e,n,a,2),t!==null&&wr(t,e,2)}function bs(e){var t=e.alternate;return e===Ne||t!==null&&t===Ne}function ph(e,t){el=ds=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function hh(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,Pl(e,n)}}var ni={readContext:Ht,use:hs,useCallback:yt,useContext:yt,useEffect:yt,useImperativeHandle:yt,useLayoutEffect:yt,useInsertionEffect:yt,useMemo:yt,useReducer:yt,useRef:yt,useState:yt,useDebugValue:yt,useDeferredValue:yt,useTransition:yt,useSyncExternalStore:yt,useId:yt,useHostTransitionStatus:yt,useFormState:yt,useActionState:yt,useOptimistic:yt,useMemoCache:yt,useCacheRefresh:yt};ni.useEffectEvent=yt;var mh={readContext:Ht,use:hs,useCallback:function(e,t){return ir().memoizedState=[e,t===void 0?null:t],e},useContext:Ht,useEffect:Gp,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,gs(4194308,4,rh.bind(null,t,e),n)},useLayoutEffect:function(e,t){return gs(4194308,4,e,t)},useInsertionEffect:function(e,t){gs(4,2,e,t)},useMemo:function(e,t){var n=ir();t=t===void 0?null:t;var a=e();if(po){Zr(!0);try{e()}finally{Zr(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=ir();if(n!==void 0){var s=n(t);if(po){Zr(!0);try{n(t)}finally{Zr(!1)}}}else s=t;return a.memoizedState=a.baseState=s,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:s},a.queue=e,e=e.dispatch=py.bind(null,Ne,e),[a.memoizedState,e]},useRef:function(e){var t=ir();return e={current:e},t.memoizedState=e},useState:function(e){e=Rc(e);var t=e.queue,n=fh.bind(null,Ne,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:Pc,useDeferredValue:function(e,t){var n=ir();return Tc(n,e,t)},useTransition:function(){var e=Rc(!1);return e=ih.bind(null,Ne,e.queue,!0,!1),ir().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=Ne,s=ir();if(We){if(n===void 0)throw Error(u(407));n=n()}else{if(n=t(),lt===null)throw Error(u(349));(qe&127)!==0||Pp(a,t,n)}s.memoizedState=n;var c={value:n,getSnapshot:t};return s.queue=c,Gp(Lp.bind(null,a,c,e),[e]),a.flags|=2048,rl(9,{destroy:void 0},Tp.bind(null,a,c,n,t),null),n},useId:function(){var e=ir(),t=lt.identifierPrefix;if(We){var n=yn,a=bn;n=(a&~(1<<32-Yt(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=fs++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=ly++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:Ic,useFormState:Qp,useActionState:Qp,useOptimistic:function(e){var t=ir();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=Mc.bind(null,Ne,!0,n),n.dispatch=t,[e,t]},useMemoCache:Nc,useCacheRefresh:function(){return ir().memoizedState=fy.bind(null,Ne)},useEffectEvent:function(e){var t=ir(),n={impl:e};return t.memoizedState=n,function(){if((et&2)!==0)throw Error(u(440));return n.impl.apply(void 0,arguments)}}},$c={readContext:Ht,use:hs,useCallback:ah,useContext:Ht,useEffect:zc,useImperativeHandle:nh,useInsertionEffect:eh,useLayoutEffect:th,useMemo:oh,useReducer:ms,useRef:Yp,useState:function(){return ms(In)},useDebugValue:Pc,useDeferredValue:function(e,t){var n=Ft();return lh(n,nt.memoizedState,e,t)},useTransition:function(){var e=ms(In)[0],t=Ft().memoizedState;return[typeof e=="boolean"?e:ti(e),t]},useSyncExternalStore:zp,useId:ch,useHostTransitionStatus:Ic,useFormState:Kp,useActionState:Kp,useOptimistic:function(e,t){var n=Ft();return $p(n,nt,e,t)},useMemoCache:Nc,useCacheRefresh:dh};$c.useEffectEvent=Zp;var gh={readContext:Ht,use:hs,useCallback:ah,useContext:Ht,useEffect:zc,useImperativeHandle:nh,useInsertionEffect:eh,useLayoutEffect:th,useMemo:oh,useReducer:jc,useRef:Yp,useState:function(){return jc(In)},useDebugValue:Pc,useDeferredValue:function(e,t){var n=Ft();return nt===null?Tc(n,e,t):lh(n,nt.memoizedState,e,t)},useTransition:function(){var e=jc(In)[0],t=Ft().memoizedState;return[typeof e=="boolean"?e:ti(e),t]},useSyncExternalStore:zp,useId:ch,useHostTransitionStatus:Ic,useFormState:Jp,useActionState:Jp,useOptimistic:function(e,t){var n=Ft();return nt!==null?$p(n,nt,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:Nc,useCacheRefresh:dh};gh.useEffectEvent=Zp;function Uc(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:k({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var qc={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=Pr(),s=ba(a);s.payload=t,n!=null&&(s.callback=n),t=ya(e,s,a),t!==null&&(wr(t,e,a),Yl(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=Pr(),s=ba(a);s.tag=1,s.payload=t,n!=null&&(s.callback=n),t=ya(e,s,a),t!==null&&(wr(t,e,a),Yl(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=Pr(),a=ba(n);a.tag=2,t!=null&&(a.callback=t),t=ya(e,a,n),t!==null&&(wr(t,e,n),Yl(t,e,n))}};function vh(e,t,n,a,s,c,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,c,p):t.prototype&&t.prototype.isPureReactComponent?!ql(n,a)||!ql(s,c):!0}function bh(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&qc.enqueueReplaceState(t,t.state,null)}function ho(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=k({},n));for(var s in e)n[s]===void 0&&(n[s]=e[s])}return n}function yh(e){Ji(e)}function kh(e){console.error(e)}function wh(e){Ji(e)}function ys(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function xh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(s){setTimeout(function(){throw s})}}function Vc(e,t,n){return n=ba(n),n.tag=3,n.payload={element:null},n.callback=function(){ys(e,t)},n}function Eh(e){return e=ba(e),e.tag=3,e}function Ch(e,t,n,a){var s=n.type.getDerivedStateFromError;if(typeof s=="function"){var c=a.value;e.payload=function(){return s(c)},e.callback=function(){xh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){xh(t,n,a),typeof s!="function"&&(Fa===null?Fa=new Set([this]):Fa.add(this));var m=a.stack;this.componentDidCatch(a.value,{componentStack:m!==null?m:""})})}function hy(e,t,n,a,s){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&Ko(t,n,s,!0),n=jr.current,n!==null){switch(n.tag){case 31:case 13:return ln===null?_s():n.alternate===null&&kt===0&&(kt=3),n.flags&=-257,n.flags|=65536,n.lanes=s,a===ls?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),md(e,a,s)),!1;case 22:return n.flags|=65536,a===ls?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),md(e,a,s)),!1}throw Error(u(435,n.tag))}return md(e,a,s),_s(),!1}if(We)return t=jr.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=s,a!==uc&&(e=Error(u(422),{cause:a}),Hl(Vr(e,n)))):(a!==uc&&(t=Error(u(423),{cause:a}),Hl(Vr(t,n))),e=e.current.alternate,e.flags|=65536,s&=-s,e.lanes|=s,a=Vr(a,n),s=Vc(e.stateNode,a,s),kc(e,s),kt!==4&&(kt=2)),!1;var c=Error(u(520),{cause:a});if(c=Vr(c,n),di===null?di=[c]:di.push(c),kt!==4&&(kt=2),t===null)return!0;a=Vr(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=s&-s,n.lanes|=e,e=Vc(n.stateNode,a,e),kc(n,e),!1;case 1:if(t=n.type,c=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||c!==null&&typeof c.componentDidCatch=="function"&&(Fa===null||!Fa.has(c))))return n.flags|=65536,s&=-s,n.lanes|=s,s=Eh(s),Ch(s,e,n,a),kc(n,s),!1}n=n.return}while(n!==null);return!1}var Wc=Error(u(461)),jt=!1;function Qt(e,t,n,a){t.child=e===null?Ap(t,null,n,a):fo(t,e.child,n,a)}function Fh(e,t,n,a,s){n=n.render;var c=t.ref;if("ref"in a){var p={};for(var m in a)m!=="ref"&&(p[m]=a[m])}else p=a;return io(t),a=Sc(e,t,n,p,c,s),m=Dc(),e!==null&&!jt?(Ac(e,t,s),Mn(e,t,s)):(We&&m&&ic(t),t.flags|=1,Qt(e,t,a,s),t.child)}function Sh(e,t,n,a,s){if(e===null){var c=n.type;return typeof c=="function"&&!ac(c)&&c.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=c,Dh(e,t,c,a,s)):(e=es(n.type,null,a,t,t.mode,s),e.ref=t.ref,e.return=t,t.child=e)}if(c=e.child,!Zc(e,s)){var p=c.memoizedProps;if(n=n.compare,n=n!==null?n:ql,n(p,a)&&e.ref===t.ref)return Mn(e,t,s)}return t.flags|=1,e=On(c,a),e.ref=t.ref,e.return=t,t.child=e}function Dh(e,t,n,a,s){if(e!==null){var c=e.memoizedProps;if(ql(c,a)&&e.ref===t.ref)if(jt=!1,t.pendingProps=a=c,Zc(e,s))(e.flags&131072)!==0&&(jt=!0);else return t.lanes=e.lanes,Mn(e,t,s)}return Hc(e,t,n,a,s)}function Ah(e,t,n,a){var s=a.children,c=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(c=c!==null?c.baseLanes|n:n,e!==null){for(a=t.child=e.child,s=0;a!==null;)s=s|a.lanes|a.childLanes,a=a.sibling;a=s&~c}else a=0,t.child=null;return Bh(e,t,c,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&as(t,c!==null?c.cachePool:null),c!==null?_p(t,c):xc(),jp(t);else return a=t.lanes=536870912,Bh(e,t,c!==null?c.baseLanes|n:n,n,a)}else c!==null?(as(t,c.cachePool),_p(t,c),wa(),t.memoizedState=null):(e!==null&&as(t,null),xc(),wa());return Qt(e,t,s,n),t.child}function ai(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Bh(e,t,n,a,s){var c=gc();return c=c===null?null:{parent:Nt._currentValue,pool:c},t.memoizedState={baseLanes:n,cachePool:c},e!==null&&as(t,null),xc(),jp(t),e!==null&&Ko(e,t,a,!0),t.childLanes=s,null}function ks(e,t){return t=xs({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Nh(e,t,n){return fo(t,e.child,null,n),e=ks(t,t.pendingProps),e.flags|=2,Rr(t),t.memoizedState=null,e}function my(e,t,n){var a=t.pendingProps,s=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(We){if(a.mode==="hidden")return e=ks(t,a),t.lanes=536870912,ai(null,e);if(Cc(t),(e=ut)?(e=Vm(e,Qr),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:pa!==null?{id:bn,overflow:yn}:null,retryLane:536870912,hydrationErrors:null},n=pp(e),n.return=t,t.child=n,Wt=t,ut=null)):e=null,e===null)throw ma(t);return t.lanes=536870912,null}return ks(t,a)}var c=e.memoizedState;if(c!==null){var p=c.dehydrated;if(Cc(t),s)if(t.flags&256)t.flags&=-257,t=Nh(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(u(558));else if(jt||Ko(e,t,n,!1),s=(n&e.childLanes)!==0,jt||s){if(a=lt,a!==null&&(p=Dn(a,n),p!==0&&p!==c.retryLane))throw c.retryLane=p,no(e,p),wr(a,e,p),Wc;_s(),t=Nh(e,t,n)}else e=c.treeContext,ut=Kr(p.nextSibling),Wt=t,We=!0,ha=null,Qr=!1,e!==null&&gp(t,e),t=ks(t,a),t.flags|=4096;return t}return e=On(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function ws(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(u(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function Hc(e,t,n,a,s){return io(t),n=Sc(e,t,n,a,void 0,s),a=Dc(),e!==null&&!jt?(Ac(e,t,s),Mn(e,t,s)):(We&&a&&ic(t),t.flags|=1,Qt(e,t,n,s),t.child)}function _h(e,t,n,a,s,c){return io(t),t.updateQueue=null,n=Op(t,a,n,s),Rp(e),a=Dc(),e!==null&&!jt?(Ac(e,t,c),Mn(e,t,c)):(We&&a&&ic(t),t.flags|=1,Qt(e,t,n,c),t.child)}function jh(e,t,n,a,s){if(io(t),t.stateNode===null){var c=Vo,p=n.contextType;typeof p=="object"&&p!==null&&(c=Ht(p)),c=new n(a,c),t.memoizedState=c.state!==null&&c.state!==void 0?c.state:null,c.updater=qc,t.stateNode=c,c._reactInternals=t,c=t.stateNode,c.props=a,c.state=t.memoizedState,c.refs={},bc(t),p=n.contextType,c.context=typeof p=="object"&&p!==null?Ht(p):Vo,c.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&(Uc(t,n,p,a),c.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof c.getSnapshotBeforeUpdate=="function"||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(p=c.state,typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount(),p!==c.state&&qc.enqueueReplaceState(c,c.state,null),Zl(t,a,c,s),Gl(),c.state=t.memoizedState),typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){c=t.stateNode;var m=t.memoizedProps,x=ho(n,m);c.props=x;var j=c.context,q=n.contextType;p=Vo,typeof q=="object"&&q!==null&&(p=Ht(q));var K=n.getDerivedStateFromProps;q=typeof K=="function"||typeof c.getSnapshotBeforeUpdate=="function",m=t.pendingProps!==m,q||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(m||j!==p)&&bh(t,c,a,p),va=!1;var R=t.memoizedState;c.state=R,Zl(t,a,c,s),Gl(),j=t.memoizedState,m||R!==j||va?(typeof K=="function"&&(Uc(t,n,K,a),j=t.memoizedState),(x=va||vh(t,n,x,a,R,j,p))?(q||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount()),typeof c.componentDidMount=="function"&&(t.flags|=4194308)):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=j),c.props=a,c.state=j,c.context=p,a=x):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{c=t.stateNode,yc(e,t),p=t.memoizedProps,q=ho(n,p),c.props=q,K=t.pendingProps,R=c.context,j=n.contextType,x=Vo,typeof j=="object"&&j!==null&&(x=Ht(j)),m=n.getDerivedStateFromProps,(j=typeof m=="function"||typeof c.getSnapshotBeforeUpdate=="function")||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(p!==K||R!==x)&&bh(t,c,a,x),va=!1,R=t.memoizedState,c.state=R,Zl(t,a,c,s),Gl();var L=t.memoizedState;p!==K||R!==L||va||e!==null&&e.dependencies!==null&&rs(e.dependencies)?(typeof m=="function"&&(Uc(t,n,m,a),L=t.memoizedState),(q=va||vh(t,n,q,a,R,L,x)||e!==null&&e.dependencies!==null&&rs(e.dependencies))?(j||typeof c.UNSAFE_componentWillUpdate!="function"&&typeof c.componentWillUpdate!="function"||(typeof c.componentWillUpdate=="function"&&c.componentWillUpdate(a,L,x),typeof c.UNSAFE_componentWillUpdate=="function"&&c.UNSAFE_componentWillUpdate(a,L,x)),typeof c.componentDidUpdate=="function"&&(t.flags|=4),typeof c.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&R===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&R===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=L),c.props=a,c.state=L,c.context=x,a=q):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&R===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&R===e.memoizedState||(t.flags|=1024),a=!1)}return c=a,ws(e,t),a=(t.flags&128)!==0,c||a?(c=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:c.render(),t.flags|=1,e!==null&&a?(t.child=fo(t,e.child,null,s),t.child=fo(t,null,n,s)):Qt(e,t,n,s),t.memoizedState=c.state,e=t.child):e=Mn(e,t,s),e}function Rh(e,t,n,a){return oo(),t.flags|=256,Qt(e,t,n,a),t.child}var Qc={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Kc(e){return{baseLanes:e,cachePool:xp()}}function Xc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=zr),e}function Oh(e,t,n){var a=t.pendingProps,s=!1,c=(t.flags&128)!==0,p;if((p=c)||(p=e!==null&&e.memoizedState===null?!1:(Ct.current&2)!==0),p&&(s=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(We){if(s?ka(t):wa(),(e=ut)?(e=Vm(e,Qr),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:pa!==null?{id:bn,overflow:yn}:null,retryLane:536870912,hydrationErrors:null},n=pp(e),n.return=t,t.child=n,Wt=t,ut=null)):e=null,e===null)throw ma(t);return Bd(e)?t.lanes=32:t.lanes=536870912,null}var m=a.children;return a=a.fallback,s?(wa(),s=t.mode,m=xs({mode:"hidden",children:m},s),a=ao(a,s,n,null),m.return=t,a.return=t,m.sibling=a,t.child=m,a=t.child,a.memoizedState=Kc(n),a.childLanes=Xc(e,p,n),t.memoizedState=Qc,ai(null,a)):(ka(t),Jc(t,m))}var x=e.memoizedState;if(x!==null&&(m=x.dehydrated,m!==null)){if(c)t.flags&256?(ka(t),t.flags&=-257,t=Yc(e,t,n)):t.memoizedState!==null?(wa(),t.child=e.child,t.flags|=128,t=null):(wa(),m=a.fallback,s=t.mode,a=xs({mode:"visible",children:a.children},s),m=ao(m,s,n,null),m.flags|=2,a.return=t,m.return=t,a.sibling=m,t.child=a,fo(t,e.child,null,n),a=t.child,a.memoizedState=Kc(n),a.childLanes=Xc(e,p,n),t.memoizedState=Qc,t=ai(null,a));else if(ka(t),Bd(m)){if(p=m.nextSibling&&m.nextSibling.dataset,p)var j=p.dgst;p=j,a=Error(u(419)),a.stack="",a.digest=p,Hl({value:a,source:null,stack:null}),t=Yc(e,t,n)}else if(jt||Ko(e,t,n,!1),p=(n&e.childLanes)!==0,jt||p){if(p=lt,p!==null&&(a=Dn(p,n),a!==0&&a!==x.retryLane))throw x.retryLane=a,no(e,a),wr(p,e,a),Wc;Ad(m)||_s(),t=Yc(e,t,n)}else Ad(m)?(t.flags|=192,t.child=e.child,t=null):(e=x.treeContext,ut=Kr(m.nextSibling),Wt=t,We=!0,ha=null,Qr=!1,e!==null&&gp(t,e),t=Jc(t,a.children),t.flags|=4096);return t}return s?(wa(),m=a.fallback,s=t.mode,x=e.child,j=x.sibling,a=On(x,{mode:"hidden",children:a.children}),a.subtreeFlags=x.subtreeFlags&65011712,j!==null?m=On(j,m):(m=ao(m,s,n,null),m.flags|=2),m.return=t,a.return=t,a.sibling=m,t.child=a,ai(null,a),a=t.child,m=e.child.memoizedState,m===null?m=Kc(n):(s=m.cachePool,s!==null?(x=Nt._currentValue,s=s.parent!==x?{parent:x,pool:x}:s):s=xp(),m={baseLanes:m.baseLanes|n,cachePool:s}),a.memoizedState=m,a.childLanes=Xc(e,p,n),t.memoizedState=Qc,ai(e.child,a)):(ka(t),n=e.child,e=n.sibling,n=On(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function Jc(e,t){return t=xs({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function xs(e,t){return e=_r(22,e,null,t),e.lanes=0,e}function Yc(e,t,n){return fo(t,e.child,null,n),e=Jc(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function zh(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),fc(e.return,t,n)}function Gc(e,t,n,a,s,c){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:s,treeForkCount:c}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=s,p.treeForkCount=c)}function Ph(e,t,n){var a=t.pendingProps,s=a.revealOrder,c=a.tail;a=a.children;var p=Ct.current,m=(p&2)!==0;if(m?(p=p&1|2,t.flags|=128):p&=1,J(Ct,p),Qt(e,t,a,n),a=We?Wl:0,!m&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&zh(e,n,t);else if(e.tag===19)zh(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(s){case"forwards":for(n=t.child,s=null;n!==null;)e=n.alternate,e!==null&&cs(e)===null&&(s=n),n=n.sibling;n=s,n===null?(s=t.child,t.child=null):(s=n.sibling,n.sibling=null),Gc(t,!1,s,n,c,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,s=t.child,t.child=null;s!==null;){if(e=s.alternate,e!==null&&cs(e)===null){t.child=s;break}e=s.sibling,s.sibling=n,n=s,s=e}Gc(t,!0,n,null,c,a);break;case"together":Gc(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function Mn(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),Ca|=t.lanes,(n&t.childLanes)===0)if(e!==null){if(Ko(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(u(153));if(t.child!==null){for(e=t.child,n=On(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=On(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function Zc(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&rs(e)))}function gy(e,t,n){switch(t.tag){case 3:Xe(t,t.stateNode.containerInfo),ga(t,Nt,e.memoizedState.cache),oo();break;case 27:case 5:pt(t);break;case 4:Xe(t,t.stateNode.containerInfo);break;case 10:ga(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Cc(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(ka(t),t.flags|=128,null):(n&t.child.childLanes)!==0?Oh(e,t,n):(ka(t),e=Mn(e,t,n),e!==null?e.sibling:null);ka(t);break;case 19:var s=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||(Ko(e,t,n,!1),a=(n&t.childLanes)!==0),s){if(a)return Ph(e,t,n);t.flags|=128}if(s=t.memoizedState,s!==null&&(s.rendering=null,s.tail=null,s.lastEffect=null),J(Ct,Ct.current),a)break;return null;case 22:return t.lanes=0,Ah(e,t,n,t.pendingProps);case 24:ga(t,Nt,e.memoizedState.cache)}return Mn(e,t,n)}function Th(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)jt=!0;else{if(!Zc(e,n)&&(t.flags&128)===0)return jt=!1,gy(e,t,n);jt=(e.flags&131072)!==0}else jt=!1,We&&(t.flags&1048576)!==0&&mp(t,Wl,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=uo(t.elementType),t.type=e,typeof e=="function")ac(e)?(a=ho(e,a),t.tag=1,t=jh(null,t,e,a,n)):(t.tag=0,t=Hc(null,t,e,a,n));else{if(e!=null){var s=e.$$typeof;if(s===E){t.tag=11,t=Fh(null,t,e,a,n);break e}else if(s===X){t.tag=14,t=Sh(null,t,e,a,n);break e}}throw t=Ee(e)||e,Error(u(306,t,""))}}return t;case 0:return Hc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,s=ho(a,t.pendingProps),jh(e,t,a,s,n);case 3:e:{if(Xe(t,t.stateNode.containerInfo),e===null)throw Error(u(387));a=t.pendingProps;var c=t.memoizedState;s=c.element,yc(e,t),Zl(t,a,null,n);var p=t.memoizedState;if(a=p.cache,ga(t,Nt,a),a!==c.cache&&pc(t,[Nt],n,!0),Gl(),a=p.element,c.isDehydrated)if(c={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=c,t.memoizedState=c,t.flags&256){t=Rh(e,t,a,n);break e}else if(a!==s){s=Vr(Error(u(424)),t),Hl(s),t=Rh(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(ut=Kr(e.firstChild),Wt=t,We=!0,ha=null,Qr=!0,n=Ap(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(oo(),a===s){t=Mn(e,t,n);break e}Qt(e,t,a,n)}t=t.child}return t;case 26:return ws(e,t),e===null?(n=Jm(t.type,null,t.pendingProps,null))?t.memoizedState=n:We||(n=t.type,e=t.pendingProps,a=Ms(te.current).createElement(n),a[At]=t,a[wt]=e,Kt(a,n,e),xt(a),t.stateNode=a):t.memoizedState=Jm(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return pt(t),e===null&&We&&(a=t.stateNode=Qm(t.type,t.pendingProps,te.current),Wt=t,Qr=!0,s=ut,Ba(t.type)?(Nd=s,ut=Kr(a.firstChild)):ut=s),Qt(e,t,t.pendingProps.children,n),ws(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&We&&((s=a=ut)&&(a=Vy(a,t.type,t.pendingProps,Qr),a!==null?(t.stateNode=a,Wt=t,ut=Kr(a.firstChild),Qr=!1,s=!0):s=!1),s||ma(t)),pt(t),s=t.type,c=t.pendingProps,p=e!==null?e.memoizedProps:null,a=c.children,Fd(s,c)?a=null:p!==null&&Fd(s,p)&&(t.flags|=32),t.memoizedState!==null&&(s=Sc(e,t,iy,null,null,n),yi._currentValue=s),ws(e,t),Qt(e,t,a,n),t.child;case 6:return e===null&&We&&((e=n=ut)&&(n=Wy(n,t.pendingProps,Qr),n!==null?(t.stateNode=n,Wt=t,ut=null,e=!0):e=!1),e||ma(t)),null;case 13:return Oh(e,t,n);case 4:return Xe(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=fo(t,null,a,n):Qt(e,t,a,n),t.child;case 11:return Fh(e,t,t.type,t.pendingProps,n);case 7:return Qt(e,t,t.pendingProps,n),t.child;case 8:return Qt(e,t,t.pendingProps.children,n),t.child;case 12:return Qt(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,ga(t,t.type,a.value),Qt(e,t,a.children,n),t.child;case 9:return s=t.type._context,a=t.pendingProps.children,io(t),s=Ht(s),a=a(s),t.flags|=1,Qt(e,t,a,n),t.child;case 14:return Sh(e,t,t.type,t.pendingProps,n);case 15:return Dh(e,t,t.type,t.pendingProps,n);case 19:return Ph(e,t,n);case 31:return my(e,t,n);case 22:return Ah(e,t,n,t.pendingProps);case 24:return io(t),a=Ht(Nt),e===null?(s=gc(),s===null&&(s=lt,c=hc(),s.pooledCache=c,c.refCount++,c!==null&&(s.pooledCacheLanes|=n),s=c),t.memoizedState={parent:a,cache:s},bc(t),ga(t,Nt,s)):((e.lanes&n)!==0&&(yc(e,t),Zl(t,null,null,n),Gl()),s=e.memoizedState,c=t.memoizedState,s.parent!==a?(s={parent:a,cache:a},t.memoizedState=s,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=s),ga(t,Nt,a)):(a=c.cache,ga(t,Nt,a),a!==s.cache&&pc(t,[Nt],n,!0))),Qt(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(u(156,t.tag))}function $n(e){e.flags|=4}function ed(e,t,n,a,s){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(s&335544128)===s)if(e.stateNode.complete)e.flags|=8192;else if(cm())e.flags|=8192;else throw co=ls,vc}else e.flags&=-16777217}function Lh(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!tg(t))if(cm())e.flags|=8192;else throw co=ls,vc}function Es(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Tt():536870912,e.lanes|=t,ll|=t)}function oi(e,t){if(!We)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function ct(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var s=e.child;s!==null;)n|=s.lanes|s.childLanes,a|=s.subtreeFlags&65011712,a|=s.flags&65011712,s.return=e,s=s.sibling;else for(s=e.child;s!==null;)n|=s.lanes|s.childLanes,a|=s.subtreeFlags,a|=s.flags,s.return=e,s=s.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function vy(e,t,n){var a=t.pendingProps;switch(sc(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return ct(t),null;case 1:return ct(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),Tn(Nt),Te(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(Qo(t)?$n(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,cc())),ct(t),null;case 26:var s=t.type,c=t.memoizedState;return e===null?($n(t),c!==null?(ct(t),Lh(t,c)):(ct(t),ed(t,s,null,a,n))):c?c!==e.memoizedState?($n(t),ct(t),Lh(t,c)):(ct(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&$n(t),ct(t),ed(t,s,e,a,n)),null;case 27:if(He(t),n=te.current,s=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&$n(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return ct(t),null}e=Z.current,Qo(t)?vp(t):(e=Qm(s,a,n),t.stateNode=e,$n(t))}return ct(t),null;case 5:if(He(t),s=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&$n(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return ct(t),null}if(c=Z.current,Qo(t))vp(t);else{var p=Ms(te.current);switch(c){case 1:c=p.createElementNS("http://www.w3.org/2000/svg",s);break;case 2:c=p.createElementNS("http://www.w3.org/1998/Math/MathML",s);break;default:switch(s){case"svg":c=p.createElementNS("http://www.w3.org/2000/svg",s);break;case"math":c=p.createElementNS("http://www.w3.org/1998/Math/MathML",s);break;case"script":c=p.createElement("div"),c.innerHTML="<script><\/script>",c=c.removeChild(c.firstChild);break;case"select":c=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?c.multiple=!0:a.size&&(c.size=a.size);break;default:c=typeof a.is=="string"?p.createElement(s,{is:a.is}):p.createElement(s)}}c[At]=t,c[wt]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)c.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=c;e:switch(Kt(c,s,a),s){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&$n(t)}}return ct(t),ed(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&$n(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(u(166));if(e=te.current,Qo(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,s=Wt,s!==null)switch(s.tag){case 27:case 5:a=s.memoizedProps}e[At]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||Pm(e.nodeValue,n)),e||ma(t,!0)}else e=Ms(e).createTextNode(a),e[At]=t,t.stateNode=e}return ct(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=Qo(t),n!==null){if(e===null){if(!a)throw Error(u(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(557));e[At]=t}else oo(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;ct(t),e=!1}else n=cc(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(Rr(t),t):(Rr(t),null);if((t.flags&128)!==0)throw Error(u(558))}return ct(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(s=Qo(t),a!==null&&a.dehydrated!==null){if(e===null){if(!s)throw Error(u(318));if(s=t.memoizedState,s=s!==null?s.dehydrated:null,!s)throw Error(u(317));s[At]=t}else oo(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;ct(t),s=!1}else s=cc(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=s),s=!0;if(!s)return t.flags&256?(Rr(t),t):(Rr(t),null)}return Rr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,s=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(s=a.alternate.memoizedState.cachePool.pool),c=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(c=a.memoizedState.cachePool.pool),c!==s&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),Es(t,t.updateQueue),ct(t),null);case 4:return Te(),e===null&&kd(t.stateNode.containerInfo),ct(t),null;case 10:return Tn(t.type),ct(t),null;case 19:if(T(Ct),a=t.memoizedState,a===null)return ct(t),null;if(s=(t.flags&128)!==0,c=a.rendering,c===null)if(s)oi(a,!1);else{if(kt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(c=cs(e),c!==null){for(t.flags|=128,oi(a,!1),e=c.updateQueue,t.updateQueue=e,Es(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)fp(n,e),n=n.sibling;return J(Ct,Ct.current&1|2),We&&zn(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&zt()>As&&(t.flags|=128,s=!0,oi(a,!1),t.lanes=4194304)}else{if(!s)if(e=cs(c),e!==null){if(t.flags|=128,s=!0,e=e.updateQueue,t.updateQueue=e,Es(t,e),oi(a,!0),a.tail===null&&a.tailMode==="hidden"&&!c.alternate&&!We)return ct(t),null}else 2*zt()-a.renderingStartTime>As&&n!==536870912&&(t.flags|=128,s=!0,oi(a,!1),t.lanes=4194304);a.isBackwards?(c.sibling=t.child,t.child=c):(e=a.last,e!==null?e.sibling=c:t.child=c,a.last=c)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=zt(),e.sibling=null,n=Ct.current,J(Ct,s?n&1|2:n&1),We&&zn(t,a.treeForkCount),e):(ct(t),null);case 22:case 23:return Rr(t),Ec(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(ct(t),t.subtreeFlags&6&&(t.flags|=8192)):ct(t),n=t.updateQueue,n!==null&&Es(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&T(so),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),Tn(Nt),ct(t),null;case 25:return null;case 30:return null}throw Error(u(156,t.tag))}function by(e,t){switch(sc(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return Tn(Nt),Te(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return He(t),null;case 31:if(t.memoizedState!==null){if(Rr(t),t.alternate===null)throw Error(u(340));oo()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(Rr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(u(340));oo()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return T(Ct),null;case 4:return Te(),null;case 10:return Tn(t.type),null;case 22:case 23:return Rr(t),Ec(),e!==null&&T(so),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return Tn(Nt),null;case 25:return null;default:return null}}function Ih(e,t){switch(sc(t),t.tag){case 3:Tn(Nt),Te();break;case 26:case 27:case 5:He(t);break;case 4:Te();break;case 31:t.memoizedState!==null&&Rr(t);break;case 13:Rr(t);break;case 19:T(Ct);break;case 10:Tn(t.type);break;case 22:case 23:Rr(t),Ec(),e!==null&&T(so);break;case 24:Tn(Nt)}}function li(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var s=a.next;n=s;do{if((n.tag&e)===e){a=void 0;var c=n.create,p=n.inst;a=c(),p.destroy=a}n=n.next}while(n!==s)}}catch(m){rt(t,t.return,m)}}function xa(e,t,n){try{var a=t.updateQueue,s=a!==null?a.lastEffect:null;if(s!==null){var c=s.next;a=c;do{if((a.tag&e)===e){var p=a.inst,m=p.destroy;if(m!==void 0){p.destroy=void 0,s=t;var x=n,j=m;try{j()}catch(q){rt(s,x,q)}}}a=a.next}while(a!==c)}}catch(q){rt(t,t.return,q)}}function Mh(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{Np(t,n)}catch(a){rt(e,e.return,a)}}}function $h(e,t,n){n.props=ho(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){rt(e,t,a)}}function ii(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(s){rt(e,t,s)}}function kn(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(s){rt(e,t,s)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(s){rt(e,t,s)}else n.current=null}function Uh(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(s){rt(e,e.return,s)}}function td(e,t,n){try{var a=e.stateNode;Ly(a,e.type,n,t),a[wt]=t}catch(s){rt(e,e.return,s)}}function qh(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Ba(e.type)||e.tag===4}function rd(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||qh(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Ba(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function nd(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=nn));else if(a!==4&&(a===27&&Ba(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(nd(e,t,n),e=e.sibling;e!==null;)nd(e,t,n),e=e.sibling}function Cs(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&Ba(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(Cs(e,t,n),e=e.sibling;e!==null;)Cs(e,t,n),e=e.sibling}function Vh(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,s=t.attributes;s.length;)t.removeAttributeNode(s[0]);Kt(t,a,n),t[At]=e,t[wt]=n}catch(c){rt(e,e.return,c)}}var Un=!1,Rt=!1,ad=!1,Wh=typeof WeakSet=="function"?WeakSet:Set,Vt=null;function yy(e,t){if(e=e.containerInfo,Ed=Qs,e=np(e),Yu(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var s=a.anchorOffset,c=a.focusNode;a=a.focusOffset;try{n.nodeType,c.nodeType}catch{n=null;break e}var p=0,m=-1,x=-1,j=0,q=0,K=e,R=null;t:for(;;){for(var L;K!==n||s!==0&&K.nodeType!==3||(m=p+s),K!==c||a!==0&&K.nodeType!==3||(x=p+a),K.nodeType===3&&(p+=K.nodeValue.length),(L=K.firstChild)!==null;)R=K,K=L;for(;;){if(K===e)break t;if(R===n&&++j===s&&(m=p),R===c&&++q===a&&(x=p),(L=K.nextSibling)!==null)break;K=R,R=K.parentNode}K=L}n=m===-1||x===-1?null:{start:m,end:x}}else n=null}n=n||{start:0,end:0}}else n=null;for(Cd={focusedElem:e,selectionRange:n},Qs=!1,Vt=t;Vt!==null;)if(t=Vt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Vt=e;else for(;Vt!==null;){switch(t=Vt,c=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)s=e[n],s.ref.impl=s.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&c!==null){e=void 0,n=t,s=c.memoizedProps,c=c.memoizedState,a=n.stateNode;try{var ce=ho(n.type,s);e=a.getSnapshotBeforeUpdate(ce,c),a.__reactInternalSnapshotBeforeUpdate=e}catch(Fe){rt(n,n.return,Fe)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)Dd(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Dd(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(u(163))}if(e=t.sibling,e!==null){e.return=t.return,Vt=e;break}Vt=t.return}}function Hh(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:Vn(e,n),a&4&&li(5,n);break;case 1:if(Vn(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){rt(n,n.return,p)}else{var s=ho(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(s,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){rt(n,n.return,p)}}a&64&&Mh(n),a&512&&ii(n,n.return);break;case 3:if(Vn(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{Np(e,t)}catch(p){rt(n,n.return,p)}}break;case 27:t===null&&a&4&&Vh(n);case 26:case 5:Vn(e,n),t===null&&a&4&&Uh(n),a&512&&ii(n,n.return);break;case 12:Vn(e,n);break;case 31:Vn(e,n),a&4&&Xh(e,n);break;case 13:Vn(e,n),a&4&&Jh(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Ay.bind(null,n),Hy(e,n))));break;case 22:if(a=n.memoizedState!==null||Un,!a){t=t!==null&&t.memoizedState!==null||Rt,s=Un;var c=Rt;Un=a,(Rt=t)&&!c?Wn(e,n,(n.subtreeFlags&8772)!==0):Vn(e,n),Un=s,Rt=c}break;case 30:break;default:Vn(e,n)}}function Qh(e){var t=e.alternate;t!==null&&(e.alternate=null,Qh(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&gn(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var mt=null,vr=!1;function qn(e,t,n){for(n=n.child;n!==null;)Kh(e,t,n),n=n.sibling}function Kh(e,t,n){if(Pt&&typeof Pt.onCommitFiberUnmount=="function")try{Pt.onCommitFiberUnmount(dn,n)}catch{}switch(n.tag){case 26:Rt||kn(n,t),qn(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:Rt||kn(n,t);var a=mt,s=vr;Ba(n.type)&&(mt=n.stateNode,vr=!1),qn(e,t,n),gi(n.stateNode),mt=a,vr=s;break;case 5:Rt||kn(n,t);case 6:if(a=mt,s=vr,mt=null,qn(e,t,n),mt=a,vr=s,mt!==null)if(vr)try{(mt.nodeType===9?mt.body:mt.nodeName==="HTML"?mt.ownerDocument.body:mt).removeChild(n.stateNode)}catch(c){rt(n,t,c)}else try{mt.removeChild(n.stateNode)}catch(c){rt(n,t,c)}break;case 18:mt!==null&&(vr?(e=mt,Um(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),hl(e)):Um(mt,n.stateNode));break;case 4:a=mt,s=vr,mt=n.stateNode.containerInfo,vr=!0,qn(e,t,n),mt=a,vr=s;break;case 0:case 11:case 14:case 15:xa(2,n,t),Rt||xa(4,n,t),qn(e,t,n);break;case 1:Rt||(kn(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&$h(n,t,a)),qn(e,t,n);break;case 21:qn(e,t,n);break;case 22:Rt=(a=Rt)||n.memoizedState!==null,qn(e,t,n),Rt=a;break;default:qn(e,t,n)}}function Xh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{hl(e)}catch(n){rt(t,t.return,n)}}}function Jh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{hl(e)}catch(n){rt(t,t.return,n)}}function ky(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Wh),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Wh),t;default:throw Error(u(435,e.tag))}}function Fs(e,t){var n=ky(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var s=By.bind(null,e,a);a.then(s,s)}})}function br(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var s=n[a],c=e,p=t,m=p;e:for(;m!==null;){switch(m.tag){case 27:if(Ba(m.type)){mt=m.stateNode,vr=!1;break e}break;case 5:mt=m.stateNode,vr=!1;break e;case 3:case 4:mt=m.stateNode.containerInfo,vr=!0;break e}m=m.return}if(mt===null)throw Error(u(160));Kh(c,p,s),mt=null,vr=!1,c=s.alternate,c!==null&&(c.return=null),s.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Yh(t,e),t=t.sibling}var sn=null;function Yh(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:br(t,e),yr(e),a&4&&(xa(3,e,e.return),li(3,e),xa(5,e,e.return));break;case 1:br(t,e),yr(e),a&512&&(Rt||n===null||kn(n,n.return)),a&64&&Un&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var s=sn;if(br(t,e),yr(e),a&512&&(Rt||n===null||kn(n,n.return)),a&4){var c=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,s=s.ownerDocument||s;t:switch(a){case"title":c=s.getElementsByTagName("title")[0],(!c||c[mn]||c[At]||c.namespaceURI==="http://www.w3.org/2000/svg"||c.hasAttribute("itemprop"))&&(c=s.createElement(a),s.head.insertBefore(c,s.querySelector("head > title"))),Kt(c,a,n),c[At]=e,xt(c),a=c;break e;case"link":var p=Zm("link","href",s).get(a+(n.href||""));if(p){for(var m=0;m<p.length;m++)if(c=p[m],c.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&c.getAttribute("rel")===(n.rel==null?null:n.rel)&&c.getAttribute("title")===(n.title==null?null:n.title)&&c.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(m,1);break t}}c=s.createElement(a),Kt(c,a,n),s.head.appendChild(c);break;case"meta":if(p=Zm("meta","content",s).get(a+(n.content||""))){for(m=0;m<p.length;m++)if(c=p[m],c.getAttribute("content")===(n.content==null?null:""+n.content)&&c.getAttribute("name")===(n.name==null?null:n.name)&&c.getAttribute("property")===(n.property==null?null:n.property)&&c.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&c.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(m,1);break t}}c=s.createElement(a),Kt(c,a,n),s.head.appendChild(c);break;default:throw Error(u(468,a))}c[At]=e,xt(c),a=c}e.stateNode=a}else eg(s,e.type,e.stateNode);else e.stateNode=Gm(s,a,e.memoizedProps);else c!==a?(c===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):c.count--,a===null?eg(s,e.type,e.stateNode):Gm(s,a,e.memoizedProps)):a===null&&e.stateNode!==null&&td(e,e.memoizedProps,n.memoizedProps)}break;case 27:br(t,e),yr(e),a&512&&(Rt||n===null||kn(n,n.return)),n!==null&&a&4&&td(e,e.memoizedProps,n.memoizedProps);break;case 5:if(br(t,e),yr(e),a&512&&(Rt||n===null||kn(n,n.return)),e.flags&32){s=e.stateNode;try{gr(s,"")}catch(ce){rt(e,e.return,ce)}}a&4&&e.stateNode!=null&&(s=e.memoizedProps,td(e,s,n!==null?n.memoizedProps:s)),a&1024&&(ad=!0);break;case 6:if(br(t,e),yr(e),a&4){if(e.stateNode===null)throw Error(u(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(ce){rt(e,e.return,ce)}}break;case 3:if(qs=null,s=sn,sn=$s(t.containerInfo),br(t,e),sn=s,yr(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{hl(t.containerInfo)}catch(ce){rt(e,e.return,ce)}ad&&(ad=!1,Gh(e));break;case 4:a=sn,sn=$s(e.stateNode.containerInfo),br(t,e),yr(e),sn=a;break;case 12:br(t,e),yr(e);break;case 31:br(t,e),yr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 13:br(t,e),yr(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(Ds=zt()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 22:s=e.memoizedState!==null;var x=n!==null&&n.memoizedState!==null,j=Un,q=Rt;if(Un=j||s,Rt=q||x,br(t,e),Rt=q,Un=j,yr(e),a&8192)e:for(t=e.stateNode,t._visibility=s?t._visibility&-2:t._visibility|1,s&&(n===null||x||Un||Rt||mo(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){x=n=t;try{if(c=x.stateNode,s)p=c.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{m=x.stateNode;var K=x.memoizedProps.style,R=K!=null&&K.hasOwnProperty("display")?K.display:null;m.style.display=R==null||typeof R=="boolean"?"":(""+R).trim()}}catch(ce){rt(x,x.return,ce)}}}else if(t.tag===6){if(n===null){x=t;try{x.stateNode.nodeValue=s?"":x.memoizedProps}catch(ce){rt(x,x.return,ce)}}}else if(t.tag===18){if(n===null){x=t;try{var L=x.stateNode;s?qm(L,!0):qm(x.stateNode,!1)}catch(ce){rt(x,x.return,ce)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,Fs(e,n))));break;case 19:br(t,e),yr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fs(e,a)));break;case 30:break;case 21:break;default:br(t,e),yr(e)}}function yr(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(qh(a)){n=a;break}a=a.return}if(n==null)throw Error(u(160));switch(n.tag){case 27:var s=n.stateNode,c=rd(e);Cs(e,c,s);break;case 5:var p=n.stateNode;n.flags&32&&(gr(p,""),n.flags&=-33);var m=rd(e);Cs(e,m,p);break;case 3:case 4:var x=n.stateNode.containerInfo,j=rd(e);nd(e,j,x);break;default:throw Error(u(161))}}catch(q){rt(e,e.return,q)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Gh(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Gh(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function Vn(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Hh(e,t.alternate,t),t=t.sibling}function mo(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:xa(4,t,t.return),mo(t);break;case 1:kn(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&$h(t,t.return,n),mo(t);break;case 27:gi(t.stateNode);case 26:case 5:kn(t,t.return),mo(t);break;case 22:t.memoizedState===null&&mo(t);break;case 30:mo(t);break;default:mo(t)}e=e.sibling}}function Wn(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,s=e,c=t,p=c.flags;switch(c.tag){case 0:case 11:case 15:Wn(s,c,n),li(4,c);break;case 1:if(Wn(s,c,n),a=c,s=a.stateNode,typeof s.componentDidMount=="function")try{s.componentDidMount()}catch(j){rt(a,a.return,j)}if(a=c,s=a.updateQueue,s!==null){var m=a.stateNode;try{var x=s.shared.hiddenCallbacks;if(x!==null)for(s.shared.hiddenCallbacks=null,s=0;s<x.length;s++)Bp(x[s],m)}catch(j){rt(a,a.return,j)}}n&&p&64&&Mh(c),ii(c,c.return);break;case 27:Vh(c);case 26:case 5:Wn(s,c,n),n&&a===null&&p&4&&Uh(c),ii(c,c.return);break;case 12:Wn(s,c,n);break;case 31:Wn(s,c,n),n&&p&4&&Xh(s,c);break;case 13:Wn(s,c,n),n&&p&4&&Jh(s,c);break;case 22:c.memoizedState===null&&Wn(s,c,n),ii(c,c.return);break;case 30:break;default:Wn(s,c,n)}t=t.sibling}}function od(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&Ql(n))}function ld(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ql(e))}function un(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Zh(e,t,n,a),t=t.sibling}function Zh(e,t,n,a){var s=t.flags;switch(t.tag){case 0:case 11:case 15:un(e,t,n,a),s&2048&&li(9,t);break;case 1:un(e,t,n,a);break;case 3:un(e,t,n,a),s&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ql(e)));break;case 12:if(s&2048){un(e,t,n,a),e=t.stateNode;try{var c=t.memoizedProps,p=c.id,m=c.onPostCommit;typeof m=="function"&&m(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(x){rt(t,t.return,x)}}else un(e,t,n,a);break;case 31:un(e,t,n,a);break;case 13:un(e,t,n,a);break;case 23:break;case 22:c=t.stateNode,p=t.alternate,t.memoizedState!==null?c._visibility&2?un(e,t,n,a):si(e,t):c._visibility&2?un(e,t,n,a):(c._visibility|=2,nl(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),s&2048&&od(p,t);break;case 24:un(e,t,n,a),s&2048&&ld(t.alternate,t);break;default:un(e,t,n,a)}}function nl(e,t,n,a,s){for(s=s&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var c=e,p=t,m=n,x=a,j=p.flags;switch(p.tag){case 0:case 11:case 15:nl(c,p,m,x,s),li(8,p);break;case 23:break;case 22:var q=p.stateNode;p.memoizedState!==null?q._visibility&2?nl(c,p,m,x,s):si(c,p):(q._visibility|=2,nl(c,p,m,x,s)),s&&j&2048&&od(p.alternate,p);break;case 24:nl(c,p,m,x,s),s&&j&2048&&ld(p.alternate,p);break;default:nl(c,p,m,x,s)}t=t.sibling}}function si(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,s=a.flags;switch(a.tag){case 22:si(n,a),s&2048&&od(a.alternate,a);break;case 24:si(n,a),s&2048&&ld(a.alternate,a);break;default:si(n,a)}t=t.sibling}}var ui=8192;function al(e,t,n){if(e.subtreeFlags&ui)for(e=e.child;e!==null;)em(e,t,n),e=e.sibling}function em(e,t,n){switch(e.tag){case 26:al(e,t,n),e.flags&ui&&e.memoizedState!==null&&ak(n,sn,e.memoizedState,e.memoizedProps);break;case 5:al(e,t,n);break;case 3:case 4:var a=sn;sn=$s(e.stateNode.containerInfo),al(e,t,n),sn=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=ui,ui=16777216,al(e,t,n),ui=a):al(e,t,n));break;default:al(e,t,n)}}function tm(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function ci(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Vt=a,nm(a,e)}tm(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)rm(e),e=e.sibling}function rm(e){switch(e.tag){case 0:case 11:case 15:ci(e),e.flags&2048&&xa(9,e,e.return);break;case 3:ci(e);break;case 12:ci(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Ss(e)):ci(e);break;default:ci(e)}}function Ss(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Vt=a,nm(a,e)}tm(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:xa(8,t,t.return),Ss(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,Ss(t));break;default:Ss(t)}e=e.sibling}}function nm(e,t){for(;Vt!==null;){var n=Vt;switch(n.tag){case 0:case 11:case 15:xa(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:Ql(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,Vt=a;else e:for(n=e;Vt!==null;){a=Vt;var s=a.sibling,c=a.return;if(Qh(a),a===n){Vt=null;break e}if(s!==null){s.return=c,Vt=s;break e}Vt=c}}}var wy={getCacheForType:function(e){var t=Ht(Nt),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return Ht(Nt).controller.signal}},xy=typeof WeakMap=="function"?WeakMap:Map,et=0,lt=null,Me=null,qe=0,tt=0,Or=null,Ea=!1,ol=!1,id=!1,Hn=0,kt=0,Ca=0,go=0,sd=0,zr=0,ll=0,di=null,kr=null,ud=!1,Ds=0,am=0,As=1/0,Bs=null,Fa=null,Lt=0,Sa=null,il=null,Qn=0,cd=0,dd=null,om=null,fi=0,fd=null;function Pr(){return(et&2)!==0&&qe!==0?qe&-qe:V.T!==null?bd():pn()}function lm(){if(zr===0)if((qe&536870912)===0||We){var e=la;la<<=1,(la&3932160)===0&&(la=262144),zr=e}else zr=536870912;return e=jr.current,e!==null&&(e.flags|=32),zr}function wr(e,t,n){(e===lt&&(tt===2||tt===9)||e.cancelPendingCommit!==null)&&(sl(e,0),Da(e,qe,zr,!1)),en(e,n),((et&2)===0||e!==lt)&&(e===lt&&((et&2)===0&&(go|=n),kt===4&&Da(e,qe,zr,!1)),wn(e))}function im(e,t,n){if((et&6)!==0)throw Error(u(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||Sn(e,t),s=a?Fy(e,t):hd(e,t,!0),c=a;do{if(s===0){ol&&!a&&Da(e,t,0,!1);break}else{if(n=e.current.alternate,c&&!Ey(n)){s=hd(e,t,!1),c=!1;continue}if(s===2){if(c=t,e.errorRecoveryDisabledLanes&c)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var m=e;s=di;var x=m.current.memoizedState.isDehydrated;if(x&&(sl(m,p).flags|=256),p=hd(m,p,!1),p!==2){if(id&&!x){m.errorRecoveryDisabledLanes|=c,go|=c,s=4;break e}c=kr,kr=s,c!==null&&(kr===null?kr=c:kr.push.apply(kr,c))}s=p}if(c=!1,s!==2)continue}}if(s===1){sl(e,0),Da(e,t,0,!0);break}e:{switch(a=e,c=s,c){case 0:case 1:throw Error(u(345));case 4:if((t&4194048)!==t)break;case 6:Da(a,t,zr,!Ea);break e;case 2:kr=null;break;case 3:case 5:break;default:throw Error(u(329))}if((t&62914560)===t&&(s=Ds+300-zt(),10<s)){if(Da(a,t,zr,!Ea),Fn(a,0,!0)!==0)break e;Qn=t,a.timeoutHandle=Mm(sm.bind(null,a,n,kr,Bs,ud,t,zr,go,ll,Ea,c,"Throttled",-0,0),s);break e}sm(a,n,kr,Bs,ud,t,zr,go,ll,Ea,c,null,-0,0)}}break}while(!0);wn(e)}function sm(e,t,n,a,s,c,p,m,x,j,q,K,R,L){if(e.timeoutHandle=-1,K=t.subtreeFlags,K&8192||(K&16785408)===16785408){K={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:nn},em(t,c,K);var ce=(c&62914560)===c?Ds-zt():(c&4194048)===c?am-zt():0;if(ce=ok(K,ce),ce!==null){Qn=c,e.cancelPendingCommit=ce(gm.bind(null,e,t,c,n,a,s,p,m,x,q,K,null,R,L)),Da(e,c,p,!j);return}}gm(e,t,c,n,a,s,p,m,x)}function Ey(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var s=n[a],c=s.getSnapshot;s=s.value;try{if(!Nr(c(),s))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Da(e,t,n,a){t&=~sd,t&=~go,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var s=t;0<s;){var c=31-Yt(s),p=1<<c;a[c]=-1,s&=~p}n!==0&&Dr(e,n,t)}function Ns(){return(et&6)===0?(pi(0),!1):!0}function pd(){if(Me!==null){if(tt===0)var e=Me.return;else e=Me,Pn=lo=null,Bc(e),Go=null,Xl=0,e=Me;for(;e!==null;)Ih(e.alternate,e),e=e.return;Me=null}}function sl(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,$y(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),Qn=0,pd(),lt=e,Me=n=On(e.current,null),qe=t,tt=0,Or=null,Ea=!1,ol=Sn(e,t),id=!1,ll=zr=sd=go=Ca=kt=0,kr=di=null,ud=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var s=31-Yt(a),c=1<<s;t|=e[s],a&=~c}return Hn=t,Yi(),n}function um(e,t){Ne=null,V.H=ni,t===Yo||t===os?(t=Fp(),tt=3):t===vc?(t=Fp(),tt=4):tt=t===Wc?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,Or=t,Me===null&&(kt=1,ys(e,Vr(t,e.current)))}function cm(){var e=jr.current;return e===null?!0:(qe&4194048)===qe?ln===null:(qe&62914560)===qe||(qe&536870912)!==0?e===ln:!1}function dm(){var e=V.H;return V.H=ni,e===null?ni:e}function fm(){var e=V.A;return V.A=wy,e}function _s(){kt=4,Ea||(qe&4194048)!==qe&&jr.current!==null||(ol=!0),(Ca&134217727)===0&&(go&134217727)===0||lt===null||Da(lt,qe,zr,!1)}function hd(e,t,n){var a=et;et|=2;var s=dm(),c=fm();(lt!==e||qe!==t)&&(Bs=null,sl(e,t)),t=!1;var p=kt;e:do try{if(tt!==0&&Me!==null){var m=Me,x=Or;switch(tt){case 8:pd(),p=6;break e;case 3:case 2:case 9:case 6:jr.current===null&&(t=!0);var j=tt;if(tt=0,Or=null,ul(e,m,x,j),n&&ol){p=0;break e}break;default:j=tt,tt=0,Or=null,ul(e,m,x,j)}}Cy(),p=kt;break}catch(q){um(e,q)}while(!0);return t&&e.shellSuspendCounter++,Pn=lo=null,et=a,V.H=s,V.A=c,Me===null&&(lt=null,qe=0,Yi()),p}function Cy(){for(;Me!==null;)pm(Me)}function Fy(e,t){var n=et;et|=2;var a=dm(),s=fm();lt!==e||qe!==t?(Bs=null,As=zt()+500,sl(e,t)):ol=Sn(e,t);e:do try{if(tt!==0&&Me!==null){t=Me;var c=Or;t:switch(tt){case 1:tt=0,Or=null,ul(e,t,c,1);break;case 2:case 9:if(Ep(c)){tt=0,Or=null,hm(t);break}t=function(){tt!==2&&tt!==9||lt!==e||(tt=7),wn(e)},c.then(t,t);break e;case 3:tt=7;break e;case 4:tt=5;break e;case 7:Ep(c)?(tt=0,Or=null,hm(t)):(tt=0,Or=null,ul(e,t,c,7));break;case 5:var p=null;switch(Me.tag){case 26:p=Me.memoizedState;case 5:case 27:var m=Me;if(p?tg(p):m.stateNode.complete){tt=0,Or=null;var x=m.sibling;if(x!==null)Me=x;else{var j=m.return;j!==null?(Me=j,js(j)):Me=null}break t}}tt=0,Or=null,ul(e,t,c,5);break;case 6:tt=0,Or=null,ul(e,t,c,6);break;case 8:pd(),kt=6;break e;default:throw Error(u(462))}}Sy();break}catch(q){um(e,q)}while(!0);return Pn=lo=null,V.H=a,V.A=s,et=n,Me!==null?0:(lt=null,qe=0,Yi(),kt)}function Sy(){for(;Me!==null&&!bt();)pm(Me)}function pm(e){var t=Th(e.alternate,e,Hn);e.memoizedProps=e.pendingProps,t===null?js(e):Me=t}function hm(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=_h(n,t,t.pendingProps,t.type,void 0,qe);break;case 11:t=_h(n,t,t.pendingProps,t.type.render,t.ref,qe);break;case 5:Bc(t);default:Ih(n,t),t=Me=fp(t,Hn),t=Th(n,t,Hn)}e.memoizedProps=e.pendingProps,t===null?js(e):Me=t}function ul(e,t,n,a){Pn=lo=null,Bc(t),Go=null,Xl=0;var s=t.return;try{if(hy(e,s,t,n,qe)){kt=1,ys(e,Vr(n,e.current)),Me=null;return}}catch(c){if(s!==null)throw Me=s,c;kt=1,ys(e,Vr(n,e.current)),Me=null;return}t.flags&32768?(We||a===1?e=!0:ol||(qe&536870912)!==0?e=!1:(Ea=e=!0,(a===2||a===9||a===3||a===6)&&(a=jr.current,a!==null&&a.tag===13&&(a.flags|=16384))),mm(t,e)):js(t)}function js(e){var t=e;do{if((t.flags&32768)!==0){mm(t,Ea);return}e=t.return;var n=vy(t.alternate,t,Hn);if(n!==null){Me=n;return}if(t=t.sibling,t!==null){Me=t;return}Me=t=e}while(t!==null);kt===0&&(kt=5)}function mm(e,t){do{var n=by(e.alternate,e);if(n!==null){n.flags&=32767,Me=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Me=e;return}Me=e=n}while(e!==null);kt=6,Me=null}function gm(e,t,n,a,s,c,p,m,x){e.cancelPendingCommit=null;do Rs();while(Lt!==0);if((et&6)!==0)throw Error(u(327));if(t!==null){if(t===e.current)throw Error(u(177));if(c=t.lanes|t.childLanes,c|=rc,zl(e,n,c,p,m,x),e===lt&&(Me=lt=null,qe=0),il=t,Sa=e,Qn=n,cd=c,dd=s,om=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,Ny(Sr,function(){return wm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=V.T,V.T=null,s=I.p,I.p=2,p=et,et|=4;try{yy(e,t,n)}finally{et=p,I.p=s,V.T=a}}Lt=1,vm(),bm(),ym()}}function vm(){if(Lt===1){Lt=0;var e=Sa,t=il,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=V.T,V.T=null;var a=I.p;I.p=2;var s=et;et|=4;try{Yh(t,e);var c=Cd,p=np(e.containerInfo),m=c.focusedElem,x=c.selectionRange;if(p!==m&&m&&m.ownerDocument&&rp(m.ownerDocument.documentElement,m)){if(x!==null&&Yu(m)){var j=x.start,q=x.end;if(q===void 0&&(q=j),"selectionStart"in m)m.selectionStart=j,m.selectionEnd=Math.min(q,m.value.length);else{var K=m.ownerDocument||document,R=K&&K.defaultView||window;if(R.getSelection){var L=R.getSelection(),ce=m.textContent.length,Fe=Math.min(x.start,ce),ot=x.end===void 0?Fe:Math.min(x.end,ce);!L.extend&&Fe>ot&&(p=ot,ot=Fe,Fe=p);var N=tp(m,Fe),S=tp(m,ot);if(N&&S&&(L.rangeCount!==1||L.anchorNode!==N.node||L.anchorOffset!==N.offset||L.focusNode!==S.node||L.focusOffset!==S.offset)){var _=K.createRange();_.setStart(N.node,N.offset),L.removeAllRanges(),Fe>ot?(L.addRange(_),L.extend(S.node,S.offset)):(_.setEnd(S.node,S.offset),L.addRange(_))}}}}for(K=[],L=m;L=L.parentNode;)L.nodeType===1&&K.push({element:L,left:L.scrollLeft,top:L.scrollTop});for(typeof m.focus=="function"&&m.focus(),m=0;m<K.length;m++){var H=K[m];H.element.scrollLeft=H.left,H.element.scrollTop=H.top}}Qs=!!Ed,Cd=Ed=null}finally{et=s,I.p=a,V.T=n}}e.current=t,Lt=2}}function bm(){if(Lt===2){Lt=0;var e=Sa,t=il,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=V.T,V.T=null;var a=I.p;I.p=2;var s=et;et|=4;try{Hh(e,t.alternate,t)}finally{et=s,I.p=a,V.T=n}}Lt=3}}function ym(){if(Lt===4||Lt===3){Lt=0,Va();var e=Sa,t=il,n=Qn,a=om;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?Lt=5:(Lt=0,il=Sa=null,km(e,e.pendingLanes));var s=e.pendingLanes;if(s===0&&(Fa=null),Dt(n),t=t.stateNode,Pt&&typeof Pt.onCommitFiberRoot=="function")try{Pt.onCommitFiberRoot(dn,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=V.T,s=I.p,I.p=2,V.T=null;try{for(var c=e.onRecoverableError,p=0;p<a.length;p++){var m=a[p];c(m.value,{componentStack:m.stack})}}finally{V.T=t,I.p=s}}(Qn&3)!==0&&Rs(),wn(e),s=e.pendingLanes,(n&261930)!==0&&(s&42)!==0?e===fd?fi++:(fi=0,fd=e):fi=0,pi(0)}}function km(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Ql(t)))}function Rs(){return vm(),bm(),ym(),wm()}function wm(){if(Lt!==5)return!1;var e=Sa,t=cd;cd=0;var n=Dt(Qn),a=V.T,s=I.p;try{I.p=32>n?32:n,V.T=null,n=dd,dd=null;var c=Sa,p=Qn;if(Lt=0,il=Sa=null,Qn=0,(et&6)!==0)throw Error(u(331));var m=et;if(et|=4,rm(c.current),Zh(c,c.current,p,n),et=m,pi(0,!1),Pt&&typeof Pt.onPostCommitFiberRoot=="function")try{Pt.onPostCommitFiberRoot(dn,c)}catch{}return!0}finally{I.p=s,V.T=a,km(e,t)}}function xm(e,t,n){t=Vr(n,t),t=Vc(e.stateNode,t,2),e=ya(e,t,2),e!==null&&(en(e,2),wn(e))}function rt(e,t,n){if(e.tag===3)xm(e,e,n);else for(;t!==null;){if(t.tag===3){xm(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(Fa===null||!Fa.has(a))){e=Vr(n,e),n=Eh(2),a=ya(t,n,2),a!==null&&(Ch(n,a,t,e),en(a,2),wn(a));break}}t=t.return}}function md(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new xy;var s=new Set;a.set(t,s)}else s=a.get(t),s===void 0&&(s=new Set,a.set(t,s));s.has(n)||(id=!0,s.add(n),e=Dy.bind(null,e,t,n),t.then(e,e))}function Dy(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,lt===e&&(qe&n)===n&&(kt===4||kt===3&&(qe&62914560)===qe&&300>zt()-Ds?(et&2)===0&&sl(e,0):sd|=n,ll===qe&&(ll=0)),wn(e)}function Em(e,t){t===0&&(t=Tt()),e=no(e,t),e!==null&&(en(e,t),wn(e))}function Ay(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),Em(e,n)}function By(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,s=e.memoizedState;s!==null&&(n=s.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(u(314))}a!==null&&a.delete(t),Em(e,n)}function Ny(e,t){return Je(e,t)}var Os=null,cl=null,gd=!1,zs=!1,vd=!1,Aa=0;function wn(e){e!==cl&&e.next===null&&(cl===null?Os=cl=e:cl=cl.next=e),zs=!0,gd||(gd=!0,jy())}function pi(e,t){if(!vd&&zs){vd=!0;do for(var n=!1,a=Os;a!==null;){if(e!==0){var s=a.pendingLanes;if(s===0)var c=0;else{var p=a.suspendedLanes,m=a.pingedLanes;c=(1<<31-Yt(42|e)+1)-1,c&=s&~(p&~m),c=c&201326741?c&201326741|1:c?c|2:0}c!==0&&(n=!0,Dm(a,c))}else c=qe,c=Fn(a,a===lt?c:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(c&3)===0||Sn(a,c)||(n=!0,Dm(a,c));a=a.next}while(n);vd=!1}}function _y(){Cm()}function Cm(){zs=gd=!1;var e=0;Aa!==0&&My()&&(e=Aa);for(var t=zt(),n=null,a=Os;a!==null;){var s=a.next,c=Fm(a,t);c===0?(a.next=null,n===null?Os=s:n.next=s,s===null&&(cl=n)):(n=a,(e!==0||(c&3)!==0)&&(zs=!0)),a=s}Lt!==0&&Lt!==5||pi(e),Aa!==0&&(Aa=0)}function Fm(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,s=e.expirationTimes,c=e.pendingLanes&-62914561;0<c;){var p=31-Yt(c),m=1<<p,x=s[p];x===-1?((m&n)===0||(m&a)!==0)&&(s[p]=_o(m,t)):x<=t&&(e.expiredLanes|=m),c&=~m}if(t=lt,n=qe,n=Fn(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(tt===2||tt===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&Ue(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||Sn(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&Ue(a),Dt(n)){case 2:case 8:n=st;break;case 32:n=Sr;break;case 268435456:n=Bo;break;default:n=Sr}return a=Sm.bind(null,e),n=Je(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&Ue(a),e.callbackPriority=2,e.callbackNode=null,2}function Sm(e,t){if(Lt!==0&&Lt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(Rs()&&e.callbackNode!==n)return null;var a=qe;return a=Fn(e,e===lt?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(im(e,a,t),Fm(e,zt()),e.callbackNode!=null&&e.callbackNode===n?Sm.bind(null,e):null)}function Dm(e,t){if(Rs())return null;im(e,t,!0)}function jy(){Uy(function(){(et&6)!==0?Je(Wa,_y):Cm()})}function bd(){if(Aa===0){var e=Xo;e===0&&(e=oa,oa<<=1,(oa&261888)===0&&(oa=256)),Aa=e}return Aa}function Am(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:zo(""+e)}function Bm(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function Ry(e,t,n,a,s){if(t==="submit"&&n&&n.stateNode===s){var c=Am((s[wt]||null).action),p=a.submitter;p&&(t=(t=p[wt]||null)?Am(t.formAction):p.getAttribute("formAction"),t!==null&&(c=t,p=null));var m=new ne("action","action",null,a,s);e.push({event:m,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if(Aa!==0){var x=p?Bm(s,p):new FormData(s);Lc(n,{pending:!0,data:x,method:s.method,action:c},null,x)}}else typeof c=="function"&&(m.preventDefault(),x=p?Bm(s,p):new FormData(s),Lc(n,{pending:!0,data:x,method:s.method,action:c},c,x))},currentTarget:s}]})}}for(Ts=0;Ts<tc.length;Ts++)Ps=tc[Ts],Nm=Ps.toLowerCase(),_m=Ps[0].toUpperCase()+Ps.slice(1),on(Nm,"on"+_m);var Ps,Nm,_m,Ts;on(lp,"onAnimationEnd"),on(ip,"onAnimationIteration"),on(sp,"onAnimationStart"),on("dblclick","onDoubleClick"),on("focusin","onFocus"),on("focusout","onBlur"),on(Yb,"onTransitionRun"),on(Gb,"onTransitionStart"),on(Zb,"onTransitionCancel"),on(up,"onTransitionEnd"),Ze("onMouseEnter",["mouseout","mouseover"]),Ze("onMouseLeave",["mouseout","mouseover"]),Ze("onPointerEnter",["pointerout","pointerover"]),Ze("onPointerLeave",["pointerout","pointerover"]),Ir("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),Ir("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),Ir("onBeforeInput",["compositionend","keypress","textInput","paste"]),Ir("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),Ir("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),Ir("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var hi="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Oy=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(hi));function jm(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],s=a.event;a=a.listeners;e:{var c=void 0;if(t)for(var p=a.length-1;0<=p;p--){var m=a[p],x=m.instance,j=m.currentTarget;if(m=m.listener,x!==c&&s.isPropagationStopped())break e;c=m,s.currentTarget=j;try{c(s)}catch(q){Ji(q)}s.currentTarget=null,c=x}else for(p=0;p<a.length;p++){if(m=a[p],x=m.instance,j=m.currentTarget,m=m.listener,x!==c&&s.isPropagationStopped())break e;c=m,s.currentTarget=j;try{c(s)}catch(q){Ji(q)}s.currentTarget=null,c=x}}}}function $e(e,t){var n=t[hn];n===void 0&&(n=t[hn]=new Set);var a=e+"__bubble";n.has(a)||(Rm(t,e,2,!1),n.add(a))}function yd(e,t,n){var a=0;t&&(a|=4),Rm(n,e,a,t)}var Ls="_reactListening"+Math.random().toString(36).slice(2);function kd(e){if(!e[Ls]){e[Ls]=!0,ua.forEach(function(n){n!=="selectionchange"&&(Oy.has(n)||yd(n,!1,e),yd(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Ls]||(t[Ls]=!0,yd("selectionchange",!1,t))}}function Rm(e,t,n,a){switch(sg(t)){case 2:var s=sk;break;case 8:s=uk;break;default:s=zd}n=s.bind(null,t,n,e),s=void 0,!jn||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(s=!0),a?s!==void 0?e.addEventListener(t,n,{capture:!0,passive:s}):e.addEventListener(t,n,!0):s!==void 0?e.addEventListener(t,n,{passive:s}):e.addEventListener(t,n,!1)}function wd(e,t,n,a,s){var c=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var m=a.stateNode.containerInfo;if(m===s)break;if(p===4)for(p=a.return;p!==null;){var x=p.tag;if((x===3||x===4)&&p.stateNode.containerInfo===s)return;p=p.return}for(;m!==null;){if(p=Bn(m),p===null)return;if(x=p.tag,x===5||x===6||x===26||x===27){a=c=p;continue e}m=m.parentNode}}a=a.return}Ll(function(){var j=c,q=Po(n),K=[];e:{var R=cp.get(e);if(R!==void 0){var L=ne,ce=e;switch(e){case"keypress":if(Za(n)===0)break e;case"keydown":case"keyup":L=Bb;break;case"focusin":ce="focus",L=Hu;break;case"focusout":ce="blur",L=Hu;break;case"beforeblur":case"afterblur":L=Hu;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":L=Io;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":L=vb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":L=jb;break;case lp:case ip:case sp:L=kb;break;case up:L=Ob;break;case"scroll":case"scrollend":L=be;break;case"wheel":L=Pb;break;case"copy":case"cut":case"paste":L=xb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":L=Uf;break;case"toggle":case"beforetoggle":L=Lb}var Fe=(t&4)!==0,ot=!Fe&&(e==="scroll"||e==="scrollend"),N=Fe?R!==null?R+"Capture":null:R;Fe=[];for(var S=j,_;S!==null;){var H=S;if(_=H.stateNode,H=H.tag,H!==5&&H!==26&&H!==27||_===null||N===null||(H=Ya(S,N),H!=null&&Fe.push(mi(S,H,_))),ot)break;S=S.return}0<Fe.length&&(R=new L(R,ce,null,n,q),K.push({event:R,listeners:Fe}))}}if((t&7)===0){e:{if(R=e==="mouseover"||e==="pointerover",L=e==="mouseout"||e==="pointerout",R&&n!==Ja&&(ce=n.relatedTarget||n.fromElement)&&(Bn(ce)||ce[pr]))break e;if((L||R)&&(R=q.window===q?q:(R=q.ownerDocument)?R.defaultView||R.parentWindow:window,L?(ce=n.relatedTarget||n.toElement,L=j,ce=ce?Bn(ce):null,ce!==null&&(ot=f(ce),Fe=ce.tag,ce!==ot||Fe!==5&&Fe!==27&&Fe!==6)&&(ce=null)):(L=null,ce=j),L!==ce)){if(Fe=Io,H="onMouseLeave",N="onMouseEnter",S="mouse",(e==="pointerout"||e==="pointerover")&&(Fe=Uf,H="onPointerLeave",N="onPointerEnter",S="pointer"),ot=L==null?R:De(L),_=ce==null?R:De(ce),R=new Fe(H,S+"leave",L,n,q),R.target=ot,R.relatedTarget=_,H=null,Bn(q)===j&&(Fe=new Fe(N,S+"enter",ce,n,q),Fe.target=_,Fe.relatedTarget=ot,H=Fe),ot=H,L&&ce)t:{for(Fe=zy,N=L,S=ce,_=0,H=N;H;H=Fe(H))_++;H=0;for(var we=S;we;we=Fe(we))H++;for(;0<_-H;)N=Fe(N),_--;for(;0<H-_;)S=Fe(S),H--;for(;_--;){if(N===S||S!==null&&N===S.alternate){Fe=N;break t}N=Fe(N),S=Fe(S)}Fe=null}else Fe=null;L!==null&&Om(K,R,L,Fe,!1),ce!==null&&ot!==null&&Om(K,ot,ce,Fe,!0)}}e:{if(R=j?De(j):window,L=R.nodeName&&R.nodeName.toLowerCase(),L==="select"||L==="input"&&R.type==="file")var Ye=Jf;else if(Kf(R))if(Yf)Ye=Kb;else{Ye=Hb;var me=Wb}else L=R.nodeName,!L||L.toLowerCase()!=="input"||R.type!=="checkbox"&&R.type!=="radio"?j&&Oo(j.elementType)&&(Ye=Jf):Ye=Qb;if(Ye&&(Ye=Ye(e,j))){Xf(K,Ye,n,q);break e}me&&me(e,R,j),e==="focusout"&&j&&R.type==="number"&&j.memoizedProps.value!=null&&jo(R,"number",R.value)}switch(me=j?De(j):window,e){case"focusin":(Kf(me)||me.contentEditable==="true")&&($o=me,Gu=j,Vl=null);break;case"focusout":Vl=Gu=$o=null;break;case"mousedown":Zu=!0;break;case"contextmenu":case"mouseup":case"dragend":Zu=!1,ap(K,n,q);break;case"selectionchange":if(Jb)break;case"keydown":case"keyup":ap(K,n,q)}var je;if(Ku)e:{switch(e){case"compositionstart":var Ve="onCompositionStart";break e;case"compositionend":Ve="onCompositionEnd";break e;case"compositionupdate":Ve="onCompositionUpdate";break e}Ve=void 0}else Mo?Hf(e,n)&&(Ve="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(Ve="onCompositionStart");Ve&&(qf&&n.locale!=="ko"&&(Mo||Ve!=="onCompositionStart"?Ve==="onCompositionEnd"&&Mo&&(je=Il()):(an=q,Lo="value"in an?an.value:an.textContent,Mo=!0)),me=Is(j,Ve),0<me.length&&(Ve=new $f(Ve,e,null,n,q),K.push({event:Ve,listeners:me}),je?Ve.data=je:(je=Qf(n),je!==null&&(Ve.data=je)))),(je=Mb?$b(e,n):Ub(e,n))&&(Ve=Is(j,"onBeforeInput"),0<Ve.length&&(me=new $f("onBeforeInput","beforeinput",null,n,q),K.push({event:me,listeners:Ve}),me.data=je)),Ry(K,e,j,n,q)}jm(K,t)})}function mi(e,t,n){return{instance:e,listener:t,currentTarget:n}}function Is(e,t){for(var n=t+"Capture",a=[];e!==null;){var s=e,c=s.stateNode;if(s=s.tag,s!==5&&s!==26&&s!==27||c===null||(s=Ya(e,n),s!=null&&a.unshift(mi(e,s,c)),s=Ya(e,t),s!=null&&a.push(mi(e,s,c))),e.tag===3)return a;e=e.return}return[]}function zy(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Om(e,t,n,a,s){for(var c=t._reactName,p=[];n!==null&&n!==a;){var m=n,x=m.alternate,j=m.stateNode;if(m=m.tag,x!==null&&x===a)break;m!==5&&m!==26&&m!==27||j===null||(x=j,s?(j=Ya(n,c),j!=null&&p.unshift(mi(n,j,x))):s||(j=Ya(n,c),j!=null&&p.push(mi(n,j,x)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var Py=/\r\n?/g,Ty=/\u0000|\uFFFD/g;function zm(e){return(typeof e=="string"?e:""+e).replace(Py,`
`).replace(Ty,"")}function Pm(e,t){return t=zm(t),zm(e)===t}function at(e,t,n,a,s,c){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||gr(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&gr(e,""+a);break;case"className":Xa(e,"class",a);break;case"tabIndex":Xa(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":Xa(e,n,a);break;case"style":Qi(e,a,c);break;case"data":if(t!=="object"){Xa(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=zo(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof c=="function"&&(n==="formAction"?(t!=="input"&&at(e,t,"name",s.name,s,null),at(e,t,"formEncType",s.formEncType,s,null),at(e,t,"formMethod",s.formMethod,s,null),at(e,t,"formTarget",s.formTarget,s,null)):(at(e,t,"encType",s.encType,s,null),at(e,t,"method",s.method,s,null),at(e,t,"target",s.target,s,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=zo(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=nn);break;case"onScroll":a!=null&&$e("scroll",e);break;case"onScrollEnd":a!=null&&$e("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(s.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=zo(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":$e("beforetoggle",e),$e("toggle",e),Mr(e,"popover",a);break;case"xlinkActuate":rn(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":rn(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":rn(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":rn(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":rn(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":rn(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":rn(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":rn(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":rn(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":Mr(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=Vu.get(n)||n,Mr(e,n,a))}}function xd(e,t,n,a,s,c){switch(n){case"style":Qi(e,a,c);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(s.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"children":typeof a=="string"?gr(e,a):(typeof a=="number"||typeof a=="bigint")&&gr(e,""+a);break;case"onScroll":a!=null&&$e("scroll",e);break;case"onScrollEnd":a!=null&&$e("scrollend",e);break;case"onClick":a!=null&&(e.onclick=nn);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!vn.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(s=n.endsWith("Capture"),t=n.slice(2,s?n.length-7:void 0),c=e[wt]||null,c=c!=null?c[n]:null,typeof c=="function"&&e.removeEventListener(t,c,s),typeof a=="function")){typeof c!="function"&&c!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,s);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):Mr(e,n,a)}}}function Kt(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":$e("error",e),$e("load",e);var a=!1,s=!1,c;for(c in n)if(n.hasOwnProperty(c)){var p=n[c];if(p!=null)switch(c){case"src":a=!0;break;case"srcSet":s=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:at(e,t,c,p,n,null)}}s&&at(e,t,"srcSet",n.srcSet,n,null),a&&at(e,t,"src",n.src,n,null);return;case"input":$e("invalid",e);var m=c=p=s=null,x=null,j=null;for(a in n)if(n.hasOwnProperty(a)){var q=n[a];if(q!=null)switch(a){case"name":s=q;break;case"type":p=q;break;case"checked":x=q;break;case"defaultChecked":j=q;break;case"value":c=q;break;case"defaultValue":m=q;break;case"children":case"dangerouslySetInnerHTML":if(q!=null)throw Error(u(137,t));break;default:at(e,t,a,q,n,null)}}_n(e,c,m,x,j,p,s,!1);return;case"select":$e("invalid",e),a=p=c=null;for(s in n)if(n.hasOwnProperty(s)&&(m=n[s],m!=null))switch(s){case"value":c=m;break;case"defaultValue":p=m;break;case"multiple":a=m;default:at(e,t,s,m,n,null)}t=c,n=p,e.multiple=!!a,t!=null?Ur(e,!!a,t,!1):n!=null&&Ur(e,!!a,n,!0);return;case"textarea":$e("invalid",e),c=s=a=null;for(p in n)if(n.hasOwnProperty(p)&&(m=n[p],m!=null))switch(p){case"value":a=m;break;case"defaultValue":s=m;break;case"children":c=m;break;case"dangerouslySetInnerHTML":if(m!=null)throw Error(u(91));break;default:at(e,t,p,m,n,null)}Ro(e,a,s,c);return;case"option":for(x in n)if(n.hasOwnProperty(x)&&(a=n[x],a!=null))switch(x){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:at(e,t,x,a,n,null)}return;case"dialog":$e("beforetoggle",e),$e("toggle",e),$e("cancel",e),$e("close",e);break;case"iframe":case"object":$e("load",e);break;case"video":case"audio":for(a=0;a<hi.length;a++)$e(hi[a],e);break;case"image":$e("error",e),$e("load",e);break;case"details":$e("toggle",e);break;case"embed":case"source":case"link":$e("error",e),$e("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(j in n)if(n.hasOwnProperty(j)&&(a=n[j],a!=null))switch(j){case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:at(e,t,j,a,n,null)}return;default:if(Oo(t)){for(q in n)n.hasOwnProperty(q)&&(a=n[q],a!==void 0&&xd(e,t,q,a,n,void 0));return}}for(m in n)n.hasOwnProperty(m)&&(a=n[m],a!=null&&at(e,t,m,a,n,null))}function Ly(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var s=null,c=null,p=null,m=null,x=null,j=null,q=null;for(L in n){var K=n[L];if(n.hasOwnProperty(L)&&K!=null)switch(L){case"checked":break;case"value":break;case"defaultValue":x=K;default:a.hasOwnProperty(L)||at(e,t,L,null,a,K)}}for(var R in a){var L=a[R];if(K=n[R],a.hasOwnProperty(R)&&(L!=null||K!=null))switch(R){case"type":c=L;break;case"name":s=L;break;case"checked":j=L;break;case"defaultChecked":q=L;break;case"value":p=L;break;case"defaultValue":m=L;break;case"children":case"dangerouslySetInnerHTML":if(L!=null)throw Error(u(137,t));break;default:L!==K&&at(e,t,R,L,a,K)}}$r(e,p,m,x,j,q,c,s);return;case"select":L=p=m=R=null;for(c in n)if(x=n[c],n.hasOwnProperty(c)&&x!=null)switch(c){case"value":break;case"multiple":L=x;default:a.hasOwnProperty(c)||at(e,t,c,null,a,x)}for(s in a)if(c=a[s],x=n[s],a.hasOwnProperty(s)&&(c!=null||x!=null))switch(s){case"value":R=c;break;case"defaultValue":m=c;break;case"multiple":p=c;default:c!==x&&at(e,t,s,c,a,x)}t=m,n=p,a=L,R!=null?Ur(e,!!n,R,!1):!!a!=!!n&&(t!=null?Ur(e,!!n,t,!0):Ur(e,!!n,n?[]:"",!1));return;case"textarea":L=R=null;for(m in n)if(s=n[m],n.hasOwnProperty(m)&&s!=null&&!a.hasOwnProperty(m))switch(m){case"value":break;case"children":break;default:at(e,t,m,null,a,s)}for(p in a)if(s=a[p],c=n[p],a.hasOwnProperty(p)&&(s!=null||c!=null))switch(p){case"value":R=s;break;case"defaultValue":L=s;break;case"children":break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(u(91));break;default:s!==c&&at(e,t,p,s,a,c)}Vi(e,R,L);return;case"option":for(var ce in n)if(R=n[ce],n.hasOwnProperty(ce)&&R!=null&&!a.hasOwnProperty(ce))switch(ce){case"selected":e.selected=!1;break;default:at(e,t,ce,null,a,R)}for(x in a)if(R=a[x],L=n[x],a.hasOwnProperty(x)&&R!==L&&(R!=null||L!=null))switch(x){case"selected":e.selected=R&&typeof R!="function"&&typeof R!="symbol";break;default:at(e,t,x,R,a,L)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var Fe in n)R=n[Fe],n.hasOwnProperty(Fe)&&R!=null&&!a.hasOwnProperty(Fe)&&at(e,t,Fe,null,a,R);for(j in a)if(R=a[j],L=n[j],a.hasOwnProperty(j)&&R!==L&&(R!=null||L!=null))switch(j){case"children":case"dangerouslySetInnerHTML":if(R!=null)throw Error(u(137,t));break;default:at(e,t,j,R,a,L)}return;default:if(Oo(t)){for(var ot in n)R=n[ot],n.hasOwnProperty(ot)&&R!==void 0&&!a.hasOwnProperty(ot)&&xd(e,t,ot,void 0,a,R);for(q in a)R=a[q],L=n[q],!a.hasOwnProperty(q)||R===L||R===void 0&&L===void 0||xd(e,t,q,R,a,L);return}}for(var N in n)R=n[N],n.hasOwnProperty(N)&&R!=null&&!a.hasOwnProperty(N)&&at(e,t,N,null,a,R);for(K in a)R=a[K],L=n[K],!a.hasOwnProperty(K)||R===L||R==null&&L==null||at(e,t,K,R,a,L)}function Tm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function Iy(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var s=n[a],c=s.transferSize,p=s.initiatorType,m=s.duration;if(c&&m&&Tm(p)){for(p=0,m=s.responseEnd,a+=1;a<n.length;a++){var x=n[a],j=x.startTime;if(j>m)break;var q=x.transferSize,K=x.initiatorType;q&&Tm(K)&&(x=x.responseEnd,p+=q*(x<m?1:(m-j)/(x-j)))}if(--a,t+=8*(c+p)/(s.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var Ed=null,Cd=null;function Ms(e){return e.nodeType===9?e:e.ownerDocument}function Lm(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Im(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Fd(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Sd=null;function My(){var e=window.event;return e&&e.type==="popstate"?e===Sd?!1:(Sd=e,!0):(Sd=null,!1)}var Mm=typeof setTimeout=="function"?setTimeout:void 0,$y=typeof clearTimeout=="function"?clearTimeout:void 0,$m=typeof Promise=="function"?Promise:void 0,Uy=typeof queueMicrotask=="function"?queueMicrotask:typeof $m<"u"?function(e){return $m.resolve(null).then(e).catch(qy)}:Mm;function qy(e){setTimeout(function(){throw e})}function Ba(e){return e==="head"}function Um(e,t){var n=t,a=0;do{var s=n.nextSibling;if(e.removeChild(n),s&&s.nodeType===8)if(n=s.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(s),hl(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")gi(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,gi(n);for(var c=n.firstChild;c;){var p=c.nextSibling,m=c.nodeName;c[mn]||m==="SCRIPT"||m==="STYLE"||m==="LINK"&&c.rel.toLowerCase()==="stylesheet"||n.removeChild(c),c=p}}else n==="body"&&gi(e.ownerDocument.body);n=s}while(n);hl(t)}function qm(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function Dd(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":Dd(n),gn(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function Vy(e,t,n,a){for(;e.nodeType===1;){var s=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[mn])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(c=e.getAttribute("rel"),c==="stylesheet"&&e.hasAttribute("data-precedence")||c!==s.rel||e.getAttribute("href")!==(s.href==null||s.href===""?null:s.href)||e.getAttribute("crossorigin")!==(s.crossOrigin==null?null:s.crossOrigin)||e.getAttribute("title")!==(s.title==null?null:s.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(c=e.getAttribute("src"),(c!==(s.src==null?null:s.src)||e.getAttribute("type")!==(s.type==null?null:s.type)||e.getAttribute("crossorigin")!==(s.crossOrigin==null?null:s.crossOrigin))&&c&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var c=s.name==null?null:""+s.name;if(s.type==="hidden"&&e.getAttribute("name")===c)return e}else return e;if(e=Kr(e.nextSibling),e===null)break}return null}function Wy(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Kr(e.nextSibling),e===null))return null;return e}function Vm(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Kr(e.nextSibling),e===null))return null;return e}function Ad(e){return e.data==="$?"||e.data==="$~"}function Bd(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function Hy(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Kr(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Nd=null;function Wm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Kr(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function Hm(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function Qm(e,t,n){switch(t=Ms(n),e){case"html":if(e=t.documentElement,!e)throw Error(u(452));return e;case"head":if(e=t.head,!e)throw Error(u(453));return e;case"body":if(e=t.body,!e)throw Error(u(454));return e;default:throw Error(u(451))}}function gi(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);gn(e)}var Xr=new Map,Km=new Set;function $s(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var Kn=I.d;I.d={f:Qy,r:Ky,D:Xy,C:Jy,L:Yy,m:Gy,X:ek,S:Zy,M:tk};function Qy(){var e=Kn.f(),t=Ns();return e||t}function Ky(e){var t=Ar(e);t!==null&&t.tag===5&&t.type==="form"?uh(t):Kn.r(e)}var dl=typeof document>"u"?null:document;function Xm(e,t,n){var a=dl;if(a&&typeof t=="string"&&t){var s=mr(t);s='link[rel="'+e+'"][href="'+s+'"]',typeof n=="string"&&(s+='[crossorigin="'+n+'"]'),Km.has(s)||(Km.add(s),e={rel:e,crossOrigin:n,href:t},a.querySelector(s)===null&&(t=a.createElement("link"),Kt(t,"link",e),xt(t),a.head.appendChild(t)))}}function Xy(e){Kn.D(e),Xm("dns-prefetch",e,null)}function Jy(e,t){Kn.C(e,t),Xm("preconnect",e,t)}function Yy(e,t,n){Kn.L(e,t,n);var a=dl;if(a&&e&&t){var s='link[rel="preload"][as="'+mr(t)+'"]';t==="image"&&n&&n.imageSrcSet?(s+='[imagesrcset="'+mr(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(s+='[imagesizes="'+mr(n.imageSizes)+'"]')):s+='[href="'+mr(e)+'"]';var c=s;switch(t){case"style":c=fl(e);break;case"script":c=pl(e)}Xr.has(c)||(e=k({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),Xr.set(c,e),a.querySelector(s)!==null||t==="style"&&a.querySelector(vi(c))||t==="script"&&a.querySelector(bi(c))||(t=a.createElement("link"),Kt(t,"link",e),xt(t),a.head.appendChild(t)))}}function Gy(e,t){Kn.m(e,t);var n=dl;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",s='link[rel="modulepreload"][as="'+mr(a)+'"][href="'+mr(e)+'"]',c=s;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":c=pl(e)}if(!Xr.has(c)&&(e=k({rel:"modulepreload",href:e},t),Xr.set(c,e),n.querySelector(s)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(bi(c)))return}a=n.createElement("link"),Kt(a,"link",e),xt(a),n.head.appendChild(a)}}}function Zy(e,t,n){Kn.S(e,t,n);var a=dl;if(a&&e){var s=sa(a).hoistableStyles,c=fl(e);t=t||"default";var p=s.get(c);if(!p){var m={loading:0,preload:null};if(p=a.querySelector(vi(c)))m.loading=5;else{e=k({rel:"stylesheet",href:e,"data-precedence":t},n),(n=Xr.get(c))&&_d(e,n);var x=p=a.createElement("link");xt(x),Kt(x,"link",e),x._p=new Promise(function(j,q){x.onload=j,x.onerror=q}),x.addEventListener("load",function(){m.loading|=1}),x.addEventListener("error",function(){m.loading|=2}),m.loading|=4,Us(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:m},s.set(c,p)}}}function ek(e,t){Kn.X(e,t);var n=dl;if(n&&e){var a=sa(n).hoistableScripts,s=pl(e),c=a.get(s);c||(c=n.querySelector(bi(s)),c||(e=k({src:e,async:!0},t),(t=Xr.get(s))&&jd(e,t),c=n.createElement("script"),xt(c),Kt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(s,c))}}function tk(e,t){Kn.M(e,t);var n=dl;if(n&&e){var a=sa(n).hoistableScripts,s=pl(e),c=a.get(s);c||(c=n.querySelector(bi(s)),c||(e=k({src:e,async:!0,type:"module"},t),(t=Xr.get(s))&&jd(e,t),c=n.createElement("script"),xt(c),Kt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(s,c))}}function Jm(e,t,n,a){var s=(s=te.current)?$s(s):null;if(!s)throw Error(u(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=fl(n.href),n=sa(s).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=fl(n.href);var c=sa(s).hoistableStyles,p=c.get(e);if(p||(s=s.ownerDocument||s,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},c.set(e,p),(c=s.querySelector(vi(e)))&&!c._p&&(p.instance=c,p.state.loading=5),Xr.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},Xr.set(e,n),c||rk(s,e,n,p.state))),t&&a===null)throw Error(u(528,""));return p}if(t&&a!==null)throw Error(u(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=pl(n),n=sa(s).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(u(444,e))}}function fl(e){return'href="'+mr(e)+'"'}function vi(e){return'link[rel="stylesheet"]['+e+"]"}function Ym(e){return k({},e,{"data-precedence":e.precedence,precedence:null})}function rk(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),Kt(t,"link",n),xt(t),e.head.appendChild(t))}function pl(e){return'[src="'+mr(e)+'"]'}function bi(e){return"script[async]"+e}function Gm(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+mr(n.href)+'"]');if(a)return t.instance=a,xt(a),a;var s=k({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),xt(a),Kt(a,"style",s),Us(a,n.precedence,e),t.instance=a;case"stylesheet":s=fl(n.href);var c=e.querySelector(vi(s));if(c)return t.state.loading|=4,t.instance=c,xt(c),c;a=Ym(n),(s=Xr.get(s))&&_d(a,s),c=(e.ownerDocument||e).createElement("link"),xt(c);var p=c;return p._p=new Promise(function(m,x){p.onload=m,p.onerror=x}),Kt(c,"link",a),t.state.loading|=4,Us(c,n.precedence,e),t.instance=c;case"script":return c=pl(n.src),(s=e.querySelector(bi(c)))?(t.instance=s,xt(s),s):(a=n,(s=Xr.get(c))&&(a=k({},n),jd(a,s)),e=e.ownerDocument||e,s=e.createElement("script"),xt(s),Kt(s,"link",a),e.head.appendChild(s),t.instance=s);case"void":return null;default:throw Error(u(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,Us(a,n.precedence,e));return t.instance}function Us(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),s=a.length?a[a.length-1]:null,c=s,p=0;p<a.length;p++){var m=a[p];if(m.dataset.precedence===t)c=m;else if(c!==s)break}c?c.parentNode.insertBefore(e,c.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function _d(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function jd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var qs=null;function Zm(e,t,n){if(qs===null){var a=new Map,s=qs=new Map;s.set(n,a)}else s=qs,a=s.get(n),a||(a=new Map,s.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),s=0;s<n.length;s++){var c=n[s];if(!(c[mn]||c[At]||e==="link"&&c.getAttribute("rel")==="stylesheet")&&c.namespaceURI!=="http://www.w3.org/2000/svg"){var p=c.getAttribute(t)||"";p=e+p;var m=a.get(p);m?m.push(c):a.set(p,[c])}}return a}function eg(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function nk(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function tg(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function ak(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var s=fl(a.href),c=t.querySelector(vi(s));if(c){t=c._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Vs.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=c,xt(c);return}c=t.ownerDocument||t,a=Ym(a),(s=Xr.get(s))&&_d(a,s),c=c.createElement("link"),xt(c);var p=c;p._p=new Promise(function(m,x){p.onload=m,p.onerror=x}),Kt(c,"link",a),n.instance=c}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=Vs.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var Rd=0;function ok(e,t){return e.stylesheets&&e.count===0&&Hs(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&Hs(e,e.stylesheets),e.unsuspend){var c=e.unsuspend;e.unsuspend=null,c()}},6e4+t);0<e.imgBytes&&Rd===0&&(Rd=62500*Iy());var s=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Hs(e,e.stylesheets),e.unsuspend)){var c=e.unsuspend;e.unsuspend=null,c()}},(e.imgBytes>Rd?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(s)}}:null}function Vs(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Hs(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Ws=null;function Hs(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Ws=new Map,t.forEach(lk,e),Ws=null,Vs.call(e))}function lk(e,t){if(!(t.state.loading&4)){var n=Ws.get(e);if(n)var a=n.get(null);else{n=new Map,Ws.set(e,n);for(var s=e.querySelectorAll("link[data-precedence],style[data-precedence]"),c=0;c<s.length;c++){var p=s[c];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}s=t.instance,p=s.getAttribute("data-precedence"),c=n.get(p)||a,c===a&&n.set(null,s),n.set(p,s),this.count++,a=Vs.bind(this),s.addEventListener("load",a),s.addEventListener("error",a),c?c.parentNode.insertBefore(s,c.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(s,e.firstChild)),t.state.loading|=4}}var yi={$$typeof:U,Provider:null,Consumer:null,_currentValue:ye,_currentValue2:ye,_threadCount:0};function ik(e,t,n,a,s,c,p,m,x){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=ze(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=ze(0),this.hiddenUpdates=ze(null),this.identifierPrefix=a,this.onUncaughtError=s,this.onCaughtError=c,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=x,this.incompleteTransitions=new Map}function rg(e,t,n,a,s,c,p,m,x,j,q,K){return e=new ik(e,t,n,p,x,j,q,K,m),t=1,c===!0&&(t|=24),c=_r(3,null,null,t),e.current=c,c.stateNode=e,t=hc(),t.refCount++,e.pooledCache=t,t.refCount++,c.memoizedState={element:a,isDehydrated:n,cache:t},bc(c),e}function ng(e){return e?(e=Vo,e):Vo}function ag(e,t,n,a,s,c){s=ng(s),a.context===null?a.context=s:a.pendingContext=s,a=ba(t),a.payload={element:n},c=c===void 0?null:c,c!==null&&(a.callback=c),n=ya(e,a,t),n!==null&&(wr(n,e,t),Yl(n,e,t))}function og(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function Od(e,t){og(e,t),(e=e.alternate)&&og(e,t)}function lg(e){if(e.tag===13||e.tag===31){var t=no(e,67108864);t!==null&&wr(t,e,67108864),Od(e,67108864)}}function ig(e){if(e.tag===13||e.tag===31){var t=Pr();t=An(t);var n=no(e,t);n!==null&&wr(n,e,t),Od(e,t)}}var Qs=!0;function sk(e,t,n,a){var s=V.T;V.T=null;var c=I.p;try{I.p=2,zd(e,t,n,a)}finally{I.p=c,V.T=s}}function uk(e,t,n,a){var s=V.T;V.T=null;var c=I.p;try{I.p=8,zd(e,t,n,a)}finally{I.p=c,V.T=s}}function zd(e,t,n,a){if(Qs){var s=Pd(a);if(s===null)wd(e,t,a,Ks,n),ug(e,a);else if(dk(s,e,t,n,a))a.stopPropagation();else if(ug(e,a),t&4&&-1<ck.indexOf(e)){for(;s!==null;){var c=Ar(s);if(c!==null)switch(c.tag){case 3:if(c=c.stateNode,c.current.memoizedState.isDehydrated){var p=fn(c.pendingLanes);if(p!==0){var m=c;for(m.pendingLanes|=2,m.entangledLanes|=2;p;){var x=1<<31-Yt(p);m.entanglements[1]|=x,p&=~x}wn(c),(et&6)===0&&(As=zt()+500,pi(0))}}break;case 31:case 13:m=no(c,2),m!==null&&wr(m,c,2),Ns(),Od(c,2)}if(c=Pd(a),c===null&&wd(e,t,a,Ks,n),c===s)break;s=c}s!==null&&a.stopPropagation()}else wd(e,t,a,null,n)}}function Pd(e){return e=Po(e),Td(e)}var Ks=null;function Td(e){if(Ks=null,e=Bn(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=b(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Ks=e,null}function sg(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(aa()){case Wa:return 2;case st:return 8;case Sr:case $u:return 32;case Bo:return 268435456;default:return 32}default:return 32}}var Ld=!1,Na=null,_a=null,ja=null,ki=new Map,wi=new Map,Ra=[],ck="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function ug(e,t){switch(e){case"focusin":case"focusout":Na=null;break;case"dragenter":case"dragleave":_a=null;break;case"mouseover":case"mouseout":ja=null;break;case"pointerover":case"pointerout":ki.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":wi.delete(t.pointerId)}}function xi(e,t,n,a,s,c){return e===null||e.nativeEvent!==c?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:c,targetContainers:[s]},t!==null&&(t=Ar(t),t!==null&&lg(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,s!==null&&t.indexOf(s)===-1&&t.push(s),e)}function dk(e,t,n,a,s){switch(t){case"focusin":return Na=xi(Na,e,t,n,a,s),!0;case"dragenter":return _a=xi(_a,e,t,n,a,s),!0;case"mouseover":return ja=xi(ja,e,t,n,a,s),!0;case"pointerover":var c=s.pointerId;return ki.set(c,xi(ki.get(c)||null,e,t,n,a,s)),!0;case"gotpointercapture":return c=s.pointerId,wi.set(c,xi(wi.get(c)||null,e,t,n,a,s)),!0}return!1}function cg(e){var t=Bn(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,Qa(e.priority,function(){ig(n)});return}}else if(t===31){if(t=b(n),t!==null){e.blockedOn=t,Qa(e.priority,function(){ig(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Xs(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=Pd(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);Ja=a,n.target.dispatchEvent(a),Ja=null}else return t=Ar(n),t!==null&&lg(t),e.blockedOn=n,!1;t.shift()}return!0}function dg(e,t,n){Xs(e)&&n.delete(t)}function fk(){Ld=!1,Na!==null&&Xs(Na)&&(Na=null),_a!==null&&Xs(_a)&&(_a=null),ja!==null&&Xs(ja)&&(ja=null),ki.forEach(dg),wi.forEach(dg)}function Js(e,t){e.blockedOn===t&&(e.blockedOn=null,Ld||(Ld=!0,o.unstable_scheduleCallback(o.unstable_NormalPriority,fk)))}var Ys=null;function fg(e){Ys!==e&&(Ys=e,o.unstable_scheduleCallback(o.unstable_NormalPriority,function(){Ys===e&&(Ys=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],s=e[t+2];if(typeof a!="function"){if(Td(a||n)===null)continue;break}var c=Ar(n);c!==null&&(e.splice(t,3),t-=3,Lc(c,{pending:!0,data:s,method:n.method,action:a},a,s))}}))}function hl(e){function t(x){return Js(x,e)}Na!==null&&Js(Na,e),_a!==null&&Js(_a,e),ja!==null&&Js(ja,e),ki.forEach(t),wi.forEach(t);for(var n=0;n<Ra.length;n++){var a=Ra[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<Ra.length&&(n=Ra[0],n.blockedOn===null);)cg(n),n.blockedOn===null&&Ra.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var s=n[a],c=n[a+1],p=s[wt]||null;if(typeof c=="function")p||fg(n);else if(p){var m=null;if(c&&c.hasAttribute("formAction")){if(s=c,p=c[wt]||null)m=p.formAction;else if(Td(s)!==null)continue}else m=p.action;typeof m=="function"?n[a+1]=m:(n.splice(a,3),a-=3),fg(n)}}}function pg(){function e(c){c.canIntercept&&c.info==="react-transition"&&c.intercept({handler:function(){return new Promise(function(p){return s=p})},focusReset:"manual",scroll:"manual"})}function t(){s!==null&&(s(),s=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var c=navigation.currentEntry;c&&c.url!=null&&navigation.navigate(c.url,{state:c.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,s=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),s!==null&&(s(),s=null)}}}function Id(e){this._internalRoot=e}Gs.prototype.render=Id.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(u(409));var n=t.current,a=Pr();ag(n,a,e,t,null,null)},Gs.prototype.unmount=Id.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;ag(e.current,2,null,e,null,null),Ns(),t[pr]=null}};function Gs(e){this._internalRoot=e}Gs.prototype.unstable_scheduleHydration=function(e){if(e){var t=pn();e={blockedOn:null,target:e,priority:t};for(var n=0;n<Ra.length&&t!==0&&t<Ra[n].priority;n++);Ra.splice(n,0,e),n===0&&cg(e)}};var hg=l.version;if(hg!=="19.2.4")throw Error(u(527,hg,"19.2.4"));I.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(u(188)):(e=Object.keys(e).join(","),Error(u(268,e)));return e=v(t),e=e!==null?y(e):null,e=e===null?null:e.stateNode,e};var pk={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:V,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Ei=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Ei.isDisabled&&Ei.supportsFiber))try{dn=Ei.inject(pk),Pt=Ei}catch{}var Ei;r.createRoot=function(e,t){if(!d(e))throw Error(u(299));var n=!1,a="",s=yh,c=kh,p=wh;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(s=t.onUncaughtError),t.onCaughtError!==void 0&&(c=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=rg(e,1,!1,null,null,n,a,null,s,c,p,pg),e[pr]=t.current,kd(e),new Id(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(u(299));var a=!1,s="",c=yh,p=kh,m=wh,x=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(s=n.identifierPrefix),n.onUncaughtError!==void 0&&(c=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(m=n.onRecoverableError),n.formState!==void 0&&(x=n.formState)),t=rg(e,1,!0,t,n??null,a,s,x,c,p,m,pg),t.context=ng(null),n=t.current,a=Pr(),a=An(a),s=ba(a),s.callback=null,ya(n,s,a),n=a,t.current.lanes=n,en(t,n),wn(t),e[pr]=t.current,kd(e),new Gs(t)},r.version="19.2.4"}),ew=En((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Zk()}),tw=En(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.fragment");function i(u,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var b in d)b!=="key"&&(f[b]=d[b])}else f=d;return d=f.ref,{$$typeof:o,type:u,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=l,r.jsx=i,r.jsxs=i}),vt=En((r,o)=>{o.exports=tw()}),or=se(_e(),1),rw=se(ew(),1),R0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],O0=se(_e(),1),Ff=(0,O0.createContext)(null);function Au(){let r=(0,O0.useContext)(Ff);if(!r)throw new Error("未取得灯塔盘点身份");return r}var nw=se(_e(),1),Sf=(0,nw.createContext)(null),ur=se(_e(),1),aw=se(_e(),1);function Cg(r,o){if(typeof r=="function")return r(o);r!=null&&(r.current=o)}function Bu(...r){return o=>{let l=!1,i=r.map(u=>{let d=Cg(u,o);return!l&&typeof d=="function"&&(l=!0),d});if(l)return()=>{for(let u=0;u<i.length;u++){let d=i[u];typeof d=="function"?d():Cg(r[u],null)}}}}function Do(...r){return aw.useCallback(Bu(...r),r)}var Fg=se(vt(),1),ow=Symbol.for("react.lazy"),vu=ur[" use ".trim().toString()];function lw(r){return typeof r=="object"&&r!==null&&"then"in r}function z0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===ow&&"_payload"in r&&lw(r._payload)}function iw(r){let o=sw(r),l=ur.forwardRef((i,u)=>{let{children:d,...f}=i;z0(d)&&typeof vu=="function"&&(d=vu(d._payload));let h=ur.Children.toArray(d),b=h.find(cw);if(b){let g=b.props.children,v=h.map(y=>y===b?ur.Children.count(g)>1?ur.Children.only(null):ur.isValidElement(g)?g.props.children:null:y);return(0,Fg.jsx)(o,{...f,ref:u,children:ur.isValidElement(g)?ur.cloneElement(g,void 0,v):null})}return(0,Fg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}var P0=iw("Slot");function sw(r){let o=ur.forwardRef((l,i)=>{let{children:u,...d}=l;if(z0(u)&&typeof vu=="function"&&(u=vu(u._payload)),ur.isValidElement(u)){let f=fw(u),h=dw(d,u.props);return u.type!==ur.Fragment&&(h.ref=i?Bu(i,f):f),ur.cloneElement(u,h)}return ur.Children.count(u)>1?ur.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var uw=Symbol("radix.slottable");function cw(r){return ur.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===uw}function dw(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function fw(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}function T0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=T0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function pw(){for(var r,o,l=0,i="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=T0(r))&&(i&&(i+=" "),i+=o);return i}var Sg=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,Dg=pw,L0=(r,o)=>l=>{var i;if((o==null?void 0:o.variants)==null)return Dg(r,l==null?void 0:l.class,l==null?void 0:l.className);let{variants:u,defaultVariants:d}=o,f=Object.keys(u).map(g=>{let v=l==null?void 0:l[g],y=d==null?void 0:d[g];if(v===null)return null;let k=Sg(v)||Sg(y);return u[g][k]}),h=l&&Object.entries(l).reduce((g,v)=>{let[y,k]=v;return k===void 0||(g[y]=k),g},{}),b=o==null||(i=o.compoundVariants)===null||i===void 0?void 0:i.reduce((g,v)=>{let{class:y,className:k,...B}=v;return Object.entries(B).every($=>{let[F,P]=$;return Array.isArray(P)?P.includes({...d,...h}[F]):{...d,...h}[F]===P})?[...g,y,k]:g},[]);return Dg(r,f,b,l==null?void 0:l.class,l==null?void 0:l.className)};function I0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=I0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function hw(){for(var r,o,l=0,i="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=I0(r))&&(i&&(i+=" "),i+=o);return i}var mw=(r,o)=>{let l=new Array(r.length+o.length);for(let i=0;i<r.length;i++)l[i]=r[i];for(let i=0;i<o.length;i++)l[r.length+i]=o[i];return l},gw=(r,o)=>({classGroupId:r,validator:o}),M0=(r=new Map,o=null,l)=>({nextPart:r,validators:o,classGroupId:l}),Ag=[],vw="arbitrary..",bw=r=>{let o=kw(r),{conflictingClassGroups:l,conflictingClassGroupModifiers:i}=r;return{getClassGroupId:u=>{if(u.startsWith("[")&&u.endsWith("]"))return yw(u);let d=u.split("-"),f=d[0]===""&&d.length>1?1:0;return $0(d,f,o)},getConflictingClassGroupIds:(u,d)=>{if(d){let f=i[u],h=l[u];return f?h?mw(h,f):f:h||Ag}return l[u]||Ag}}},$0=(r,o,l)=>{if(r.length-o===0)return l.classGroupId;let i=r[o],u=l.nextPart.get(i);if(u){let b=$0(r,o+1,u);if(b)return b}let d=l.validators;if(d===null)return;let f=o===0?r.join("-"):r.slice(o).join("-"),h=d.length;for(let b=0;b<h;b++){let g=d[b];if(g.validator(f))return g.classGroupId}},yw=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let o=r.slice(1,-1),l=o.indexOf(":"),i=o.slice(0,l);return i?vw+i:void 0})(),kw=r=>{let{theme:o,classGroups:l}=r;return ww(l,o)},ww=(r,o)=>{let l=M0();for(let i in r){let u=r[i];Df(u,l,i,o)}return l},Df=(r,o,l,i)=>{let u=r.length;for(let d=0;d<u;d++){let f=r[d];xw(f,o,l,i)}},xw=(r,o,l,i)=>{if(typeof r=="string"){Ew(r,o,l);return}if(typeof r=="function"){Cw(r,o,l,i);return}Fw(r,o,l,i)},Ew=(r,o,l)=>{let i=r===""?o:U0(o,r);i.classGroupId=l},Cw=(r,o,l,i)=>{if(Sw(r)){Df(r(i),o,l,i);return}o.validators===null&&(o.validators=[]),o.validators.push(gw(l,r))},Fw=(r,o,l,i)=>{let u=Object.entries(r),d=u.length;for(let f=0;f<d;f++){let[h,b]=u[f];Df(b,U0(o,h),l,i)}},U0=(r,o)=>{let l=r,i=o.split("-"),u=i.length;for(let d=0;d<u;d++){let f=i[d],h=l.nextPart.get(f);h||(h=M0(),l.nextPart.set(f,h)),l=h}return l},Sw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,Dw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let o=0,l=Object.create(null),i=Object.create(null),u=(d,f)=>{l[d]=f,o++,o>r&&(o=0,i=l,l=Object.create(null))};return{get(d){let f=l[d];if(f!==void 0)return f;if((f=i[d])!==void 0)return u(d,f),f},set(d,f){d in l?l[d]=f:u(d,f)}}},Aw=[],Bg=(r,o,l,i,u)=>({modifiers:r,hasImportantModifier:o,baseClassName:l,maybePostfixModifierPosition:i,isExternal:u}),Bw=r=>{let{prefix:o,experimentalParseClassName:l}=r,i=u=>{let d=[],f=0,h=0,b=0,g,v=u.length;for(let F=0;F<v;F++){let P=u[F];if(f===0&&h===0){if(P===":"){d.push(u.slice(b,F)),b=F+1;continue}if(P==="/"){g=F;continue}}P==="["?f++:P==="]"?f--:P==="("?h++:P===")"&&h--}let y=d.length===0?u:u.slice(b),k=y,B=!1;y.endsWith("!")?(k=y.slice(0,-1),B=!0):y.startsWith("!")&&(k=y.slice(1),B=!0);let $=g&&g>b?g-b:void 0;return Bg(d,B,k,$)};if(o){let u=o+":",d=i;i=f=>f.startsWith(u)?d(f.slice(u.length)):Bg(Aw,!1,f,void 0,!0)}if(l){let u=i;i=d=>l({className:d,parseClassName:u})}return i},Nw=r=>{let o=new Map;return r.orderSensitiveModifiers.forEach((l,i)=>{o.set(l,1e6+i)}),l=>{let i=[],u=[];for(let d=0;d<l.length;d++){let f=l[d],h=f[0]==="[",b=o.has(f);h||b?(u.length>0&&(u.sort(),i.push(...u),u=[]),i.push(f)):u.push(f)}return u.length>0&&(u.sort(),i.push(...u)),i}},_w=r=>({cache:Dw(r.cacheSize),parseClassName:Bw(r),sortModifiers:Nw(r),...bw(r)}),jw=/\s+/,Rw=(r,o)=>{let{parseClassName:l,getClassGroupId:i,getConflictingClassGroupIds:u,sortModifiers:d}=o,f=[],h=r.trim().split(jw),b="";for(let g=h.length-1;g>=0;g-=1){let v=h[g],{isExternal:y,modifiers:k,hasImportantModifier:B,baseClassName:$,maybePostfixModifierPosition:F}=l(v);if(y){b=v+(b.length>0?" "+b:b);continue}let P=!!F,A=i(P?$.substring(0,F):$);if(!A){if(!P){b=v+(b.length>0?" "+b:b);continue}if(A=i($),!A){b=v+(b.length>0?" "+b:b);continue}P=!1}let O=k.length===0?"":k.length===1?k[0]:d(k).join(":"),Q=B?O+"!":O,U=Q+A;if(f.indexOf(U)>-1)continue;f.push(U);let E=u(A,P);for(let ie=0;ie<E.length;++ie){let le=E[ie];f.push(Q+le)}b=v+(b.length>0?" "+b:b)}return b},Ow=(...r)=>{let o=0,l,i,u="";for(;o<r.length;)(l=r[o++])&&(i=q0(l))&&(u&&(u+=" "),u+=i);return u},q0=r=>{if(typeof r=="string")return r;let o,l="";for(let i=0;i<r.length;i++)r[i]&&(o=q0(r[i]))&&(l&&(l+=" "),l+=o);return l},zw=(r,...o)=>{let l,i,u,d,f=b=>{let g=o.reduce((v,y)=>y(v),r());return l=_w(g),i=l.cache.get,u=l.cache.set,d=h,h(b)},h=b=>{let g=i(b);if(g)return g;let v=Rw(b,l);return u(b,v),v};return d=f,(...b)=>d(Ow(...b))},Pw=[],It=r=>{let o=l=>l[r]||Pw;return o.isThemeGetter=!0,o},V0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,W0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Tw=/^\d+\/\d+$/,Lw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Iw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Mw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,$w=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Uw=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,vl=r=>Tw.test(r),Pe=r=>!!r&&!Number.isNaN(Number(r)),Pa=r=>!!r&&Number.isInteger(Number(r)),$d=r=>r.endsWith("%")&&Pe(r.slice(0,-1)),Xn=r=>Lw.test(r),qw=()=>!0,Vw=r=>Iw.test(r)&&!Mw.test(r),H0=()=>!1,Ww=r=>$w.test(r),Hw=r=>Uw.test(r),Qw=r=>!fe(r)&&!pe(r),Kw=r=>Al(r,X0,H0),fe=r=>V0.test(r),vo=r=>Al(r,J0,Vw),Ud=r=>Al(r,Zw,Pe),Ng=r=>Al(r,Q0,H0),Xw=r=>Al(r,K0,Hw),Zs=r=>Al(r,Y0,Ww),pe=r=>W0.test(r),Ci=r=>Bl(r,J0),Jw=r=>Bl(r,e1),_g=r=>Bl(r,Q0),Yw=r=>Bl(r,X0),Gw=r=>Bl(r,K0),eu=r=>Bl(r,Y0,!0),Al=(r,o,l)=>{let i=V0.exec(r);return i?i[1]?o(i[1]):l(i[2]):!1},Bl=(r,o,l=!1)=>{let i=W0.exec(r);return i?i[1]?o(i[1]):l:!1},Q0=r=>r==="position"||r==="percentage",K0=r=>r==="image"||r==="url",X0=r=>r==="length"||r==="size"||r==="bg-size",J0=r=>r==="length",Zw=r=>r==="number",e1=r=>r==="family-name",Y0=r=>r==="shadow",t1=()=>{let r=It("color"),o=It("font"),l=It("text"),i=It("font-weight"),u=It("tracking"),d=It("leading"),f=It("breakpoint"),h=It("container"),b=It("spacing"),g=It("radius"),v=It("shadow"),y=It("inset-shadow"),k=It("text-shadow"),B=It("drop-shadow"),$=It("blur"),F=It("perspective"),P=It("aspect"),A=It("ease"),O=It("animate"),Q=()=>["auto","avoid","all","avoid-page","page","left","right","column"],U=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],E=()=>[...U(),pe,fe],ie=()=>["auto","hidden","clip","visible","scroll"],le=()=>["auto","contain","none"],X=()=>[pe,fe,b],Ce=()=>[vl,"full","auto",...X()],Le=()=>[Pa,"none","subgrid",pe,fe],ve=()=>["auto",{span:["full",Pa,pe,fe]},Pa,pe,fe],ue=()=>[Pa,"auto",pe,fe],Y=()=>["auto","min","max","fr",pe,fe],he=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],Ee=()=>["start","end","center","stretch","center-safe","end-safe"],W=()=>["auto",...X()],V=()=>[vl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...X()],I=()=>[r,pe,fe],ye=()=>[...U(),_g,Ng,{position:[pe,fe]}],ke=()=>["no-repeat",{repeat:["","x","y","space","round"]}],ae=()=>["auto","cover","contain",Yw,Kw,{size:[pe,fe]}],w=()=>[$d,Ci,vo],T=()=>["","none","full",g,pe,fe],J=()=>["",Pe,Ci,vo],Z=()=>["solid","dashed","dotted","double"],ee=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],te=()=>[Pe,$d,_g,Ng],xe=()=>["","none",$,pe,fe],Xe=()=>["none",Pe,pe,fe],Te=()=>["none",Pe,pe,fe],pt=()=>[Pe,pe,fe],He=()=>[vl,"full",...X()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[Xn],breakpoint:[Xn],color:[qw],container:[Xn],"drop-shadow":[Xn],ease:["in","out","in-out"],font:[Qw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[Xn],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[Xn],shadow:[Xn],spacing:["px",Pe],text:[Xn],"text-shadow":[Xn],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",vl,fe,pe,P]}],container:["container"],columns:[{columns:[Pe,fe,pe,h]}],"break-after":[{"break-after":Q()}],"break-before":[{"break-before":Q()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:E()}],overflow:[{overflow:ie()}],"overflow-x":[{"overflow-x":ie()}],"overflow-y":[{"overflow-y":ie()}],overscroll:[{overscroll:le()}],"overscroll-x":[{"overscroll-x":le()}],"overscroll-y":[{"overscroll-y":le()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:Ce()}],"inset-x":[{"inset-x":Ce()}],"inset-y":[{"inset-y":Ce()}],start:[{start:Ce()}],end:[{end:Ce()}],top:[{top:Ce()}],right:[{right:Ce()}],bottom:[{bottom:Ce()}],left:[{left:Ce()}],visibility:["visible","invisible","collapse"],z:[{z:[Pa,"auto",pe,fe]}],basis:[{basis:[vl,"full","auto",h,...X()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[Pe,vl,"auto","initial","none",fe]}],grow:[{grow:["",Pe,pe,fe]}],shrink:[{shrink:["",Pe,pe,fe]}],order:[{order:[Pa,"first","last","none",pe,fe]}],"grid-cols":[{"grid-cols":Le()}],"col-start-end":[{col:ve()}],"col-start":[{"col-start":ue()}],"col-end":[{"col-end":ue()}],"grid-rows":[{"grid-rows":Le()}],"row-start-end":[{row:ve()}],"row-start":[{"row-start":ue()}],"row-end":[{"row-end":ue()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":Y()}],"auto-rows":[{"auto-rows":Y()}],gap:[{gap:X()}],"gap-x":[{"gap-x":X()}],"gap-y":[{"gap-y":X()}],"justify-content":[{justify:[...he(),"normal"]}],"justify-items":[{"justify-items":[...Ee(),"normal"]}],"justify-self":[{"justify-self":["auto",...Ee()]}],"align-content":[{content:["normal",...he()]}],"align-items":[{items:[...Ee(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...Ee(),{baseline:["","last"]}]}],"place-content":[{"place-content":he()}],"place-items":[{"place-items":[...Ee(),"baseline"]}],"place-self":[{"place-self":["auto",...Ee()]}],p:[{p:X()}],px:[{px:X()}],py:[{py:X()}],ps:[{ps:X()}],pe:[{pe:X()}],pt:[{pt:X()}],pr:[{pr:X()}],pb:[{pb:X()}],pl:[{pl:X()}],m:[{m:W()}],mx:[{mx:W()}],my:[{my:W()}],ms:[{ms:W()}],me:[{me:W()}],mt:[{mt:W()}],mr:[{mr:W()}],mb:[{mb:W()}],ml:[{ml:W()}],"space-x":[{"space-x":X()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":X()}],"space-y-reverse":["space-y-reverse"],size:[{size:V()}],w:[{w:[h,"screen",...V()]}],"min-w":[{"min-w":[h,"screen","none",...V()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...V()]}],h:[{h:["screen","lh",...V()]}],"min-h":[{"min-h":["screen","lh","none",...V()]}],"max-h":[{"max-h":["screen","lh",...V()]}],"font-size":[{text:["base",l,Ci,vo]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[i,pe,Ud]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",$d,fe]}],"font-family":[{font:[Jw,fe,o]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[u,pe,fe]}],"line-clamp":[{"line-clamp":[Pe,"none",pe,Ud]}],leading:[{leading:[d,...X()]}],"list-image":[{"list-image":["none",pe,fe]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",pe,fe]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:I()}],"text-color":[{text:I()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...Z(),"wavy"]}],"text-decoration-thickness":[{decoration:[Pe,"from-font","auto",pe,vo]}],"text-decoration-color":[{decoration:I()}],"underline-offset":[{"underline-offset":[Pe,"auto",pe,fe]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:X()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",pe,fe]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",pe,fe]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ye()}],"bg-repeat":[{bg:ke()}],"bg-size":[{bg:ae()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},Pa,pe,fe],radial:["",pe,fe],conic:[Pa,pe,fe]},Gw,Xw]}],"bg-color":[{bg:I()}],"gradient-from-pos":[{from:w()}],"gradient-via-pos":[{via:w()}],"gradient-to-pos":[{to:w()}],"gradient-from":[{from:I()}],"gradient-via":[{via:I()}],"gradient-to":[{to:I()}],rounded:[{rounded:T()}],"rounded-s":[{"rounded-s":T()}],"rounded-e":[{"rounded-e":T()}],"rounded-t":[{"rounded-t":T()}],"rounded-r":[{"rounded-r":T()}],"rounded-b":[{"rounded-b":T()}],"rounded-l":[{"rounded-l":T()}],"rounded-ss":[{"rounded-ss":T()}],"rounded-se":[{"rounded-se":T()}],"rounded-ee":[{"rounded-ee":T()}],"rounded-es":[{"rounded-es":T()}],"rounded-tl":[{"rounded-tl":T()}],"rounded-tr":[{"rounded-tr":T()}],"rounded-br":[{"rounded-br":T()}],"rounded-bl":[{"rounded-bl":T()}],"border-w":[{border:J()}],"border-w-x":[{"border-x":J()}],"border-w-y":[{"border-y":J()}],"border-w-s":[{"border-s":J()}],"border-w-e":[{"border-e":J()}],"border-w-t":[{"border-t":J()}],"border-w-r":[{"border-r":J()}],"border-w-b":[{"border-b":J()}],"border-w-l":[{"border-l":J()}],"divide-x":[{"divide-x":J()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":J()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...Z(),"hidden","none"]}],"divide-style":[{divide:[...Z(),"hidden","none"]}],"border-color":[{border:I()}],"border-color-x":[{"border-x":I()}],"border-color-y":[{"border-y":I()}],"border-color-s":[{"border-s":I()}],"border-color-e":[{"border-e":I()}],"border-color-t":[{"border-t":I()}],"border-color-r":[{"border-r":I()}],"border-color-b":[{"border-b":I()}],"border-color-l":[{"border-l":I()}],"divide-color":[{divide:I()}],"outline-style":[{outline:[...Z(),"none","hidden"]}],"outline-offset":[{"outline-offset":[Pe,pe,fe]}],"outline-w":[{outline:["",Pe,Ci,vo]}],"outline-color":[{outline:I()}],shadow:[{shadow:["","none",v,eu,Zs]}],"shadow-color":[{shadow:I()}],"inset-shadow":[{"inset-shadow":["none",y,eu,Zs]}],"inset-shadow-color":[{"inset-shadow":I()}],"ring-w":[{ring:J()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:I()}],"ring-offset-w":[{"ring-offset":[Pe,vo]}],"ring-offset-color":[{"ring-offset":I()}],"inset-ring-w":[{"inset-ring":J()}],"inset-ring-color":[{"inset-ring":I()}],"text-shadow":[{"text-shadow":["none",k,eu,Zs]}],"text-shadow-color":[{"text-shadow":I()}],opacity:[{opacity:[Pe,pe,fe]}],"mix-blend":[{"mix-blend":[...ee(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":ee()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[Pe]}],"mask-image-linear-from-pos":[{"mask-linear-from":te()}],"mask-image-linear-to-pos":[{"mask-linear-to":te()}],"mask-image-linear-from-color":[{"mask-linear-from":I()}],"mask-image-linear-to-color":[{"mask-linear-to":I()}],"mask-image-t-from-pos":[{"mask-t-from":te()}],"mask-image-t-to-pos":[{"mask-t-to":te()}],"mask-image-t-from-color":[{"mask-t-from":I()}],"mask-image-t-to-color":[{"mask-t-to":I()}],"mask-image-r-from-pos":[{"mask-r-from":te()}],"mask-image-r-to-pos":[{"mask-r-to":te()}],"mask-image-r-from-color":[{"mask-r-from":I()}],"mask-image-r-to-color":[{"mask-r-to":I()}],"mask-image-b-from-pos":[{"mask-b-from":te()}],"mask-image-b-to-pos":[{"mask-b-to":te()}],"mask-image-b-from-color":[{"mask-b-from":I()}],"mask-image-b-to-color":[{"mask-b-to":I()}],"mask-image-l-from-pos":[{"mask-l-from":te()}],"mask-image-l-to-pos":[{"mask-l-to":te()}],"mask-image-l-from-color":[{"mask-l-from":I()}],"mask-image-l-to-color":[{"mask-l-to":I()}],"mask-image-x-from-pos":[{"mask-x-from":te()}],"mask-image-x-to-pos":[{"mask-x-to":te()}],"mask-image-x-from-color":[{"mask-x-from":I()}],"mask-image-x-to-color":[{"mask-x-to":I()}],"mask-image-y-from-pos":[{"mask-y-from":te()}],"mask-image-y-to-pos":[{"mask-y-to":te()}],"mask-image-y-from-color":[{"mask-y-from":I()}],"mask-image-y-to-color":[{"mask-y-to":I()}],"mask-image-radial":[{"mask-radial":[pe,fe]}],"mask-image-radial-from-pos":[{"mask-radial-from":te()}],"mask-image-radial-to-pos":[{"mask-radial-to":te()}],"mask-image-radial-from-color":[{"mask-radial-from":I()}],"mask-image-radial-to-color":[{"mask-radial-to":I()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":U()}],"mask-image-conic-pos":[{"mask-conic":[Pe]}],"mask-image-conic-from-pos":[{"mask-conic-from":te()}],"mask-image-conic-to-pos":[{"mask-conic-to":te()}],"mask-image-conic-from-color":[{"mask-conic-from":I()}],"mask-image-conic-to-color":[{"mask-conic-to":I()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ye()}],"mask-repeat":[{mask:ke()}],"mask-size":[{mask:ae()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",pe,fe]}],filter:[{filter:["","none",pe,fe]}],blur:[{blur:xe()}],brightness:[{brightness:[Pe,pe,fe]}],contrast:[{contrast:[Pe,pe,fe]}],"drop-shadow":[{"drop-shadow":["","none",B,eu,Zs]}],"drop-shadow-color":[{"drop-shadow":I()}],grayscale:[{grayscale:["",Pe,pe,fe]}],"hue-rotate":[{"hue-rotate":[Pe,pe,fe]}],invert:[{invert:["",Pe,pe,fe]}],saturate:[{saturate:[Pe,pe,fe]}],sepia:[{sepia:["",Pe,pe,fe]}],"backdrop-filter":[{"backdrop-filter":["","none",pe,fe]}],"backdrop-blur":[{"backdrop-blur":xe()}],"backdrop-brightness":[{"backdrop-brightness":[Pe,pe,fe]}],"backdrop-contrast":[{"backdrop-contrast":[Pe,pe,fe]}],"backdrop-grayscale":[{"backdrop-grayscale":["",Pe,pe,fe]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[Pe,pe,fe]}],"backdrop-invert":[{"backdrop-invert":["",Pe,pe,fe]}],"backdrop-opacity":[{"backdrop-opacity":[Pe,pe,fe]}],"backdrop-saturate":[{"backdrop-saturate":[Pe,pe,fe]}],"backdrop-sepia":[{"backdrop-sepia":["",Pe,pe,fe]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":X()}],"border-spacing-x":[{"border-spacing-x":X()}],"border-spacing-y":[{"border-spacing-y":X()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",pe,fe]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[Pe,"initial",pe,fe]}],ease:[{ease:["linear","initial",A,pe,fe]}],delay:[{delay:[Pe,pe,fe]}],animate:[{animate:["none",O,pe,fe]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[F,pe,fe]}],"perspective-origin":[{"perspective-origin":E()}],rotate:[{rotate:Xe()}],"rotate-x":[{"rotate-x":Xe()}],"rotate-y":[{"rotate-y":Xe()}],"rotate-z":[{"rotate-z":Xe()}],scale:[{scale:Te()}],"scale-x":[{"scale-x":Te()}],"scale-y":[{"scale-y":Te()}],"scale-z":[{"scale-z":Te()}],"scale-3d":["scale-3d"],skew:[{skew:pt()}],"skew-x":[{"skew-x":pt()}],"skew-y":[{"skew-y":pt()}],transform:[{transform:[pe,fe,"","none","gpu","cpu"]}],"transform-origin":[{origin:E()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:He()}],"translate-x":[{"translate-x":He()}],"translate-y":[{"translate-y":He()}],"translate-z":[{"translate-z":He()}],"translate-none":["translate-none"],accent:[{accent:I()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:I()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",pe,fe]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":X()}],"scroll-mx":[{"scroll-mx":X()}],"scroll-my":[{"scroll-my":X()}],"scroll-ms":[{"scroll-ms":X()}],"scroll-me":[{"scroll-me":X()}],"scroll-mt":[{"scroll-mt":X()}],"scroll-mr":[{"scroll-mr":X()}],"scroll-mb":[{"scroll-mb":X()}],"scroll-ml":[{"scroll-ml":X()}],"scroll-p":[{"scroll-p":X()}],"scroll-px":[{"scroll-px":X()}],"scroll-py":[{"scroll-py":X()}],"scroll-ps":[{"scroll-ps":X()}],"scroll-pe":[{"scroll-pe":X()}],"scroll-pt":[{"scroll-pt":X()}],"scroll-pr":[{"scroll-pr":X()}],"scroll-pb":[{"scroll-pb":X()}],"scroll-pl":[{"scroll-pl":X()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",pe,fe]}],fill:[{fill:["none",...I()]}],"stroke-w":[{stroke:[Pe,Ci,vo,Ud]}],stroke:[{stroke:["none",...I()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},r1=zw(t1);function cr(...r){return r1(hw(r))}var n1=se(vt(),1),a1=L0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Re({className:r,variant:o,size:l,asChild:i=!1,...u}){return(0,n1.jsx)(i?P0:"button",{"data-slot":"button",className:cr(a1({variant:o,size:l,className:r})),...u})}var o1=se(vt(),1);function Sl({className:r,type:o,...l}){return(0,o1.jsx)("input",{type:o,"data-slot":"input",className:cr("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...l})}function G0(r,o){return function(){return r.apply(o,arguments)}}var{toString:l1}=Object.prototype,{getPrototypeOf:Dl}=Object,{iterator:zi,toStringTag:Z0}=Symbol,bu=(({hasOwnProperty:r})=>(o,l)=>r.call(o,l))(Object.prototype),_i=(r,o)=>{let l=r,i=[];for(;l!=null&&l!==Object.prototype;){if(i.indexOf(l)!==-1)return!1;if(i.push(l),bu(l,o))return!0;l=Dl(l)}return!1},i1=(r,o)=>r!=null&&_i(r,o)?r[o]:void 0,Af=(r=>o=>{let l=l1.call(o);return r[l]||(r[l]=l.slice(8,-1).toLowerCase())})(Object.create(null)),Gr=r=>(r=r.toLowerCase(),o=>Af(o)===r),Nu=r=>o=>typeof o===r,{isArray:Eo}=Array,Co=Nu("undefined");function Nl(r){return r!==null&&!Co(r)&&r.constructor!==null&&!Co(r.constructor)&&Fr(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var ev=Gr("ArrayBuffer");function s1(r){let o;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?o=ArrayBuffer.isView(r):o=r&&r.buffer&&ev(r.buffer),o}var u1=Nu("string"),Fr=Nu("function"),tv=Nu("number"),_l=r=>r!==null&&typeof r=="object",c1=r=>r===!0||r===!1,su=r=>{if(!_l(r))return!1;let o=Dl(r);return(o===null||o===Object.prototype||Dl(o)===null)&&!_i(r,Z0)&&!_i(r,zi)},d1=r=>{if(!_l(r)||Nl(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},f1=Gr("Date"),p1=Gr("File"),h1=r=>!!(r&&typeof r.uri<"u"),m1=r=>r&&typeof r.getParts<"u",g1=Gr("Blob"),v1=Gr("FileList"),b1=Gr("Set"),y1=r=>_l(r)&&Fr(r.pipe);function k1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var jg=k1(),Rg=typeof jg.FormData<"u"?jg.FormData:void 0,w1=r=>{if(!r)return!1;if(Rg&&r instanceof Rg)return!0;let o=Dl(r);if(!o||o===Object.prototype||!Fr(r.append))return!1;let l=Af(r);return l==="formdata"||l==="object"&&Fr(r.toString)&&r.toString()==="[object FormData]"},x1=Gr("URLSearchParams"),[E1,C1,F1,S1]=["ReadableStream","Request","Response","Headers"].map(Gr),D1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Pi(r,o,{allOwnKeys:l=!1}={}){if(r===null||typeof r>"u")return;let i,u;if(typeof r!="object"&&(r=[r]),Eo(r))for(i=0,u=r.length;i<u;i++)o.call(null,r[i],i,r);else{if(Nl(r))return;let d=l?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(i=0;i<f;i++)h=d[i],o.call(null,r[h],h,r)}}function rv(r,o){if(Nl(r))return null;o=o.toLowerCase();let l=Object.keys(r),i=l.length,u;for(;i-- >0;)if(u=l[i],o===u.toLowerCase())return u;return null}var yo=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,nv=r=>!Co(r)&&r!==yo;function ff(...r){let{caseless:o,skipUndefined:l}=nv(this)&&this||{},i={},u=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=o&&typeof f=="string"&&rv(i,f)||f,b=bu(i,h)?i[h]:void 0;su(b)&&su(d)?i[h]=ff(b,d):su(d)?i[h]=ff({},d):Eo(d)?i[h]=d.slice():(!l||!Co(d))&&(i[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||Nl(h)||(Pi(h,u),typeof h!="object"||Eo(h)))continue;let b=Object.getOwnPropertySymbols(h);for(let g=0;g<b.length;g++){let v=b[g];I1.call(h,v)&&u(h[v],v)}}return i}var A1=(r,o,l,{allOwnKeys:i}={})=>(Pi(o,(u,d)=>{l&&Fr(u)?Object.defineProperty(r,d,{__proto__:null,value:G0(u,l),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:u,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:i}),r),B1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),N1=(r,o,l,i)=>{r.prototype=Object.create(o.prototype,i),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:o.prototype}),l&&Object.assign(r.prototype,l)},_1=(r,o,l,i)=>{let u,d,f,h={};if(o=o||{},r==null)return o;do{for(u=Object.getOwnPropertyNames(r),d=u.length;d-- >0;)f=u[d],(!i||i(f,r,o))&&!h[f]&&(o[f]=r[f],h[f]=!0);r=l!==!1&&Dl(r)}while(r&&(!l||l(r,o))&&r!==Object.prototype);return o},j1=(r,o,l)=>{r=String(r),(l===void 0||l>r.length)&&(l=r.length),l-=o.length;let i=r.indexOf(o,l);return i!==-1&&i===l},R1=r=>{if(!r)return null;if(Eo(r))return r;let o=r.length;if(!tv(o))return null;let l=new Array(o);for(;o-- >0;)l[o]=r[o];return l},O1=(r=>o=>r&&o instanceof r)(typeof Uint8Array<"u"&&Dl(Uint8Array)),z1=(r,o)=>{let l=(r&&r[zi]).call(r),i;for(;(i=l.next())&&!i.done;){let u=i.value;o.call(r,u[0],u[1])}},P1=(r,o)=>{let l,i=[];for(;(l=r.exec(o))!==null;)i.push(l);return i},T1=Gr("HTMLFormElement"),L1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(o,l,i){return l.toUpperCase()+i}),{propertyIsEnumerable:I1}=Object.prototype,M1=Gr("RegExp"),av=(r,o)=>{let l=Object.getOwnPropertyDescriptors(r),i={};Pi(l,(u,d)=>{let f;(f=o(u,d,r))!==!1&&(i[d]=f||u)}),Object.defineProperties(r,i)},$1=r=>{av(r,(o,l)=>{if(Fr(r)&&["arguments","caller","callee"].includes(l))return!1;let i=r[l];if(Fr(i)){if(o.enumerable=!1,"writable"in o){o.writable=!1;return}o.set||(o.set=()=>{throw Error("Can not rewrite read-only method '"+l+"'")})}})},U1=(r,o)=>{let l={},i=u=>{u.forEach(d=>{l[d]=!0})};return Eo(r)?i(r):i(String(r).split(o)),l},q1=()=>{},V1=(r,o)=>r!=null&&Number.isFinite(r=+r)?r:o;function W1(r){return!!(r&&Fr(r.append)&&r[Z0]==="FormData"&&r[zi])}var H1=r=>{let o=new WeakSet,l=i=>{if(_l(i)){if(o.has(i))return;if(Nl(i))return i;if(!("toJSON"in i)){o.add(i);let u;if(b1(i)){u=[];for(let d of i){let f=l(d);!Co(f)&&u.push(f)}}else u=Eo(i)?[]:{},Pi(i,(d,f)=>{let h=l(d);!Co(h)&&(u[f]=h)});return o.delete(i),u}}return i};return l(r)},Q1=Gr("AsyncFunction"),K1=r=>r&&(_l(r)||Fr(r))&&Fr(r.then)&&Fr(r.catch),ov=((r,o)=>r?setImmediate:o?((l,i)=>(yo.addEventListener("message",({source:u,data:d})=>{u===yo&&d===l&&i.length&&i.shift()()},!1),u=>{i.push(u),yo.postMessage(l,"*")}))(`axios@${Math.random()}`,[]):l=>setTimeout(l))(typeof setImmediate=="function",Fr(yo.postMessage)),X1=typeof queueMicrotask<"u"?queueMicrotask.bind(yo):typeof process<"u"&&process.nextTick||ov,lv=r=>r!=null&&Fr(r[zi]),J1=r=>r!=null&&_i(r,zi)&&lv(r),D={isArray:Eo,isArrayBuffer:ev,isBuffer:Nl,isFormData:w1,isArrayBufferView:s1,isString:u1,isNumber:tv,isBoolean:c1,isObject:_l,isPlainObject:su,isEmptyObject:d1,isReadableStream:E1,isRequest:C1,isResponse:F1,isHeaders:S1,isUndefined:Co,isDate:f1,isFile:p1,isReactNativeBlob:h1,isReactNative:m1,isBlob:g1,isRegExp:M1,isFunction:Fr,isStream:y1,isURLSearchParams:x1,isTypedArray:O1,isFileList:v1,forEach:Pi,merge:ff,extend:A1,trim:D1,stripBOM:B1,inherits:N1,toFlatObject:_1,kindOf:Af,kindOfTest:Gr,endsWith:j1,toArray:R1,forEachEntry:z1,matchAll:P1,isHTMLForm:T1,hasOwnProperty:bu,hasOwnProp:bu,hasOwnInPrototypeChain:_i,getSafeProp:i1,reduceDescriptors:av,freezeMethods:$1,toObjectSet:U1,toCamelCase:L1,noop:q1,toFiniteNumber:V1,findKey:rv,global:yo,isContextDefined:nv,isSpecCompliantForm:W1,toJSONObject:H1,isAsyncFn:Q1,isThenable:K1,setImmediate:ov,asap:X1,isIterable:lv,isSafeIterable:J1},Y1=D.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),G1=r=>{let o={},l,i,u;return r&&r.split(`
`).forEach(function(d){u=d.indexOf(":"),l=d.substring(0,u).trim().toLowerCase(),i=d.substring(u+1).trim();let f=D.hasOwnProp(o,l);!l||f&&D.hasOwnProp(Y1,l)||(l==="set-cookie"?f?o[l].push(i):o[l]=[i]:o[l]=f?o[l]+", "+i:i)}),o};function Z1(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}var e5=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),t5=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Bf(r,o){return D.isArray(r)?r.map(l=>Bf(l,o)):Z1(String(r).replace(o,""))}var r5=r=>Bf(r,e5),n5=r=>Bf(r,t5);function iv(r){let o=Object.create(null);return D.forEach(r.toJSON(),(l,i)=>{o[i]=n5(l)}),o}var Og=Symbol("internals");function Fi(r){return r&&String(r).trim().toLowerCase()}function uu(r){return r===!1||r==null?r:D.isArray(r)?r.map(uu):r5(String(r))}function a5(r){let o=Object.create(null),l=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,i;for(;i=l.exec(r);)o[i[1]]=i[2];return o}var o5=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function qd(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}function l5(r){let o=r.length-1;if(o<1||r.charCodeAt(0)!==34||r.charCodeAt(o)!==34)return r;let l="";for(let i=1;i<o;i++){let u=r.charCodeAt(i);if(u===34||u===92&&(i+=1,i>=o))return r;l+=r[i]}return l}function i5(r){let o=Object.create(null),l=String(r),i=0,u=!1,d=!1;function f(h){let b=qd(l.slice(i,h)),g=b.indexOf("=");if(g<1)return;let v=qd(b.slice(0,g));if(!o5.test(v))return;let y=v.toLowerCase();if(y==="__proto__"||y==="constructor"||y==="prototype")return;let k=qd(b.slice(g+1));o[y]=l5(k)}for(let h=0;h<l.length;h++){let b=l.charCodeAt(h);u?d?d=!1:b===92?d=!0:b===34&&(u=!1):b===34?u=!0:(b===44||b===59)&&(f(h),i=h+1)}return f(l.length),o}var s5=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function Vd(r,o,l,i,u){if(D.isFunction(i))return i.call(this,o,l);if(u&&(o=l),!!D.isString(o)){if(D.isString(i))return o.indexOf(i)!==-1;if(D.isRegExp(i))return i.test(o)}}function u5(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(o,l,i)=>l.toUpperCase()+i)}function c5(r,o){let l=D.toCamelCase(" "+o);["get","set","has"].forEach(i=>{Object.defineProperty(r,i+l,{__proto__:null,value:function(u,d,f){return this[i].call(this,o,u,d,f)},configurable:!0})})}var _u=class{constructor(r){r&&this.set(r)}set(r,o,l){let i=this;function u(f,h,b){let g=Fi(h);if(!g)return;let v=D.findKey(i,g);(!v||i[v]===void 0||b===!0||b===void 0&&i[v]!==!1)&&(i[v||h]=uu(f))}let d=(f,h)=>D.forEach(f,(b,g)=>u(b,g,h));if(D.isPlainObject(r)||r instanceof this.constructor)d(r,o);else if(D.isString(r)&&(r=r.trim())&&!s5(r))d(G1(r),o);else if(D.isObject(r)&&D.isSafeIterable(r)){let f=Object.create(null),h,b;for(let g of r){if(!D.isArray(g))throw new TypeError("Object iterator must return a key-value pair");b=g[0],D.hasOwnProp(f,b)?(h=f[b],f[b]=D.isArray(h)?[...h,g[1]]:[h,g[1]]):f[b]=g[1]}d(f,o)}else r!=null&&u(o,r,l);return this}get(r,o){if(r=Fi(r),r){let l=D.findKey(this,r);if(l){let i=this[l];if(!o)return i;if(o===!0)return a5(i);if(D.isFunction(o))return o.call(this,i,l);if(D.isRegExp(o))return o.exec(i);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,o){if(r=Fi(r),r){let l=D.findKey(this,r);return!!(l&&this[l]!==void 0&&(!o||Vd(this,this[l],l,o)))}return!1}delete(r,o){let l=this,i=!1;function u(d){if(d=Fi(d),d){let f=D.findKey(l,d);f&&(!o||Vd(l,l[f],f,o))&&(delete l[f],i=!0)}}return D.isArray(r)?r.forEach(u):u(r),i}clear(r){let o=Object.keys(this),l=o.length,i=!1;for(;l--;){let u=o[l];(!r||Vd(this,this[u],u,r,!0))&&(delete this[u],i=!0)}return i}normalize(r){let o=this,l={};return D.forEach(this,(i,u)=>{let d=D.findKey(l,u);if(d){o[d]=uu(i),delete o[u];return}let f=r?u5(u):String(u).trim();f!==u&&delete o[u],o[f]=uu(i),l[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let o=Object.create(null);return D.forEach(this,(l,i)=>{l!=null&&l!==!1&&(o[i]=r&&D.isArray(l)?l.join(", "):l)}),o}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,o])=>r+": "+o).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return D.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return i5(r)}static concat(r,...o){let l=new this(r);return o.forEach(i=>l.set(i)),l}static accessor(r){let o=(this[Og]=this[Og]={accessors:{}}).accessors,l=this.prototype;function i(u){let d=Fi(u);o[d]||(c5(l,u),o[d]=!0)}return D.isArray(r)?r.forEach(i):i(r),this}};_u.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);D.reduceDescriptors(_u.prototype,({value:r},o)=>{let l=o[0].toUpperCase()+o.slice(1);return{get:()=>r,set(i){this[l]=i}}});D.freezeMethods(_u);var Lr=_u,yu="[REDACTED ****]";function d5(r){if(D.hasOwnProp(r,"toJSON"))return!0;let o=Object.getPrototypeOf(r);for(;o&&o!==Object.prototype;){if(D.hasOwnProp(o,"toJSON"))return!0;o=Object.getPrototypeOf(o)}return!1}function f5(r,o){let l=new Set(o.map(d=>String(d).toLowerCase())),i=[],u=d=>{if(d===null||typeof d!="object"||D.isBuffer(d))return d;if(i.indexOf(d)!==-1)return;d instanceof Lr&&(d=d.toJSON()),i.push(d);let f;if(D.isArray(d))f=[],d.forEach((h,b)=>{let g=u(h);D.isUndefined(g)||(f[b]=g)});else{if(!D.isPlainObject(d)&&d5(d))return i.pop(),d;f=Object.create(null);for(let[h,b]of Object.entries(d)){let g=l.has(h.toLowerCase())?yu:u(b);D.isUndefined(g)||(f[h]=g)}}return i.pop(),f};return u(r)}function zg(r){try{return String(r)}catch{return""}}function p5(r){return r.errors.map(o=>{try{return o&&o.message?zg(o.message):zg(o)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var dr=class sv extends Error{static from(o,l,i,u,d,f){let h=o.message;!h&&D.isArray(o.errors)&&o.errors.length&&(h=p5(o));let b=new sv(h,l||o.code,i,u,d);return Object.defineProperty(b,"cause",{__proto__:null,value:o,writable:!0,enumerable:!1,configurable:!0}),b.name=o.name,o.status!=null&&b.status==null&&(b.status=o.status),f&&Object.assign(b,f),b}constructor(o,l,i,u,d){super(o),Object.defineProperty(this,"message",{__proto__:null,value:o,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,l&&(this.code=l),i&&(this.config=i),u&&(this.request=u),d&&(this.response=d,this.status=d.status)}toJSON(){let o=this.config,l=o&&D.hasOwnProp(o,"redact")?o.redact:void 0,i=D.isArray(l)&&l.length>0?f5(o,l):D.toJSONObject(o);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:i,code:this.code,status:this.status}}};dr.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";dr.ERR_BAD_OPTION="ERR_BAD_OPTION";dr.ECONNABORTED="ECONNABORTED";dr.ETIMEDOUT="ETIMEDOUT";dr.ECONNREFUSED="ECONNREFUSED";dr.ERR_NETWORK="ERR_NETWORK";dr.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";dr.ERR_DEPRECATED="ERR_DEPRECATED";dr.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";dr.ERR_BAD_REQUEST="ERR_BAD_REQUEST";dr.ERR_CANCELED="ERR_CANCELED";dr.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";dr.ERR_INVALID_URL="ERR_INVALID_URL";dr.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var ge=dr,h5=null,uv=100;function pf(r){return D.isPlainObject(r)||D.isArray(r)}function cv(r){return D.endsWith(r,"[]")?r.slice(0,-2):r}function Wd(r,o,l){return r?r.concat(o).map(function(i,u){return i=cv(i),!l&&u?"["+i+"]":i}).join(l?".":""):o}function m5(r){return D.isArray(r)&&!r.some(pf)}var g5=D.toFlatObject(D,{},null,function(r){return/^is[A-Z]/.test(r)});function v5(r,o,l){if(!D.isObject(r))throw new TypeError("target must be an object");o=o||new FormData,l=D.toFlatObject(l,{metaTokens:!0,dots:!1,indexes:!1},!1,function(A,O){return!D.isUndefined(O[A])});let i=l.metaTokens,u=l.visitor||$,d=l.dots,f=l.indexes,h=l.Blob||typeof Blob<"u"&&Blob,b=l.maxDepth===void 0?uv:l.maxDepth,g=h&&D.isSpecCompliantForm(o),v=[];if(!D.isFunction(u))throw new TypeError("visitor must be a function");function y(A){if(A===null)return"";if(D.isDate(A))return A.toISOString();if(D.isBoolean(A))return A.toString();if(!g&&D.isBlob(A))throw new ge("Blob is not supported. Use a Buffer instead.");if(D.isArrayBuffer(A)||D.isTypedArray(A)){if(g&&typeof h=="function")return new h([A]);throw new ge("Blob is not supported. Use a Buffer instead.",ge.ERR_NOT_SUPPORT)}return A}function k(A){if(A>b)throw new ge("Object is too deeply nested ("+A+" levels). Max depth: "+b,ge.ERR_FORM_DATA_DEPTH_EXCEEDED)}function B(A,O){if(b===1/0)return JSON.stringify(A);let Q=[];return JSON.stringify(A,function(U,E){if(!D.isObject(E))return E;for(;Q.length&&Q[Q.length-1]!==this;)Q.pop();return Q.push(E),k(O+Q.length-1),E})}function $(A,O,Q){let U=A;if(D.isReactNative(o)&&D.isReactNativeBlob(A))return o.append(Wd(Q,O,d),y(A)),!1;if(A&&!Q&&typeof A=="object"){if(D.endsWith(O,"{}"))O=i?O:O.slice(0,-2),A=B(A,1);else if(D.isArray(A)&&m5(A)||(D.isFileList(A)||D.endsWith(O,"[]"))&&(U=D.toArray(A)))return O=cv(O),U.forEach(function(E,ie){!(D.isUndefined(E)||E===null)&&o.append(f===!0?Wd([O],ie,d):f===null?O:O+"[]",y(E))}),!1}return pf(A)?!0:(o.append(Wd(Q,O,d),y(A)),!1)}let F=Object.assign(g5,{defaultVisitor:$,convertValue:y,isVisitable:pf});function P(A,O,Q=0){if(!D.isUndefined(A)){if(k(Q),v.indexOf(A)!==-1)throw new Error("Circular reference detected in "+O.join("."));v.push(A),D.forEach(A,function(U,E){(!(D.isUndefined(U)||U===null)&&u.call(o,U,D.isString(E)?E.trim():E,O,F))===!0&&P(U,O?O.concat(E):[E],Q+1)}),v.pop()}}if(!D.isObject(r))throw new TypeError("data must be an object");return P(r),o}var ju=v5;function Pg(r){let o={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(l){return o[l]})}function dv(r,o){this._pairs=[],r&&ju(r,this,o)}var fv=dv.prototype;fv.append=function(r,o){this._pairs.push([r,o])};fv.toString=function(r){let o=r?l=>r.call(this,l,Pg):Pg;return this._pairs.map(function(l){return o(l[0])+"="+o(l[1])},"").join("&")};var pv=dv;function b5(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function hv(r,o,l){if(!o)return r;r=r||"";let i=D.isFunction(l)?{serialize:l}:l,u=D.getSafeProp(i,"encode")||b5,d=D.getSafeProp(i,"serialize"),f;if(d?f=d(o,i):f=D.isURLSearchParams(o)?o.toString():new pv(o,i).toString(u),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var y5=class{constructor(){this.handlers=[]}use(r,o,l){return this.handlers.push({fulfilled:r,rejected:o,synchronous:l?l.synchronous:!1,runWhen:l?l.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){D.forEach(this.handlers,function(o){o!==null&&r(o)})}},Tg=y5,Nf={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},k5=typeof URLSearchParams<"u"?URLSearchParams:pv,w5=typeof FormData<"u"?FormData:null,x5=typeof Blob<"u"?Blob:null,E5={isBrowser:!0,classes:{URLSearchParams:k5,FormData:w5,Blob:x5},protocols:["http","https","file","blob","url","data"]},mv={};xk(mv,{hasBrowserEnv:()=>_f,hasStandardBrowserEnv:()=>C5,hasStandardBrowserWebWorkerEnv:()=>F5,navigator:()=>hf,origin:()=>S5});var _f=typeof window<"u"&&typeof document<"u",hf=typeof navigator=="object"&&navigator||void 0,C5=_f&&(!hf||["ReactNative","NativeScript","NS"].indexOf(hf.product)<0),F5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",S5=_f&&window.location.href||"http://localhost",Jt={...mv,...E5};function D5(r,o){return ju(r,new Jt.classes.URLSearchParams,{visitor:function(l,i,u,d){return Jt.isNode&&D.isBuffer(l)?(this.append(i,l.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...o})}var Lg=uv;function gv(r){if(r>Lg)throw new ge("FormData field is too deeply nested ("+r+" levels). Max depth: "+Lg,ge.ERR_FORM_DATA_DEPTH_EXCEEDED)}function A5(r){let o=[],l=/[^.[\]]+|\[([^.[\]]*)]/g,i;for(;(i=l.exec(r))!==null;)gv(o.length),o.push(i[0]==="[]"?"":i[1]||i[0]);return o}function B5(r){let o={},l=Object.keys(r),i,u=l.length,d;for(i=0;i<u;i++)d=l[i],o[d]=r[d];return o}function N5(r){function o(l,i,u,d){gv(d);let f=l[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),b=d>=l.length;return f=!f&&D.isArray(u)?u.length:f,b?(D.hasOwnProp(u,f)?u[f]=D.isArray(u[f])?u[f].concat(i):[u[f],i]:u[f]=i,!h):((!D.hasOwnProp(u,f)||!D.isObject(u[f]))&&(u[f]=[]),o(l,i,u[f],d)&&D.isArray(u[f])&&(u[f]=B5(u[f])),!h)}if(D.isFormData(r)&&D.isFunction(r.entries)){let l={};return D.forEachEntry(r,(i,u)=>{o(A5(i),u,l,0)}),l}return null}var vv=N5,bl=(r,o)=>r!=null&&D.hasOwnProp(r,o)?r[o]:void 0;function _5(r,o,l){if(D.isString(r))try{return(o||JSON.parse)(r),D.trim(r)}catch(i){if(i.name!=="SyntaxError")throw i}return(l||JSON.stringify)(r)}var jf={transitional:Nf,adapter:["xhr","http","fetch"],transformRequest:[function(r,o){let l=o.getContentType()||"",i=l.indexOf("application/json")>-1,u=D.isObject(r);if(u&&D.isHTMLForm(r)&&(r=new FormData(r)),D.isFormData(r))return i?JSON.stringify(vv(r)):r;if(D.isArrayBuffer(r)||D.isBuffer(r)||D.isStream(r)||D.isFile(r)||D.isBlob(r)||D.isReadableStream(r))return r;if(D.isArrayBufferView(r))return r.buffer;if(D.isURLSearchParams(r))return o.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(u){let f=bl(this,"formSerializer");if(l.indexOf("application/x-www-form-urlencoded")>-1)return D5(r,f).toString();if((d=D.isFileList(r))||l.indexOf("multipart/form-data")>-1){let h=bl(this,"env"),b=h&&h.FormData;return ju(d?{"files[]":r}:r,b&&new b,f)}}return u||i?(o.setContentType("application/json",!1),_5(r)):r}],transformResponse:[function(r){let o=bl(this,"transitional")||jf.transitional,l=o&&o.forcedJSONParsing,i=bl(this,"responseType"),u=i==="json";if(D.isResponse(r)||D.isReadableStream(r))return r;if(r&&D.isString(r)&&(l&&!i||u)){let d=!(o&&o.silentJSONParsing)&&u;try{return JSON.parse(r,bl(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?ge.from(f,ge.ERR_BAD_RESPONSE,this,null,bl(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Jt.classes.FormData,Blob:Jt.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};D.forEach(["delete","get","head","post","put","patch","query"],r=>{jf.headers[r]={}});var Rf=jf;function Hd(r,o){let l=this||Rf,i=o||l,u=Lr.from(i.headers),d=i.data;return D.forEach(r,function(f){d=f.call(l,d,u.normalize(),o?o.status:void 0)}),u.normalize(),d}function bv(r){return!!(r&&r.__CANCEL__)}var j5=class extends ge{constructor(r,o,l){super(r??"canceled",ge.ERR_CANCELED,o,l),this.name="CanceledError",this.__CANCEL__=!0}},Ti=j5;function yv(r,o,l){let i=l.config.validateStatus;!l.status||!i||i(l.status)?r(l):o(new ge("Request failed with status code "+l.status,l.status>=400&&l.status<500?ge.ERR_BAD_REQUEST:ge.ERR_BAD_RESPONSE,l.config,l.request,l))}function R5(r){let o=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return o&&o[1]||""}function O5(r,o){r=r||10;let l=new Array(r),i=new Array(r),u=0,d=0,f;return o=o!==void 0?o:1e3,function(h){let b=Date.now(),g=i[d];f||(f=b),l[u]=h,i[u]=b;let v=d,y=0;for(;v!==u;)y+=l[v++],v=v%r;if(u=(u+1)%r,u===d&&(d=(d+1)%r),b-f<o)return;let k=g&&b-g;return k?Math.round(y*1e3/k):void 0}}var z5=O5;function P5(r,o){let l=0,i=1e3/o,u,d,f=(h,b=Date.now())=>{l=b,u=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let b=Date.now(),g=b-l;g>=i?f(h,b):(u=h,d||(d=setTimeout(()=>{d=null,f(u)},i-g)))},()=>u&&f(u)]}var T5=P5,ku=(r,o,l=3)=>{let i=0,u=z5(50,250);return T5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,b=Math.max(0,h!=null?Math.min(f,h):f),g=Math.max(0,b-i),v=u(g);i=Math.max(i,b);let y={loaded:b,total:h,progress:h?b/h:void 0,bytes:g,rate:v||void 0,estimated:v&&h?(h-b)/v:void 0,event:d,lengthComputable:h!=null,[o?"download":"upload"]:!0};r(y)},l)},Ig=(r,o)=>{let l=r!=null;return[i=>o[0]({lengthComputable:l,total:r,loaded:i}),o[1]]},Mg=(r,o=D.asap)=>(...l)=>o(()=>r(...l)),L5=Jt.hasStandardBrowserEnv?((r,o)=>l=>(l=new URL(l,Jt.origin),r.protocol===l.protocol&&r.host===l.host&&(o||r.port===l.port)))(new URL(Jt.origin),Jt.navigator&&/(msie|trident)/i.test(Jt.navigator.userAgent)):()=>!0,I5=Jt.hasStandardBrowserEnv?{write(r,o,l,i,u,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(o)}`];D.isNumber(l)&&h.push(`expires=${new Date(l).toUTCString()}`),D.isString(i)&&h.push(`path=${i}`),D.isString(u)&&h.push(`domain=${u}`),d===!0&&h.push("secure"),D.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let o=document.cookie.split(";");for(let l=0;l<o.length;l++){let i=o[l].replace(/^\s+/,""),u=i.indexOf("=");if(u!==-1&&i.slice(0,u)===r)try{return decodeURIComponent(i.slice(u+1))}catch{return i.slice(u+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function M5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function $5(r,o){if(!o)return r;let l=r.length;for(;l>0&&r.charCodeAt(l-1)===47;)l--;return r.slice(0,l)+"/"+o.replace(/^\/+/,"")}var U5=/^https?:(?!\/\/)/i,q5=/[\t\n\r]/g;function V5(r){let o=0;for(;o<r.length&&r.charCodeAt(o)<=32;)o++;return r.slice(o)}function W5(r){return V5(r).replace(q5,"")}function H5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(o,l,i="")=>`${l}${i}${yu}`)}function Q5(r){let o=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${yu}@`),l=o.indexOf("#"),i=(l===-1?o:o.slice(0,l)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${yu}`);return l===-1?i:`${i}#${H5(o.slice(l+1))}`}function $g(r,o){if(typeof r=="string"){let l=W5(r);if(U5.test(l))throw new ge(`Invalid URL ${JSON.stringify(Q5(l))}: missing "//" after protocol`,ge.ERR_INVALID_URL,o)}}function kv(r,o,l,i){$g(o,i);let u=!M5(o);return r&&(u||l===!1)?($g(r,i),$5(r,o)):o}var Ug=r=>r instanceof Lr?{...r}:r,K5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(o=>Object.getOwnPropertyDescriptor(r,o).enumerable)):Object.keys(r);function Fo(r,o){r=r||{},o=o||{};let l=Object.create(null);Object.defineProperty(l,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function i(v,y,k,B){return D.isPlainObject(v)&&D.isPlainObject(y)?D.merge.call({caseless:B},v,y):D.isPlainObject(y)?D.merge({},y):D.isArray(y)?y.slice():y}function u(v,y,k,B){if(D.isUndefined(y)){if(!D.isUndefined(v))return i(void 0,v,k,B)}else return i(v,y,k,B)}function d(v,y){if(!D.isUndefined(y))return i(void 0,y)}function f(v,y){if(D.isUndefined(y)){if(!D.isUndefined(v))return i(void 0,v)}else return i(void 0,y)}function h(v){let y=D.hasOwnProp(o,"transitional")?o.transitional:void 0;if(!D.isUndefined(y))if(D.isPlainObject(y)){if(D.hasOwnProp(y,v))return y[v]}else return;let k=D.hasOwnProp(r,"transitional")?r.transitional:void 0;if(D.isPlainObject(k)&&D.hasOwnProp(k,v))return k[v]}function b(v,y,k){if(D.hasOwnProp(o,k))return i(v,y);if(D.hasOwnProp(r,k))return i(void 0,v)}let g={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:b,headers:(v,y,k)=>u(Ug(v),Ug(y),k,!0)};return D.forEach(K5({...r,...o}),function(v){if(v==="__proto__"||v==="constructor"||v==="prototype")return;let y=D.hasOwnProp(g,v)?g[v]:u,k=D.hasOwnProp(r,v)?r[v]:void 0,B=D.hasOwnProp(o,v)?o[v]:void 0,$=y(k,B,v);D.isUndefined($)&&y!==b||(l[v]=$)}),D.hasOwnProp(o,"validateStatus")&&D.isUndefined(o.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(D.hasOwnProp(r,"validateStatus")?l.validateStatus=i(void 0,r.validateStatus):delete l.validateStatus),l}var X5=["content-type","content-length"];function J5(r,o,l){if(l!=="content-only"){r.set(o);return}Object.entries(o||{}).forEach(([i,u])=>{X5.includes(i.toLowerCase())&&r.set(i,u)})}var Y5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16)));function G5(r){let o=Fo({},r),l=k=>D.hasOwnProp(o,k)?o[k]:void 0,i=l("data"),u=l("withXSRFToken"),d=l("xsrfHeaderName"),f=l("xsrfCookieName"),h=l("headers"),b=l("auth"),g=l("baseURL"),v=l("allowAbsoluteUrls"),y=l("url");if(o.headers=h=Lr.from(h),o.url=hv(kv(g,y,v,o),l("params"),l("paramsSerializer")),b){let k=D.getSafeProp(b,"username")||"",B=D.getSafeProp(b,"password")||"";try{h.set("Authorization","Basic "+btoa(k+":"+(B?Y5(B):"")))}catch($){throw ge.from($,ge.ERR_BAD_OPTION_VALUE,r)}}if(D.isFormData(i)&&(Jt.hasStandardBrowserEnv||Jt.hasStandardBrowserWebWorkerEnv||D.isReactNative(i)?h.setContentType(void 0):D.isFunction(i.getHeaders)&&J5(h,i.getHeaders(),l("formDataHeaderPolicy"))),Jt.hasStandardBrowserEnv&&(D.isFunction(u)&&(u=u(o)),u===!0||u==null&&L5(o.url))){let k=d&&f&&I5.read(f);k&&h.set(d,k)}return o}var wv=G5,Z5=typeof XMLHttpRequest<"u",e2=Z5&&function(r){return new Promise(function(o,l){let i=wv(r),u=i.data,d=Lr.from(i.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:b}=i,g,v,y,k,B;function $(){k&&k(),B&&B(),i.cancelToken&&i.cancelToken.unsubscribe(g),i.signal&&i.signal.removeEventListener("abort",g)}let F=new XMLHttpRequest;F.open(i.method.toUpperCase(),i.url,!0),F.timeout=i.timeout;function P(){if(!F)return;let O=Lr.from("getAllResponseHeaders"in F&&F.getAllResponseHeaders()),Q={data:!f||f==="text"||f==="json"?F.responseText:F.response,status:F.status,statusText:F.statusText,headers:O,config:r,request:F};yv(function(U){o(U),$()},function(U){l(U),$()},Q),F=null}"onloadend"in F?F.onloadend=P:F.onreadystatechange=function(){!F||F.readyState!==4||F.status===0&&!(F.responseURL&&F.responseURL.startsWith("file:"))||setTimeout(P)},F.onabort=function(){F&&(l(new ge("Request aborted",ge.ECONNABORTED,r,F)),$(),F=null)},F.onerror=function(O){let Q=O&&O.message?O.message:"Network Error",U=new ge(Q,ge.ERR_NETWORK,r,F);U.event=O||null,l(U),$(),F=null},F.ontimeout=function(){let O=i.timeout?"timeout of "+i.timeout+"ms exceeded":"timeout exceeded",Q=i.transitional||Nf;i.timeoutErrorMessage&&(O=i.timeoutErrorMessage),l(new ge(O,Q.clarifyTimeoutError?ge.ETIMEDOUT:ge.ECONNABORTED,r,F)),$(),F=null},u===void 0&&d.setContentType(null),"setRequestHeader"in F&&D.forEach(iv(d),function(O,Q){F.setRequestHeader(Q,O)}),D.isUndefined(i.withCredentials)||(F.withCredentials=!!i.withCredentials),f&&f!=="json"&&(F.responseType=i.responseType),b&&([y,B]=ku(b,!0),F.addEventListener("progress",y)),h&&F.upload&&([v,k]=ku(h),F.upload.addEventListener("progress",v),F.upload.addEventListener("loadend",k)),(i.cancelToken||i.signal)&&(g=O=>{F&&(l(!O||O.type?new Ti(null,r,F):O),F.abort(),$(),F=null)},i.cancelToken&&i.cancelToken.subscribe(g),i.signal&&(i.signal.aborted?g():i.signal.addEventListener("abort",g)));let A=R5(i.url);if(A&&!Jt.protocols.includes(A)){l(new ge("Unsupported protocol "+A+":",ge.ERR_BAD_REQUEST,r)),$();return}F.send(u||null)})},t2=(r,o)=>{if(r=r?r.filter(Boolean):[],!o&&!r.length)return;let l=new AbortController,i=!1,u=function(b){if(!i){i=!0,f();let g=b instanceof Error?b:this.reason;l.abort(g instanceof ge?g:new Ti(g instanceof Error?g.message:g))}},d=o&&setTimeout(()=>{d=null,u(new ge(`timeout of ${o}ms exceeded`,ge.ETIMEDOUT))},o),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(b=>{b.unsubscribe?b.unsubscribe(u):b.removeEventListener("abort",u)}),r=null)};r.forEach(b=>{if(!i){if(b.aborted){u.call(b);return}b.addEventListener("abort",u,{once:!0})}});let{signal:h}=l;return h.unsubscribe=()=>D.asap(f),h},r2=t2,n2=function*(r,o){let l=r.byteLength;if(l<o){yield r;return}let i=0,u;for(;i<l;)u=i+o,yield r.slice(i,u),i=u},a2=async function*(r,o){for await(let l of o2(r))yield*n2(l,o)},o2=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let o=r.getReader();try{for(;;){let{done:l,value:i}=await o.read();if(l)break;yield i}}finally{await o.cancel()}},qg=(r,o,l,i)=>{let u=a2(r,o),d=0,f,h=b=>{f||(f=!0,i&&i(b))};return new ReadableStream({async pull(b){try{let{done:g,value:v}=await u.next();if(g){h(),b.close();return}let y=v.byteLength;if(l){let k=d+=y;l(k)}b.enqueue(new Uint8Array(v))}catch(g){throw h(g),g}},cancel(b){return h(b),u.return()}},{highWaterMark:2})},Vg=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,xv=(r,o,l)=>o+2<l&&Vg(r.charCodeAt(o+1))&&Vg(r.charCodeAt(o+2)),Wg=r=>r<=57?r-48:(r&223)-55,l2=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,i2=r=>r===9||r===10||r===12||r===13||r===32,s2=r=>{let o=Math.floor(r/4),l=r%4;return o*3+(l===2?1:l===3?2:0)},u2=r=>{let o=r.length,l=0;return o>0&&r.charCodeAt(o-1)===61&&(l++,o>1&&r.charCodeAt(o-2)===61&&l++),Math.floor((o-l)*3/4)},c2=r=>{let o=r.length,l=0,i=0,u=!1;for(let d=0;d<o;d++){let f=r.charCodeAt(d);if(f===37&&xv(r,d,o)&&(f=Wg(r.charCodeAt(d+1))*16+Wg(r.charCodeAt(d+2)),d+=2),!i2(f)){if(f===61){i++;continue}if(!l2(f)||i>0){u=!0;continue}l++}}return u||i>2||i>0&&(l+i)%4!==0||l%4===1?u2(r):s2(l)},d2=(r,o)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let l=r.indexOf(",");if(l<0)return 0;let i=r.slice(5,l),u=r.slice(l+1);if(/;base64/i.test(i))return o(u);let d=0;for(let f=0,h=u.length;f<h;f++){let b=u.charCodeAt(f);if(b===37&&xv(u,f,h))d+=1,f+=2;else if(b<128)d+=1;else if(b<2048)d+=2;else if(b>=55296&&b<=56319&&f+1<h){let g=u.charCodeAt(f+1);g>=56320&&g<=57343?(d+=4,f++):d+=3}else d+=3}return d};function f2(r){let o=typeof r=="string"?r.indexOf("#"):-1;return d2(o===-1?r:r.slice(0,o),c2)}var Of="1.19.0",Hg=64*1024,{isFunction:tu}=D,p2=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16))),Qg=r=>{if(!D.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},Kg=(r,...o)=>{try{return!!r(...o)}catch{return!1}},h2=r=>{let o=r.indexOf("://"),l=r;return o!==-1&&(l=l.slice(o+3)),l.includes("@")||l.includes(":")},m2=r=>{let o=D.global!==void 0&&D.global!==null?D.global:globalThis,{ReadableStream:l,TextEncoder:i}=o;r=D.merge.call({skipUndefined:!0},{Request:o.Request,Response:o.Response},r);let{fetch:u,Request:d,Response:f}=r,h=u?tu(u):typeof fetch=="function",b=tu(d),g=tu(f);if(!h)return!1;let v=h&&tu(l),y=h&&(typeof i=="function"?(A=>O=>A.encode(O))(new i):async A=>new Uint8Array(await new d(A).arrayBuffer())),k=b&&v&&Kg(()=>{let A=!1,O=new d(Jt.origin,{body:new l,method:"POST",get duplex(){return A=!0,"half"}}),Q=O.headers.has("Content-Type");return O.body!=null&&O.body.cancel(),A&&!Q}),B=g&&v&&Kg(()=>D.isReadableStream(new f("").body)),$={stream:B&&(A=>A.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(A=>{!$[A]&&($[A]=(O,Q)=>{let U=O&&O[A];if(U)return U.call(O);throw new ge(`Response type '${A}' is not supported`,ge.ERR_NOT_SUPPORT,Q)})});let F=async A=>{if(A==null)return 0;if(D.isBlob(A))return A.size;if(D.isSpecCompliantForm(A))return(await new d(Jt.origin,{method:"POST",body:A}).arrayBuffer()).byteLength;if(D.isArrayBufferView(A)||D.isArrayBuffer(A))return A.byteLength;if(D.isURLSearchParams(A)&&(A=A+""),D.isString(A))return(await y(A)).byteLength},P=async(A,O)=>D.toFiniteNumber(A.getContentLength())??F(O);return async A=>{let{url:O,method:Q,data:U,signal:E,cancelToken:ie,timeout:le,onDownloadProgress:X,onUploadProgress:Ce,responseType:Le,headers:ve,withCredentials:ue="same-origin",fetchOptions:Y,maxContentLength:he,maxBodyLength:Ee}=wv(A),W=D.isNumber(he)&&he>-1,V=D.isNumber(Ee)&&Ee>-1,I=ee=>D.hasOwnProp(A,ee)?A[ee]:void 0,ye=u||fetch;Le=Le?(Le+"").toLowerCase():"text";let ke=r2([E,ie&&ie.toAbortSignal()],le),ae=null,w=ke&&ke.unsubscribe&&(()=>{ke.unsubscribe()}),T,J=null,Z=()=>new ge("Request body larger than maxBodyLength limit",ge.ERR_BAD_REQUEST,A,ae);try{let ee,te=I("auth");if(te){let de=D.getSafeProp(te,"username")||"",Be=D.getSafeProp(te,"password")||"";ee={username:de,password:Be}}if(h2(O)){let de=new URL(O,Jt.origin);if(!ee&&(de.username||de.password)){let Be=Qg(de.username),ht=Qg(de.password);ee={username:Be,password:ht}}(de.username||de.password)&&(de.username="",de.password="",O=de.href)}if(ee&&(ve.delete("authorization"),ve.set("Authorization","Basic "+btoa(p2((ee.username||"")+":"+(ee.password||""))))),W&&typeof O=="string"&&O.startsWith("data:")&&f2(O)>he)throw new ge("maxContentLength size of "+he+" exceeded",ge.ERR_BAD_RESPONSE,A,ae);if(V&&Q!=="get"&&Q!=="head"){let de=await F(U);if(typeof de=="number"&&isFinite(de)&&(T=de,de>Ee))throw Z()}let xe=V&&(D.isReadableStream(U)||D.isStream(U)),Xe=(de,Be,ht)=>qg(de,Hg,Ie=>{if(V&&Ie>Ee)throw J=Z();Be&&Be(Ie)},ht);if(k&&Q!=="get"&&Q!=="head"&&(Ce||xe)){if(T=T??await P(ve,U),T!==0||xe){let de=new d(O,{method:"POST",body:U,duplex:"half"}),Be;if(D.isFormData(U)&&(Be=de.headers.get("content-type"))&&ve.setContentType(Be),de.body){let[ht,Ie]=Ce&&Ig(T,ku(Mg(Ce)))||[];U=Xe(de.body,ht,Ie)}}}else if(xe&&!b&&v&&Q!=="get"&&Q!=="head")U=Xe(U);else if(xe&&b&&!k&&Q!=="get"&&Q!=="head")throw new ge("Stream request bodies are not supported by the current fetch implementation",ge.ERR_NOT_SUPPORT,A,ae);D.isString(ue)||(ue=ue?"include":"omit");let Te=b&&"credentials"in d.prototype;if(D.isFormData(U)){let de=ve.getContentType();de&&/^multipart\/form-data/i.test(de)&&!/boundary=/i.test(de)&&ve.delete("content-type")}ve.set("User-Agent","axios/"+Of,!1);let pt={...Y,signal:ke,method:Q.toUpperCase(),headers:iv(ve.normalize()),body:U,duplex:"half",credentials:Te?ue:void 0};ae=b&&new d(O,pt);let He=await(b?ye(ae,Y):ye(O,pt)),gt=Lr.from(He.headers);if(W){let de=D.toFiniteNumber(gt.getContentLength());if(de!=null&&de>he)throw new ge("maxContentLength size of "+he+" exceeded",ge.ERR_BAD_RESPONSE,A,ae)}let $t=B&&(Le==="stream"||Le==="response");if(B&&He.body&&(X||W||$t&&w)){let de={};["status","statusText","headers"].forEach(Ue=>{de[Ue]=He[Ue]});let Be=D.toFiniteNumber(gt.getContentLength()),[ht,Ie]=X&&Ig(Be,ku(Mg(X),!0))||[],Oe=0,Je=Ue=>{if(W&&(Oe=Ue,Oe>he))throw new ge("maxContentLength size of "+he+" exceeded",ge.ERR_BAD_RESPONSE,A,ae);ht&&ht(Ue)};He=new f(qg(He.body,Hg,Je,()=>{Ie&&Ie(),w&&w()}),de)}Le=Le||"text";let Ae=await $[D.findKey($,Le)||"text"](He,A);if(W&&!B&&!$t){let de;if(Ae!=null&&(typeof Ae.byteLength=="number"?de=Ae.byteLength:typeof Ae.size=="number"?de=Ae.size:typeof Ae=="string"&&(de=typeof i=="function"?new i().encode(Ae).byteLength:Ae.length)),typeof de=="number"&&de>he)throw new ge("maxContentLength size of "+he+" exceeded",ge.ERR_BAD_RESPONSE,A,ae)}return!$t&&w&&w(),await new Promise((de,Be)=>{yv(de,Be,{data:Ae,headers:Lr.from(He.headers),status:He.status,statusText:He.statusText,config:A,request:ae})})}catch(ee){if(w&&w(),ke&&ke.aborted&&ke.reason instanceof ge){let te=ke.reason;throw te.config=A,ae&&(te.request=ae),ee!==te&&Object.defineProperty(te,"cause",{__proto__:null,value:ee,writable:!0,enumerable:!1,configurable:!0}),te}if(J)throw ae&&!J.request&&(J.request=ae),J;if(ee instanceof ge)throw ae&&!ee.request&&(ee.request=ae),ee;if(ee&&ee.name==="TypeError"&&/Load failed|fetch/i.test(ee.message)){let te=new ge("Network Error",ge.ERR_NETWORK,A,ae,ee&&ee.response);throw Object.defineProperty(te,"cause",{__proto__:null,value:ee.cause||ee,writable:!0,enumerable:!1,configurable:!0}),te}throw ge.from(ee,ee&&ee.code,A,ae,ee&&ee.response)}}},g2=new Map,Ev=r=>{let o=r&&r.env||{},{fetch:l,Request:i,Response:u}=o,d=[i,u,l],f=d.length,h=f,b,g,v=g2;for(;h--;)b=d[h],g=v.get(b),g===void 0&&v.set(b,g=h?new Map:m2(o)),v=g;return g};Ev();var zf={http:h5,xhr:e2,fetch:{get:Ev}};D.forEach(zf,(r,o)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:o})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:o})}});var Xg=r=>`- ${r}`,v2=r=>D.isFunction(r)||r===null||r===!1;function b2(r,o){r=D.isArray(r)?r:[r];let{length:l}=r,i,u,d={};for(let f=0;f<l;f++){i=r[f];let h;if(u=i,!v2(i)&&(u=zf[(h=String(i)).toLowerCase()],u===void 0))throw new ge(`Unknown adapter '${h}'`);if(u&&(D.isFunction(u)||(u=u.get(o))))break;d[h||"#"+f]=u}if(!u){let f=Object.entries(d).map(([b,g])=>`adapter ${b} `+(g===!1?"is not supported by the environment":"is not available in the build")),h=l?f.length>1?`since :
`+f.map(Xg).join(`
`):" "+Xg(f[0]):"as no adapter specified";throw new ge("There is no suitable adapter to dispatch the request "+h,ge.ERR_NOT_SUPPORT)}return u}var Cv={getAdapter:b2,adapters:zf};function Qd(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new Ti(null,r)}function Kd(r){return Qd(r),r.headers=Lr.from(r.headers),r.data=Hd.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),Cv.getAdapter(r.adapter||Rf.adapter,r)(r).then(function(o){Qd(r),r.response=o;try{o.data=Hd.call(r,r.transformResponse,o)}finally{delete r.response}return o.headers=Lr.from(o.headers),o},function(o){if(!bv(o)&&(Qd(r),o&&o.response)){r.response=o.response;try{o.response.data=Hd.call(r,r.transformResponse,o.response)}finally{delete r.response}o.response.headers=Lr.from(o.response.headers)}return Promise.reject(o)})}var Ru={};["object","boolean","number","function","string","symbol"].forEach((r,o)=>{Ru[r]=function(l){return typeof l===r||"a"+(o<1?"n ":" ")+r}});var Jg={};Ru.transitional=function(r,o,l){function i(u,d){return"[Axios v"+Of+"] Transitional option '"+u+"'"+d+(l?". "+l:"")}return(u,d,f)=>{if(r===!1)throw new ge(i(d," has been removed"+(o?" in "+o:"")),ge.ERR_DEPRECATED);return o&&!Jg[d]&&(Jg[d]=!0,console.warn(i(d," has been deprecated since v"+o+" and will be removed in the near future"))),r?r(u,d,f):!0}};Ru.spelling=function(r){return(o,l)=>(console.warn(`${l} is likely a misspelling of ${r}`),!0)};function y2(r,o,l){if(typeof r!="object"||r===null)throw new ge("options must be an object",ge.ERR_BAD_OPTION_VALUE);let i=Object.keys(r),u=i.length;for(;u-- >0;){let d=i[u],f=Object.prototype.hasOwnProperty.call(o,d)?o[d]:void 0;if(f){let h=r[d],b=h===void 0||f(h,d,r);if(b!==!0)throw new ge("option "+d+" must be "+b,ge.ERR_BAD_OPTION_VALUE);continue}if(l!==!0)throw new ge("Unknown option "+d,ge.ERR_BAD_OPTION)}}var cu={assertOptions:y2,validators:Ru},tr=cu.validators,wu=class{constructor(r){this.defaults=r||{},this.interceptors={request:new Tg,response:new Tg}}async request(r,o){try{return await this._request(r,o)}catch(l){if(l instanceof Error){let i={};Error.captureStackTrace?Error.captureStackTrace(i):i=new Error;let u=(()=>{if(!i.stack)return"";let d=i.stack.indexOf(`
`);return d===-1?"":i.stack.slice(d+1)})();try{if(!l.stack)l.stack=u;else if(u){let d=u.indexOf(`
`),f=d===-1?-1:u.indexOf(`
`,d+1),h=f===-1?"":u.slice(f+1);String(l.stack).endsWith(h)||(l.stack+=`
`+u)}}catch{}}throw l}}_request(r,o){typeof r=="string"?(o=o||{},o.url=r):o=r||{},o=Fo(this.defaults,o);let{transitional:l,paramsSerializer:i,headers:u}=o;l!==void 0&&cu.assertOptions(l,{silentJSONParsing:tr.transitional(tr.boolean),forcedJSONParsing:tr.transitional(tr.boolean),clarifyTimeoutError:tr.transitional(tr.boolean),legacyInterceptorReqResOrdering:tr.transitional(tr.boolean),advertiseZstdAcceptEncoding:tr.transitional(tr.boolean),validateStatusUndefinedResolves:tr.transitional(tr.boolean)},!1),i!=null&&(D.isFunction(i)?o.paramsSerializer={serialize:i}:cu.assertOptions(i,{encode:tr.function,serialize:tr.function},!0)),o.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?o.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:o.allowAbsoluteUrls=!0),cu.assertOptions(o,{baseUrl:tr.spelling("baseURL"),withXsrfToken:tr.spelling("withXSRFToken")},!0),o.method=(o.method||this.defaults.method||"get").toLowerCase();let d=u&&D.merge(u.common,u[o.method]);u&&D.forEach(["delete","get","head","post","put","patch","query","common"],B=>{delete u[B]}),o.headers=Lr.concat(d,u);let f=[],h=!0;this.interceptors.request.forEach(function(B){if(typeof B.runWhen=="function"&&B.runWhen(o)===!1)return;h=h&&B.synchronous;let $=o.transitional||Nf;$&&$.legacyInterceptorReqResOrdering?f.unshift(B.fulfilled,B.rejected):f.push(B.fulfilled,B.rejected)});let b=[];this.interceptors.response.forEach(function(B){b.push(B.fulfilled,B.rejected)});let g,v=0,y;if(!h){let B=[Kd.bind(this),void 0];for(B.unshift(...f),B.push(...b),y=B.length,g=Promise.resolve(o);v<y;)g=g.then(B[v++],B[v++]);return g}y=f.length;let k=o;for(;v<y;){let B=f[v++],$=f[v++];try{k=B?B(k):k}catch(F){if(!$){g=Promise.reject(F);break}try{let P=$.call(this,F);D.isThenable(P)&&(g=Promise.resolve(P).then(()=>Kd.call(this,k)))}catch(P){g=Promise.reject(P)}break}}if(!g)try{g=Kd.call(this,k)}catch(B){g=Promise.reject(B)}for(v=0,y=b.length;v<y;)g=g.then(b[v++],b[v++]);return g}getUri(r){r=Fo(this.defaults,r);let o=kv(r.baseURL,r.url,r.allowAbsoluteUrls,r);return hv(o,r.params,r.paramsSerializer)}};D.forEach(["delete","get","head","options"],function(r){wu.prototype[r]=function(o,l){return this.request(Fo(l||{},{method:r,url:o,data:l&&D.hasOwnProp(l,"data")?l.data:void 0}))}});D.forEach(["post","put","patch","query"],function(r){function o(l){return function(i,u,d){return this.request(Fo(d||{},{method:r,headers:l?{"Content-Type":"multipart/form-data"}:{},url:i,data:u}))}}wu.prototype[r]=o(),r!=="query"&&(wu.prototype[r+"Form"]=o(!0))});var du=wu,k2=class Fv{constructor(o){if(typeof o!="function")throw new TypeError("executor must be a function.");let l;this.promise=new Promise(function(u){l=u});let i=this;this.promise.then(u=>{if(!i._listeners)return;let d=i._listeners.length;for(;d-- >0;)i._listeners[d](u);i._listeners=null}),this.promise.then=u=>{let d,f=new Promise(h=>{i.subscribe(h),d=h}).then(u);return f.cancel=function(){i.unsubscribe(d)},f},o(function(u,d,f){i.reason||(i.reason=new Ti(u,d,f),l(i.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(o){if(this.reason){o(this.reason);return}this._listeners?this._listeners.push(o):this._listeners=[o]}unsubscribe(o){if(!this._listeners)return;let l=this._listeners.indexOf(o);l!==-1&&this._listeners.splice(l,1)}toAbortSignal(){let o=new AbortController,l=i=>{o.abort(i)};return this.subscribe(l),o.signal.unsubscribe=()=>this.unsubscribe(l),o.signal}static source(){let o;return{token:new Fv(function(l){o=l}),cancel:o}}},w2=k2;function x2(r){return function(o){return r.apply(null,o)}}function E2(r){return D.isObject(r)&&r.isAxiosError===!0}var mf={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(mf).forEach(([r,o])=>{mf[o]=r});var C2=mf;function Sv(r){let o=new du(r),l=G0(du.prototype.request,o);return D.extend(l,du.prototype,o,{allOwnKeys:!0}),D.extend(l,o,null,{allOwnKeys:!0}),l.create=function(i){return Sv(Fo(r,i))},l}var Ot=Sv(Rf);Ot.Axios=du;Ot.CanceledError=Ti;Ot.CancelToken=w2;Ot.isCancel=bv;Ot.VERSION=Of;Ot.toFormData=ju;Ot.AxiosError=ge;Ot.Cancel=Ot.CanceledError;Ot.all=function(r){return Promise.all(r)};Ot.spread=x2;Ot.isAxiosError=E2;Ot.mergeConfig=Fo;Ot.AxiosHeaders=Lr;Ot.formToJSON=r=>vv(D.isHTMLForm(r)?new FormData(r):r);Ot.getAdapter=Cv.getAdapter;Ot.HttpStatusCode=C2;Ot.default=Ot;var Dv=Ot,{Axios:a7,AxiosError:o7,CanceledError:l7,isCancel:i7,CancelToken:s7,VERSION:u7,all:c7,Cancel:d7,isAxiosError:f7,spread:p7,toFormData:h7,AxiosHeaders:m7,HttpStatusCode:g7,formToJSON:v7,getAdapter:b7,mergeConfig:y7,create:k7}=Dv,Yr=Dv.create({baseURL:"/",withCredentials:!0,timeout:2e4});Yr.interceptors.request.use(r=>{let o=new URL(r.url??"",window.location.origin);if(o.origin!==window.location.origin||!o.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});Yr.interceptors.response.use(r=>r,r=>{var o,l,i,u;return(((o=r==null?void 0:r.response)==null?void 0:o.status)===401||((l=r==null?void 0:r.response)==null?void 0:l.status)===403&&((i=r==null?void 0:r.config)==null?void 0:i.method)==="get")&&(String((u=r==null?void 0:r.config)==null?void 0:u.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function wo(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let o=Array.from(r,l=>l.toString(16).padStart(2,"0")).join("");return[o.slice(0,8),o.slice(8,12),o.slice(12,16),o.slice(16,20),o.slice(20)].join("-")}function ta(r,o,l){return!r.effectiveAuthorization||r.stocktakeReadOnly&&o!=="read"&&o!=="export"?!1:l?zk(r,{module:"stocktake",action:o,building:l.building,specialty:l.specialty}).allowed:Lk(r,{module:"stocktake",action:o})}function ko(r,o,l){return ta(r,o)&&l.every(i=>ta(r,o,i.inventory))}function Av(r,o){if(!(o!=null&&o.latestBulk))return!1;let l=o.latestBulk.recordIds;if(!l)return ko(r,"delete",o.lines);if(l.length!==o.latestBulk.count||new Set(l).size!==l.length)return!1;let i=l.map(u=>o.lines.find(d=>d.inventory.recordId===u));return i.every(u=>!!u)&&ko(r,"delete",i)}var oe=se(_e(),1),Yg=se(_e()),F2=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),S2=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(o,l,i)=>i?i.toUpperCase():l.toLowerCase()),Gg=r=>{let o=S2(r);return o.charAt(0).toUpperCase()+o.slice(1)},Bv=(...r)=>r.filter((o,l,i)=>!!o&&o.trim()!==""&&i.indexOf(o)===l).join(" ").trim(),D2=r=>{for(let o in r)if(o.startsWith("aria-")||o==="role"||o==="title")return!0},Xd=se(_e()),A2={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},B2=(0,Xd.forwardRef)(({color:r="currentColor",size:o=24,strokeWidth:l=2,absoluteStrokeWidth:i,className:u="",children:d,iconNode:f,...h},b)=>(0,Xd.createElement)("svg",{ref:b,...A2,width:o,height:o,stroke:r,strokeWidth:i?Number(l)*24/Number(o):l,className:Bv("lucide",u),...!d&&!D2(h)&&{"aria-hidden":"true"},...h},[...f.map(([g,v])=>(0,Xd.createElement)(g,v)),...Array.isArray(d)?d:[d]])),fr=(r,o)=>{let l=(0,Yg.forwardRef)(({className:i,...u},d)=>(0,Yg.createElement)(B2,{ref:d,iconNode:o,className:Bv(`lucide-${F2(Gg(r))}`,`lucide-${r}`,i),...u}));return l.displayName=Gg(r),l},N2=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],_2=fr("arrow-left",N2),j2=[["path",{d:"M10.268 21a2 2 0 0 0 3.464 0",key:"vwvbt9"}],["path",{d:"M22 8c0-2.3-.8-4.3-2-6",key:"5bb3ad"}],["path",{d:"M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326",key:"11g9vi"}],["path",{d:"M4 2C2.8 3.7 2 5.7 2 8",key:"tap9e0"}]],R2=fr("bell-ring",j2),O2=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],z2=fr("camera",O2),P2=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Nv=fr("chevron-left",P2),T2=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],_v=fr("chevron-right",T2),L2=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],gf=fr("clipboard-check",L2),I2=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],M2=fr("download",I2),$2=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],U2=fr("image-off",$2),q2=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],V2=fr("images",q2),W2=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],H2=fr("list-restart",W2),Q2=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],La=fr("loader-circle",Q2),K2=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],X2=fr("refresh-cw",K2),J2=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Y2=fr("rotate-cw",J2),G2=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Z2=fr("search",G2),e6=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],jv=fr("x",e6),jl=se(_e(),1),Rl=se(vt(),1),Rv=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...o}));Rv.displayName="Card";var Ov=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("flex flex-col space-y-1.5 p-6",r),...o}));Ov.displayName="CardHeader";var t6=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("text-2xl font-semibold leading-none tracking-tight",r),...o}));t6.displayName="CardTitle";var r6=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("text-sm text-muted-foreground",r),...o}));r6.displayName="CardDescription";var n6=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("p-6 pt-0",r),...o}));n6.displayName="CardContent";var a6=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("flex items-center p-6 pt-0",r),...o}));a6.displayName="CardFooter";var o6=se(vt(),1),l6=L0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Ai({className:r,variant:o,color:l,asChild:i=!1,...u}){return(0,o6.jsx)(i?P0:"span",{"data-slot":"badge",className:cr(l6({variant:o,color:l}),r),...u})}var fu=se(_e(),1),i6=se(Du(),1),St=se(_e(),1);function $a(r,o,{checkForDefaultPrevented:l=!0}={}){return function(i){if(r==null||r(i),l===!1||!i.defaultPrevented)return o==null?void 0:o(i)}}var ea=se(_e(),1),zv=se(vt(),1);function s6(r,o){let l=ea.createContext(o),i=d=>{let{children:f,...h}=d,b=ea.useMemo(()=>h,Object.values(h));return(0,zv.jsx)(l.Provider,{value:b,children:f})};i.displayName=r+"Provider";function u(d){let f=ea.useContext(l);if(f)return f;if(o!==void 0)return o;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[i,u]}function u6(r,o=[]){let l=[];function i(d,f){let h=ea.createContext(f),b=l.length;l=[...l,f];let g=y=>{var A;let{scope:k,children:B,...$}=y,F=((A=k==null?void 0:k[r])==null?void 0:A[b])||h,P=ea.useMemo(()=>$,Object.values($));return(0,zv.jsx)(F.Provider,{value:P,children:B})};g.displayName=d+"Provider";function v(y,k){var F;let B=((F=k==null?void 0:k[r])==null?void 0:F[b])||h,$=ea.useContext(B);if($)return $;if(f!==void 0)return f;throw new Error(`\`${y}\` must be used within \`${d}\``)}return[g,v]}let u=()=>{let d=l.map(f=>ea.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return ea.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return u.scopeName=r,[i,c6(u,...o)]}function c6(...r){let o=r[0];if(r.length===1)return o;let l=()=>{let i=r.map(u=>({useScope:u(),scopeName:u.scopeName}));return function(u){let d=i.reduce((f,{useScope:h,scopeName:b})=>{let g=h(u)[`__scope${b}`];return{...f,...g}},{});return ea.useMemo(()=>({[`__scope${o.scopeName}`]:d}),[d])}};return l.scopeName=o.scopeName,l}var Pv=se(_e(),1),d6=se(_e(),1),ji=globalThis!=null&&globalThis.document?d6.useLayoutEffect:()=>{},f6=Pv[" useId ".trim().toString()]||(()=>{}),p6=0;function Jd(r){let[o,l]=Pv.useState(f6());return ji(()=>{l(i=>i??String(p6++))},[r]),r||(o?`radix-${o}`:"")}var Ma=se(_e(),1);se(_e(),1);var h6=Ma[" useInsertionEffect ".trim().toString()]||ji;function m6({prop:r,defaultProp:o,onChange:l=()=>{},caller:i}){let[u,d,f]=g6({defaultProp:o,onChange:l}),h=r!==void 0,b=h?r:u;{let v=Ma.useRef(r!==void 0);Ma.useEffect(()=>{let y=v.current;y!==h&&console.warn(`${i} is changing from ${y?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),v.current=h},[h,i])}let g=Ma.useCallback(v=>{var y;if(h){let k=v6(v)?v(r):v;k!==r&&((y=f.current)==null||y.call(f,k))}else d(v)},[h,r,d,f]);return[b,g]}function g6({defaultProp:r,onChange:o}){let[l,i]=Ma.useState(r),u=Ma.useRef(l),d=Ma.useRef(o);return h6(()=>{d.current=o},[o]),Ma.useEffect(()=>{var f;u.current!==l&&((f=d.current)==null||f.call(d,l),u.current=l)},[l,u]),[l,i,d]}function v6(r){return typeof r=="function"}var Xt=se(_e(),1),b6=se(_e(),1),y6=se(Du(),1),Er=se(_e(),1),Zg=se(vt(),1);function k6(r){let o=w6(r),l=Er.forwardRef((i,u)=>{let{children:d,...f}=i,h=Er.Children.toArray(d),b=h.find(E6);if(b){let g=b.props.children,v=h.map(y=>y===b?Er.Children.count(g)>1?Er.Children.only(null):Er.isValidElement(g)?g.props.children:null:y);return(0,Zg.jsx)(o,{...f,ref:u,children:Er.isValidElement(g)?Er.cloneElement(g,void 0,v):null})}return(0,Zg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function w6(r){let o=Er.forwardRef((l,i)=>{let{children:u,...d}=l;if(Er.isValidElement(u)){let f=F6(u),h=C6(d,u.props);return u.type!==Er.Fragment&&(h.ref=i?Bu(i,f):f),Er.cloneElement(u,h)}return Er.Children.count(u)>1?Er.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var x6=Symbol("radix.slottable");function E6(r){return Er.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===x6}function C6(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function F6(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var S6=se(vt(),1),D6=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],na=D6.reduce((r,o)=>{let l=k6(`Primitive.${o}`),i=b6.forwardRef((u,d)=>{let{asChild:f,...h}=u,b=f?l:o;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,S6.jsx)(b,{...h,ref:d})});return i.displayName=`Primitive.${o}`,{...r,[o]:i}},{});function A6(r,o){r&&y6.flushSync(()=>r.dispatchEvent(o))}var Yd=se(_e(),1);function Ri(r){let o=Yd.useRef(r);return Yd.useEffect(()=>{o.current=r}),Yd.useMemo(()=>(...l)=>{var i;return(i=o.current)==null?void 0:i.call(o,...l)},[])}var B6=se(_e(),1);function N6(r,o=globalThis==null?void 0:globalThis.document){let l=Ri(r);B6.useEffect(()=>{let i=u=>{u.key==="Escape"&&l(u)};return o.addEventListener("keydown",i,{capture:!0}),()=>o.removeEventListener("keydown",i,{capture:!0})},[l,o])}var Tv=se(vt(),1),_6="DismissableLayer",vf="dismissableLayer.update",j6="dismissableLayer.pointerDownOutside",R6="dismissableLayer.focusOutside",e0,Lv=Xt.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Iv=Xt.forwardRef((r,o)=>{let{disableOutsidePointerEvents:l=!1,onEscapeKeyDown:i,onPointerDownOutside:u,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...b}=r,g=Xt.useContext(Lv),[v,y]=Xt.useState(null),k=(v==null?void 0:v.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,B]=Xt.useState({}),$=Do(o,le=>y(le)),F=Array.from(g.layers),[P]=[...g.layersWithOutsidePointerEventsDisabled].slice(-1),A=F.indexOf(P),O=v?F.indexOf(v):-1,Q=g.layersWithOutsidePointerEventsDisabled.size>0,U=O>=A,E=P6(le=>{let X=le.target,Ce=[...g.branches].some(Le=>Le.contains(X));!U||Ce||(u==null||u(le),f==null||f(le),le.defaultPrevented||(h==null||h()))},k),ie=T6(le=>{let X=le.target;[...g.branches].some(Ce=>Ce.contains(X))||(d==null||d(le),f==null||f(le),le.defaultPrevented||(h==null||h()))},k);return N6(le=>{O===g.layers.size-1&&(i==null||i(le),!le.defaultPrevented&&h&&(le.preventDefault(),h()))},k),Xt.useEffect(()=>{if(v)return l&&(g.layersWithOutsidePointerEventsDisabled.size===0&&(e0=k.body.style.pointerEvents,k.body.style.pointerEvents="none"),g.layersWithOutsidePointerEventsDisabled.add(v)),g.layers.add(v),t0(),()=>{l&&g.layersWithOutsidePointerEventsDisabled.size===1&&(k.body.style.pointerEvents=e0)}},[v,k,l,g]),Xt.useEffect(()=>()=>{v&&(g.layers.delete(v),g.layersWithOutsidePointerEventsDisabled.delete(v),t0())},[v,g]),Xt.useEffect(()=>{let le=()=>B({});return document.addEventListener(vf,le),()=>document.removeEventListener(vf,le)},[]),(0,Tv.jsx)(na.div,{...b,ref:$,style:{pointerEvents:Q?U?"auto":"none":void 0,...r.style},onFocusCapture:$a(r.onFocusCapture,ie.onFocusCapture),onBlurCapture:$a(r.onBlurCapture,ie.onBlurCapture),onPointerDownCapture:$a(r.onPointerDownCapture,E.onPointerDownCapture)})});Iv.displayName=_6;var O6="DismissableLayerBranch",z6=Xt.forwardRef((r,o)=>{let l=Xt.useContext(Lv),i=Xt.useRef(null),u=Do(o,i);return Xt.useEffect(()=>{let d=i.current;if(d)return l.branches.add(d),()=>{l.branches.delete(d)}},[l.branches]),(0,Tv.jsx)(na.div,{...r,ref:u})});z6.displayName=O6;function P6(r,o=globalThis==null?void 0:globalThis.document){let l=Ri(r),i=Xt.useRef(!1),u=Xt.useRef(()=>{});return Xt.useEffect(()=>{let d=h=>{if(h.target&&!i.current){let b=function(){Mv(j6,l,g,{discrete:!0})},g={originalEvent:h};h.pointerType==="touch"?(o.removeEventListener("click",u.current),u.current=b,o.addEventListener("click",u.current,{once:!0})):b()}else o.removeEventListener("click",u.current);i.current=!1},f=window.setTimeout(()=>{o.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),o.removeEventListener("pointerdown",d),o.removeEventListener("click",u.current)}},[o,l]),{onPointerDownCapture:()=>i.current=!0}}function T6(r,o=globalThis==null?void 0:globalThis.document){let l=Ri(r),i=Xt.useRef(!1);return Xt.useEffect(()=>{let u=d=>{d.target&&!i.current&&Mv(R6,l,{originalEvent:d},{discrete:!1})};return o.addEventListener("focusin",u),()=>o.removeEventListener("focusin",u)},[o,l]),{onFocusCapture:()=>i.current=!0,onBlurCapture:()=>i.current=!1}}function t0(){let r=new CustomEvent(vf);document.dispatchEvent(r)}function Mv(r,o,l,{discrete:i}){let u=l.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:l});o&&u.addEventListener(r,o,{once:!0}),i?A6(u,d):u.dispatchEvent(d)}var bo=se(_e(),1),L6=se(vt(),1),Gd="focusScope.autoFocusOnMount",Zd="focusScope.autoFocusOnUnmount",r0={bubbles:!1,cancelable:!0},I6="FocusScope",$v=bo.forwardRef((r,o)=>{let{loop:l=!1,trapped:i=!1,onMountAutoFocus:u,onUnmountAutoFocus:d,...f}=r,[h,b]=bo.useState(null),g=Ri(u),v=Ri(d),y=bo.useRef(null),k=Do(o,F=>b(F)),B=bo.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;bo.useEffect(()=>{if(i){let F=function(Q){if(B.paused||!h)return;let U=Q.target;h.contains(U)?y.current=U:Ta(y.current,{select:!0})},P=function(Q){if(B.paused||!h)return;let U=Q.relatedTarget;U!==null&&(h.contains(U)||Ta(y.current,{select:!0}))},A=function(Q){if(document.activeElement===document.body)for(let U of Q)U.removedNodes.length>0&&Ta(h)};document.addEventListener("focusin",F),document.addEventListener("focusout",P);let O=new MutationObserver(A);return h&&O.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",F),document.removeEventListener("focusout",P),O.disconnect()}}},[i,h,B.paused]),bo.useEffect(()=>{if(h){a0.add(B);let F=document.activeElement;if(!h.contains(F)){let P=new CustomEvent(Gd,r0);h.addEventListener(Gd,g),h.dispatchEvent(P),P.defaultPrevented||(M6(W6(Uv(h)),{select:!0}),document.activeElement===F&&Ta(h))}return()=>{h.removeEventListener(Gd,g),setTimeout(()=>{let P=new CustomEvent(Zd,r0);h.addEventListener(Zd,v),h.dispatchEvent(P),P.defaultPrevented||Ta(F??document.body,{select:!0}),h.removeEventListener(Zd,v),a0.remove(B)},0)}}},[h,g,v,B]);let $=bo.useCallback(F=>{if(!l&&!i||B.paused)return;let P=F.key==="Tab"&&!F.altKey&&!F.ctrlKey&&!F.metaKey,A=document.activeElement;if(P&&A){let O=F.currentTarget,[Q,U]=$6(O);Q&&U?!F.shiftKey&&A===U?(F.preventDefault(),l&&Ta(Q,{select:!0})):F.shiftKey&&A===Q&&(F.preventDefault(),l&&Ta(U,{select:!0})):A===O&&F.preventDefault()}},[l,i,B.paused]);return(0,L6.jsx)(na.div,{tabIndex:-1,...f,ref:k,onKeyDown:$})});$v.displayName=I6;function M6(r,{select:o=!1}={}){let l=document.activeElement;for(let i of r)if(Ta(i,{select:o}),document.activeElement!==l)return}function $6(r){let o=Uv(r),l=n0(o,r),i=n0(o.reverse(),r);return[l,i]}function Uv(r){let o=[],l=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:i=>{let u=i.tagName==="INPUT"&&i.type==="hidden";return i.disabled||i.hidden||u?NodeFilter.FILTER_SKIP:i.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;l.nextNode();)o.push(l.currentNode);return o}function n0(r,o){for(let l of r)if(!U6(l,{upTo:o}))return l}function U6(r,{upTo:o}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(o!==void 0&&r===o)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function q6(r){return r instanceof HTMLInputElement&&"select"in r}function Ta(r,{select:o=!1}={}){if(r&&r.focus){let l=document.activeElement;r.focus({preventScroll:!0}),r!==l&&q6(r)&&o&&r.select()}}var a0=V6();function V6(){let r=[];return{add(o){let l=r[0];o!==l&&(l==null||l.pause()),r=o0(r,o),r.unshift(o)},remove(o){var l;r=o0(r,o),(l=r[0])==null||l.resume()}}}function o0(r,o){let l=[...r],i=l.indexOf(o);return i!==-1&&l.splice(i,1),l}function W6(r){return r.filter(o=>o.tagName!=="A")}var l0=se(_e(),1),H6=se(Du(),1),Q6=se(vt(),1),K6="Portal",qv=l0.forwardRef((r,o)=>{var h;let{container:l,...i}=r,[u,d]=l0.useState(!1);ji(()=>d(!0),[]);let f=l||u&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?H6.default.createPortal((0,Q6.jsx)(na.div,{...i,ref:o}),f):null});qv.displayName=K6;var Ia=se(_e(),1),X6=se(_e(),1);function J6(r,o){return X6.useReducer((l,i)=>o[l][i]??l,r)}var Ou=r=>{let{present:o,children:l}=r,i=Y6(o),u=typeof l=="function"?l({present:i.isPresent}):Ia.Children.only(l),d=Do(i.ref,G6(u));return typeof l=="function"||i.isPresent?Ia.cloneElement(u,{ref:d}):null};Ou.displayName="Presence";function Y6(r){let[o,l]=Ia.useState(),i=Ia.useRef(null),u=Ia.useRef(r),d=Ia.useRef("none"),f=r?"mounted":"unmounted",[h,b]=J6(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Ia.useEffect(()=>{let g=ru(i.current);d.current=h==="mounted"?g:"none"},[h]),ji(()=>{let g=i.current,v=u.current;if(v!==r){let y=d.current,k=ru(g);r?b("MOUNT"):k==="none"||(g==null?void 0:g.display)==="none"?b("UNMOUNT"):b(v&&y!==k?"ANIMATION_OUT":"UNMOUNT"),u.current=r}},[r,b]),ji(()=>{if(o){let g,v=o.ownerDocument.defaultView??window,y=B=>{let $=ru(i.current).includes(CSS.escape(B.animationName));if(B.target===o&&$&&(b("ANIMATION_END"),!u.current)){let F=o.style.animationFillMode;o.style.animationFillMode="forwards",g=v.setTimeout(()=>{o.style.animationFillMode==="forwards"&&(o.style.animationFillMode=F)})}},k=B=>{B.target===o&&(d.current=ru(i.current))};return o.addEventListener("animationstart",k),o.addEventListener("animationcancel",y),o.addEventListener("animationend",y),()=>{v.clearTimeout(g),o.removeEventListener("animationstart",k),o.removeEventListener("animationcancel",y),o.removeEventListener("animationend",y)}}else b("ANIMATION_END")},[o,b]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:Ia.useCallback(g=>{i.current=g?getComputedStyle(g):null,l(g)},[])}}function ru(r){return(r==null?void 0:r.animationName)||"none"}function G6(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var Z6=se(_e(),1),ef=0;function ex(){Z6.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??i0()),document.body.insertAdjacentElement("beforeend",r[1]??i0()),ef++,()=>{ef===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(o=>o.remove()),ef--}},[])}function i0(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var xn=function(){return xn=Object.assign||function(r){for(var o,l=1,i=arguments.length;l<i;l++){o=arguments[l];for(var u in o)Object.prototype.hasOwnProperty.call(o,u)&&(r[u]=o[u])}return r},xn.apply(this,arguments)};function Vv(r,o){var l={};for(var i in r)Object.prototype.hasOwnProperty.call(r,i)&&o.indexOf(i)<0&&(l[i]=r[i]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var u=0,i=Object.getOwnPropertySymbols(r);u<i.length;u++)o.indexOf(i[u])<0&&Object.prototype.propertyIsEnumerable.call(r,i[u])&&(l[i[u]]=r[i[u]]);return l}function tx(r,o,l){for(var i=0,u=o.length,d;i<u;i++)(d||!(i in o))&&(d||(d=Array.prototype.slice.call(o,0,i)),d[i]=o[i]);return r.concat(d||Array.prototype.slice.call(o))}var s0=se(_e()),Jn=se(_e()),pu="right-scroll-bar-position",hu="width-before-scroll-bar",rx="with-scroll-bars-hidden",nx="--removed-body-scroll-bar-size";function tf(r,o){return typeof r=="function"?r(o):r&&(r.current=o),r}var ax=se(_e());function ox(r,o){var l=(0,ax.useState)(function(){return{value:r,callback:o,facade:{get current(){return l.value},set current(i){var u=l.value;u!==i&&(l.value=i,l.callback(i,u))}}}})[0];return l.callback=o,l.facade}var u0=se(_e()),lx=typeof window<"u"?u0.useLayoutEffect:u0.useEffect,c0=new WeakMap;function ix(r,o){var l=ox(null,function(i){return r.forEach(function(u){return tf(u,i)})});return lx(function(){var i=c0.get(l);if(i){var u=new Set(i),d=new Set(r),f=l.current;u.forEach(function(h){d.has(h)||tf(h,null)}),d.forEach(function(h){u.has(h)||tf(h,f)})}c0.set(l,r)},[r]),l}function sx(r){return r}function ux(r,o){o===void 0&&(o=sx);var l=[],i=!1,u={read:function(){if(i)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return l.length?l[l.length-1]:r},useMedium:function(d){var f=o(d,i);return l.push(f),function(){l=l.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(i=!0;l.length;){var f=l;l=[],f.forEach(d)}l={push:function(h){return d(h)},filter:function(){return l}}},assignMedium:function(d){i=!0;var f=[];if(l.length){var h=l;l=[],h.forEach(d),f=l}var b=function(){var v=f;f=[],v.forEach(d)},g=function(){return Promise.resolve().then(b)};g(),l={push:function(v){f.push(v),g()},filter:function(v){return f=f.filter(v),l}}}};return u}function cx(r){r===void 0&&(r={});var o=ux(null);return o.options=xn({async:!0,ssr:!1},r),o}var dx=se(_e()),Wv=function(r){var o=r.sideCar,l=Vv(r,["sideCar"]);if(!o)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var i=o.read();if(!i)throw new Error("Sidecar medium not found");return dx.createElement(i,xn({},l))};Wv.isSideCarExport=!0;function fx(r,o){return r.useMedium(o),Wv}var Hv=cx(),rf=function(){},zu=Jn.forwardRef(function(r,o){var l=Jn.useRef(null),i=Jn.useState({onScrollCapture:rf,onWheelCapture:rf,onTouchMoveCapture:rf}),u=i[0],d=i[1],f=r.forwardProps,h=r.children,b=r.className,g=r.removeScrollBar,v=r.enabled,y=r.shards,k=r.sideCar,B=r.noRelative,$=r.noIsolation,F=r.inert,P=r.allowPinchZoom,A=r.as,O=A===void 0?"div":A,Q=r.gapMode,U=Vv(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),E=k,ie=ix([l,o]),le=xn(xn({},U),u);return Jn.createElement(Jn.Fragment,null,v&&Jn.createElement(E,{sideCar:Hv,removeScrollBar:g,shards:y,noRelative:B,noIsolation:$,inert:F,setCallbacks:d,allowPinchZoom:!!P,lockRef:l,gapMode:Q}),f?Jn.cloneElement(Jn.Children.only(h),xn(xn({},le),{ref:ie})):Jn.createElement(O,xn({},le,{className:b,ref:ie}),h))});zu.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};zu.classNames={fullWidth:hu,zeroRight:pu};var Mt=se(_e()),bf=se(_e()),px=se(_e()),hx=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function mx(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var o=hx();return o&&r.setAttribute("nonce",o),r}function gx(r,o){r.styleSheet?r.styleSheet.cssText=o:r.appendChild(document.createTextNode(o))}function vx(r){var o=document.head||document.getElementsByTagName("head")[0];o.appendChild(r)}var bx=function(){var r=0,o=null;return{add:function(l){r==0&&(o=mx())&&(gx(o,l),vx(o)),r++},remove:function(){r--,!r&&o&&(o.parentNode&&o.parentNode.removeChild(o),o=null)}}},yx=function(){var r=bx();return function(o,l){px.useEffect(function(){return r.add(o),function(){r.remove()}},[o&&l])}},Qv=function(){var r=yx(),o=function(l){var i=l.styles,u=l.dynamic;return r(i,u),null};return o},kx={left:0,top:0,right:0,gap:0},nf=function(r){return parseInt(r||"",10)||0},wx=function(r){var o=window.getComputedStyle(document.body),l=o[r==="padding"?"paddingLeft":"marginLeft"],i=o[r==="padding"?"paddingTop":"marginTop"],u=o[r==="padding"?"paddingRight":"marginRight"];return[nf(l),nf(i),nf(u)]},xx=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return kx;var o=wx(r),l=document.documentElement.clientWidth,i=window.innerWidth;return{left:o[0],top:o[1],right:o[2],gap:Math.max(0,i-l+o[2]-o[0])}},Ex=Qv(),Fl="data-scroll-locked",Cx=function(r,o,l,i){var u=r.left,d=r.top,f=r.right,h=r.gap;return l===void 0&&(l="margin"),`
  .`.concat(rx,` {
   overflow: hidden `).concat(i,`;
   padding-right: `).concat(h,"px ").concat(i,`;
  }
  body[`).concat(Fl,`] {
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
  
  .`).concat(pu,` {
    right: `).concat(h,"px ").concat(i,`;
  }
  
  .`).concat(hu,` {
    margin-right: `).concat(h,"px ").concat(i,`;
  }
  
  .`).concat(pu," .").concat(pu,` {
    right: 0 `).concat(i,`;
  }
  
  .`).concat(hu," .").concat(hu,` {
    margin-right: 0 `).concat(i,`;
  }
  
  body[`).concat(Fl,`] {
    `).concat(nx,": ").concat(h,`px;
  }
`)},d0=function(){var r=parseInt(document.body.getAttribute(Fl)||"0",10);return isFinite(r)?r:0},Fx=function(){bf.useEffect(function(){return document.body.setAttribute(Fl,(d0()+1).toString()),function(){var r=d0()-1;r<=0?document.body.removeAttribute(Fl):document.body.setAttribute(Fl,r.toString())}},[])},Sx=function(r){var o=r.noRelative,l=r.noImportant,i=r.gapMode,u=i===void 0?"margin":i;Fx();var d=bf.useMemo(function(){return xx(u)},[u]);return bf.createElement(Ex,{styles:Cx(d,!o,u,l?"":"!important")})},yf=!1;if(typeof window<"u")try{Si=Object.defineProperty({},"passive",{get:function(){return yf=!0,!0}}),window.addEventListener("test",Si,Si),window.removeEventListener("test",Si,Si)}catch{yf=!1}var Si,yl=yf?{passive:!1}:!1,Dx=function(r){return r.tagName==="TEXTAREA"},Kv=function(r,o){if(!(r instanceof Element))return!1;var l=window.getComputedStyle(r);return l[o]!=="hidden"&&!(l.overflowY===l.overflowX&&!Dx(r)&&l[o]==="visible")},Ax=function(r){return Kv(r,"overflowY")},Bx=function(r){return Kv(r,"overflowX")},f0=function(r,o){var l=o.ownerDocument,i=o;do{typeof ShadowRoot<"u"&&i instanceof ShadowRoot&&(i=i.host);var u=Xv(r,i);if(u){var d=Jv(r,i),f=d[1],h=d[2];if(f>h)return!0}i=i.parentNode}while(i&&i!==l.body);return!1},Nx=function(r){var o=r.scrollTop,l=r.scrollHeight,i=r.clientHeight;return[o,l,i]},_x=function(r){var o=r.scrollLeft,l=r.scrollWidth,i=r.clientWidth;return[o,l,i]},Xv=function(r,o){return r==="v"?Ax(o):Bx(o)},Jv=function(r,o){return r==="v"?Nx(o):_x(o)},jx=function(r,o){return r==="h"&&o==="rtl"?-1:1},Rx=function(r,o,l,i,u){var d=jx(r,window.getComputedStyle(o).direction),f=d*i,h=l.target,b=o.contains(h),g=!1,v=f>0,y=0,k=0;do{if(!h)break;var B=Jv(r,h),$=B[0],F=B[1],P=B[2],A=F-P-d*$;($||A)&&Xv(r,h)&&(y+=A,k+=$);var O=h.parentNode;h=O&&O.nodeType===Node.DOCUMENT_FRAGMENT_NODE?O.host:O}while(!b&&h!==document.body||b&&(o.contains(h)||o===h));return(v&&Math.abs(y)<1||!v&&Math.abs(k)<1)&&(g=!0),g},nu=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},p0=function(r){return[r.deltaX,r.deltaY]},h0=function(r){return r&&"current"in r?r.current:r},Ox=function(r,o){return r[0]===o[0]&&r[1]===o[1]},zx=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},Px=0,kl=[];function Tx(r){var o=Mt.useRef([]),l=Mt.useRef([0,0]),i=Mt.useRef(),u=Mt.useState(Px++)[0],d=Mt.useState(Qv)[0],f=Mt.useRef(r);Mt.useEffect(function(){f.current=r},[r]),Mt.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(u));var F=tx([r.lockRef.current],(r.shards||[]).map(h0)).filter(Boolean);return F.forEach(function(P){return P.classList.add("allow-interactivity-".concat(u))}),function(){document.body.classList.remove("block-interactivity-".concat(u)),F.forEach(function(P){return P.classList.remove("allow-interactivity-".concat(u))})}}},[r.inert,r.lockRef.current,r.shards]);var h=Mt.useCallback(function(F,P){if("touches"in F&&F.touches.length===2||F.type==="wheel"&&F.ctrlKey)return!f.current.allowPinchZoom;var A=nu(F),O=l.current,Q="deltaX"in F?F.deltaX:O[0]-A[0],U="deltaY"in F?F.deltaY:O[1]-A[1],E,ie=F.target,le=Math.abs(Q)>Math.abs(U)?"h":"v";if("touches"in F&&le==="h"&&ie.type==="range")return!1;var X=window.getSelection(),Ce=X&&X.anchorNode,Le=Ce?Ce===ie||Ce.contains(ie):!1;if(Le)return!1;var ve=f0(le,ie);if(!ve)return!0;if(ve?E=le:(E=le==="v"?"h":"v",ve=f0(le,ie)),!ve)return!1;if(!i.current&&"changedTouches"in F&&(Q||U)&&(i.current=E),!E)return!0;var ue=i.current||E;return Rx(ue,P,F,ue==="h"?Q:U)},[]),b=Mt.useCallback(function(F){var P=F;if(!(!kl.length||kl[kl.length-1]!==d)){var A="deltaY"in P?p0(P):nu(P),O=o.current.filter(function(E){return E.name===P.type&&(E.target===P.target||P.target===E.shadowParent)&&Ox(E.delta,A)})[0];if(O&&O.should){P.cancelable&&P.preventDefault();return}if(!O){var Q=(f.current.shards||[]).map(h0).filter(Boolean).filter(function(E){return E.contains(P.target)}),U=Q.length>0?h(P,Q[0]):!f.current.noIsolation;U&&P.cancelable&&P.preventDefault()}}},[]),g=Mt.useCallback(function(F,P,A,O){var Q={name:F,delta:P,target:A,should:O,shadowParent:Lx(A)};o.current.push(Q),setTimeout(function(){o.current=o.current.filter(function(U){return U!==Q})},1)},[]),v=Mt.useCallback(function(F){l.current=nu(F),i.current=void 0},[]),y=Mt.useCallback(function(F){g(F.type,p0(F),F.target,h(F,r.lockRef.current))},[]),k=Mt.useCallback(function(F){g(F.type,nu(F),F.target,h(F,r.lockRef.current))},[]);Mt.useEffect(function(){return kl.push(d),r.setCallbacks({onScrollCapture:y,onWheelCapture:y,onTouchMoveCapture:k}),document.addEventListener("wheel",b,yl),document.addEventListener("touchmove",b,yl),document.addEventListener("touchstart",v,yl),function(){kl=kl.filter(function(F){return F!==d}),document.removeEventListener("wheel",b,yl),document.removeEventListener("touchmove",b,yl),document.removeEventListener("touchstart",v,yl)}},[]);var B=r.removeScrollBar,$=r.inert;return Mt.createElement(Mt.Fragment,null,$?Mt.createElement(d,{styles:zx(u)}):null,B?Mt.createElement(Sx,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function Lx(r){for(var o=null;r!==null;)r instanceof ShadowRoot&&(o=r.host,r=r.host),r=r.parentNode;return o}var Ix=fx(Hv,Tx),Yv=s0.forwardRef(function(r,o){return s0.createElement(zu,xn({},r,{ref:o,sideCar:Ix}))});Yv.classNames=zu.classNames;var Mx=Yv,$x=function(r){if(typeof document>"u")return null;var o=Array.isArray(r)?r[0]:r;return o.ownerDocument.body},wl=new WeakMap,au=new WeakMap,ou={},af=0,Gv=function(r){return r&&(r.host||Gv(r.parentNode))},Ux=function(r,o){return o.map(function(l){if(r.contains(l))return l;var i=Gv(l);return i&&r.contains(i)?i:(console.error("aria-hidden",l,"in not contained inside",r,". Doing nothing"),null)}).filter(function(l){return!!l})},qx=function(r,o,l,i){var u=Ux(o,Array.isArray(r)?r:[r]);ou[l]||(ou[l]=new WeakMap);var d=ou[l],f=[],h=new Set,b=new Set(u),g=function(y){!y||h.has(y)||(h.add(y),g(y.parentNode))};u.forEach(g);var v=function(y){!y||b.has(y)||Array.prototype.forEach.call(y.children,function(k){if(h.has(k))v(k);else try{var B=k.getAttribute(i),$=B!==null&&B!=="false",F=(wl.get(k)||0)+1,P=(d.get(k)||0)+1;wl.set(k,F),d.set(k,P),f.push(k),F===1&&$&&au.set(k,!0),P===1&&k.setAttribute(l,"true"),$||k.setAttribute(i,"true")}catch(A){console.error("aria-hidden: cannot operate on ",k,A)}})};return v(o),h.clear(),af++,function(){f.forEach(function(y){var k=wl.get(y)-1,B=d.get(y)-1;wl.set(y,k),d.set(y,B),k||(au.has(y)||y.removeAttribute(i),au.delete(y)),B||y.removeAttribute(l)}),af--,af||(wl=new WeakMap,wl=new WeakMap,au=new WeakMap,ou={})}},Vx=function(r,o,l){l===void 0&&(l="data-aria-hidden");var i=Array.from(Array.isArray(r)?r:[r]),u=o||$x(r);return u?(i.push.apply(i,Array.from(u.querySelectorAll("[aria-live], script"))),qx(i,u,l,"aria-hidden")):function(){return null}},Cr=se(_e(),1),m0=se(vt(),1);function Wx(r){let o=Hx(r),l=Cr.forwardRef((i,u)=>{let{children:d,...f}=i,h=Cr.Children.toArray(d),b=h.find(Kx);if(b){let g=b.props.children,v=h.map(y=>y===b?Cr.Children.count(g)>1?Cr.Children.only(null):Cr.isValidElement(g)?g.props.children:null:y);return(0,m0.jsx)(o,{...f,ref:u,children:Cr.isValidElement(g)?Cr.cloneElement(g,void 0,v):null})}return(0,m0.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function Hx(r){let o=Cr.forwardRef((l,i)=>{let{children:u,...d}=l;if(Cr.isValidElement(u)){let f=Jx(u),h=Xx(d,u.props);return u.type!==Cr.Fragment&&(h.ref=i?Bu(i,f):f),Cr.cloneElement(u,h)}return Cr.Children.count(u)>1?Cr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var Qx=Symbol("radix.slottable");function Kx(r){return Cr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===Qx}function Xx(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function Jx(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var ft=se(vt(),1),Pu="Dialog",[Zv]=u6(Pu),[Yx,cn]=Zv(Pu),eb=r=>{let{__scopeDialog:o,children:l,open:i,defaultOpen:u,onOpenChange:d,modal:f=!0}=r,h=St.useRef(null),b=St.useRef(null),[g,v]=m6({prop:i,defaultProp:u??!1,onChange:d,caller:Pu});return(0,ft.jsx)(Yx,{scope:o,triggerRef:h,contentRef:b,contentId:Jd(),titleId:Jd(),descriptionId:Jd(),open:g,onOpenChange:v,onOpenToggle:St.useCallback(()=>v(y=>!y),[v]),modal:f,children:l})};eb.displayName=Pu;var tb="DialogTrigger",Gx=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=cn(tb,l),d=Do(o,u.triggerRef);return(0,ft.jsx)(na.button,{type:"button","aria-haspopup":"dialog","aria-expanded":u.open,"aria-controls":u.contentId,"data-state":Lf(u.open),...i,ref:d,onClick:$a(r.onClick,u.onOpenToggle)})});Gx.displayName=tb;var Pf="DialogPortal",[Zx,rb]=Zv(Pf,{forceMount:void 0}),nb=r=>{let{__scopeDialog:o,forceMount:l,children:i,container:u}=r,d=cn(Pf,o);return(0,ft.jsx)(Zx,{scope:o,forceMount:l,children:St.Children.map(i,f=>(0,ft.jsx)(Ou,{present:l||d.open,children:(0,ft.jsx)(qv,{asChild:!0,container:u,children:f})}))})};nb.displayName=Pf;var xu="DialogOverlay",ab=St.forwardRef((r,o)=>{let l=rb(xu,r.__scopeDialog),{forceMount:i=l.forceMount,...u}=r,d=cn(xu,r.__scopeDialog);return d.modal?(0,ft.jsx)(Ou,{present:i||d.open,children:(0,ft.jsx)(tE,{...u,ref:o})}):null});ab.displayName=xu;var eE=Wx("DialogOverlay.RemoveScroll"),tE=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=cn(xu,l);return(0,ft.jsx)(Mx,{as:eE,allowPinchZoom:!0,shards:[u.contentRef],children:(0,ft.jsx)(na.div,{"data-state":Lf(u.open),...i,ref:o,style:{pointerEvents:"auto",...i.style}})})}),So="DialogContent",ob=St.forwardRef((r,o)=>{let l=rb(So,r.__scopeDialog),{forceMount:i=l.forceMount,...u}=r,d=cn(So,r.__scopeDialog);return(0,ft.jsx)(Ou,{present:i||d.open,children:d.modal?(0,ft.jsx)(rE,{...u,ref:o}):(0,ft.jsx)(nE,{...u,ref:o})})});ob.displayName=So;var rE=St.forwardRef((r,o)=>{let l=cn(So,r.__scopeDialog),i=St.useRef(null),u=Do(o,l.contentRef,i);return St.useEffect(()=>{let d=i.current;if(d)return Vx(d)},[]),(0,ft.jsx)(lb,{...r,ref:u,trapFocus:l.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:$a(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=l.triggerRef.current)==null||f.focus()}),onPointerDownOutside:$a(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:$a(r.onFocusOutside,d=>d.preventDefault())})}),nE=St.forwardRef((r,o)=>{let l=cn(So,r.__scopeDialog),i=St.useRef(!1),u=St.useRef(!1);return(0,ft.jsx)(lb,{...r,ref:o,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(i.current||((h=l.triggerRef.current)==null||h.focus()),d.preventDefault()),i.current=!1,u.current=!1},onInteractOutside:d=>{var h,b;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(i.current=!0,d.detail.originalEvent.type==="pointerdown"&&(u.current=!0));let f=d.target;(b=l.triggerRef.current)!=null&&b.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&u.current&&d.preventDefault()}})}),lb=St.forwardRef((r,o)=>{let{__scopeDialog:l,trapFocus:i,onOpenAutoFocus:u,onCloseAutoFocus:d,...f}=r,h=cn(So,l),b=St.useRef(null),g=Do(o,b);return ex(),(0,ft.jsxs)(ft.Fragment,{children:[(0,ft.jsx)($v,{asChild:!0,loop:!0,trapped:i,onMountAutoFocus:u,onUnmountAutoFocus:d,children:(0,ft.jsx)(Iv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":Lf(h.open),...f,ref:g,onDismiss:()=>h.onOpenChange(!1)})}),(0,ft.jsxs)(ft.Fragment,{children:[(0,ft.jsx)(aE,{titleId:h.titleId}),(0,ft.jsx)(lE,{contentRef:b,descriptionId:h.descriptionId})]})]})}),Tf="DialogTitle",ib=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=cn(Tf,l);return(0,ft.jsx)(na.h2,{id:u.titleId,...i,ref:o})});ib.displayName=Tf;var sb="DialogDescription",ub=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=cn(sb,l);return(0,ft.jsx)(na.p,{id:u.descriptionId,...i,ref:o})});ub.displayName=sb;var cb="DialogClose",db=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=cn(cb,l);return(0,ft.jsx)(na.button,{type:"button",...i,ref:o,onClick:$a(r.onClick,()=>u.onOpenChange(!1))})});db.displayName=cb;function Lf(r){return r?"open":"closed"}var fb="DialogTitleWarning",[w7,pb]=s6(fb,{contentName:So,titleName:Tf,docsSlug:"dialog"}),aE=({titleId:r})=>{let o=pb(fb),l=`\`${o.contentName}\` requires a \`${o.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${o.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${o.docsSlug}`;return St.useEffect(()=>{r&&(document.getElementById(r)||console.error(l))},[l,r]),null},oE="DialogDescriptionWarning",lE=({contentRef:r,descriptionId:o})=>{let l=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${pb(oE).contentName}}.`;return St.useEffect(()=>{var u;let i=(u=r.current)==null?void 0:u.getAttribute("aria-describedby");o&&i&&(document.getElementById(o)||console.warn(l))},[l,r,o]),null},iE=eb,sE=nb,uE=ab,cE=ob,dE=ib,fE=ub,pE=db,Tr=se(vt(),1);function Tu({...r}){return(0,Tr.jsx)(iE,{"data-slot":"dialog",...r})}function hE({...r}){let o=fu.useContext(Sf);return o?(0,Tr.jsx)(sE,{"data-slot":"dialog-portal",container:o,...r}):null}function mE({children:r}){let o=fu.useContext(Sf),[l,i]=fu.useState(!1);return fu.useEffect(()=>i(!0),[]),l&&o?(0,i6.createPortal)(r,o):null}function gE({className:r,...o}){return(0,Tr.jsx)(uE,{"data-slot":"dialog-overlay",className:cr("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...o})}function Lu({className:r,children:o,showCloseButton:l=!0,singleContainer:i=!1,...u}){return(0,Tr.jsxs)(i?mE:hE,{"data-slot":"dialog-portal",children:[(0,Tr.jsx)(gE,{}),(0,Tr.jsxs)(cE,{"data-slot":"dialog-content",className:cr("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...u,children:[o,l&&(0,Tr.jsxs)(pE,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Tr.jsx)(jv,{}),(0,Tr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function vE({className:r,...o}){return(0,Tr.jsx)("div",{"data-slot":"dialog-header",className:cr("flex flex-col gap-2 text-center sm:text-left",r),...o})}function If({className:r,...o}){return(0,Tr.jsx)("div",{"data-slot":"dialog-footer",className:cr("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...o})}function Iu({className:r,...o}){return(0,Tr.jsx)(dE,{"data-slot":"dialog-title",className:cr("text-lg leading-none font-semibold",r),...o})}function Mu({className:r,...o}){return(0,Tr.jsx)(fE,{"data-slot":"dialog-description",className:cr("text-muted-foreground text-sm",r),...o})}var xl=se(vt(),1);function bE({title:r,updatedAt:o,actions:l}){return(0,xl.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,xl.jsxs)("div",{className:"flex items-center gap-3",children:[(0,xl.jsx)(gf,{"aria-hidden":"true",className:"size-7"}),(0,xl.jsxs)("div",{children:[(0,xl.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,xl.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",o]})]})]}),l]})}var Ol="/api/inventory-management/stocktake";function g0(r,o,l){let i=new URLSearchParams({...r,id:o,variant:l,browse:"1"});return`${Ol}/photo?${i}`}async function yE(r,o,l,i,u){let d=new FormData;for(let[h,b]of Object.entries({...r,source:l,clientMutationId:i}))d.append(h,b);d.append("file",o);let{data:f}=await Yr({url:`${Ol}/photo`,method:"POST",data:d,timeout:9e4,signal:u});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==l||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function Li(r,o){return(await Yr({url:`${Ol}/${r}`,method:"GET",params:o,timeout:2e4})).data}async function Ao(r,o,l=2e4){return(await Yr({url:`${Ol}/${r}`,method:"POST",data:o,timeout:l})).data}async function kE(r){let o=await Yr({url:`${Ol}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(o.data))throw new Error("盘点人员搜索返回格式无效");return o.data}var lu=r=>Li("overview",{month:r,browse:"1"});async function wE(r,o,l,i,u=!1){let{data:d}=await Yr.get(`${Ol}/pending-quantities`,{params:{month:r,building:o,scope:l,browse:"1",...u&&{refresh:"1"}},signal:i,timeout:3e4});if(!Array.isArray(d==null?void 0:d.rows)||!Number.isSafeInteger(d.unavailable))throw new Error("台账数据暂未读到");return d}var xE=(r,o,l)=>Li("export",{month:r,building:o,scope:l});async function Eu(r,o,l="sample"){let i=await Li("sheet",{browse:"1",month:r,building:o,scope:l});if(i===""||i===null)return null;if(!i||typeof i!="object"||!Array.isArray(i.lines))throw new Error("盘点清单返回格式异常，请重试");if(i.month!==r||i.building!==o||(i.scope??"sample")!==l)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return i.scope?i:{...i,scope:l}}var EE=r=>Ao("generate",r);function CE(r){let o=r;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||(o==null?void 0:o.name)==="TimeoutError"}async function FE(r){let o=await Ao("notify",r),l=["sent","completed","missing","pending","review","unavailable"];if(!Array.isArray(o==null?void 0:o.results)||o.results.some(i=>!i||typeof i.building!="string"||!l.includes(i.status)||!Number.isSafeInteger(i.sent)||i.sent<0))throw new Error("通知结果返回格式异常，请重试");return o}var Mf=r=>Li("bulk-status",{id:r.id,month:r.month,building:r.building});async function hb(r,o){let l=Date.now()+12e4;for(;;){if(o==null||o(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let i=await Eu(r.month,r.building,r.scope||"review");if(!i)throw new Error("批量确认结果读取失败，请重新查询");return i}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=l)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(i=>setTimeout(i,2e3));try{r=await Mf(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function SE(r,o){let l;try{l=await Ao("bulk-confirm",r)}catch(i){try{l=await Mf({...r,id:r.clientMutationId})}catch{throw i}}return"lines"in l&&Array.isArray(l.lines)?l:hb(l,o)}var DE=r=>Ao("bulk-undo",r),AE=(r,o,l)=>Li("sync-status",{month:r,building:o,scope:l}),BE=r=>Ao("retry-sync",r);async function NE(r,o){var l,i;try{return await Ao(r,o,35e3)}catch(u){let d=u;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((l=d==null?void 0:d.response)==null?void 0:l.status)||0))throw u;let f=await Eu(o.month,o.building,o.scope).catch(()=>null),h=f==null?void 0:f.lines.find(b=>b.inventory.recordId===o.recordId);if(f&&(h==null?void 0:h.version)===o.expectedVersion+1&&((i=h.sync)==null?void 0:i.clientMutationId)===o.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw u}}var _E=r=>Ao("complete",r);function jE(r){var o;return JSON.stringify([r.accountId||r.principalFingerprint||"",((o=r.impersonation)==null?void 0:o.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var RE="inventory-stocktake-drafts:v1:";function OE(r){let o=2166136261;for(let l=0;l<r.length;l++)o=Math.imul(o^r.charCodeAt(l),16777619);return(o>>>0).toString(16)}function ra(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function of(r){return!ra(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!ra(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||ra(r.retry)&&typeof r.retry.signature=="string"&&ra(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function v0(r,o){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!o.retry)return!0;try{let[l,i]=JSON.parse(o.retry.signature),{clientMutationId:u,...d}=o.retry.request;return["draft","confirm","refresh-line"].includes(l)&&JSON.stringify(i)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function b0(r,o){if(!/^bulk:(review|sample):\d{4}-\d{2}:[^:]+$/.test(r)||!ra(o))return!1;if(o.retry!==null){if(!ra(o.retry)||!ra(o.retry.request)||typeof o.retry.signature!="string")return!1;let{clientMutationId:l,...i}=o.retry.request;if(typeof l!="string"||!l||!Number.isSafeInteger(i.expectedVersion)||!Array.isArray(i.lines)||!i.lines.length||i.scope!=="review"&&!(i.scope==="sample"&&i.balance===!0)||r!==`bulk:${i.scope}:${i.month}:${i.building}`||JSON.stringify(i)!==o.retry.signature)return!1}return o.accepted!==null&&(!ra(o.accepted)||typeof o.accepted.id!="string"||!o.accepted.id||r!==`bulk:${o.accepted.scope||"review"}:${o.accepted.month}:${o.accepted.building}`||!["queued","running","success","error"].includes(o.accepted.status))?!1:!!(o.retry||o.accepted)}var ar=class extends Map{constructor(r,o){var i;super(),za(this,"errors",new Map),za(this,"blocked",new Map),za(this,"tasks",new Map),za(this,"owner"),za(this,"permission"),za(this,"prefix"),za(this,"storage"),za(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((i=r.impersonation)==null?void 0:i.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let l=RE+encodeURIComponent(this.owner)+":";this.prefix=l+OE(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let u=0;u<this.storage.length;u++){let d=this.storage.key(u);if(d!=null&&d.startsWith(l))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!ra(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&b0(f.key,f.value))this.tasks.set(f.key,f.value);else if(of(f.value)&&v0(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,o){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let l=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:o});if(l.length>2e6)throw new Error("too large");let i=this.prefix+encodeURIComponent(r);if(this.storage.setItem(i,l),this.storage.getItem(i)!==l)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,o){return!of(o)||!v0(r,o)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,o),super.set(r,o),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let o=this.blocked.get(r);if(!(o!=null&&o.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return o.every(l=>{let i=JSON.parse(this.storage.getItem(l)||"null");return(i==null?void 0:i.owner)===this.owner&&i.key===r&&of(i.value)&&i.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let o of this.blocked.get(r)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var o;try{for(let l of this.blocked.get(r)||[])(o=this.storage)==null||o.removeItem(l);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,o){if(!b0(r,o)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,o),this.tasks.set(r,o)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let o=this.issue(r);if(o)throw new Error(o);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function zE(r,o,l,i){return l||{signature:JSON.stringify([r,o]),request:{...o,clientMutationId:i()}}}function PE(r,o,l,i){if(l.status==="confirmed"){r instanceof ar?r.clearConfirmed(o):r.delete(o);return}let u=N0(l,i);u?r.set(o,{...i,baseVersion:l.version,quantityUnit:l.inventory.unit,dirty:u,retry:null}):r.delete(o)}function TE(r,o,l){var i;return!l||(i=r.get(o))!=null&&i.retry||r instanceof ar&&r.recoveryBlocked(o)?!1:(r.delete(o),!r.has(o)&&!(r instanceof ar&&r.issue(o)))}var sr=se(_e(),1);function LE(r){return(r==null?void 0:r.status)==="error"&&r.error==="历史回执待核对，未加入灯塔同步队列"}function IE(r){var o;return LE(r.sync)?"historical":((o=r.sync)==null?void 0:o.version)===r.version?r.sync.status:"pending"}var Yn=se(_e(),1),Gn=se(vt(),1);function mb({value:r,onChange:o,search:l,disabled:i,label:u}){let[d,f]=(0,Yn.useState)(""),[h,b]=(0,Yn.useState)([]),[g,v]=(0,Yn.useState)("idle"),[y,k]=(0,Yn.useState)(!1),[B,$]=(0,Yn.useState)(0),F=(0,Yn.useRef)(0),P=(0,Yn.useId)();return(0,Yn.useEffect)(()=>{r&&(f(""),k(!1))},[r]),(0,Yn.useEffect)(()=>{let A=++F.current;if(!y||r||!d.trim()){v("idle");return}v("loading"),b([]);let O=window.setTimeout(()=>{l(d.trim()).then(Q=>{F.current===A&&(b(Q),v("ready"))}).catch(()=>{F.current===A&&v("error")})},180);return()=>{window.clearTimeout(O),F.current===A&&F.current++}},[d,y,r,l,B]),(0,Gn.jsxs)("div",{className:"stocktake-person",onBlur:A=>{A.currentTarget.contains(A.relatedTarget)||k(!1)},children:[(0,Gn.jsx)(Sl,{"aria-label":u,role:"combobox","aria-expanded":y&&!r&&!!d.trim(),"aria-controls":P,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:i,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>k(!0),onKeyDown:A=>{A.key==="Escape"&&k(!1)},onChange:A=>{F.current++,f(A.target.value),k(!0),o(null)}}),y&&!r&&d.trim()&&(0,Gn.jsxs)("div",{id:P,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[g==="loading"&&(0,Gn.jsx)("p",{role:"status",children:"查找中…"}),g==="error"&&(0,Gn.jsx)("button",{type:"button",onClick:()=>$(A=>A+1),children:"搜索失败，重试"}),g==="ready"&&(h.length?h.map(A=>(0,Gn.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{F.current++,o(A),f(""),k(!1)},children:[(0,Gn.jsx)("span",{children:A.name}),(0,Gn.jsx)("small",{children:[A.employeeNo,A.building,A.position].filter(Boolean).join(" · ")})]},`${A.recordId}:${A.openId}`)):(0,Gn.jsx)("p",{children:"无匹配在职员工"}))]})]})}var xr=se(_e(),1),Ke=se(vt(),1),lf="image/jpeg,image/png,image/webp",ME={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function $E(r){var l,i,u;let o=r;return((l=o==null?void 0:o.response)==null?void 0:l.status)===400&&((i=o.response.data)==null?void 0:i.detail)==="Bad Request"?"照片请求格式未被接收，请重新选择 JPEG、PNG 或 WebP 图片":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||[502,504].includes(((u=o==null?void 0:o.response)==null?void 0:u.status)||0)?"暂未收到照片保存回执，可点击重试上传。":nr(r)}function UE({target:r,name:o,photos:l=[],canUpload:i,onBusy:u,onPhotoSaved:d,children:f}){let h=(0,xr.useRef)(null),b=(0,xr.useRef)(null),g=(0,xr.useRef)(null),[v,y]=(0,xr.useState)(!1),[k,B]=(0,xr.useState)(!1),[$,F]=(0,xr.useState)([]),[P,A]=(0,xr.useState)(""),[O,Q]=(0,xr.useState)(""),[U,E]=(0,xr.useState)(null),ie=l.length>=6,le=ie?"已达到每条 6 张照片上限":void 0,X=!i||v||ie||$.length>0;(0,xr.useEffect)(()=>()=>{var Y;return(Y=g.current)==null?void 0:Y.abort()},[]);async function Ce(Y){if(!i||g.current||!Y.length)return;let he=new AbortController;g.current=he,y(!0),A(""),Q(""),F([]),u(!0);let Ee=0;try{for(;Ee<Y.length;Ee++){let W=Y[Ee],V=await yE(r,W.file,W.source,W.id,he.signal);d(r,V)}Q(`已保存 ${Y.length} 张`)}catch(W){he.signal.aborted||(F(Y.slice(Ee)),A(`${Y[Ee].file.name}：${$E(W)}`))}finally{g.current=null,y(!1),u(!1)}}function Le(Y,he){if(!Y.length||X||g.current)return;if(Q(""),Y.length+l.length>6){A(`每条记录最多 6 张，还可添加 ${6-l.length} 张。`);return}let Ee=Y.find(W=>!lf.split(",").includes(W.type)||!W.size||W.size>10485760);if(Ee){A(`${Ee.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}Ce(Y.map(W=>({file:W,source:he,id:wo()})))}function ve(Y){if(!Y.currentTarget.contains(Y.target))return;let he=Array.from(Y.clipboardData.files),Ee=he.length?he:Array.from(Y.clipboardData.items).filter(W=>W.kind==="file").map(W=>W.getAsFile()).filter(W=>W!==null);Ee.length&&!X&&(Y.preventDefault(),Le(Ee,"paste"))}function ue(Y){Y.dataTransfer.types.includes("Files")&&(Y.preventDefault(),B(!1),Y.currentTarget.contains(Y.target)&&Le(Array.from(Y.dataTransfer.files),"drop"))}return(0,Ke.jsxs)("article",{className:`stocktake-row stocktake-photo-row${k?" is-dragging":""}`,"aria-label":`${o}盘点`,tabIndex:i?0:void 0,onPaste:ve,onDrop:ue,onDragOver:Y=>{!Y.dataTransfer.types.includes("Files")||!Y.currentTarget.contains(Y.target)||(Y.preventDefault(),Y.dataTransfer.dropEffect=X?"none":"copy",X||B(!0))},onDragLeave:Y=>{(!(Y.relatedTarget instanceof Node)||!Y.currentTarget.contains(Y.relatedTarget))&&B(!1)},children:[f(i&&(0,Ke.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${o}核验照片上传`,title:le,children:[(0,Ke.jsx)("input",{ref:h,type:"file",hidden:!0,accept:lf,capture:"environment",disabled:X,"aria-label":`拍摄${o}核验照片`,onChange:Y=>{let he=Array.from(Y.target.files||[]);Y.target.value="",Le(he,"camera")}}),(0,Ke.jsx)("input",{ref:b,type:"file",hidden:!0,accept:lf,multiple:!0,disabled:X,"aria-label":`选择${o}核验照片`,onChange:Y=>{let he=Array.from(Y.target.files||[]);Y.target.value="",Le(he,"album")}}),$.length>0?(0,Ke.jsxs)(Ke.Fragment,{children:[(0,Ke.jsx)(Re,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void Ce($),children:(0,Ke.jsx)(Y2,{})}),(0,Ke.jsx)(Re,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{F([]),A("")},children:(0,Ke.jsx)(jv,{})})]}):(0,Ke.jsxs)(Ke.Fragment,{children:[(0,Ke.jsx)(Re,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":le,title:le||"拍摄核验照片",disabled:X,onClick:()=>{var Y;return(Y=h.current)==null?void 0:Y.click()},children:v?(0,Ke.jsx)(La,{className:"animate-spin","aria-hidden":"true"}):(0,Ke.jsx)(z2,{"aria-hidden":"true"})}),(0,Ke.jsx)(Re,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选择相册","aria-description":le,title:le||"从相册或文件选择照片",disabled:X,onClick:()=>{var Y;return(Y=b.current)==null?void 0:Y.click()},children:(0,Ke.jsx)(V2,{"aria-hidden":"true"})})]}),(0,Ke.jsx)("span",{role:"status",className:"sr-only",children:v?"保存照片中":O})]}),l.length>0&&(0,Ke.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${o}核验照片`,children:l.map((Y,he)=>(0,Ke.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${o}第 ${he+1} 张核验照片`,onClick:()=>E(Y),children:[(0,Ke.jsx)(y0,{url:g0(r,Y.id,"thumbnail"),thumbnail:!0}),he===0&&l.length>1&&(0,Ke.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:l.length})]},Y.id))})),P&&(0,Ke.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:P}),U&&(0,Ke.jsx)(Tu,{open:!0,onOpenChange:Y=>{Y||E(null)},children:(0,Ke.jsxs)(Lu,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,Ke.jsxs)(vE,{children:[(0,Ke.jsxs)(Iu,{children:[o," · 核验照片"]}),(0,Ke.jsxs)(Mu,{children:[ME[U.source]," · ",U.uploadedBy," · 登记于 ",new Date(U.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,Ke.jsx)(y0,{url:g0(r,U.id,"original")})]})})]})}function y0({url:r,thumbnail:o=!1}){var b;let l=(b=(0,xr.useContext)(Ff))==null?void 0:b.stocktakeImpersonating,[i,u]=(0,xr.useState)(!1),[d,f]=(0,xr.useState)();if((0,xr.useEffect)(()=>{if(!l||i)return;let g=new AbortController,v="";return Yr.get(r,{responseType:"blob",signal:g.signal}).then(({data:y})=>{g.signal.aborted||(v=URL.createObjectURL(y),f({url:r,src:v}))}).catch(()=>{g.signal.aborted||u(!0)}),()=>{g.abort(),v&&URL.revokeObjectURL(v)}},[i,l,r]),i)return o?(0,Ke.jsx)(U2,{"aria-hidden":"true"}):(0,Ke.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,Ke.jsx)(Re,{variant:"outline",onClick:()=>{f(void 0),u(!1)},children:"重新加载"})]});let h=l?(d==null?void 0:d.url)===r?d.src:"":r;return h?(0,Ke.jsx)("img",{src:h,alt:o?"":"带水印的盘点核验照片",loading:o?"lazy":void 0,decoding:"async",onError:()=>u(!0),className:o?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,Ke.jsx)(La,{className:"animate-spin","aria-label":"正在读取照片"})}var Se=se(vt(),1),qE=(0,sr.memo)(function({line:r,inventoryIssue:o,month:l,scope:i="sample",readOnly:u,syncState:d,syncWorkerEnabled:f,searchPeople:h,onSaved:b,onPhotoSaved:g,onBusy:v,drafts:y}){let k=d??IE(r),B=Au(),$=ta(B,"update",r.inventory),F=ta(B,"confirm",r.inventory),P=`${i}:${l}:${r.inventory.building}:${r.inventory.recordId}`,A=(0,sr.useId)(),O=r.status==="confirmed"||u||!$&&!F?void 0:y.get(P),Q=r.inventory.unit,U=O&&!O.retry&&df(r,O)?{...O,baseVersion:r.version,quantityUnit:Q,quantity:""}:O,[E,ie]=(0,sr.useState)((U==null?void 0:U.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[le,X]=(0,sr.useState)(U?U.person:r.confirmer),[Ce,Le]=(0,sr.useState)(!1),[ve,ue]=(0,sr.useState)((U==null?void 0:U.note)??r.note),[,Y]=(0,sr.useState)(0),[he,Ee]=(0,sr.useState)(U!=null&&U.retry?"error":"ready"),[W,V]=(0,sr.useState)(null),[I,ye]=(0,sr.useState)(U!=null&&U.retry?"上次保存结果待核对，请使用原请求重试。":""),ke=N0(r,{quantity:E,person:le,note:ve}),ae=(0,sr.useRef)(!1),w=(0,sr.useRef)((U==null?void 0:U.retry)??null),[T,J]=(0,sr.useState)(r.version);T!==r.version&&(J(r.version),!U&&!w.current&&(ie(r.actualQuantity===null?"":String(r.actualQuantity)),X(r.confirmer),ue(r.note))),(0,sr.useEffect)(()=>{if(u||!$&&!F)return;if(!ke&&!w.current){y.delete(P);return}y.set(P,{baseVersion:(U==null?void 0:U.baseVersion)??r.version,quantityUnit:w.current?U==null?void 0:U.quantityUnit:Q,quantity:E,person:le,note:ve,dirty:ke,retry:w.current});let Be=y instanceof ar?y.issue(P):"";Be&&(ye(Be),Ee("error"))},[y,P,E,le,ve,ke,Q,u,$,F]),(0,sr.useEffect)(()=>{r.status==="confirmed"&&(ie(String(r.actualQuantity)),X(r.confirmer),ue(r.note),y instanceof ar?y.clearConfirmed(P):y.delete(P))},[r.status,r.actualQuantity,r.confirmer,r.note,y,P]);let Z=!!w.current,ee;try{ee=w.current?JSON.parse(w.current.signature)[0]:void 0}catch{}let te=y instanceof ar?y.issue(P):"",xe=y instanceof ar&&!!y.readTask(`bulk:${i}:${l}:${r.inventory.building}`),Xe=(U==null?void 0:U.baseVersion)!==void 0&&U.baseVersion!==r.version&&!Z,Te=Ce||!!xe||u||!$&&!F||r.status==="confirmed"||he==="submitting"||y instanceof ar&&y.recoveryBlocked(P)||Xe,pt=!u&&($||F)&&!xe&&!Z&&he!=="submitting"&&!(y instanceof ar&&y.recoveryBlocked(P)),He=!!xe||Z||Xe||!!te||u||!$&&!F||r.status==="confirmed"||he==="submitting",gt=E.trim()&&Number.isFinite(Number(E))?Math.round((Number(E)-r.inventory.quantity)*1e3)/1e3:null,$t=()=>{Ee("ready"),ye("")};async function Ae(Be){var Je;if(ae.current||Te||w.current&&ee!==Be)return;let ht=!!w.current;if(Be==="confirm"?!F:!$)return;let Ie;try{if(Ie=w.current?w.current.request.actualQuantity:_0(E),Be==="confirm"&&!w.current){if(Ie===null)throw new Error("请填写实际数量");if(!le)throw new Error("请从在职员工中选择确认人");if(gt!==0&&!ve.trim())throw new Error("请填写差异说明")}}catch(Ue){Ee("error"),ye(nr(Ue));return}let Oe={scope:i,month:l,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,...Be==="confirm"?{expectedBookQuantity:r.inventory.quantity}:{},actualQuantity:Ie,confirmer:le,note:ve};w.current=zE(Be,Oe,w.current,()=>wo()),y.set(P,{quantityUnit:ht?U==null?void 0:U.quantityUnit:Q,quantity:E,person:le,note:ve,dirty:ke,retry:w.current});try{y instanceof ar&&y.assertSaved(P)}catch(Ue){ht||(w.current=null,y.set(P,{baseVersion:r.version,quantityUnit:Q,quantity:E,person:le,note:ve,dirty:ke,retry:null})),Ee("error"),ye(nr(Ue));return}ae.current=!0,Ee("submitting"),V(Be),ye(""),v(r.inventory.recordId,!0);try{let Ue=await NE(Be,w.current.request);w.current=null,PE(y,P,Ue.line,{quantity:Ue.line.inventory.unit===Q?E:"",person:le,note:ve}),b(Ue.line,Ue.sheetVersion);let bt=y instanceof ar?y.issue(P):"";ye(bt),Ee(bt?"error":"success")}catch(Ue){let bt=(Je=Ue==null?void 0:Ue.response)==null?void 0:Je.status;!ht&&bt&&[400,403,404,409,422].includes(bt)&&(w.current=null,y.set(P,{baseVersion:r.version,quantityUnit:Q,quantity:E,person:le,note:ve,dirty:ke,retry:null})),Ee("error"),ye(nr(Ue))}finally{ae.current=!1,V(null),v(r.inventory.recordId,!1)}}let de=(Be,ht)=>{var Ie;return(0,Se.jsxs)(Se.Fragment,{children:[(0,Se.jsxs)("div",{className:"stocktake-item",children:[(0,Se.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),(0,Se.jsx)("small",{children:[r.inventory.sku,r.inventory.specification,r.inventory.specialty||"未填专业"].filter(Boolean).join(" · ")}),(0,Se.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location}),ht]}),(0,Se.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,Se.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(Oe=>(0,Se.jsx)(Ai,{variant:"outline",className:Oe==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Oe==="random"?"抽查":"变动"},Oe))}),(0,Se.jsxs)("div",{className:"stocktake-number",children:[(0,Se.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),o?(0,Se.jsx)("small",{title:"请核对库存台账",children:o}):r.inventory.quantity,(0,Se.jsx)("small",{children:r.inventory.unit})]}),(0,Se.jsxs)("div",{className:"stocktake-actual",children:[(0,Se.jsxs)("label",{children:[(0,Se.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,Se.jsxs)("small",{children:["单位已变更，请按",Q||"新单位","重新填写数量"]}),(0,Se.jsx)(Sl,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:E,placeholder:"数量",disabled:He,onChange:Oe=>{ie(Oe.target.value),$t()}})]}),Be]}),(0,Se.jsxs)("div",{className:`stocktake-number ${gt?"stocktake-difference":""}`,children:[(0,Se.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),gt===null?"—":gt>0?`+${gt}`:gt]}),(0,Se.jsxs)("div",{className:"stocktake-confirmer",children:[(0,Se.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,Se.jsxs)("span",{children:[(Ie=r.confirmer)==null?void 0:Ie.name,(0,Se.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,Se.jsx)(mb,{label:`${r.inventory.name}确认人`,value:le,disabled:He,search:h,onChange:Oe=>{X(Oe),$t()}})]}),(0,Se.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?f&&k==="error"?(0,Se.jsx)(Ai,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):f&&(k==="pending"||k==="syncing")?(0,Se.jsx)(Ai,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,Se.jsx)(Ai,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,Se.jsxs)(Se.Fragment,{children:[$&&(0,Se.jsx)(Re,{size:"sm",variant:"ghost",disabled:Te||!$||Z&&ee!=="draft",onClick:()=>void Ae("draft"),children:he==="submitting"&&W==="draft"?"暂存中":Z&&ee==="draft"?"核对原暂存":"暂存"}),F&&(0,Se.jsx)(Re,{size:"sm",disabled:Te||!F||Z&&ee!=="confirm",onClick:()=>void Ae("confirm"),children:he==="submitting"&&W==="confirm"?"确认中":Z&&ee==="confirm"?"核对原确认":"确认"})]})}),(ve.length>0||gt!==null&&gt!==0)&&(0,Se.jsxs)("label",{className:"stocktake-line-note",children:[(0,Se.jsx)("span",{children:"差异说明"}),(0,Se.jsx)(Sl,{"aria-label":`${r.inventory.name}差异说明`,value:ve,disabled:He,maxLength:1e3,onChange:Oe=>{ue(Oe.target.value),$t()}})]}),!$&&!F&&r.status==="draft"&&(0,Se.jsx)("div",{className:"stocktake-line-feedback",children:B.stocktakeReadOnly?"当前会话只读":ta(B,"update")||ta(B,"confirm")?"此条目不在可办理的专业范围内，仅供查看":"当前账号仅有查看权限"}),xe&&(0,Se.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),Z&&ee==="refresh-line"&&(0,Se.jsx)(Re,{size:"sm",variant:"outline",disabled:Te||!$,onClick:()=>void Ae("refresh-line"),children:"核对原台账刷新"}),te&&(0,Se.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[te,y instanceof ar&&y.canDiscardObsoleteDraft(P)&&(0,Se.jsx)(Re,{size:"sm",variant:"outline",disabled:u||!$&&!F||!!xe||Z||he==="submitting",onClick:()=>{if(!(u||!$&&!F||xe||Z||he==="submitting")){if(!y.discardObsoleteDraft(P)){ye("旧草稿未能清理，原记录已保留"),Ee("error");return}ie(r.actualQuantity===null?"":String(r.actualQuantity)),X(r.confirmer),ue(r.note),ye(""),Ee("ready"),Y(Oe=>Oe+1)}},children:"放弃旧草稿，重新核对"})]}),Xe&&(0,Se.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,Se.jsx)(Re,{variant:"outline",size:"sm",disabled:!pt,onClick:()=>{if(!TE(y,P,pt)){ye("原草稿未能清理，内容已保留，请重试"),Ee("error");return}ie(r.actualQuantity===null?"":String(r.actualQuantity)),X(r.confirmer),ue(r.note),ye(""),Ee("ready")},children:"使用服务器最新数据"})]}),(ke||he==="error"||he==="success")&&r.status!=="confirmed"&&(0,Se.jsx)("div",{className:"stocktake-line-feedback",role:he==="error"?"alert":"status",children:he==="error"?(0,Se.jsxs)(Se.Fragment,{children:[(0,Se.jsx)("span",{children:I}),$&&!Z&&I.includes("库存已变化")&&(0,Se.jsx)(Re,{size:"sm",variant:"outline",onClick:()=>void Ae("refresh-line"),children:"更新台账数量"})]}):he==="success"&&!ke?"草稿已保存":ke?"未保存":null})]})};return(0,Se.jsx)(UE,{target:{month:l,building:r.inventory.building,recordId:r.inventory.recordId,scope:i},name:r.inventory.name,photos:r.photos,canUpload:!He&&$,onBusy:Be=>{Le(Be),v(`photo:${P}:${A}`,Be)},onPhotoSaved:g,children:de})}),El=se(vt(),1);function VE({month:r,onChange:o,label:l,disabled:i=!1}){let u=Cf();return(0,El.jsxs)("div",{role:"group","aria-label":`${l}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,El.jsx)(Re,{variant:"ghost",size:"icon-sm","aria-label":`${l}上个月`,disabled:i||r<="2000-01",onClick:()=>o(Eg(r,-1)),children:(0,El.jsx)(Nv,{})}),(0,El.jsx)(Sl,{"aria-label":l,type:"month",value:r,min:"2000-01",max:u,disabled:i,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&B0(f,u)===f&&o(f)}}),(0,El.jsx)(Re,{variant:"ghost",size:"icon-sm","aria-label":`${l}下个月`,disabled:i||r>=u,onClick:()=>o(Eg(r,1)),children:(0,El.jsx)(_v,{})})]})}var Zn=se(_e(),1),Qe=se(vt(),1);function WE({open:r,onOpenChange:o,sheet:l,pending:i,currentMatches:u,balance:d=!1,profession:f,search:h,drafts:b,searchPeople:g,onSubmitting:v,onSaved:y,onAccepted:k}){var xe,Xe,Te,pt,He,gt,$t;let B=b instanceof ar?b:null,$=l.scope||"review",F=`bulk:${$}:${l.month}:${l.building}`,P=B==null?void 0:B.readTask(F),A=(xe=P==null?void 0:P.retry)==null?void 0:xe.request,O=!P||!!(A&&A.month===l.month&&A.building===l.building&&A.scope===$&&typeof A.clientMutationId=="string"&&Array.isArray(A.lines)||!A&&((Xe=P.accepted)==null?void 0:Xe.month)===l.month&&((Te=P.accepted)==null?void 0:Te.building)===l.building&&typeof((pt=P.accepted)==null?void 0:pt.id)=="string"),[Q,U]=(0,Zn.useState)(O&&(A==null?void 0:A.confirmer)||null),[E,ie]=(0,Zn.useState)("ready"),[le,X]=(0,Zn.useState)(""),[Ce,Le]=(0,Zn.useState)([]),ve=(0,Zn.useRef)(!1),ue=(0,Zn.useRef)(O&&(P==null?void 0:P.accepted)||null),Y=(0,Zn.useRef)(O&&(P==null?void 0:P.retry)||null),[he,Ee]=(0,Zn.useState)(0),W=(He=Y.current)==null?void 0:He.request,V=!!(W||ue.current),I=(W==null?void 0:W.lines.length)??((gt=ue.current)==null?void 0:gt.count)??i.length,ye=Au(),ke=ye.specialties||[],ae=ko(ye,"confirm",i),w=($t=ye.effectiveAuthorization)==null?void 0:$t.baseline.rules.some(Ae=>Ae.id==="lighthouse-stocktake-manage"),T=f==="unassigned"?"未填专业":f==="all"||f==="own"?ke.length?ke.join("、")+(w?"及未填专业":""):"全部专业":f;(0,Zn.useEffect)(()=>{var Ae;r&&(ie("ready"),X(""),l.bulkTask&&["queued","running"].includes(l.bulkTask.status)?(ue.current=l.bulkTask,U(l.bulkTask.confirmer||null),ee()):(Ae=l.bulkTask)!=null&&Ae.confirmer&&U(l.bulkTask.confirmer))},[r]);let J=Ae=>`${$}:${l.month}:${l.building}:${Ae}`,Z=Ae=>{var ht,Ie,Oe,Je,Ue;let de=((ht=ue.current)==null?void 0:ht.status)==="success"?ue.current.failures??[]:((Ie=Ae.latestBulk)==null?void 0:Ie.failures)??[],Be=((Oe=Y.current)==null?void 0:Oe.request.lines.map(bt=>bt.recordId))??((Je=Ae.latestBulk)==null?void 0:Je.recordIds)??[];Ee(((Ue=ue.current)==null?void 0:Ue.confirmedCount)??Be.length-de.length);for(let bt of $k(Ae.lines,Be,de))b.delete(J(bt));Y.current=null,ue.current=null,B==null||B.deleteTask(F),y(Ae),Le(de),ie("success")};async function ee(){var de,Be,ht;if(ve.current)return;if(!O||B!=null&&B.recoveryBlocked(F)){X((B==null?void 0:B.issue(F))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),ie("error");return}let Ae=!!(Y.current||ue.current);X("");try{let Ie=st=>{ue.current=st.status==="error"?null:st,B==null||B.saveTask(F,{retry:Y.current,accepted:ue.current}),ie("accepted"),k==null||k(st)},Oe=(de=Y.current)==null?void 0:de.request,Je=(Oe==null?void 0:Oe.lines)??i.map(st=>({recordId:st.inventory.recordId,expectedVersion:st.version})),Ue=new Map(u.map(st=>[st.inventory.recordId,st.version])),bt=Je.length===Ue.size&&Je.every(st=>Ue.get(st.recordId)===st.expectedVersion);if(Oe&&!ue.current&&!bt){ve.current=!0,ie("accepted"),v(!0);let st=await Mf({...Oe,id:Oe.clientMutationId});if(st.status==="error")throw new Error("原批次未完成，请恢复原筛选范围后重试。");ue.current=st}if(ue.current){ve.current=!0,ie("accepted"),v(!0);let st=await hb(ue.current,Ie);Z(st);return}if(!bt||!i.length)throw new Error("筛选结果已变化，请关闭后重新核对。");if(!Y.current&&i.some(st=>{var Sr;return(Sr=b.get(J(st.inventory.recordId)))==null?void 0:Sr.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!ae)throw new Error("当前权限不能确认所选盘点条目");if(!Q)throw new Error("请从在职员工中选择确认人");let Va=((Be=Y.current)==null?void 0:Be.request.lines)||Qk({...l,lines:i},b),zt={scope:$,...d?{balance:!0}:{},month:l.month,building:l.building,expectedVersion:l.version,confirmer:Q,lines:Va},aa=JSON.stringify(zt);Y.current||(Y.current={signature:aa,request:{...zt,clientMutationId:wo()}}),B==null||B.saveTask(F,{retry:Y.current,accepted:ue.current}),B==null||B.assertSaved(F),ve.current=!0,ie("submitting"),v(!0);let Wa=await SE(Y.current.request,Ie);Z(Wa)}catch(Ie){let Oe=(ht=Ie==null?void 0:Ie.response)==null?void 0:ht.status;Y.current&&!Ae&&!ue.current&&(!ve.current||Oe&&[400,403,404,409,422].includes(Oe))&&(Y.current=null,B==null||B.deleteTask(F)),X(nr(Ie)),ie("error")}finally{ve.current=!1,v(!1)}}let te=Ae=>{E==="submitting"||E==="accepted"||(Ae&&(ie("ready"),X("")),o(Ae))};return(0,Qe.jsx)(Tu,{open:r,onOpenChange:te,children:(0,Qe.jsxs)(Lu,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Qe.jsx)(Iu,{children:E==="success"?Ce.length?"部分条目已确认":"批量确认成功":d?"一键盘平 · "+($==="sample"?"重点抽盘":"库存核盘"):V?"核对批量确认结果":"一键确认库存核盘"}),(0,Qe.jsx)(Mu,{className:"sr-only",children:V?"核对上次批量确认的结果":"确认当前筛选范围内所有分页的待盘条目"}),E==="success"?Ce.length?(0,Qe.jsxs)("div",{className:"space-y-2",children:[(0,Qe.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[l.building,"本次已确认 ",he," 项，",Ce.length," 项未确认，已保留草稿供重试。"]}),(0,Qe.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:Ce.map(Ae=>(0,Qe.jsxs)("li",{children:[Ae.name,"：",Ae.reason]},Ae.recordId))})]}):(0,Qe.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[l.building,$==="sample"?"重点抽盘":"库存核盘","已确认 ",he," 项，飞书同步中"]}):(0,Qe.jsxs)(Qe.Fragment,{children:[(0,Qe.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Qe.jsxs)("span",{children:[l.month," · ",l.building]}),(0,Qe.jsx)("strong",{children:V?`原批次 ${I} 项`:`${I} 项待确认`})]}),V?(0,Qe.jsx)("p",{className:"text-sm text-slate-600",children:"正在核对原批次。筛选范围变化后只查询原结果，不提交新记录。"}):(0,Qe.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,Qe.jsxs)("p",{className:"break-all",children:[T,h&&` · 搜索“${h}”`]}),d?(0,Qe.jsxs)(Qe.Fragment,{children:[(0,Qe.jsx)("p",{children:"仅将本清单当前筛选下各页的空白待盘项按台账数量确认。请先核实实物与台账一致。"}),(0,Qe.jsx)("p",{children:"跳过已填写、已有草稿和需核查的条目，不修改库存，也不自动结单。"}),!I&&(0,Qe.jsx)("p",{role:"status",children:"当前范围内没有可盘平的空白条目。"})]}):(0,Qe.jsxs)(Qe.Fragment,{children:[(0,Qe.jsx)("p",{children:"仅确认当前筛选命中的可办理待盘项，包含其他分页。已盘和筛选外的记录保持不变。"}),(0,Qe.jsx)("p",{children:"保留手填数量，空白数量按台账补齐。"})]})]}),(0,Qe.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,Qe.jsx)("span",{children:"批量确认人"}),(0,Qe.jsx)(mb,{label:"批量确认人",value:Q,onChange:U,search:g,disabled:E==="submitting"||E==="accepted"||!!Y.current})]}),E==="accepted"&&(0,Qe.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),le&&(0,Qe.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:le})]}),(0,Qe.jsxs)(If,{children:[(0,Qe.jsx)(Re,{variant:"outline",disabled:E==="submitting"||E==="accepted",onClick:()=>te(!1),children:E==="success"?"关闭":"取消"}),E!=="success"&&(0,Qe.jsx)(Re,{disabled:E==="submitting"||E==="accepted"||!V&&!ae||!i.length&&!ue.current&&!Y.current,onClick:()=>void ee(),children:E==="accepted"?"处理中…":E==="submitting"?"正在提交…":ue.current?"查询处理结果":Y.current?"核对原批量请求":`确认这 ${I} 项`})]})]})})}var Di=se(_e(),1),rr=se(vt(),1);function HE({open:r,onOpenChange:o,sheet:l,onSubmitting:i,onSaved:u}){let d=Av(Au(),l),[f,h]=(0,Di.useState)("ready"),[b,g]=(0,Di.useState)(""),v=(0,Di.useRef)(!1),y=(0,Di.useRef)(null);(0,Di.useEffect)(()=>{r&&(h("ready"),g(""))},[r]);let k=l.latestBulk;async function B(){if(!(!d||v.current||!k||k.status!=="confirmed")){v.current=!0,h("submitting"),g(""),i(!0);try{(!y.current||y.current.batchId!==k.id||y.current.expectedVersion!==l.version)&&(y.current={month:l.month,building:l.building,scope:l.scope||"review",expectedVersion:l.version,batchId:k.id,clientMutationId:wo()}),u(await DE(y.current)),y.current=null,h("success")}catch($){g(nr($)),h("error")}finally{v.current=!1,i(!1)}}}return(0,rr.jsx)(Tu,{open:r,onOpenChange:$=>{v.current||o($)},children:(0,rr.jsxs)(Lu,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,rr.jsx)(Iu,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,rr.jsx)(Mu,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,rr.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,rr.jsxs)(rr.Fragment,{children:[(0,rr.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,rr.jsxs)("span",{children:[l.month," · ",l.building]}),(0,rr.jsxs)("strong",{children:[(k==null?void 0:k.count)||0," 项"]})]}),(0,rr.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",k==null?void 0:k.confirmer.name," ·"," ",k!=null&&k.confirmedAt?new Date(k.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,rr.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),b&&(0,rr.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:b})]}),(0,rr.jsxs)(If,{children:[(0,rr.jsx)(Re,{variant:"outline",disabled:f==="submitting",onClick:()=>o(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,rr.jsx)(Re,{disabled:!d||f==="submitting"||(k==null?void 0:k.status)!=="confirmed",onClick:()=>void B(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var z=se(vt(),1),k0=50,QE={sent:"已发送通知",completed:"已完成，未发送",missing:"未生成，未发送",pending:"发送结果待确认，请勿重复发送",review:"回执待核对，请勿重复发送",unavailable:"未能发送，请核对责任人和通知配置"},KE=r=>`${QE[r.status]}${r.sent>0?` · 已通知库房责任人 ${r.sent} 人`:""}`,iu=Cf;function XE({onBack:r,allowedBuildings:o=R0,month:l,onMonthChange:i,scope:u,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:b,drafts:g,readOnlyReason:v}){var an,Lo,Ga,Il,Za,eo;let y=Au(),k=y.specialties||[],[B,$]=(0,oe.useState)(()=>k.length?"own":"all"),F=(0,oe.useCallback)(C=>Mk(C,B,y.specialties||[]),[B,y.specialties]),P=y.stocktakeReadOnly===!0,A=ta(y,"create"),O=f&&o.includes(f)?f:o[0],[Q,U]=(0,oe.useState)(null),[E,ie]=(0,oe.useState)(null),le=!!E&&(E.lines.length>0?E.lines.every(C=>F(C.inventory.specialty)):!k.length&&B==="all"),X=ko(y,"confirm",(E==null?void 0:E.lines)||[]),Ce=ko(y,"update",(E==null?void 0:E.lines)||[]),Le=Av(y,E),[ve,ue]=(0,oe.useState)("loading"),[Y,he]=(0,oe.useState)(""),[Ee,W]=(0,oe.useState)(!1),[V,I]=(0,oe.useState)(null),ye=(0,oe.useRef)(!1),ke=(0,oe.useRef)(!0);(0,oe.useEffect)(()=>(ke.current=!0,()=>{ke.current=!1}),[]);let[ae,w]=(0,oe.useState)(null),[T,J]=(0,oe.useState)("idle"),[Z,ee]=(0,oe.useState)(""),[te,xe]=(0,oe.useState)(!1),[Xe,Te]=(0,oe.useState)(0),[pt,He]=(0,oe.useState)(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),[gt,$t]=(0,oe.useState)(""),[Ae,de]=(0,oe.useState)(1),[Be,ht]=(0,oe.useState)(new Set),Ie=(0,oe.useRef)(0),Oe=(0,oe.useRef)(!1),Je=(0,oe.useRef)(new Map),Ue=(0,oe.useRef)(new Map),bt=(0,oe.useRef)(new Map),Va=(0,oe.useRef)(new Map),[zt,aa]=(0,oe.useState)(null),[Wa,st]=(0,oe.useState)(!1),Sr=y.lighthouseStocktakeBalance===!0&&X&&Ce,[$u,Bo]=(0,oe.useState)(!1),[Ha,Ii]=(0,oe.useState)(null),[dn,Pt]=(0,oe.useState)(""),[Zr,Yt]=(0,oe.useState)(!1),[Uu,No]=(0,oe.useState)(0),[qu,oa]=(0,oe.useState)(0),la=(0,oe.useRef)(""),[Cn,fn]=(0,oe.useState)(),Fn=(0,oe.useRef)(0),Sn=(0,oe.useRef)(!1),_o=(0,oe.useRef)(null),Tt=(0,oe.useRef)(""),ze=`${u}:${l}:${O}`,[en,zl]=(0,oe.useState)(!1),[Dr,Pl]=(0,oe.useState)(l),[Dn,An]=(0,oe.useState)([]),[Dt,pn]=(0,oe.useState)("ready"),[Qa,Ut]=(0,oe.useState)(""),[At,wt]=(0,oe.useState)(null),pr=(0,oe.useRef)(!1),hn=(0,oe.useRef)(!0),tn=(0,oe.useRef)(null),ia=(C,M)=>JSON.stringify([C,[...M].sort()]),[Mi,mn]=(0,oe.useState)("");(0,oe.useEffect)(()=>(hn.current=!0,()=>{hn.current=!1}),[]);let gn=en&&(Q==null?void 0:Q.month)===Dr&&Mi===Dr,Bn=(0,oe.useMemo)(()=>o.map(C=>{let M=gn?Q==null?void 0:Q.buildings.find(re=>re.building===C):void 0,G=M==null?void 0:M.review,ne=gn?!M||M.status==="not_started"||!G||G.status==="not_started"?"missing":G.status==="completed"&&M.status==="completed"?"completed":"open":void 0;return{building:C,status:ne,disabled:ne!=="open",progress:M&&G&&ne==="open"?`抽盘 ${M.confirmed}/${M.total} · 核盘 ${G.confirmed}/${G.total}`:void 0}}),[o,gn,Q,Dr]),Ar=Bn.filter(C=>!C.disabled);(0,oe.useEffect)(()=>{if(en&&Dt==="done"||!en||pr.current)return;let C=!1;return Pl(l),mn(""),pn("ready"),Ut(""),wt(null),An([]),lu(l).then(M=>{C||(Ue.current.set(l,M),U(M),mn(l))}).catch(M=>{C||Ut(`盘点范围读取失败，请重试：${nr(M)}`)}),()=>{C=!0}},[en,l]);let De=(Ha==null?void 0:Ha.key)===ze&&Ha.version===(E==null?void 0:E.version)?Ha.status:null,sa=(0,oe.useMemo)(()=>{var C;return new Map((C=De==null?void 0:De.lineStates)==null?void 0:C.map(M=>[M[0],M]))},[De]),xt=De?De.pending+De.syncing+De.success+De.error:0,ua=Bi(E),vn=JSON.stringify([y.accountId,ua,ze]),Ir=!P&&!!E&&(E.browseStatus||E.status)==="open"&&E.month===l&&E.building===O&&E.scope===u&&l===iu()&&(E.lines.some(C=>C.status==="draft")||!!((an=E.browseLines)!=null&&an.some(C=>C.status==="draft"))),Ze=Ir&&(Cn==null?void 0:Cn.key)===vn?Cn:void 0,Br=(0,oe.useMemo)(()=>{var G,ne;if(!E||!((G=Ze==null?void 0:Ze.value)!=null&&G.rows.length))return E;let C=new Map(Ze.value.rows.map(re=>[re.recordId,re])),M=re=>{let be=C.get(re.inventory.recordId);return re.status==="draft"&&be&&be.stockFingerprint===re.stockFingerprint&&Number.isFinite(be.quantity)&&be.quantity>=0&&be.quantity!==re.inventory.quantity?{...re,inventory:{...re.inventory,quantity:be.quantity}}:re};return{...E,lines:E.lines.map(M),browseLines:(ne=E.browseLines)==null?void 0:ne.map(M)}},[E,Ze==null?void 0:Ze.value]);Tt.current=ze,(0,oe.useEffect)(()=>I(null),[ze]),(0,oe.useEffect)(()=>{if(!Ir)return;let C=new AbortController,M=!1;async function G(){if(M||C.signal.aborted||document.visibilityState==="hidden")return;M=!0;let re=la.current===vn;la.current="";try{let be=await wE(l,O,u,C.signal,re);if(!C.signal.aborted&&be.sheetVersion&&be.sheetVersion!==(E==null?void 0:E.version)){await Mr(!0);return}C.signal.aborted||fn({key:vn,value:be,unavailable:!1})}catch{C.signal.aborted||fn(be=>({key:vn,value:(be==null?void 0:be.key)===vn?be.value:null,unavailable:!0}))}finally{M=!1}}G();let ne=setInterval(()=>void G(),3e4);return document.addEventListener("visibilitychange",G),()=>{C.abort(),clearInterval(ne),document.removeEventListener("visibilitychange",G)}},[Ir,vn,qu,l,O,u,E==null?void 0:E.version]),(0,oe.useEffect)(()=>{let C=!1,M,G=Date.now();if(Pt(""),P||!E||E.month!==l||E.building!==O||E.scope!==u||l<"2026-10")return;let ne=E.version;async function re(){try{let be=await AE(l,O,u);if(C)return;Ii({key:ze,version:ne,status:be}),Pt("");let it=Date.now()-G,Bt=be.pending+be.syncing>0;if(be.workerEnabled!==!1&&(Bt||it<12e4&&be.error>0)){let Zt=Bt&&Date.now()<Fn.current?250:Bt&&it<12e3?1200:it<12e4?5e3:3e4;M=setTimeout(()=>void re(),Zt)}}catch(be){if(C)return;Pt(nr(be)),Date.now()-G<12e4&&(M=setTimeout(()=>void re(),5e3))}}return re(),()=>{C=!0,M&&clearTimeout(M)}},[l,O,u,E==null?void 0:E.month,E==null?void 0:E.building,E==null?void 0:E.scope,E==null?void 0:E.version,Uu,P]);async function $i(){var M;if(P||!Ce||!E||!(De!=null&&De.error)||De.workerEnabled===!1||Sn.current)return;Sn.current=!0;let C=ze;((M=_o.current)==null?void 0:M.key)!==C&&(_o.current={key:C,id:wo()}),Yt(!0),Pt("");try{let G=await BE({month:l,building:O,scope:u,clientMutationId:_o.current.id});_o.current=null,Tt.current===C&&(Fn.current=Date.now()+3e3,Ii({key:C,version:E.version,status:G}),No(ne=>ne+1))}catch(G){Tt.current===C&&Pt(nr(G))}finally{Yt(!1),Sn.current=!1}}let Ka=u==="review"?"库存核盘":"重点抽盘",Gt=l===iu(),Mr=(0,oe.useCallback)(async(C=!1)=>{var ne;let M=++Ie.current;C&&(Te(re=>re+1),No(re=>re+1),oa(re=>re+1)),he("");let G=`${u}:${l}:${O}`;if(!C&&Je.current.get(G)){ie(Je.current.get(G)),U(Ue.current.get(l)||null),w(((ne=Ue.current.get(l))==null?void 0:ne.generation)||null),ue("ready");return}Je.current.get(G)||(ie(null),ue("loading"));try{let[re,be]=await Promise.all([Eu(l,O,u),lu(l)]);if(M!==Ie.current)return;let it=Je.current.get(G),Bt=xg(re,it);Je.current.set(G,Bt),Ue.current.set(l,be),ie(Bt),U(be),w(be.generation||null),xe(!1),ue("ready")}catch(re){M===Ie.current&&(he(nr(re)),ue("error"))}},[l,O,u]);(0,oe.useEffect)(()=>(Mr(),()=>{Ie.current++}),[Mr]),(0,oe.useEffect)(()=>{de(1),$t(""),He(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),aa(null),Bo(!1)},[u,l,O,b]),(0,oe.useEffect)(()=>{ee(""),J("idle"),xe(!1)},[l]),(0,oe.useEffect)(()=>{if(!ae||ae.month!==l||te||!(ae.status==="queued"||ae.status==="running"||ae.status==="error"&&ae.retryAt))return;let C=!1,M,G=Ie.current,ne=Date.now()+12e4,re=async()=>{try{let be=await lu(l);if(C||G!==Ie.current)return;if(Ue.current.set(l,be),U(be),ee(""),!Je.current.get(ze)&&be.buildings.some(Bt=>{var Zt;return Bt.building===O&&(u==="review"?(Zt=Bt.review)==null?void 0:Zt.status:Bt.status)!=="not_started"})){let Bt=await Eu(l,O,u);if(C||G!==Ie.current)return;let Zt=xg(Bt,Je.current.get(ze));Je.current.set(ze,Zt),ie(Zt),ue("ready")}w(be.generation||null);let it=be.generation;if(!it||!(it.status==="queued"||it.status==="running"||it.status==="error"&&it.retryAt))return;if(Date.now()>=ne){xe(!0);return}M=setTimeout(()=>void re(),2e3)}catch(be){!C&&G===Ie.current&&(ee(`生成状态读取失败：${nr(be)}`),xe(!0))}};return M=setTimeout(()=>void re(),500),()=>{C=!0,clearTimeout(M)}},[ae==null?void 0:ae.id,ae==null?void 0:ae.status,ae==null?void 0:ae.retryAt,l,O,ze,u,te,Xe]);let Xa=(0,oe.useCallback)(C=>{let M=C.toLocaleLowerCase(),G=bt.current.get(M);if(!G){G=kE(C),bt.current.set(M,G);let ne=G;ne.finally(()=>{bt.current.get(M)===ne&&bt.current.delete(M)}).catch(()=>{}),bt.current.size>100&&bt.current.delete(bt.current.keys().next().value)}return G},[]),rn=(0,oe.useCallback)((C,M)=>{let G=Je.current.get(ze);if(!G||Bi(G)!==ua)return;he(re=>re==="仍有未确认条目"?"":re);let ne={...G,version:Math.max(G.version,M),lines:G.lines.map(re=>re.inventory.recordId!==C.inventory.recordId||re.inventory.building!==C.inventory.building||re.inventory.specialty!==C.inventory.specialty?re:re.version>C.version?gu(re,C):gu(C,re))};Je.current.set(ze,ne),Tt.current===ze&&(C.status==="confirmed"&&(Fn.current=Date.now()+3e3),C.status==="draft"&&G.lines.some(re=>re.inventory.recordId===C.inventory.recordId&&re.stockFingerprint!==C.stockFingerprint)&&oa(re=>re+1),ie(ne))},[ze,ua]),hr=(0,oe.useCallback)((C,M)=>{let G=`${C.scope}:${C.month}:${C.building}`,ne=Je.current.get(G);if(G!==ze||!ne||Bi(ne)!==ua)return;let re={...ne,lines:ne.lines.map(be=>{var it;return be.inventory.recordId===C.recordId&&!((it=be.photos)!=null&&it.some(Bt=>Bt.id===M.id))?{...be,photos:[...be.photos||[],M]}:be})};Je.current.set(G,re),Tt.current===G&&ie(re)},[ze,ua]),Ui=(0,oe.useCallback)((C,M)=>ht(G=>{let ne=new Set(G);return M?ne.add(C):ne.delete(C),ne}),[]),qi=(0,oe.useMemo)(()=>({filter:pt,search:gt}),[pt,gt]),Nn=(0,oe.useDeferredValue)(qi),ca=Nn!==qi,qt=(0,oe.useMemo)(()=>[...(Br==null?void 0:Br.lines)||[],...(Br==null?void 0:Br.browseLines)||[]].filter(C=>F(C.inventory.specialty)),[Br,F]),Tl=(0,oe.useMemo)(()=>qt.filter(C=>C.status==="confirmed").length,[qt]),mr=(0,oe.useMemo)(()=>qt.filter(j0).length,[qt]),$r=(0,oe.useMemo)(()=>Kk(qt,Nn.filter,Nn.search),[qt,Nn]),_n=(0,oe.useMemo)(()=>{if(!Br)return[];let C=new Set($r);return Br.lines.filter(M=>M.status==="draft"&&C.has(M))},[u,Br,$r]),jo=()=>_n.filter(C=>{var G,ne;let M=`${ze}:${C.inventory.recordId}`;return C.actualQuantity===null&&!C.confirmer&&!C.note&&!C.quantityReviewRequired&&!g.has(M)&&!(g instanceof ar&&g.issue(M))&&!((ne=(G=Ze==null?void 0:Ze.value)==null?void 0:G.issues)!=null&&ne[C.inventory.recordId])}),Ur=((Lo=E==null?void 0:E.bulkTask)==null?void 0:Lo.status)==="queued"||((Ga=E==null?void 0:E.bulkTask)==null?void 0:Ga.status)==="running"||g instanceof ar&&!!g.readTask(`bulk:${ze}`),Vi=(0,oe.useMemo)(()=>{var G;let C=(G=E==null?void 0:E.latestBulk)==null?void 0:G.recordIds;if(le||!(C!=null&&C.length))return le;let M=new Set(qt.map(ne=>ne.inventory.recordId));return C.every(ne=>M.has(ne))},[le,E==null?void 0:E.latestBulk,qt]),Ro=Math.max(1,Math.ceil($r.length/k0)),gr=Math.min(Ae,Ro),Wi=(0,oe.useMemo)(()=>Wk($r),[$r]),Hi=(0,oe.useMemo)(()=>Hk(Wi,gr,k0),[Wi,gr]),Qi=(E==null?void 0:E.lines.filter(C=>C.status==="confirmed").length)||0,Oo=C=>{let M=Va.current.get(C);return M||(M=wo(),Va.current.set(C,M)),M};async function Vu(){if(!(!A||Oe.current||!Gt)){Oe.current=!0,J("submitting"),ee("");try{let C=await EE({month:l,clientMutationId:Oo(`generate:${l}`)});if(Va.current.delete(`generate:${l}`),J("idle"),Tt.current!==ze)return;w(C),xe(!1),(C.status==="success"||C.status==="error"&&!C.retryAt)&&await Mr(!0)}catch(C){if(Tt.current!==ze){J("idle");return}ee(`生成请求未确认，请刷新状态或重试：${nr(C)}`),J("error")}finally{Oe.current=!1}}}function Wu(C,M){if(pr.current||Dr!==l||!Gt||!A||Dt==="done")return;let G=M?[...new Set([...Dn,C])].filter(re=>Ar.some(be=>be.building===re)):Dn.filter(re=>re!==C),ne=o.filter(re=>G.includes(re));An(ne),tn.current&&ia(Dr,tn.current.buildings)!==ia(l,ne)&&(pn("ready"),Ut(""),wt(null))}async function zo(){if(!Gt||!A||l!==iu()||pr.current||Dt==="submitting"||Dt==="done"||!gn||!Q||Q.month!==l)return;let C=o.filter(re=>Dn.includes(re)&&Ar.some(be=>be.building===re));if(!C.length)return;let M=ia(l,C),G=tn.current,ne=G&&ia(G.month,G.buildings)===M?G:{month:l,buildings:C,clientMutationId:wo()};tn.current=ne,pr.current=!0,pn("submitting"),Ut(""),wt(null);try{let re=await FE(ne),be=new Map(re.results.map(it=>[it.building,it]));if(be.size!==re.results.length||C.some(it=>!be.has(it)))throw new Error("返回的楼栋与本次选择不一致");if(!hn.current)return;tn.current=null,wt(re.results),An([]),pn("done")}catch(re){if(!hn.current)return;let be=CE(re);Ut(be?"请求超时，发送结果未确认。对相同楼栋重试会沿用本次请求编号。":`发送结果未确认或请求失败：${nr(re)}`),pn("error")}finally{pr.current=!1}}let nn=!!Ar.length&&Ar.every(C=>Dn.includes(C.building)),Ja=o.filter(C=>Dn.includes(C)),Po=!!tn.current&&ia(tn.current.month,tn.current.buildings)!==ia(l,Ja),da=Gt&&A&&l===iu()&&gn&&(Q==null?void 0:Q.month)===l&&Ja.length>0;async function fa(){if(!(!X||!E||Oe.current||Be.size)){if(Qi!==E.lines.length){He("pending"),$t(""),de(1),he("仍有未确认条目");return}Oe.current=!0,ue("submitting"),he("");try{let C=await _E({scope:u,month:l,building:O,expectedVersion:E.version,clientMutationId:Oo(`finish:${ze}:${E.version}`)}),M={...E,...C};Je.current.set(ze,M),Tt.current===ze&&(ie(M),ue("ready"))}catch(C){Tt.current===ze&&(he(nr(C)),ue("error"))}finally{Oe.current=!1}}}let Et=Be.size>0||ve==="submitting"||T==="submitting",To=ko(y,"export",(E==null?void 0:E.lines)||[]),Ll=!!(E&&E.month===l&&E.building===O&&E.scope===u&&E.lines.length&&o.includes(O)&&ko(y,"read",E.lines)&&To);async function Ya(){if(!Ll||!E||ye.current||Et||ve==="loading")return;ye.current=!0,W(!0),I(null);let C=ze;try{let[M,{downloadStocktakeExport:G}]=await Promise.all([xE(l,O,u),mk(()=>import("./part-v2-DoI7mtzI.js"),__vite__mapDeps([0,1,2]))]);if(!ke.current||Tt.current!==C)return;if(!M||M.month!==l||M.building!==O||M.scope!==u)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let ne=G(M);I({error:!1,text:`已生成 ${O}${Ka}表格，共 ${ne} 条记录`})}catch(M){ke.current&&Tt.current===C&&I({error:!0,text:`导出失败：${nr(M)}`})}finally{ye.current=!1,ke.current&&W(!1)}}let lr=(ae==null?void 0:ae.month)===l&&(ae.status==="queued"||ae.status==="running"),jn=(ae==null?void 0:ae.month)===l?ae.buildings.filter(C=>C.status==="error")||[]:[],Rn=(0,oe.useMemo)(()=>{if(!E)return null;let C=E.createdAt;E.completedAt&&E.completedAt>C&&(C=E.completedAt);for(let M of[E.lines,E.browseLines??[]])for(let G of M)G.updatedAt>C&&(C=G.updatedAt);return C},[E]);return(0,z.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,z.jsx)(bE,{title:Ka,updatedAt:Rn?new Date(Rn).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,z.jsxs)(Re,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:Et,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,z.jsx)(_2,{className:"h-4 w-4"}),"返回工作台"]})}),(0,z.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[y.stocktakeImpersonating&&(0,z.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"代登录 · 只读"}),v==="unverified-ledger"&&(0,z.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,z.jsxs)(Rv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,z.jsxs)(Ov,{className:"stocktake-command border-b border-blue-100",children:[(0,z.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map(C=>(0,z.jsx)(Re,{variant:u===C?"secondary":"ghost","aria-current":u===C?"page":void 0,disabled:Et,onClick:()=>{C!==u&&(ie(null),ue("loading"),d(C))},children:C==="sample"?"重点抽盘":"库存核盘"},C))}),(0,z.jsxs)("div",{className:"stocktake-title",children:[(0,z.jsxs)("div",{className:"stocktake-title-left",children:[(0,z.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,z.jsx)(gf,{className:"h-5 w-5 text-blue-600"}),Ka,"清单"]}),!!qt.length&&Tl===qt.length&&(0,z.jsx)(Ai,{variant:"secondary",children:"已完成"})]}),(0,z.jsxs)("div",{className:"stocktake-command-actions",children:[(0,z.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["专业",(0,z.jsxs)("select",{"aria-label":"盘点专业",value:B,disabled:Et,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:C=>{$(C.target.value),de(1)},children:[!!k.length&&(0,z.jsxs)("option",{value:"own",children:["本专业（",k.join("、"),"）及未填专业"]}),(0,z.jsx)("option",{value:"all",children:"全部专业"}),Oi.map(C=>(0,z.jsx)("option",{value:C,children:C},C)),(0,z.jsx)("option",{value:"unassigned",children:"未填专业"})]})]}),To&&(0,z.jsxs)(Re,{variant:"outline",size:"sm",disabled:!Ll||Ee||Et||ve==="loading",onClick:()=>void Ya(),title:"导出当前楼栋有导出权限的全部记录",children:[Ee?(0,z.jsx)(La,{className:"h-4 w-4 animate-spin"}):(0,z.jsx)(M2,{className:"h-4 w-4"}),Ee?"导出中…":`导出${O}${k.length?"本专业":"全部"}记录`]}),(0,z.jsx)(VE,{label:"盘点月份",month:l,disabled:Et,onChange:C=>{i(C),de(1),He("all")}}),(0,z.jsxs)(Re,{variant:"outline",size:"sm",disabled:Et||ve==="loading",onClick:()=>{No(C=>C+1),Ir&&(la.current=vn,oa(C=>C+1)),Mr(!0)},"aria-label":"刷新盘点状态",children:[(0,z.jsx)(X2,{className:"h-4 w-4"}),"刷新"]}),Gt&&A&&(0,z.jsxs)(Re,{size:"sm",disabled:Et||lr||ve==="loading",onClick:()=>void Vu(),children:[(0,z.jsx)(H2,{className:"h-4 w-4"}),T==="submitting"?"提交中…":lr?"生成中":"生成本月清单"]}),Gt&&A&&(0,z.jsxs)(Re,{size:"sm",variant:"outline",disabled:Et||ve==="loading",onClick:()=>{Pl(l),An([]),pn("ready"),Ut(""),wt(null),zl(!0)},children:[(0,z.jsx)(R2,{className:"h-4 w-4"}),"发送盘点通知"]})]})]}),(0,z.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:o.map(C=>{var Zt;let M=Je.current.get(`${u}:${l}:${C}`),G=(Q==null?void 0:Q.month)===l?Q.buildings.find(er=>er.building===C):null,ne=u==="review"?G==null?void 0:G.review:G,re=M&&[...M.lines,...M.browseLines||[]].filter(er=>F(er.inventory.specialty)),be=(Zt=ne==null?void 0:ne.professionCounts)==null?void 0:Zt.filter(er=>F(er.specialty)),it=(re==null?void 0:re.length)??(be==null?void 0:be.reduce((er,Io)=>er+Io.total,0))??(B==="all"?ne==null?void 0:ne.total:void 0),Bt=(re==null?void 0:re.filter(er=>er.status==="confirmed").length)??(be==null?void 0:be.reduce((er,Io)=>er+Io.confirmed,0))??(ne==null?void 0:ne.confirmed)??0;return(0,z.jsxs)(Re,{disabled:Et,"aria-pressed":C===O,variant:"ghost",onClick:()=>{h(C),de(1),He("all")},children:[C,(0,z.jsx)("span",{children:(ne==null?void 0:ne.status)==="not_started"&&!M?"未生成":it===void 0?"—":`${Bt}/${it}`})]},C)})})]}),(T==="submitting"||lr||jn.length>0||Z||(ae==null?void 0:ae.month)===l&&ae.status==="success")&&(0,z.jsxs)("div",{className:`stocktake-generation ${jn.length||Z?"stocktake-generation-error":""}`,role:jn.length||Z?"alert":"status",children:[T==="submitting"?(0,z.jsxs)(z.Fragment,{children:[(0,z.jsx)(La,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):Z?(0,z.jsx)("span",{children:Z}):lr?(0,z.jsxs)(z.Fragment,{children:[(0,z.jsx)(La,{className:`h-4 w-4 ${te?"":"animate-spin"}`}),(0,z.jsx)("span",{children:te?"后台仍在生成，可离开页面":`正在生成 · ${(ae==null?void 0:ae.buildings.filter(C=>C.status==="done").length)||0}/${(ae==null?void 0:ae.buildings.length)||0} 栋`})]}):jn.length?(0,z.jsxs)("span",{children:[Uk(jn),ae!=null&&ae.retryAt?" · 将自动重试":""]}):(0,z.jsx)("span",{children:"本月清单已生成"}),te&&(0,z.jsx)(Re,{size:"sm",variant:"outline",onClick:()=>void Mr(!0),children:"查看进度"})]}),V&&(0,z.jsx)("div",{className:V.error?"stocktake-error":"stocktake-generation",role:V.error?"alert":"status",children:V.text}),Y&&(0,z.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,z.jsx)("span",{children:Y}),(0,z.jsx)(Re,{size:"sm",variant:"outline",disabled:Et,onClick:()=>void Mr(!0),children:"重新加载"})]}),ve==="loading"&&(0,z.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,z.jsx)(La,{className:"animate-spin"}),"加载中"]}),ve!=="loading"&&!E&&ve!=="error"&&(0,z.jsxs)("div",{className:"stocktake-empty",children:[(0,z.jsx)(gf,{className:"h-7 w-7 text-slate-300"}),(0,z.jsxs)("span",{children:[O," ·"," ",lr?"清单生成中":Gt?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),E&&E.scope===u&&E.month===l&&E.building===O&&(0,z.jsxs)("section",{"aria-busy":ca,className:"stocktake-list",children:[E.bulkTask&&(0,z.jsx)("div",{className:"stocktake-generation",role:E.bulkTask.status==="error"?"alert":"status",children:E.bulkTask.status==="error"?E.bulkTask.error:"批量确认处理中，草稿已保留"}),!P&&(dn||xt>0)&&(0,z.jsxs)("div",{className:"stocktake-generation",role:dn||De!=null&&De.error?"alert":"status",children:[(0,z.jsx)("span",{children:(De==null?void 0:De.workerEnabled)===!1?"飞书结果同步未启用":dn||(De!=null&&De.error?`飞书同步失败 ${De.error} 项 · ${De.message}`:De&&De.pending+De.syncing>0?`飞书同步中 · 已同步 ${De.success}/${xt}`:"飞书已同步")}),Ce&&(De==null?void 0:De.workerEnabled)!==!1&&!!(De!=null&&De.error)&&(0,z.jsx)(Re,{size:"sm",variant:"outline",disabled:Zr||!Ce,onClick:()=>void $i(),children:Zr?"提交中…":"重试同步"}),dn&&!(De!=null&&De.error)&&(0,z.jsx)(Re,{size:"sm",variant:"outline",onClick:()=>No(C=>C+1),children:"重新查询同步状态"})]}),(0,z.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,z.jsxs)("div",{className:"stocktake-list-title",children:[O,Ka,"清单",(0,z.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,z.jsx)("b",{children:Tl})," / ",qt.length]}),(0,z.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,z.jsx)("b",{children:qt.length-Tl})]}),(0,z.jsxs)("span",{className:`stocktake-progress ${mr?"stocktake-difference":""}`,children:["差异 ",(0,z.jsx)("b",{children:mr})]}),ca&&(0,z.jsx)(La,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,z.jsxs)("div",{className:"stocktake-toolbar",children:[(0,z.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([C,M])=>(0,z.jsx)(Re,{size:"sm",variant:pt===C?"secondary":"ghost","aria-pressed":pt===C,onClick:()=>{He(C),de(1)},children:M},C))}),Sr&&Gt&&!Ur&&E.status==="open"&&(0,z.jsx)(Re,{size:"sm",disabled:Et||ve==="loading"||ca||!_n.length,onClick:()=>{st(!0),aa(jo())},children:"一键盘平"}),(u==="review"||Sr&&Ur)&&X&&Gt&&(Ur||E.status==="open"&&(le||_n.length>0))&&(0,z.jsx)(Re,{size:"sm",disabled:Et||ve==="loading"||ca||!Ur&&!_n.length,onClick:()=>{st(!1),aa(_n)},children:Ur?"查看处理结果":k.length?"一键确认本专业":"一键确认"}),(u==="review"||Sr)&&Le&&Vi&&Gt&&((Il=E.latestBulk)==null?void 0:Il.status)==="confirmed"&&(0,z.jsx)(Re,{size:"sm",variant:"outline",disabled:Et,onClick:()=>Bo(!0),children:"一键撤销"}),(0,z.jsxs)("div",{className:"stocktake-search",children:[(0,z.jsx)(Z2,{"aria-hidden":"true"}),(0,z.jsx)(Sl,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位等",title:"可按名称、类别号、规格、品牌、库位、专业、确认人或工号组合搜索，关键词用空格分隔",value:gt,onChange:C=>{$t(C.target.value),de(1)}})]})]}),(pt!=="all"||gt.trim())&&(0,z.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,z.jsx)("span",{role:"status",children:ca?"筛选中…":`筛选结果 ${$r.length} / ${qt.length} 项`}),(0,z.jsx)(Re,{size:"sm",variant:"ghost",onClick:()=>{$t(""),He("all"),de(1)},children:"清除搜索和状态筛选"})]})]}),E.shortfall>0&&(0,z.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",E.shortfall," 项，近期已盘条目未重复抽取。"]}),Gt&&E.status!=="completed"&&ta(y,"update")&&(0,z.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(Ze==null?void 0:Ze.unavailable)&&(0,z.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"台账暂未更新，显示最近可用的数量。"}),!(Ze!=null&&Ze.unavailable)&&!!((Za=Ze==null?void 0:Ze.value)!=null&&Za.unavailable)&&(0,z.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[Ze.value.unavailable," 项待核对",Object.entries(Ze.value.reasons||{}).map(([C,M])=>` · ${C} ${M} 项`)]}),(0,z.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,z.jsx)("span",{children:"物品 / 类别号"}),(0,z.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,z.jsx)("span",{children:"来源"}),(0,z.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,z.jsx)("span",{children:"实盘数量"}),(0,z.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,z.jsx)("span",{children:"确认人"}),(0,z.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),Hi.map(C=>(0,z.jsxs)("section",{"aria-label":`${C.name}盘点分组`,children:[(0,z.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,z.jsx)("span",{children:C.name}),(0,z.jsxs)("small",{children:["已盘 ",C.confirmed," / ",C.total]})]}),C.lines.map(M=>{var ne,re;let G=sa.get(M.inventory.recordId);return(0,z.jsx)(qE,{line:M,inventoryIssue:M.status==="draft"?(re=(ne=Ze==null?void 0:Ze.value)==null?void 0:ne.issues)==null?void 0:re[M.inventory.recordId]:void 0,scope:u,month:l,syncState:(G==null?void 0:G[1])===M.version?G[2]:void 0,syncWorkerEnabled:(De==null?void 0:De.workerEnabled)!==!1&&!P,readOnly:!Gt||E.status==="completed"||!!(E.bulkTask&&["queued","running"].includes(E.bulkTask.status))||ve==="submitting",searchPeople:Xa,onSaved:rn,onPhotoSaved:hr,onBusy:Ui,drafts:g},`${u}:${E.month}:${E.building}:${M.inventory.recordId}:${M.inventory.unit}:${M.lastUndoneAt||""}`)})]},C.name)),!$r.length&&(0,z.jsx)("div",{className:"stocktake-empty",children:E.lines.length||(eo=E.browseLines)!=null&&eo.length?"当前筛选下没有匹配条目":"本楼本月无盘点条目"}),(0,z.jsxs)("div",{className:"stocktake-footer",children:[(0,z.jsxs)("span",{children:["第 ",gr," / ",Ro," 页 · 共 ",$r.length," 项"]}),(0,z.jsxs)("div",{children:[(0,z.jsx)(Re,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:gr<=1||Et,onClick:()=>de(gr-1),children:(0,z.jsx)(Nv,{})}),(0,z.jsx)(Re,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:gr>=Ro||Et,onClick:()=>de(gr+1),children:(0,z.jsx)(_v,{})}),X&&le&&(0,z.jsx)(Re,{disabled:!Gt||Et||E.status==="completed",onClick:()=>void fa(),children:E.status==="completed"?"已完成":ve==="submitting"?"保存中…":k.length?"完成本专业盘点":"完成本楼盘点"})]})]})]})]})]}),(u==="review"||Sr)&&(E==null?void 0:E.scope)===u&&E.month===l&&E.building===O&&(0,z.jsx)(WE,{open:zt!==null,onOpenChange:C=>{C||aa(null)},sheet:Br||E,pending:zt??[],balance:Wa,currentMatches:Wa?jo():_n,profession:B,search:Nn.search.trim(),drafts:g,searchPeople:Xa,onSubmitting:C=>{Tt.current===ze&&ue(C?"submitting":"ready")},onAccepted:C=>{let M={...E,bulkTask:C};Je.current.set(ze,M),Tt.current===ze&&ie(M)},onSaved:C=>{let M={...C,browseLines:C.browseLines??E.browseLines,browseStatus:C.browseStatus??E.browseStatus};Je.current.set(ze,M),Tt.current===ze&&(Fn.current=Date.now()+3e3,ie(M),he(""))}},ze),en&&Gt&&A&&(0,z.jsx)(Tu,{open:!0,onOpenChange:C=>{!C&&!pr.current&&zl(!1)},children:(0,z.jsxs)(Lu,{className:"max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white",children:[(0,z.jsx)(Iu,{className:"break-words",children:"发送盘点通知"}),(0,z.jsxs)(Mu,{className:"text-sm text-slate-600",children:["选择 ",Dr," 的已授权楼栋，向所选楼栋的",(0,z.jsx)("strong",{children:"库房责任人"}),"发送盘点通知。"]}),gn?(0,z.jsxs)(z.Fragment,{children:[(0,z.jsxs)("div",{className:"flex flex-wrap items-center justify-between gap-2 text-sm",children:[(0,z.jsxs)("label",{className:"flex items-center gap-2",children:[(0,z.jsx)("input",{type:"checkbox",checked:nn,disabled:!Ar.length||Dt==="submitting"||Dt==="done",onChange:C=>{if(pr.current||Dt==="done")return;let M=C.target.checked?Ar.map(ne=>ne.building):[],G=o.filter(ne=>M.includes(ne));An(G),Po&&(pn("ready"),Ut(""),wt(null))}}),"全选可通知楼栋"]}),(0,z.jsxs)("span",{role:"status",children:["已选 ",Ja.length," 栋"]})]}),(0,z.jsx)("div",{className:"max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100",children:Bn.map(C=>{let M=C.status==="open"?"未完成":C.status==="completed"?"两项均已完成":C.status==="missing"?"尚未生成完整清单":"正在读取盘点状态";return(0,z.jsxs)("div",{className:"flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0",children:[(0,z.jsx)("input",{type:"checkbox","aria-label":`选择${C.building}`,checked:Dn.includes(C.building),disabled:C.disabled||Dt==="submitting"||Dt==="done",onChange:G=>Wu(C.building,G.target.checked)}),(0,z.jsxs)("span",{className:"min-w-0 flex-1 break-words text-sm",children:[(0,z.jsx)("strong",{className:"mr-2",children:C.building}),(0,z.jsxs)("span",{className:"text-slate-600",children:[M,C.progress?` · ${C.progress}`:""]})]})]},C.building)})}),Dt==="done"&&At&&(0,z.jsxs)("div",{role:"status",className:"rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm",children:[(0,z.jsx)("p",{className:"mb-2 font-medium",children:"本次实际发送结果（按楼栋）"}),(0,z.jsx)("ul",{className:"space-y-1",children:At.map(C=>(0,z.jsxs)("li",{className:"break-words",children:[(0,z.jsx)("strong",{children:C.building}),"：",KE(C)]},C.building))})]}),Qa&&(0,z.jsx)("p",{role:"alert",className:"break-words text-sm text-red-600",children:Qa})]}):(0,z.jsx)("div",{role:"status",className:"flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm",children:Qa?(0,z.jsxs)(z.Fragment,{children:[(0,z.jsx)("span",{role:"alert",className:"break-words",children:Qa}),(0,z.jsx)(Re,{size:"sm",variant:"outline",onClick:()=>{if((Q==null?void 0:Q.month)!==Dr)return;Ut(""),mn("");let C=Dr;lu(C).then(M=>{!hn.current||Dr!==C||(Ue.current.set(C,M),U(M),mn(C))}).catch(M=>{hn.current&&Dr===C&&Ut(`盘点范围读取失败，请重试：${nr(M)}`)})},children:"重试读取"})]}):(0,z.jsxs)(z.Fragment,{children:[(0,z.jsx)(La,{className:"h-4 w-4 animate-spin"}),"正在读取楼栋盘点范围…"]})}),(0,z.jsxs)(If,{className:"flex flex-wrap gap-2",children:[(0,z.jsx)(Re,{variant:"outline",disabled:Dt==="submitting",onClick:()=>zl(!1),children:Dt==="done"?"关闭":"取消"}),Dt!=="done"&&(0,z.jsx)(Re,{disabled:!da||Dt==="submitting"||Et,onClick:()=>void zo(),children:Dt==="submitting"?"发送中…":Dt==="error"&&tn.current&&!Po?"使用相同楼栋重试":"发送通知"})]})]})}),(u==="review"||Sr)&&(E==null?void 0:E.scope)===u&&E.month===l&&E.building===O&&(0,z.jsx)(HE,{open:$u,onOpenChange:Bo,sheet:E,onSubmitting:C=>{Tt.current===ze&&ue(C?"submitting":"ready")},onSaved:C=>{let M={...C,browseLines:C.browseLines??E.browseLines,browseStatus:C.browseStatus??E.browseStatus},G=new Set(E.lines.filter(ne=>ne.status==="confirmed").map(ne=>ne.inventory.recordId));M.lines.filter(ne=>ne.status==="draft"&&G.has(ne.inventory.recordId)).forEach(ne=>g.delete(`${u}:${l}:${O}:${ne.inventory.recordId}`)),Je.current.set(ze,M),Tt.current===ze&&(ie(M),he(""))}},`undo:${ze}`)]})}var JE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`,dt=se(vt(),1);function YE(r,o){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(f=>!R0.includes(f)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let i=[...new Set(r.allowedBuildings)];if(!ta(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!i.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:u,readOnlyReason:d}=r;return{principal:{...l,stocktakeReadOnly:o||u!=="active"&&u!=="fixture"||d==="unverified-ledger",stocktakeImpersonating:o},allowedBuildings:i,mode:u,readOnlyReason:d,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:u==="readonly"&&r.canImportHistory===!0}}function GE({canImport:r,reload:o}){let[l,i]=(0,or.useState)(null),[u,d]=(0,or.useState)(""),[f,h]=(0,or.useState)(!1),b=(0,or.useRef)(null);(0,or.useEffect)(()=>()=>{var v;return(v=b.current)==null?void 0:v.abort()},[]);async function g(){var y;if(!r||!l||b.current)return;let v=new AbortController;b.current=v,h(!0),d("");try{await Yr.post("/api/inventory-management/stocktake/history-snapshot",l,{headers:{"Content-Type":"application/octet-stream"},signal:v.signal,timeout:9e4}),v.signal.aborted||await o(!0)}catch(k){if(v.signal.aborted)return;let B=k==null?void 0:k.response,$=(y=B==null?void 0:B.data)==null?void 0:y.message;d(typeof $=="string"&&$?$:"未能确认上传结果，请刷新状态后重试"),(B==null?void 0:B.status)===403&&await o()}finally{b.current=null,v.signal.aborted||h(!1)}}return(0,dt.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,dt.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,dt.jsxs)(dt.Fragment,{children:[(0,dt.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,dt.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,dt.jsx)(Sl,{type:"file",accept:".json,application/json",disabled:f,onChange:v=>{var y;i(((y=v.currentTarget.files)==null?void 0:y[0])??null),d("")}})]}),(0,dt.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,dt.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),u&&(0,dt.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:u}),(0,dt.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,dt.jsx)(Re,{type:"button",size:"sm",disabled:!l||f,onClick:g,children:f?"正在上传…":"上传历史快照"}),(0,dt.jsx)(Re,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void o(),children:"刷新状态"})]})]})}function ZE({options:r,session:o}){let[l,i]=(0,or.useState)(r.readUrl);(0,or.useEffect)(()=>{let F=()=>i(r.readUrl());return window.addEventListener("popstate",F),()=>window.removeEventListener("popstate",F)},[r]);let u=(0,or.useMemo)(()=>new URL(l,window.location.origin),[l]),d=u.searchParams.get("scope"),f=d==="review"?"review":"sample",h=u.searchParams.get("month"),b=B0(h),g=u.searchParams.get("building"),v=g&&o.allowedBuildings.includes(g)?g:o.allowedBuildings[0],y=u.searchParams.get("filter"),[k]=(0,or.useState)(()=>new ar(o.principal,o.principal.stocktakeReadOnly?null:void 0));(0,or.useEffect)(()=>{function F(P){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...k.values()].some(A=>A.dirty)&&(P.preventDefault(),P.returnValue="")}return window.addEventListener("beforeunload",F),()=>window.removeEventListener("beforeunload",F)},[k]);function B(F,P=!1){let A=new URL(r.readUrl(),window.location.origin);A.searchParams.set("scope",f==="sample"?"focus":"review"),A.searchParams.set("month",b),A.searchParams.set("building",v),A.searchParams.delete("filter");for(let[O,Q]of Object.entries(F))A.searchParams.set(O,Q);r.navigate("/stocktake?"+A.searchParams.toString(),P),i(r.readUrl())}let $=g!==null&&!o.allowedBuildings.includes(g)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==b?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return $?(0,dt.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,dt.jsx)("p",{role:"alert",children:$}),(0,dt.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>B({},!0),children:["打开",b," · ",v,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,dt.jsx)(Ff.Provider,{value:o.principal,children:(0,dt.jsx)(XE,{month:b,scope:f,initialBuilding:v,initialFilter:y,allowedBuildings:o.allowedBuildings,drafts:k,onBack:r.onBack,readOnlyReason:o.readOnlyReason,onBuildingChange:F=>B({building:F}),onMonthChange:F=>B({month:F}),onScopeChange:F=>B({scope:F==="sample"?"focus":"review"})})})}function e7({options:r}){let o=!!r.impersonationId,[l,i]=(0,or.useState)(null),[u,d]=(0,or.useState)(""),f=(0,or.useRef)(null),h=(0,or.useCallback)(async(g=!1)=>{var y,k;(y=f.current)==null||y.abort();let v=new AbortController;f.current=v,g&&i(null);try{let{data:B}=await Yr.get("/api/inventory-management/stocktake/session",{signal:v.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(v.signal.aborted)return;let $=YE(B,o);i($),d("")}catch(B){if(v.signal.aborted)return;i(null);let $=(k=B==null?void 0:B.response)==null?void 0:k.status;d($===401?"请先登录灯塔":$===403?"当前账号没有库存盘点权限":$===409?"页面登录身份已变化，请刷新后重试":B instanceof Error&&!$&&!("isAxiosError"in B)?B.message:"盘点身份读取失败，请重试")}},[o]);if((0,or.useEffect)(()=>{h(!0);let g=()=>{document.visibilityState!=="hidden"&&h()},v=y=>{var k;(k=f.current)==null||k.abort(),i(null),d(y.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",g),window.addEventListener("pageshow",g),document.addEventListener("visibilitychange",g),window.addEventListener("lighthouse-stocktake-access",v),()=>{var y;(y=f.current)==null||y.abort(),window.removeEventListener("focus",g),window.removeEventListener("pageshow",g),document.removeEventListener("visibilitychange",g),window.removeEventListener("lighthouse-stocktake-access",v)}},[h]),(0,or.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let g=window.setTimeout(()=>void h(),1200);return()=>window.clearTimeout(g)},[l,h]),!l)return(0,dt.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:u?"alert":"status",children:[u||"正在核对盘点权限…"," ",u&&(0,dt.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void h(!0),children:"重新读取"})]});let b=jE(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,dt.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,dt.jsx)(GE,{canImport:l.canImportHistory===!0,reload:h},b+l.canImportHistory):(0,dt.jsx)(ZE,{options:r,session:l},b)}function t7(r,o){let l=document.createElement("style");l.textContent=JE;let i=document.createElement("div");i.className="lh-stocktake";let u=document.createElement("div");u.className="lh-stocktake",r.append(l,i),document.body.append(u);let d=Yr.interceptors.request.use(h=>(h.headers.set("X-Clipflow-Impersonation",o.impersonationId||""),h)),f=(0,rw.createRoot)(i);return f.render((0,dt.jsx)(Sf.Provider,{value:u,children:(0,dt.jsx)(e7,{options:o})})),()=>{f.unmount(),Yr.interceptors.request.eject(d),u.remove(),l.remove(),i.remove()}}/*! Bundled license information:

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
*/const x7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:t7},Symbol.toStringTag,{value:"Module"}));export{se as I,n7 as O,Wk as d,x7 as s,En as x};
