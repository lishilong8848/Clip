const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-CmqIEFga.js","part-v2-CGKn9ndV.js","res-v2-CiRzgx6G.css"])))=>i.map(i=>d[i]);
import{br as mk}from"./part-v2-CGKn9ndV.js";var gk=Object.create,Cs=Object.defineProperty,vk=Object.getOwnPropertyDescriptor,bk=Object.getOwnPropertyNames,yk=Object.getPrototypeOf,kk=Object.prototype.hasOwnProperty,wk=(r,o,l)=>o in r?Cs(r,o,{enumerable:!0,configurable:!0,writable:!0,value:l}):r[o]=l,n7=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(o,l)=>(typeof require<"u"?require:o)[l]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),En=(r,o)=>()=>(o||r((o={exports:{}}).exports,o),o.exports),xk=(r,o)=>{for(var l in o)Cs(r,l,{get:o[l],enumerable:!0})},Ek=(r,o,l,i)=>{if(o&&typeof o=="object"||typeof o=="function")for(let s of bk(o))!kk.call(r,s)&&s!==l&&Cs(r,s,{get:()=>o[s],enumerable:!(i=vk(o,s))||i.enumerable});return r},de=(r,o,l)=>(l=r!=null?gk(yk(r)):{},Ek(o||!r||!r.__esModule?Cs(l,"default",{value:r,enumerable:!0}):l,r)),Pa=(r,o,l)=>wk(r,typeof o!="symbol"?o+"":o,l);function Ck(r){var s;let o=r.trim().replace(/\s+/g," ");if(!o)return"未配置库房";let l=o.split(/\s*[·|｜]\s*/)[0];if(l!==o)return l;let i=o.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return i?i[1]:((s=o.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:s[1])||o}var Fk=["A楼","B楼","C楼","D楼","E楼","H楼"],Fs=["A楼","B楼","C楼","D楼","E楼","H楼","110站"];function w0(r){return r==="building_admin"||r==="professional_engineer"?Fs:r==="inventory_admin"||r==="purchase_applicant"?Fk:null}function Sk(r,o,l){let i=w0(r);return i?i.includes(o)?l===void 0?!0:Array.isArray(l)&&l.length>0&&l.length<=i.length&&l[0]===o&&new Set(l).size===l.length&&l.every(s=>i.includes(s)):!1:l===void 0&&o===null}var Dk=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],x0="/risk-inspection-dashboard/cross",Ak=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:x0,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],ms="/exhaust-valve-map",lf=Ak.map(r=>r.path),mg=new Set([...lf,ms]);function uf(r){return Array.isArray(r)&&r.length<=mg.size&&r.every(o=>typeof o=="string"&&mg.has(o))&&new Set(r).size===r.length}function Bk(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var Nk="/purchase-inventory-management";function _k(r){return r==="/purchase-inventory-management/apply/new"}var jk=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),gg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),Rk="/monthly-schedule",E0=[Rk,"/today-operations-panorama",x0],Ok="/construction-management",ml="/contract-management",vg="/inventory-management",bg="/operations-tools-management";function C0(r,o){let l=Bk(o);if(l===ms||l.startsWith(ms+"/"))return!1;if(r==="site_member")return E0.some(d=>l===d||l.startsWith(`${d}/`))||C0("guest",o);if(r==="admin")return!0;if(r==="guest"&&l.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>l===d||l.startsWith(`${d}/`))||l==="/system-configuration"||l.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return gg.has(l)||[...jk].some(d=>l===d||l.startsWith(`${d}/`));if(l===Ok)return r!=="guest";let i=gg.has(l),s=l===Nk||_k(l);return r==="editor"?!(l===ml||l.startsWith(`${ml}/`)):r==="inventory_admin"?i||l===vg||l===bg:r==="building_admin"?i||l===vg||l===bg||l==="/equipment-ledger-management"||l==="/equipment-lifecycle-dashboard"||s||l==="/training-certification-management"||l==="/risk-inspection-dashboard"||l==="/quality-assessment"||l==="/monthly-alarm-overview":r==="purchase_admin"?i||s||l===ml||l.startsWith(`${ml}/`):r==="purchase_applicant"?i||s:r==="duty_editor"?i:r==="supply_chain_admin"?i||s||l===ml||l.startsWith(`${ml}/`):i}function F0(r,o){return r==="site_member"&&(o==null?void 0:o.site_member)===void 0?[...new Set([...F0("guest",o),...E0])]:r==="admin"?[...lf]:((o==null?void 0:o[r])??lf.filter(l=>C0(r,l))).filter(l=>l!==ms)}var gl=["read","export","refresh"],Xr=["read","create","update","delete","export","refresh"],yf=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:Xr},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[...Xr,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[...Xr,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[...Xr,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:gl},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...gl,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:gl},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:gl},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:gl},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[...Xr,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[...Xr,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[...Xr,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:gl},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[...Xr,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:Xr},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:Xr},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:Xr},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[...Xr,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function qa(r){return yf.find(o=>o.id===r)}function sf(r,o){return r===null||Array.isArray(r)&&r.length>0&&r.length<=o.length&&r.every(l=>typeof l=="string"&&o.includes(l))&&new Set(r).size===r.length}function Ss(r){if(!Array.isArray(r)||r.length>100)return!1;let o=new Set;return r.every(l=>{if(!l||typeof l!="object"||Array.isArray(l)||Object.keys(l).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof l.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(l.id)||o.has(l.id)||!["allow","deny"].includes(l.effect))return!1;o.add(l.id);let i=yf.find(s=>s.id===l.module);return!!i&&Array.isArray(l.actions)&&l.actions.length>0&&l.actions.length<=i.actions.length&&l.actions.every(s=>typeof s=="string"&&i.actions.includes(s))&&new Set(l.actions).size===l.actions.length&&sf(l.buildings,Fs)&&sf(l.specialties,Oi)&&(i.scoped||l.buildings===null&&l.specialties===null)})}function Wa(r){let o=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(l=>typeof l=="string"?l.trim().replace(/^([abcdeh])楼$/i,(i,s)=>`${s.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return o.length&&o.every(l=>Fs.includes(l))?[...new Set(o)]:[]}function xo(r){let o=A0(r),l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return o.length&&o.length===l.length?o:[]}function Cl(r,o){if(r.module!==o.module||!r.actions.includes(o.action))return!1;let l=Wa(o.building),i=xo(o.specialty),s=r.id==="lighthouse-stocktake-manage"&&r.module==="stocktake"&&r.effect==="allow"&&typeof o.specialty=="string"&&!o.specialty.trim();return(r.buildings===null||l.length>0&&l.every(d=>r.buildings.includes(d)))&&(r.specialties===null||s||i.length>0&&i.every(d=>r.specialties.includes(d)))}function kf(r,o){if(r.effect!=="deny"||r.module!==o.module||!r.actions.includes(o.action))return!1;let l=Wa(o.building),i=xo(o.specialty);return(r.buildings===null||!l.length||l.some(s=>r.buildings.includes(s)))&&(r.specialties===null||!i.length||i.some(s=>r.specialties.includes(s)))}function Ni(r,o){if(r.role==="admin")return!0;if(o.module==="file_publication_table")return!1;if(o.module==="file_publication")return o.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(o.module==="organization_profile")return r.role==="editor";if(o.module==="personnel_time_insights")return!1;if(o.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(o.module==="change_requests")return o.action==="create"&&r.role!=="site_member";if(o.module==="personality"&&o.action==="create")return r.role!=="site_member";if(o.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(o.module==="change_management"&&o.action==="delete")return["editor","duty_editor"].includes(r.role);if(o.module==="personnel_schedule")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="non_duty_schedule")return r.role==="editor"||o.action==="read"&&r.role==="site_member";if(o.module==="schedule_diagnostics")return r.role==="editor";if(o.module==="attendance")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="schedule_assignments"&&o.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let l=qa(o.module);if(!l)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(o.module))return o.action==="read"?F0(r.role).includes(l.page):o.action==="create"&&["leave_requests","overtime_requests"].includes(o.module)?!0:o.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&o.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(o.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!l.scoped)return!0;let s=xo(o.specialty);if(!s.length||!s.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=Wa(o.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let i=["purchase","inventory","stocktake","contracts","tools"].includes(o.module);if(r.role==="editor")return o.module!=="contracts"&&(o.module==="purchase"&&o.action==="delete"||!["delete","approve","order"].includes(o.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return i;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(o.action))return!1;let s=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=Wa(o.building);return s.includes(o.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function zk(r,o){return wf(r,o,!1)}function Pk(r){let o=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),l=(o.personalRules===void 0||Ss(o.personalRules))&&(!o.effectiveAuthorization||xf(o.effectiveAuthorization,o.role==="admin"));return i=>l?wf(o,i,!0):{allowed:!1,source:"none"}}function wf(r,o,l){let i=yf.find(g=>g.id===o.module);if(!i||!i.actions.includes(o.action)||!l&&r.personalRules!==void 0&&!Ss(r.personalRules))return{allowed:!1,source:"none"};if(o.module==="inventory"&&o.action==="borrow"){let g=r.effectiveAuthorization;if(g&&!l&&!xf(g,r.role==="admin"))return{allowed:!1,source:"none"};let v=(g?[...g.overrides.rules,...g.baseline.rules,...(g.baseline.grantSnapshots||[]).flatMap(N=>[...N.baseline.rules,...N.overrides.rules,...(N.overrideLayers||[]).flatMap(O=>O.rules)])]:r.personalRules||[]).filter(N=>N.module==="inventory"&&N.actions.includes("borrow")),y=Wa(o.building),k=xo(o.specialty);if(v.length&&y.length&&k.length&&y.length*k.length>1){let N=y.flatMap(O=>k.map(C=>wf(r,{...o,building:O,specialty:C},!0)));return N.find(O=>!O.allowed)||N[0]}v.some(N=>Cl(N,o)||kf(N,o))||(o={...o,action:"create"})}if(r.effectiveAuthorization)return Tk(r,o,l);let s=r.personalRules||[],d=s.filter(g=>Cl(g,o)),f=Wa(o.building),h=xo(o.specialty);if(i.scoped&&s.some(g=>g.module===o.module&&g.actions.includes(o.action)&&(g.buildings!==null&&!f.length||g.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let b=i.scoped&&f.length&&h.length?f.flatMap(g=>h.map(v=>({...o,building:g,specialty:v}))):[o];return b.some(g=>s.some(v=>v.effect==="deny"&&Cl(v,g)))?{allowed:!1,source:"deny"}:b.every(g=>Ni(r,g)||s.some(v=>v.effect==="allow"&&Cl(v,g)))?{allowed:!0,source:d.some(g=>g.effect==="allow")||!Ni(r,o)?"allow":"role"}:{allowed:!1,source:"none"}}function Tk(r,o,l=!1){let i=r.effectiveAuthorization,s=qa(o.module);if(!l&&!xf(i,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=Wa(o.building),f=xo(o.specialty),h=i.baseline.grantSnapshots||[],b=(s.scoped&&d.length&&f.length?d.flatMap(g=>f.map(v=>({...o,building:g,specialty:v}))):[o]).map(g=>{let v=kg(i.overrides,g,r,i.baseline);if(v)return v;let y=[wg(i.baseline,r,g),...h.map(k=>{let N={...r,purchaseBuilding:k.scope.building,buildings:k.scope.buildings,specialties:k.scope.specialties};for(let O of[...k.overrideLayers||[]].reverse().concat([k.overrides])){let C=kg(O,g,N,k.baseline);if(C)return C}return wg(k.baseline,N,g)})];return y.find(k=>k.allowed)||y.find(k=>k.source==="deny")||{allowed:!1,source:"none"}});return b.some(g=>!g.allowed)?{allowed:!1,source:b.some(g=>g.source==="deny")?"deny":"none"}:{allowed:!0,source:b.some(g=>g.source==="allow")?"allow":"role"}}function yg(r,o){return!!r&&Ss(r.rules)&&uf(r.pages)&&(r.nativeRole===null||Dk.includes(r.nativeRole))&&(o||r.nativeRole!=="admin")}function Id(r){return!!r&&Ss(r.rules)&&uf(r.allowPages)&&uf(r.denyPages)}function xf(r,o=!1){if(!r||!["follow","independent"].includes(r.mode)||!yg(r.baseline,o)||!Id(r.overrides))return!1;let l=r.baseline.grantSnapshots;return l===void 0||Array.isArray(l)&&l.length<=8&&l.every(i=>{var s;return!!i&&yg(i.baseline,o)&&!("grantSnapshots"in i.baseline)&&Id(i.overrides)&&(i.overrideLayers===void 0||Array.isArray(i.overrideLayers)&&i.overrideLayers.length<=8&&i.overrideLayers.every(Id))&&!!i.scope&&Sk(i.baseline.nativeRole||"guest",i.scope.building,i.scope.buildings)&&(i.scope.specialties===void 0||sf(i.scope.specialties,Oi))&&(!["professional_admin","professional_engineer"].includes(i.baseline.nativeRole||"")||!!((s=i.scope.specialties)!=null&&s.length))})}function S0(r,o,l){let i=qa(l.module);return l.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(l.module)?r.nativeRole!==null&&Ni({...o,role:r.nativeRole},l):!i.scoped||l.module==="exhaust_valves"?!0:r.nativeRole===null?!1:D0(r,o,l)}function D0(r,o,l){if(r.nativeRole===null||!qa(l.module).scoped)return!0;let i=o.buildings||(o.purchaseBuilding?[o.purchaseBuilding]:[]),s=Wa(l.building),d=xo(l.specialty);return(!w0(r.nativeRole)||s.length>0&&s.every(f=>i.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=o.specialties)==null?void 0:h.includes(f)}))}function kg(r,o,l,i){let s=qa(o.module).page,d=r.rules.filter(f=>Cl(f,o));if(r.denyPages.includes(s)||r.rules.some(f=>kf(f,o)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(o.action==="read"&&r.allowPages.includes(s)&&S0(i,l,o))return{allowed:!0,source:"allow"}}function wg(r,o,l){let i=r.rules.filter(d=>Cl(d,l));if(r.rules.some(d=>kf(d,l)))return{allowed:!1,source:"deny"};if(i.some(d=>d.effect==="allow")&&D0(r,o,l))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(l.module)){let d=r.nativeRole!==null&&Ni({...o,role:r.nativeRole},l);return{allowed:d,source:d?"role":"none"}}let s=l.action==="read"?r.pages.includes(qa(l.module).page)&&S0(r,o,l):r.nativeRole!==null&&Ni({...o,role:r.nativeRole},l);return{allowed:s,source:s?"role":"none"}}function Lk(r,o){return Ik(Pk(r),o)}function Ik(r,o){return qa(o.module)?qa(o.module).scoped?Fs.some(l=>Oi.some(i=>r({...o,building:l,specialty:i}).allowed)):r(o).allowed:!1}var Oi=["电气","暖通","弱电","消防","EHS","土建"];function A0(r){let o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],l=i=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[i]||i;return Oi.filter(i=>o.some(s=>typeof s=="string"&&l(s.trim().toUpperCase())===i))}function Mk(r,o,l){if(o==="all")return!0;let i=!(r!=null&&r.trim());if(o==="unassigned")return i;let s=A0(r);return o==="own"?i||s.some(d=>l.includes(d)):s.some(d=>d===o)}function Bi(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function gs(r,o){var s,d;if(!((s=o==null?void 0:o.photos)!=null&&s.length)||o.inventory.recordId!==r.inventory.recordId||o.inventory.building!==r.inventory.building||o.inventory.specialty!==r.inventory.specialty)return r;let l=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),i=o.photos.filter(f=>!l.has(f.id));return i.length?{...r,photos:[...r.photos||[],...i]}:r}function xg(r,o){if(!r||!o||Bi(r)!==Bi(o))return r;let l=new Map(o.lines.map(d=>[d.inventory.recordId,d])),i=o.version>r.version&&o.lines.length===r.lines.length&&r.lines.every(d=>{let f=l.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty}),s=r.lines.map(d=>{let f=l.get(d.inventory.recordId);return f&&i&&f.version>=d.version?gs(f,d):gs(d,f)});return{...i?o:r,browseLines:r.browseLines,browseStatus:r.browseStatus,lines:s}}function $k(r,o,l){let i=new Set(l.map(d=>d.recordId)),s=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return o.filter(d=>s.has(d)&&!i.has(d))}var Ef=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function Uk(r){let o=new Map;for(let l of r){let i=o.get(l.error)||[];i.push(l.building),o.set(l.error,i)}return[...o].map(([l,i])=>`${i.join("、")}：${l}`).join("；")}function Eg(r,o){let[l,i]=r.split("-").map(Number);return new Date(Date.UTC(l,i-1+o,1)).toISOString().slice(0,7)}function B0(r,o=Ef()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=o?r:o}function qk(r){return Ck(r)}var Wk=new Intl.Collator("zh-CN",{numeric:!0});function Vk(r){let o=new Map;for(let i of r){let s=qk(i.inventory.location),d=o.get(s)||[];d.push(i),o.set(s,d)}let l=Wk.compare;return[...o].sort(([i],[s])=>l(i,s)).map(([i,s])=>({name:i,total:s.length,confirmed:s.filter(d=>d.status==="confirmed").length,lines:s.sort((d,f)=>l(d.inventory.location,f.inventory.location)||l(d.inventory.sku,f.inventory.sku)||l(d.inventory.recordId,f.inventory.recordId))}))}function Hk(r,o,l){let i=0,s=(o-1)*l,d=s+l;return r.flatMap(f=>{let h=Math.max(0,s-i),b=Math.min(f.lines.length,d-i);return i+=f.lines.length,b>h?[{...f,lines:f.lines.slice(h,b)}]:[]})}function N0(r,o){var l,i,s,d;return o.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((l=o.person)==null?void 0:l.recordId)!==((i=r.confirmer)==null?void 0:i.recordId)||((s=o.person)==null?void 0:s.openId)!==((d=r.confirmer)==null?void 0:d.openId)||o.note!==r.note}function cf(r,o){return o.quantityUnit===void 0?!!r.quantityReviewRequired:o.quantityUnit!==r.inventory.unit}function Qk(r,o){return r.lines.filter(l=>l.status==="draft").map(l=>{let i=o.get(`${r.scope||"review"}:${r.month}:${r.building}:${l.inventory.recordId}`);if(i&&!cf(l,i)&&i.baseVersion!==void 0&&i.baseVersion!==l.version)throw new Error(`${l.inventory.name}：草稿版本已变化，请先核对该条记录`);let s=i&&!cf(l,i)?_0(i.quantity)??l.actualQuantity:l.actualQuantity,d=(i==null?void 0:i.note)??l.note;if(s!==null&&Math.abs(s-l.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${l.inventory.name}：请填写差异说明`);return{recordId:l.inventory.recordId,expectedVersion:l.version,expectedBookQuantity:l.inventory.quantity,actualQuantity:s,confirmer:i?i.person:l.confirmer,note:d}})}function _0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function j0(r){return r.actualQuantity!==null&&Math.abs(r.actualQuantity-r.inventory.quantity)>1e-6}function Kk(r,o,l){let i=l.normalize("NFKC").toLowerCase().trim().split(/\s+/).filter(Boolean);return r.filter(s=>{var h,b;if(o==="pending"&&s.status!=="draft"||o==="confirmed"&&s.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(o)){if(s.status!=="confirmed"||s.actualQuantity===null)return!1;let g=s.actualQuantity-s.inventory.quantity;if(o==="surplus"&&g<=1e-6||o==="shortage"&&g>=-1e-6||o==="matched"&&Math.abs(g)>1e-6)return!1}if(o==="difference"&&!j0(s))return!1;if(!i.length)return!0;let d=s.inventory,f=[d.name,d.sku,d.location,d.specification,d.brand,d.specialty,(h=s.confirmer)==null?void 0:h.name,(b=s.confirmer)==null?void 0:b.employeeNo].join(" ").normalize("NFKC").toLowerCase();return i.every(g=>f.includes(g))})}function nr(r){var s,d,f,h,b;let o=r||{},l=(d=(s=o.response)==null?void 0:s.data)==null?void 0:d.message;if(typeof l=="string")return l;if(Array.isArray(l))return l.join("；");let i=(h=(f=o.response)==null?void 0:f.data)==null?void 0:h.detail;return typeof i=="string"&&i!=="Bad Request"?i:((b=o.response)==null?void 0:b.status)===400?"盘点请求格式未被接收，请刷新清单后重试":["ECONNABORTED","ETIMEDOUT"].includes(o.code||"")||o.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":o.message||"未能确认保存结果，请保留草稿并重试"}var Jk=En(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.portal"),i=Symbol.for("react.fragment"),s=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),b=Symbol.for("react.forward_ref"),g=Symbol.for("react.suspense"),v=Symbol.for("react.memo"),y=Symbol.for("react.lazy"),k=Symbol.for("react.activity"),N=Symbol.iterator;function O(w){return w===null||typeof w!="object"?null:(w=N&&w[N]||w["@@iterator"],typeof w=="function"?w:null)}var C={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},M=Object.assign,A={};function R(w,T,X){this.props=w,this.context=T,this.refs=A,this.updater=X||C}R.prototype.isReactComponent={},R.prototype.setState=function(w,T){if(typeof w!="object"&&typeof w!="function"&&w!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,w,T,"setState")},R.prototype.forceUpdate=function(w){this.updater.enqueueForceUpdate(this,w,"forceUpdate")};function H(){}H.prototype=R.prototype;function $(w,T,X){this.props=w,this.context=T,this.refs=A,this.updater=X||C}var F=$.prototype=new H;F.constructor=$,M(F,R.prototype),F.isPureReactComponent=!0;var ue=Array.isArray;function re(){}var J={H:null,A:null,T:null,S:null},Ce=Object.prototype.hasOwnProperty;function Oe(w,T,X){var Z=X.ref;return{$$typeof:o,type:w,key:T,ref:Z!==void 0?Z:null,props:X}}function ke(w,T){return Oe(w.type,T,w.props)}function Ee(w){return typeof w=="object"&&w!==null&&w.$$typeof===o}function Y(w){var T={"=":"=0",":":"=2"};return"$"+w.replace(/[=:]/g,function(X){return T[X]})}var ae=/\/+/g;function we(w,T){return typeof w=="object"&&w!==null&&w.key!=null?Y(""+w.key):T.toString(36)}function Q(w){switch(w.status){case"fulfilled":return w.value;case"rejected":throw w.reason;default:switch(typeof w.status=="string"?w.then(re,re):(w.status="pending",w.then(function(T){w.status==="pending"&&(w.status="fulfilled",w.value=T)},function(T){w.status==="pending"&&(w.status="rejected",w.reason=T)})),w.status){case"fulfilled":return w.value;case"rejected":throw w.reason}}throw w}function q(w,T,X,Z,te){var ne=typeof w;(ne==="undefined"||ne==="boolean")&&(w=null);var xe=!1;if(w===null)xe=!0;else switch(ne){case"bigint":case"string":case"number":xe=!0;break;case"object":switch(w.$$typeof){case o:case l:xe=!0;break;case y:return xe=w._init,q(xe(w._payload),T,X,Z,te)}}if(xe)return te=te(w),xe=Z===""?"."+we(w,0):Z,ue(te)?(X="",xe!=null&&(X=xe.replace(ae,"$&/")+"/"),q(te,T,X,"",function(ft){return ft})):te!=null&&(Ee(te)&&(te=ke(te,X+(te.key==null||w&&w.key===te.key?"":(""+te.key).replace(ae,"$&/")+"/")+xe)),T.push(te)),1;xe=0;var Je=Z===""?".":Z+":";if(ue(w))for(var Te=0;Te<w.length;Te++)Z=w[Te],ne=Je+we(Z,Te),xe+=q(Z,T,X,ne,te);else if(Te=O(w),typeof Te=="function")for(w=Te.call(w),Te=0;!(Z=w.next()).done;)Z=Z.value,ne=Je+we(Z,Te++),xe+=q(Z,T,X,ne,te);else if(ne==="object"){if(typeof w.then=="function")return q(Q(w),T,X,Z,te);throw T=String(w),Error("Objects are not valid as a React child (found: "+(T==="[object Object]"?"object with keys {"+Object.keys(w).join(", ")+"}":T)+"). If you meant to render a collection of children, use an array instead.")}return xe}function I(w,T,X){if(w==null)return w;var Z=[],te=0;return q(w,Z,"","",function(ne){return T.call(X,ne,te++)}),Z}function ve(w){if(w._status===-1){var T=w._result;T=T(),T.then(function(X){(w._status===0||w._status===-1)&&(w._status=1,w._result=X)},function(X){(w._status===0||w._status===-1)&&(w._status=2,w._result=X)}),w._status===-1&&(w._status=0,w._result=T)}if(w._status===1)return w._result.default;throw w._result}var be=typeof reportError=="function"?reportError:function(w){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var T=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof w=="object"&&w!==null&&typeof w.message=="string"?String(w.message):String(w),error:w});if(!window.dispatchEvent(T))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",w);return}console.error(w)},oe={map:I,forEach:function(w,T,X){I(w,function(){T.apply(this,arguments)},X)},count:function(w){var T=0;return I(w,function(){T++}),T},toArray:function(w){return I(w,function(T){return T})||[]},only:function(w){if(!Ee(w))throw Error("React.Children.only expected to receive a single React element child.");return w}};r.Activity=k,r.Children=oe,r.Component=R,r.Fragment=i,r.Profiler=d,r.PureComponent=$,r.StrictMode=s,r.Suspense=g,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=J,r.__COMPILER_RUNTIME={__proto__:null,c:function(w){return J.H.useMemoCache(w)}},r.cache=function(w){return function(){return w.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(w,T,X){if(w==null)throw Error("The argument must be a React element, but you passed "+w+".");var Z=M({},w.props),te=w.key;if(T!=null)for(ne in T.key!==void 0&&(te=""+T.key),T)!Ce.call(T,ne)||ne==="key"||ne==="__self"||ne==="__source"||ne==="ref"&&T.ref===void 0||(Z[ne]=T[ne]);var ne=arguments.length-2;if(ne===1)Z.children=X;else if(1<ne){for(var xe=Array(ne),Je=0;Je<ne;Je++)xe[Je]=arguments[Je+2];Z.children=xe}return Oe(w.type,te,Z)},r.createContext=function(w){return w={$$typeof:h,_currentValue:w,_currentValue2:w,_threadCount:0,Provider:null,Consumer:null},w.Provider=w,w.Consumer={$$typeof:f,_context:w},w},r.createElement=function(w,T,X){var Z,te={},ne=null;if(T!=null)for(Z in T.key!==void 0&&(ne=""+T.key),T)Ce.call(T,Z)&&Z!=="key"&&Z!=="__self"&&Z!=="__source"&&(te[Z]=T[Z]);var xe=arguments.length-2;if(xe===1)te.children=X;else if(1<xe){for(var Je=Array(xe),Te=0;Te<xe;Te++)Je[Te]=arguments[Te+2];te.children=Je}if(w&&w.defaultProps)for(Z in xe=w.defaultProps,xe)te[Z]===void 0&&(te[Z]=xe[Z]);return Oe(w,ne,te)},r.createRef=function(){return{current:null}},r.forwardRef=function(w){return{$$typeof:b,render:w}},r.isValidElement=Ee,r.lazy=function(w){return{$$typeof:y,_payload:{_status:-1,_result:w},_init:ve}},r.memo=function(w,T){return{$$typeof:v,type:w,compare:T===void 0?null:T}},r.startTransition=function(w){var T=J.T,X={};J.T=X;try{var Z=w(),te=J.S;te!==null&&te(X,Z),typeof Z=="object"&&Z!==null&&typeof Z.then=="function"&&Z.then(re,be)}catch(ne){be(ne)}finally{T!==null&&X.types!==null&&(T.types=X.types),J.T=T}},r.unstable_useCacheRefresh=function(){return J.H.useCacheRefresh()},r.use=function(w){return J.H.use(w)},r.useActionState=function(w,T,X){return J.H.useActionState(w,T,X)},r.useCallback=function(w,T){return J.H.useCallback(w,T)},r.useContext=function(w){return J.H.useContext(w)},r.useDebugValue=function(){},r.useDeferredValue=function(w,T){return J.H.useDeferredValue(w,T)},r.useEffect=function(w,T){return J.H.useEffect(w,T)},r.useEffectEvent=function(w){return J.H.useEffectEvent(w)},r.useId=function(){return J.H.useId()},r.useImperativeHandle=function(w,T,X){return J.H.useImperativeHandle(w,T,X)},r.useInsertionEffect=function(w,T){return J.H.useInsertionEffect(w,T)},r.useLayoutEffect=function(w,T){return J.H.useLayoutEffect(w,T)},r.useMemo=function(w,T){return J.H.useMemo(w,T)},r.useOptimistic=function(w,T){return J.H.useOptimistic(w,T)},r.useReducer=function(w,T,X){return J.H.useReducer(w,T,X)},r.useRef=function(w){return J.H.useRef(w)},r.useState=function(w){return J.H.useState(w)},r.useSyncExternalStore=function(w,T,X){return J.H.useSyncExternalStore(w,T,X)},r.useTransition=function(){return J.H.useTransition()},r.version="19.2.4"}),_e=En((r,o)=>{o.exports=Jk()}),Xk=En(r=>{function o(Q,q){var I=Q.length;Q.push(q);e:for(;0<I;){var ve=I-1>>>1,be=Q[ve];if(0<s(be,q))Q[ve]=q,Q[I]=be,I=ve;else break e}}function l(Q){return Q.length===0?null:Q[0]}function i(Q){if(Q.length===0)return null;var q=Q[0],I=Q.pop();if(I!==q){Q[0]=I;e:for(var ve=0,be=Q.length,oe=be>>>1;ve<oe;){var w=2*(ve+1)-1,T=Q[w],X=w+1,Z=Q[X];if(0>s(T,I))X<be&&0>s(Z,T)?(Q[ve]=Z,Q[X]=I,ve=X):(Q[ve]=T,Q[w]=I,ve=w);else if(X<be&&0>s(Z,I))Q[ve]=Z,Q[X]=I,ve=X;else break e}}return q}function s(Q,q){var I=Q.sortIndex-q.sortIndex;return I!==0?I:Q.id-q.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,b=[],g=[],v=1,y=null,k=3,N=!1,O=!1,C=!1,M=!1,A=typeof setTimeout=="function"?setTimeout:null,R=typeof clearTimeout=="function"?clearTimeout:null,H=typeof setImmediate<"u"?setImmediate:null;function $(Q){for(var q=l(g);q!==null;){if(q.callback===null)i(g);else if(q.startTime<=Q)i(g),q.sortIndex=q.expirationTime,o(b,q);else break;q=l(g)}}function F(Q){if(C=!1,$(Q),!O)if(l(b)!==null)O=!0,ue||(ue=!0,Ee());else{var q=l(g);q!==null&&we(F,q.startTime-Q)}}var ue=!1,re=-1,J=5,Ce=-1;function Oe(){return M?!0:!(r.unstable_now()-Ce<J)}function ke(){if(M=!1,ue){var Q=r.unstable_now();Ce=Q;var q=!0;try{e:{O=!1,C&&(C=!1,R(re),re=-1),N=!0;var I=k;try{t:{for($(Q),y=l(b);y!==null&&!(y.expirationTime>Q&&Oe());){var ve=y.callback;if(typeof ve=="function"){y.callback=null,k=y.priorityLevel;var be=ve(y.expirationTime<=Q);if(Q=r.unstable_now(),typeof be=="function"){y.callback=be,$(Q),q=!0;break t}y===l(b)&&i(b),$(Q)}else i(b);y=l(b)}if(y!==null)q=!0;else{var oe=l(g);oe!==null&&we(F,oe.startTime-Q),q=!1}}break e}finally{y=null,k=I,N=!1}q=void 0}}finally{q?Ee():ue=!1}}}var Ee;typeof H=="function"?Ee=function(){H(ke)}:typeof MessageChannel<"u"?(Y=new MessageChannel,ae=Y.port2,Y.port1.onmessage=ke,Ee=function(){ae.postMessage(null)}):Ee=function(){A(ke,0)};var Y,ae;function we(Q,q){re=A(function(){Q(r.unstable_now())},q)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(Q){Q.callback=null},r.unstable_forceFrameRate=function(Q){0>Q||125<Q?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):J=0<Q?Math.floor(1e3/Q):5},r.unstable_getCurrentPriorityLevel=function(){return k},r.unstable_next=function(Q){switch(k){case 1:case 2:case 3:var q=3;break;default:q=k}var I=k;k=q;try{return Q()}finally{k=I}},r.unstable_requestPaint=function(){M=!0},r.unstable_runWithPriority=function(Q,q){switch(Q){case 1:case 2:case 3:case 4:case 5:break;default:Q=3}var I=k;k=Q;try{return q()}finally{k=I}},r.unstable_scheduleCallback=function(Q,q,I){var ve=r.unstable_now();switch(typeof I=="object"&&I!==null?(I=I.delay,I=typeof I=="number"&&0<I?ve+I:ve):I=ve,Q){case 1:var be=-1;break;case 2:be=250;break;case 5:be=1073741823;break;case 4:be=1e4;break;default:be=5e3}return be=I+be,Q={id:v++,callback:q,priorityLevel:Q,startTime:I,expirationTime:be,sortIndex:-1},I>ve?(Q.sortIndex=I,o(g,Q),l(b)===null&&Q===l(g)&&(C?(R(re),re=-1):C=!0,we(F,I-ve))):(Q.sortIndex=be,o(b,Q),O||N||(O=!0,ue||(ue=!0,Ee()))),Q},r.unstable_shouldYield=Oe,r.unstable_wrapCallback=function(Q){var q=k;return function(){var I=k;k=q;try{return Q.apply(this,arguments)}finally{k=I}}}}),Gk=En((r,o)=>{o.exports=Xk()}),Yk=En(r=>{var o=_e();function l(g){var v="https://react.dev/errors/"+g;if(1<arguments.length){v+="?args[]="+encodeURIComponent(arguments[1]);for(var y=2;y<arguments.length;y++)v+="&args[]="+encodeURIComponent(arguments[y])}return"Minified React error #"+g+"; visit "+v+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function i(){}var s={d:{f:i,r:function(){throw Error(l(522))},D:i,C:i,L:i,m:i,X:i,S:i,M:i},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(g,v,y){var k=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:k==null?null:""+k,children:g,containerInfo:v,implementation:y}}var h=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function b(g,v){if(g==="font")return"";if(typeof v=="string")return v==="use-credentials"?v:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=s,r.createPortal=function(g,v){var y=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!v||v.nodeType!==1&&v.nodeType!==9&&v.nodeType!==11)throw Error(l(299));return f(g,v,null,y)},r.flushSync=function(g){var v=h.T,y=s.p;try{if(h.T=null,s.p=2,g)return g()}finally{h.T=v,s.p=y,s.d.f()}},r.preconnect=function(g,v){typeof g=="string"&&(v?(v=v.crossOrigin,v=typeof v=="string"?v==="use-credentials"?v:"":void 0):v=null,s.d.C(g,v))},r.prefetchDNS=function(g){typeof g=="string"&&s.d.D(g)},r.preinit=function(g,v){if(typeof g=="string"&&v&&typeof v.as=="string"){var y=v.as,k=b(y,v.crossOrigin),N=typeof v.integrity=="string"?v.integrity:void 0,O=typeof v.fetchPriority=="string"?v.fetchPriority:void 0;y==="style"?s.d.S(g,typeof v.precedence=="string"?v.precedence:void 0,{crossOrigin:k,integrity:N,fetchPriority:O}):y==="script"&&s.d.X(g,{crossOrigin:k,integrity:N,fetchPriority:O,nonce:typeof v.nonce=="string"?v.nonce:void 0})}},r.preinitModule=function(g,v){if(typeof g=="string")if(typeof v=="object"&&v!==null){if(v.as==null||v.as==="script"){var y=b(v.as,v.crossOrigin);s.d.M(g,{crossOrigin:y,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0})}}else v==null&&s.d.M(g)},r.preload=function(g,v){if(typeof g=="string"&&typeof v=="object"&&v!==null&&typeof v.as=="string"){var y=v.as,k=b(y,v.crossOrigin);s.d.L(g,y,{crossOrigin:k,integrity:typeof v.integrity=="string"?v.integrity:void 0,nonce:typeof v.nonce=="string"?v.nonce:void 0,type:typeof v.type=="string"?v.type:void 0,fetchPriority:typeof v.fetchPriority=="string"?v.fetchPriority:void 0,referrerPolicy:typeof v.referrerPolicy=="string"?v.referrerPolicy:void 0,imageSrcSet:typeof v.imageSrcSet=="string"?v.imageSrcSet:void 0,imageSizes:typeof v.imageSizes=="string"?v.imageSizes:void 0,media:typeof v.media=="string"?v.media:void 0})}},r.preloadModule=function(g,v){if(typeof g=="string")if(v){var y=b(v.as,v.crossOrigin);s.d.m(g,{as:typeof v.as=="string"&&v.as!=="script"?v.as:void 0,crossOrigin:y,integrity:typeof v.integrity=="string"?v.integrity:void 0})}else s.d.m(g)},r.requestFormReset=function(g){s.d.r(g)},r.unstable_batchedUpdates=function(g,v){return g(v)},r.useFormState=function(g,v,y){return h.H.useFormState(g,v,y)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),Ds=En((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Yk()}),Zk=En(r=>{var o=Gk(),l=_e(),i=Ds();function s(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function g(e){if(f(e)!==e)throw Error(s(188))}function v(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(s(188));return t!==e?null:e}for(var n=e,a=t;;){var u=n.return;if(u===null)break;var c=u.alternate;if(c===null){if(a=u.return,a!==null){n=a;continue}break}if(u.child===c.child){for(c=u.child;c;){if(c===n)return g(u),e;if(c===a)return g(u),t;c=c.sibling}throw Error(s(188))}if(n.return!==a.return)n=u,a=c;else{for(var p=!1,m=u.child;m;){if(m===n){p=!0,n=u,a=c;break}if(m===a){p=!0,a=u,n=c;break}m=m.sibling}if(!p){for(m=c.child;m;){if(m===n){p=!0,n=c,a=u;break}if(m===a){p=!0,a=c,n=u;break}m=m.sibling}if(!p)throw Error(s(189))}}if(n.alternate!==a)throw Error(s(190))}if(n.tag!==3)throw Error(s(188));return n.stateNode.current===n?e:t}function y(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=y(e),t!==null)return t;e=e.sibling}return null}var k=Object.assign,N=Symbol.for("react.element"),O=Symbol.for("react.transitional.element"),C=Symbol.for("react.portal"),M=Symbol.for("react.fragment"),A=Symbol.for("react.strict_mode"),R=Symbol.for("react.profiler"),H=Symbol.for("react.consumer"),$=Symbol.for("react.context"),F=Symbol.for("react.forward_ref"),ue=Symbol.for("react.suspense"),re=Symbol.for("react.suspense_list"),J=Symbol.for("react.memo"),Ce=Symbol.for("react.lazy"),Oe=Symbol.for("react.activity"),ke=Symbol.for("react.memo_cache_sentinel"),Ee=Symbol.iterator;function Y(e){return e===null||typeof e!="object"?null:(e=Ee&&e[Ee]||e["@@iterator"],typeof e=="function"?e:null)}var ae=Symbol.for("react.client.reference");function we(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===ae?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case M:return"Fragment";case R:return"Profiler";case A:return"StrictMode";case ue:return"Suspense";case re:return"SuspenseList";case Oe:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case C:return"Portal";case $:return e.displayName||"Context";case H:return(e._context.displayName||"Context")+".Consumer";case F:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case J:return t=e.displayName||null,t!==null?t:we(e.type)||"Memo";case Ce:t=e._payload,e=e._init;try{return we(e(t))}catch{}}return null}var Q=Array.isArray,q=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,I=i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ve={pending:!1,data:null,method:null,action:null},be=[],oe=-1;function w(e){return{current:e}}function T(e){0>oe||(e.current=be[oe],be[oe]=null,oe--)}function X(e,t){oe++,be[oe]=e.current,e.current=t}var Z=w(null),te=w(null),ne=w(null),xe=w(null);function Je(e,t){switch(X(ne,t),X(te,e),X(Z,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?Lm(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=Lm(t),e=Im(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}T(Z),X(Z,e)}function Te(){T(Z),T(te),T(ne)}function ft(e){e.memoizedState!==null&&X(xe,e);var t=Z.current,n=Im(t,e.type);t!==n&&(X(te,e),X(Z,n))}function He(e){te.current===e&&(T(Z),T(te)),xe.current===e&&(T(xe),yi._currentValue=ve)}var mt,Mt;function ot(e){if(mt===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);mt=t&&t[1]||"",Mt=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+mt+e+Mt}var le=!1;function Ae(e,t){if(!e||le)return"";le=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var K=function(){throw Error()};if(Object.defineProperty(K.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(K,[])}catch(L){var z=L}Reflect.construct(e,[],K)}else{try{K.call()}catch(L){z=L}e.call(K.prototype)}}else{try{throw Error()}catch(L){z=L}(K=e())&&typeof K.catch=="function"&&K.catch(function(){})}}catch(L){if(L&&z&&typeof L.stack=="string")return[L.stack,z.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var u=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");u&&u.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var c=a.DetermineComponentFrameRoot(),p=c[0],m=c[1];if(p&&m){var x=p.split(`
`),j=m.split(`
`);for(u=a=0;a<x.length&&!x[a].includes("DetermineComponentFrameRoot");)a++;for(;u<j.length&&!j[u].includes("DetermineComponentFrameRoot");)u++;if(a===x.length||u===j.length)for(a=x.length-1,u=j.length-1;1<=a&&0<=u&&x[a]!==j[u];)u--;for(;1<=a&&0<=u;a--,u--)if(x[a]!==j[u]){if(a!==1||u!==1)do if(a--,u--,0>u||x[a]!==j[u]){var U=`
`+x[a].replace(" at new "," at ");return e.displayName&&U.includes("<anonymous>")&&(U=U.replace("<anonymous>",e.displayName)),U}while(1<=a&&0<=u);break}}}finally{le=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?ot(n):""}function pt(e,t){switch(e.tag){case 26:case 27:case 5:return ot(e.type);case 16:return ot("Lazy");case 13:return e.child!==t&&t!==null?ot("Suspense Fallback"):ot("Suspense");case 19:return ot("SuspenseList");case 0:case 15:return Ae(e.type,!1);case 11:return Ae(e.type.render,!1);case 1:return Ae(e.type,!0);case 31:return ot("Activity");default:return""}}function Xe(e){try{var t="",n=null;do t+=pt(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var Le=Object.prototype.hasOwnProperty,Be=o.unstable_scheduleCallback,$e=o.unstable_cancelCallback,kt=o.unstable_shouldYield,Lr=o.unstable_requestPaint,$t=o.unstable_now,Cn=o.unstable_getCurrentPriorityLevel,Va=o.unstable_ImmediatePriority,Ha=o.unstable_UserBlockingPriority,We=o.unstable_NormalPriority,Bo=o.unstable_LowPriority,No=o.unstable_IdlePriority,Qa=o.log,Ii=o.unstable_setDisableYieldValue,dn=null,Ot=null;function Zr(e){if(typeof Qa=="function"&&Ii(e),Ot&&typeof Ot.setStrictMode=="function")try{Ot.setStrictMode(dn,e)}catch{}}var Zt=Math.clz32?Math.clz32:Us,$s=Math.log,_o=Math.LN2;function Us(e){return e>>>=0,e===0?32:31-($s(e)/_o|0)|0}var oa=256,la=262144,Fn=4194304;function fn(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function Sn(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var u=0,c=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var m=a&134217727;return m!==0?(a=m&~c,a!==0?u=fn(a):(p&=m,p!==0?u=fn(p):n||(n=m&~e,n!==0&&(u=fn(n))))):(m=a&~c,m!==0?u=fn(m):p!==0?u=fn(p):n||(n=a&~e,n!==0&&(u=fn(n)))),u===0?0:t!==0&&t!==u&&(t&c)===0&&(c=u&-u,n=t&-t,c>=n||c===32&&(n&4194048)!==0)?t:u}function Dn(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function jo(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function zt(){var e=Fn;return Fn<<=1,(Fn&62914560)===0&&(Fn=4194304),e}function ze(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function en(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function zl(e,t,n,a,u,c){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var m=e.entanglements,x=e.expirationTimes,j=e.hiddenUpdates;for(n=p&~n;0<n;){var U=31-Zt(n),K=1<<U;m[U]=0,x[U]=-1;var z=j[U];if(z!==null)for(j[U]=null,U=0;U<z.length;U++){var L=z[U];L!==null&&(L.lane&=-536870913)}n&=~K}a!==0&&Sr(e,a,0),c!==0&&u===0&&e.tag!==0&&(e.suspendedLanes|=c&~(p&~t))}function Sr(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-Zt(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function Pl(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-Zt(n),u=1<<a;u&t|e[a]&t&&(e[a]|=t),n&=~u}}function An(e,t){var n=t&-t;return n=(n&42)!==0?1:Bn(n),(n&(e.suspendedLanes|t))!==0?0:n}function Bn(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Dt(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function pn(){var e=I.p;return e!==0?e:(e=window.event,e===void 0?32:ug(e.type))}function Ka(e,t){var n=I.p;try{return I.p=e,t()}finally{I.p=n}}var Ut=Math.random().toString(36).slice(2),At="__reactFiber$"+Ut,wt="__reactProps$"+Ut,pr="__reactContainer$"+Ut,hn="__reactEvents$"+Ut,tn="__reactListeners$"+Ut,ia="__reactHandles$"+Ut,Mi="__reactResources$"+Ut,mn="__reactMarker$"+Ut;function gn(e){delete e[At],delete e[wt],delete e[hn],delete e[tn],delete e[ia]}function Nn(e){var t=e[At];if(t)return t;for(var n=e.parentNode;n;){if(t=n[pr]||n[At]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=Hm(e);e!==null;){if(n=e[At])return n;e=Hm(e)}return t}e=n,n=e.parentNode}return null}function Dr(e){if(e=e[At]||e[pr]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function De(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(s(33))}function ua(e){var t=e[Mi];return t||(t=e[Mi]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function xt(e){e[mn]=!0}var sa=new Set,vn={};function Ir(e,t){gt(e,t),gt(e+"Capture",t)}function gt(e,t){for(vn[e]=t,e=0;e<t.length;e++)sa.add(t[e])}var Ar=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),$i={},Ja={};function er(e){return Le.call(Ja,e)?!0:Le.call($i,e)?!1:Ar.test(e)?Ja[e]=!0:($i[e]=!0,!1)}function Mr(e,t,n){if(er(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function Xa(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function rn(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function hr(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function Ui(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function qi(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var u=a.get,c=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return u.call(this)},set:function(p){n=""+p,c.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function _n(e){if(!e._valueTracker){var t=Ui(e)?"checked":"value";e._valueTracker=qi(e,t,""+e[t])}}function ca(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=Ui(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function qt(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var Tl=/[\n"\\]/g;function mr(e){return e.replace(Tl,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function $r(e,t,n,a,u,c,p,m){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+hr(t)):e.value!==""+hr(t)&&(e.value=""+hr(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?Ro(e,p,hr(t)):n!=null?Ro(e,p,hr(n)):a!=null&&e.removeAttribute("value"),u==null&&c!=null&&(e.defaultChecked=!!c),u!=null&&(e.checked=u&&typeof u!="function"&&typeof u!="symbol"),m!=null&&typeof m!="function"&&typeof m!="symbol"&&typeof m!="boolean"?e.name=""+hr(m):e.removeAttribute("name")}function jn(e,t,n,a,u,c,p,m){if(c!=null&&typeof c!="function"&&typeof c!="symbol"&&typeof c!="boolean"&&(e.type=c),t!=null||n!=null){if(!(c!=="submit"&&c!=="reset"||t!=null)){_n(e);return}n=n!=null?""+hr(n):"",t=t!=null?""+hr(t):n,m||t===e.value||(e.value=t),e.defaultValue=t}a=a??u,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=m?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),_n(e)}function Ro(e,t,n){t==="number"&&qt(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function Ur(e,t,n,a){if(e=e.options,t){t={};for(var u=0;u<n.length;u++)t["$"+n[u]]=!0;for(n=0;n<e.length;n++)u=t.hasOwnProperty("$"+e[n].value),e[n].selected!==u&&(e[n].selected=u),u&&a&&(e[n].defaultSelected=!0)}else{for(n=""+hr(n),t=null,u=0;u<e.length;u++){if(e[u].value===n){e[u].selected=!0,a&&(e[u].defaultSelected=!0);return}t!==null||e[u].disabled||(t=e[u])}t!==null&&(t.selected=!0)}}function Wi(e,t,n){if(t!=null&&(t=""+hr(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+hr(n):""}function Oo(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(s(92));if(Q(a)){if(1<a.length)throw Error(s(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=hr(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),_n(e)}function gr(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var Vi=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Hi(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||Vi.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function Qi(e,t,n){if(t!=null&&typeof t!="object")throw Error(s(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var u in t)a=t[u],t.hasOwnProperty(u)&&n[u]!==a&&Hi(e,u,a)}else for(var c in t)t.hasOwnProperty(c)&&Hi(e,c,t[c])}function zo(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var qs=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),Ws=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function Po(e){return Ws.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function nn(){}var Ga=null;function To(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var da=null,fa=null;function Et(e){var t=Dr(e);if(t&&(e=t.stateNode)){var n=e[wt]||null;e:switch(e=t.stateNode,t.type){case"input":if($r(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+mr(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var u=a[wt]||null;if(!u)throw Error(s(90));$r(a,u.value,u.defaultValue,u.defaultValue,u.checked,u.defaultChecked,u.type,u.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&ca(a)}break e;case"textarea":Wi(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&Ur(e,!!n.multiple,t,!1)}}}var Lo=!1;function Ll(e,t,n){if(Lo)return e(t,n);Lo=!0;try{var a=e(t);return a}finally{if(Lo=!1,(da!==null||fa!==null)&&(Nu(),da&&(t=da,e=fa,fa=da=null,Et(t),e)))for(t=0;t<e.length;t++)Et(e[t])}}function Ya(e,t){var n=e.stateNode;if(n===null)return null;var a=n[wt]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(s(231,t,typeof n));return n}var lr=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Rn=!1;if(lr)try{On={},Object.defineProperty(On,"passive",{get:function(){Rn=!0}}),window.addEventListener("test",On,On),window.removeEventListener("test",On,On)}catch{Rn=!1}var On,an=null,Io=null,Za=null;function Il(){if(Za)return Za;var e,t=Io,n=t.length,a,u="value"in an?an.value:an.textContent,c=u.length;for(e=0;e<n&&t[e]===u[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===u[c-a];a++);return Za=u.slice(e,1<a?1-a:void 0)}function eo(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function E(){return!0}function W(){return!1}function G(e){function t(n,a,u,c,p){this._reactName=n,this._targetInst=u,this.type=a,this.nativeEvent=c,this.target=p,this.currentTarget=null;for(var m in e)e.hasOwnProperty(m)&&(n=e[m],this[m]=n?n(c):c[m]);return this.isDefaultPrevented=(c.defaultPrevented!=null?c.defaultPrevented:c.returnValue===!1)?E:W,this.isPropagationStopped=W,this}return k(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=E)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=E)},persist:function(){},isPersistent:E}),t}var ee={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},se=G(ee),ce=k({},ee,{view:0,detail:0}),it=G(ce),Pt,Vt,Ht,pa=k({},ce,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Hs,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Ht&&(Ht&&e.type==="mousemove"?(Pt=e.screenX-Ht.screenX,Vt=e.screenY-Ht.screenY):Vt=Pt=0,Ht=e),Pt)},movementY:function(e){return"movementY"in e?e.movementY:Vt}}),Mf=G(pa),gb=k({},pa,{dataTransfer:0}),vb=G(gb),bb=k({},ce,{relatedTarget:0}),Vs=G(bb),yb=k({},ee,{animationName:0,elapsedTime:0,pseudoElement:0}),kb=G(yb),wb=k({},ee,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),xb=G(wb),Eb=k({},ee,{data:0}),$f=G(Eb),Cb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},Fb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Sb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Db(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Sb[e])?!!t[e]:!1}function Hs(){return Db}var Ab=k({},ce,{key:function(e){if(e.key){var t=Cb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=eo(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?Fb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Hs,charCode:function(e){return e.type==="keypress"?eo(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?eo(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Bb=G(Ab),Nb=k({},pa,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Uf=G(Nb),_b=k({},ce,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Hs}),jb=G(_b),Rb=k({},ee,{propertyName:0,elapsedTime:0,pseudoElement:0}),Ob=G(Rb),zb=k({},pa,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),Pb=G(zb),Tb=k({},ee,{newState:0,oldState:0}),Lb=G(Tb),Ib=[9,13,27,32],Qs=lr&&"CompositionEvent"in window,Ml=null;lr&&"documentMode"in document&&(Ml=document.documentMode);var Mb=lr&&"TextEvent"in window&&!Ml,qf=lr&&(!Qs||Ml&&8<Ml&&11>=Ml),Wf=" ",Vf=!1;function Hf(e,t){switch(e){case"keyup":return Ib.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Qf(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var Mo=!1;function $b(e,t){switch(e){case"compositionend":return Qf(t);case"keypress":return t.which!==32?null:(Vf=!0,Wf);case"textInput":return e=t.data,e===Wf&&Vf?null:e;default:return null}}function Ub(e,t){if(Mo)return e==="compositionend"||!Qs&&Hf(e,t)?(e=Il(),Za=Io=an=null,Mo=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return qf&&t.locale!=="ko"?null:t.data;default:return null}}var qb={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function Kf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!qb[e.type]:t==="textarea"}function Jf(e,t,n,a){da?fa?fa.push(a):fa=[a]:da=a,t=Iu(t,"onChange"),0<t.length&&(n=new se("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var $l=null,Ul=null;function Wb(e){jm(e,0)}function Ki(e){var t=De(e);if(ca(t))return e}function Xf(e,t){if(e==="change")return t}var Gf=!1;lr&&(lr?(Ji="oninput"in document,Ji||(Js=document.createElement("div"),Js.setAttribute("oninput","return;"),Ji=typeof Js.oninput=="function"),Ks=Ji):Ks=!1,Gf=Ks&&(!document.documentMode||9<document.documentMode));var Ks,Ji,Js;function Yf(){$l&&($l.detachEvent("onpropertychange",Zf),Ul=$l=null)}function Zf(e){if(e.propertyName==="value"&&Ki(Ul)){var t=[];Jf(t,Ul,e,To(e)),Ll(Wb,t)}}function Vb(e,t,n){e==="focusin"?(Yf(),$l=t,Ul=n,$l.attachEvent("onpropertychange",Zf)):e==="focusout"&&Yf()}function Hb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ki(Ul)}function Qb(e,t){if(e==="click")return Ki(t)}function Kb(e,t){if(e==="input"||e==="change")return Ki(t)}function Jb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var Br=typeof Object.is=="function"?Object.is:Jb;function ql(e,t){if(Br(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var u=n[a];if(!Le.call(t,u)||!Br(e[u],t[u]))return!1}return!0}function ep(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function tp(e,t){var n=ep(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=ep(n)}}function rp(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?rp(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function np(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=qt(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=qt(e.document)}return t}function Xs(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Xb=lr&&"documentMode"in document&&11>=document.documentMode,$o=null,Gs=null,Wl=null,Ys=!1;function ap(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;Ys||$o==null||$o!==qt(a)||(a=$o,"selectionStart"in a&&Xs(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),Wl&&ql(Wl,a)||(Wl=a,a=Iu(Gs,"onSelect"),0<a.length&&(t=new se("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=$o)))}function to(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var Uo={animationend:to("Animation","AnimationEnd"),animationiteration:to("Animation","AnimationIteration"),animationstart:to("Animation","AnimationStart"),transitionrun:to("Transition","TransitionRun"),transitionstart:to("Transition","TransitionStart"),transitioncancel:to("Transition","TransitionCancel"),transitionend:to("Transition","TransitionEnd")},Zs={},op={};lr&&(op=document.createElement("div").style,"AnimationEvent"in window||(delete Uo.animationend.animation,delete Uo.animationiteration.animation,delete Uo.animationstart.animation),"TransitionEvent"in window||delete Uo.transitionend.transition);function ro(e){if(Zs[e])return Zs[e];if(!Uo[e])return e;var t=Uo[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in op)return Zs[e]=t[n];return e}var lp=ro("animationend"),ip=ro("animationiteration"),up=ro("animationstart"),Gb=ro("transitionrun"),Yb=ro("transitionstart"),Zb=ro("transitioncancel"),sp=ro("transitionend"),cp=new Map,ec="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");ec.push("scrollEnd");function on(e,t){cp.set(e,t),Ir(t,[e])}var Xi=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},qr=[],qo=0,tc=0;function Gi(){for(var e=qo,t=tc=qo=0;t<e;){var n=qr[t];qr[t++]=null;var a=qr[t];qr[t++]=null;var u=qr[t];qr[t++]=null;var c=qr[t];if(qr[t++]=null,a!==null&&u!==null){var p=a.pending;p===null?u.next=u:(u.next=p.next,p.next=u),a.pending=u}c!==0&&dp(n,u,c)}}function Yi(e,t,n,a){qr[qo++]=e,qr[qo++]=t,qr[qo++]=n,qr[qo++]=a,tc|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function rc(e,t,n,a){return Yi(e,t,n,a),Zi(e)}function no(e,t){return Yi(e,null,null,t),Zi(e)}function dp(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var u=!1,c=e.return;c!==null;)c.childLanes|=n,a=c.alternate,a!==null&&(a.childLanes|=n),c.tag===22&&(e=c.stateNode,e===null||e._visibility&1||(u=!0)),e=c,c=c.return;return e.tag===3?(c=e.stateNode,u&&t!==null&&(u=31-Zt(n),e=c.hiddenUpdates,a=e[u],a===null?e[u]=[t]:a.push(t),t.lane=n|536870912),c):null}function Zi(e){if(50<fi)throw fi=0,dd=null,Error(s(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var Wo={};function ey(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function Nr(e,t,n,a){return new ey(e,t,n,a)}function nc(e){return e=e.prototype,!(!e||!e.isReactComponent)}function zn(e,t){var n=e.alternate;return n===null?(n=Nr(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function fp(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function eu(e,t,n,a,u,c){var p=0;if(a=e,typeof e=="function")nc(e)&&(p=1);else if(typeof e=="string")p=nk(e,n,Z.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case Oe:return e=Nr(31,n,t,u),e.elementType=Oe,e.lanes=c,e;case M:return ao(n.children,u,c,t);case A:p=8,u|=24;break;case R:return e=Nr(12,n,t,u|2),e.elementType=R,e.lanes=c,e;case ue:return e=Nr(13,n,t,u),e.elementType=ue,e.lanes=c,e;case re:return e=Nr(19,n,t,u),e.elementType=re,e.lanes=c,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case $:p=10;break e;case H:p=9;break e;case F:p=11;break e;case J:p=14;break e;case Ce:p=16,a=null;break e}p=29,n=Error(s(130,e===null?"null":typeof e,"")),a=null}return t=Nr(p,n,t,u),t.elementType=e,t.type=a,t.lanes=c,t}function ao(e,t,n,a){return e=Nr(7,e,a,t),e.lanes=n,e}function ac(e,t,n){return e=Nr(6,e,null,t),e.lanes=n,e}function pp(e){var t=Nr(18,null,null,0);return t.stateNode=e,t}function oc(e,t,n){return t=Nr(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var hp=new WeakMap;function Wr(e,t){if(typeof e=="object"&&e!==null){var n=hp.get(e);return n!==void 0?n:(t={value:e,source:t,stack:Xe(t)},hp.set(e,t),t)}return{value:e,source:t,stack:Xe(t)}}var Vo=[],Ho=0,tu=null,Vl=0,Vr=[],Hr=0,ha=null,bn=1,yn="";function Pn(e,t){Vo[Ho++]=Vl,Vo[Ho++]=tu,tu=e,Vl=t}function mp(e,t,n){Vr[Hr++]=bn,Vr[Hr++]=yn,Vr[Hr++]=ha,ha=e;var a=bn;e=yn;var u=32-Zt(a)-1;a&=~(1<<u),n+=1;var c=32-Zt(t)+u;if(30<c){var p=u-u%5;c=(a&(1<<p)-1).toString(32),a>>=p,u-=p,bn=1<<32-Zt(t)+u|n<<u|a,yn=c+e}else bn=1<<c|n<<u|a,yn=e}function lc(e){e.return!==null&&(Pn(e,1),mp(e,1,0))}function ic(e){for(;e===tu;)tu=Vo[--Ho],Vo[Ho]=null,Vl=Vo[--Ho],Vo[Ho]=null;for(;e===ha;)ha=Vr[--Hr],Vr[Hr]=null,yn=Vr[--Hr],Vr[Hr]=null,bn=Vr[--Hr],Vr[Hr]=null}function gp(e,t){Vr[Hr++]=bn,Vr[Hr++]=yn,Vr[Hr++]=ha,bn=t.id,yn=t.overflow,ha=e}var Qt=null,ut=null,Ve=!1,ma=null,Qr=!1,uc=Error(s(519));function ga(e){var t=Error(s(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw Hl(Wr(t,e)),uc}function vp(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[At]=e,t[wt]=a,n){case"dialog":Me("cancel",t),Me("close",t);break;case"iframe":case"object":case"embed":Me("load",t);break;case"video":case"audio":for(n=0;n<hi.length;n++)Me(hi[n],t);break;case"source":Me("error",t);break;case"img":case"image":case"link":Me("error",t),Me("load",t);break;case"details":Me("toggle",t);break;case"input":Me("invalid",t),jn(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":Me("invalid",t);break;case"textarea":Me("invalid",t),Oo(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||Pm(t.textContent,n)?(a.popover!=null&&(Me("beforetoggle",t),Me("toggle",t)),a.onScroll!=null&&Me("scroll",t),a.onScrollEnd!=null&&Me("scrollend",t),a.onClick!=null&&(t.onclick=nn),t=!0):t=!1,t||ga(e,!0)}function bp(e){for(Qt=e.return;Qt;)switch(Qt.tag){case 5:case 31:case 13:Qr=!1;return;case 27:case 3:Qr=!0;return;default:Qt=Qt.return}}function Qo(e){if(e!==Qt)return!1;if(!Ve)return bp(e),Ve=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||Cd(e.type,e.memoizedProps)),n=!n),n&&ut&&ga(e),bp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(s(317));ut=Vm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(s(317));ut=Vm(e)}else t===27?(t=ut,Na(e.type)?(e=Bd,Bd=null,ut=e):ut=t):ut=Qt?Kr(e.stateNode.nextSibling):null;return!0}function oo(){ut=Qt=null,Ve=!1}function sc(){var e=ma;return e!==null&&(kr===null?kr=e:kr.push.apply(kr,e),ma=null),e}function Hl(e){ma===null?ma=[e]:ma.push(e)}var cc=w(null),lo=null,Tn=null;function va(e,t,n){X(cc,t._currentValue),t._currentValue=n}function Ln(e){e._currentValue=cc.current,T(cc)}function dc(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function fc(e,t,n,a){var u=e.child;for(u!==null&&(u.return=e);u!==null;){var c=u.dependencies;if(c!==null){var p=u.child;c=c.firstContext;e:for(;c!==null;){var m=c;c=u;for(var x=0;x<t.length;x++)if(m.context===t[x]){c.lanes|=n,m=c.alternate,m!==null&&(m.lanes|=n),dc(c.return,n,e),a||(p=null);break e}c=m.next}}else if(u.tag===18){if(p=u.return,p===null)throw Error(s(341));p.lanes|=n,c=p.alternate,c!==null&&(c.lanes|=n),dc(p,n,e),p=null}else p=u.child;if(p!==null)p.return=u;else for(p=u;p!==null;){if(p===e){p=null;break}if(u=p.sibling,u!==null){u.return=p.return,p=u;break}p=p.return}u=p}}function Ko(e,t,n,a){e=null;for(var u=t,c=!1;u!==null;){if(!c){if((u.flags&524288)!==0)c=!0;else if((u.flags&262144)!==0)break}if(u.tag===10){var p=u.alternate;if(p===null)throw Error(s(387));if(p=p.memoizedProps,p!==null){var m=u.type;Br(u.pendingProps.value,p.value)||(e!==null?e.push(m):e=[m])}}else if(u===xe.current){if(p=u.alternate,p===null)throw Error(s(387));p.memoizedState.memoizedState!==u.memoizedState.memoizedState&&(e!==null?e.push(yi):e=[yi])}u=u.return}e!==null&&fc(t,e,n,a),t.flags|=262144}function ru(e){for(e=e.firstContext;e!==null;){if(!Br(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function io(e){lo=e,Tn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function Kt(e){return yp(lo,e)}function nu(e,t){return lo===null&&io(e),yp(e,t)}function yp(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},Tn===null){if(e===null)throw Error(s(308));Tn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else Tn=Tn.next=t;return n}var ty=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},ry=o.unstable_scheduleCallback,ny=o.unstable_NormalPriority,Bt={$$typeof:$,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function pc(){return{controller:new ty,data:new Map,refCount:0}}function Ql(e){e.refCount--,e.refCount===0&&ry(ny,function(){e.controller.abort()})}var Kl=null,hc=0,Jo=0,Xo=null;function ay(e,t){if(Kl===null){var n=Kl=[];hc=0,Jo=vd(),Xo={status:"pending",value:void 0,then:function(a){n.push(a)}}}return hc++,t.then(kp,kp),t}function kp(){if(--hc===0&&Kl!==null){Xo!==null&&(Xo.status="fulfilled");var e=Kl;Kl=null,Jo=0,Xo=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function oy(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(u){n.push(u)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var u=0;u<n.length;u++)(0,n[u])(t)},function(u){for(a.status="rejected",a.reason=u,u=0;u<n.length;u++)(0,n[u])(void 0)}),a}var wp=q.S;q.S=function(e,t){am=$t(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ay(e,t),wp!==null&&wp(e,t)};var uo=w(null);function mc(){var e=uo.current;return e!==null?e:lt.pooledCache}function au(e,t){t===null?X(uo,uo.current):X(uo,t.pool)}function xp(){var e=mc();return e===null?null:{parent:Bt._currentValue,pool:e}}var Go=Error(s(460)),gc=Error(s(474)),ou=Error(s(542)),lu={then:function(){}};function Ep(e){return e=e.status,e==="fulfilled"||e==="rejected"}function Cp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(nn,nn),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Sp(e),e;default:if(typeof t.status=="string")t.then(nn,nn);else{if(e=lt,e!==null&&100<e.shellSuspendCounter)throw Error(s(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var u=t;u.status="fulfilled",u.value=a}},function(a){if(t.status==="pending"){var u=t;u.status="rejected",u.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,Sp(e),e}throw co=t,Go}}function so(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(co=n,Go):n}}var co=null;function Fp(){if(co===null)throw Error(s(459));var e=co;return co=null,e}function Sp(e){if(e===Go||e===ou)throw Error(s(483))}var Yo=null,Jl=0;function iu(e){var t=Jl;return Jl+=1,Yo===null&&(Yo=[]),Cp(Yo,e,t)}function Xl(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function uu(e,t){throw t.$$typeof===N?Error(s(525)):(e=Object.prototype.toString.call(t),Error(s(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function Dp(e){function t(B,S){if(e){var _=B.deletions;_===null?(B.deletions=[S],B.flags|=16):_.push(S)}}function n(B,S){if(!e)return null;for(;S!==null;)t(B,S),S=S.sibling;return null}function a(B){for(var S=new Map;B!==null;)B.key!==null?S.set(B.key,B):S.set(B.index,B),B=B.sibling;return S}function u(B,S){return B=zn(B,S),B.index=0,B.sibling=null,B}function c(B,S,_){return B.index=_,e?(_=B.alternate,_!==null?(_=_.index,_<S?(B.flags|=67108866,S):_):(B.flags|=67108866,S)):(B.flags|=1048576,S)}function p(B){return e&&B.alternate===null&&(B.flags|=67108866),B}function m(B,S,_,V){return S===null||S.tag!==6?(S=ac(_,B.mode,V),S.return=B,S):(S=u(S,_),S.return=B,S)}function x(B,S,_,V){var ye=_.type;return ye===M?U(B,S,_.props.children,V,_.key):S!==null&&(S.elementType===ye||typeof ye=="object"&&ye!==null&&ye.$$typeof===Ce&&so(ye)===S.type)?(S=u(S,_.props),Xl(S,_),S.return=B,S):(S=eu(_.type,_.key,_.props,null,B.mode,V),Xl(S,_),S.return=B,S)}function j(B,S,_,V){return S===null||S.tag!==4||S.stateNode.containerInfo!==_.containerInfo||S.stateNode.implementation!==_.implementation?(S=oc(_,B.mode,V),S.return=B,S):(S=u(S,_.children||[]),S.return=B,S)}function U(B,S,_,V,ye){return S===null||S.tag!==7?(S=ao(_,B.mode,V,ye),S.return=B,S):(S=u(S,_),S.return=B,S)}function K(B,S,_){if(typeof S=="string"&&S!==""||typeof S=="number"||typeof S=="bigint")return S=ac(""+S,B.mode,_),S.return=B,S;if(typeof S=="object"&&S!==null){switch(S.$$typeof){case O:return _=eu(S.type,S.key,S.props,null,B.mode,_),Xl(_,S),_.return=B,_;case C:return S=oc(S,B.mode,_),S.return=B,S;case Ce:return S=so(S),K(B,S,_)}if(Q(S)||Y(S))return S=ao(S,B.mode,_,null),S.return=B,S;if(typeof S.then=="function")return K(B,iu(S),_);if(S.$$typeof===$)return K(B,nu(B,S),_);uu(B,S)}return null}function z(B,S,_,V){var ye=S!==null?S.key:null;if(typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint")return ye!==null?null:m(B,S,""+_,V);if(typeof _=="object"&&_!==null){switch(_.$$typeof){case O:return _.key===ye?x(B,S,_,V):null;case C:return _.key===ye?j(B,S,_,V):null;case Ce:return _=so(_),z(B,S,_,V)}if(Q(_)||Y(_))return ye!==null?null:U(B,S,_,V,null);if(typeof _.then=="function")return z(B,S,iu(_),V);if(_.$$typeof===$)return z(B,S,nu(B,_),V);uu(B,_)}return null}function L(B,S,_,V,ye){if(typeof V=="string"&&V!==""||typeof V=="number"||typeof V=="bigint")return B=B.get(_)||null,m(S,B,""+V,ye);if(typeof V=="object"&&V!==null){switch(V.$$typeof){case O:return B=B.get(V.key===null?_:V.key)||null,x(S,B,V,ye);case C:return B=B.get(V.key===null?_:V.key)||null,j(S,B,V,ye);case Ce:return V=so(V),L(B,S,_,V,ye)}if(Q(V)||Y(V))return B=B.get(_)||null,U(S,B,V,ye,null);if(typeof V.then=="function")return L(B,S,_,iu(V),ye);if(V.$$typeof===$)return L(B,S,_,nu(S,V),ye);uu(S,V)}return null}function fe(B,S,_,V){for(var ye=null,Ge=null,me=S,je=S=0,qe=null;me!==null&&je<_.length;je++){me.index>je?(qe=me,me=null):qe=me.sibling;var Ye=z(B,me,_[je],V);if(Ye===null){me===null&&(me=qe);break}e&&me&&Ye.alternate===null&&t(B,me),S=c(Ye,S,je),Ge===null?ye=Ye:Ge.sibling=Ye,Ge=Ye,me=qe}if(je===_.length)return n(B,me),Ve&&Pn(B,je),ye;if(me===null){for(;je<_.length;je++)me=K(B,_[je],V),me!==null&&(S=c(me,S,je),Ge===null?ye=me:Ge.sibling=me,Ge=me);return Ve&&Pn(B,je),ye}for(me=a(me);je<_.length;je++)qe=L(me,B,je,_[je],V),qe!==null&&(e&&qe.alternate!==null&&me.delete(qe.key===null?je:qe.key),S=c(qe,S,je),Ge===null?ye=qe:Ge.sibling=qe,Ge=qe);return e&&me.forEach(function(za){return t(B,za)}),Ve&&Pn(B,je),ye}function Se(B,S,_,V){if(_==null)throw Error(s(151));for(var ye=null,Ge=null,me=S,je=S=0,qe=null,Ye=_.next();me!==null&&!Ye.done;je++,Ye=_.next()){me.index>je?(qe=me,me=null):qe=me.sibling;var za=z(B,me,Ye.value,V);if(za===null){me===null&&(me=qe);break}e&&me&&za.alternate===null&&t(B,me),S=c(za,S,je),Ge===null?ye=za:Ge.sibling=za,Ge=za,me=qe}if(Ye.done)return n(B,me),Ve&&Pn(B,je),ye;if(me===null){for(;!Ye.done;je++,Ye=_.next())Ye=K(B,Ye.value,V),Ye!==null&&(S=c(Ye,S,je),Ge===null?ye=Ye:Ge.sibling=Ye,Ge=Ye);return Ve&&Pn(B,je),ye}for(me=a(me);!Ye.done;je++,Ye=_.next())Ye=L(me,B,je,Ye.value,V),Ye!==null&&(e&&Ye.alternate!==null&&me.delete(Ye.key===null?je:Ye.key),S=c(Ye,S,je),Ge===null?ye=Ye:Ge.sibling=Ye,Ge=Ye);return e&&me.forEach(function(hk){return t(B,hk)}),Ve&&Pn(B,je),ye}function at(B,S,_,V){if(typeof _=="object"&&_!==null&&_.type===M&&_.key===null&&(_=_.props.children),typeof _=="object"&&_!==null){switch(_.$$typeof){case O:e:{for(var ye=_.key;S!==null;){if(S.key===ye){if(ye=_.type,ye===M){if(S.tag===7){n(B,S.sibling),V=u(S,_.props.children),V.return=B,B=V;break e}}else if(S.elementType===ye||typeof ye=="object"&&ye!==null&&ye.$$typeof===Ce&&so(ye)===S.type){n(B,S.sibling),V=u(S,_.props),Xl(V,_),V.return=B,B=V;break e}n(B,S);break}else t(B,S);S=S.sibling}_.type===M?(V=ao(_.props.children,B.mode,V,_.key),V.return=B,B=V):(V=eu(_.type,_.key,_.props,null,B.mode,V),Xl(V,_),V.return=B,B=V)}return p(B);case C:e:{for(ye=_.key;S!==null;){if(S.key===ye)if(S.tag===4&&S.stateNode.containerInfo===_.containerInfo&&S.stateNode.implementation===_.implementation){n(B,S.sibling),V=u(S,_.children||[]),V.return=B,B=V;break e}else{n(B,S);break}else t(B,S);S=S.sibling}V=oc(_,B.mode,V),V.return=B,B=V}return p(B);case Ce:return _=so(_),at(B,S,_,V)}if(Q(_))return fe(B,S,_,V);if(Y(_)){if(ye=Y(_),typeof ye!="function")throw Error(s(150));return _=ye.call(_),Se(B,S,_,V)}if(typeof _.then=="function")return at(B,S,iu(_),V);if(_.$$typeof===$)return at(B,S,nu(B,_),V);uu(B,_)}return typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint"?(_=""+_,S!==null&&S.tag===6?(n(B,S.sibling),V=u(S,_),V.return=B,B=V):(n(B,S),V=ac(_,B.mode,V),V.return=B,B=V),p(B)):n(B,S)}return function(B,S,_,V){try{Jl=0;var ye=at(B,S,_,V);return Yo=null,ye}catch(me){if(me===Go||me===ou)throw me;var Ge=Nr(29,me,null,B.mode);return Ge.lanes=V,Ge.return=B,Ge}finally{}}}var fo=Dp(!0),Ap=Dp(!1),ba=!1;function vc(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function bc(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function ya(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function ka(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(Ze&2)!==0){var u=a.pending;return u===null?t.next=t:(t.next=u.next,u.next=t),a.pending=t,t=Zi(e),dp(e,null,n),t}return Yi(e,a,t,n),Zi(e)}function Gl(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,Pl(e,n)}}function yc(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var u=null,c=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};c===null?u=c=p:c=c.next=p,n=n.next}while(n!==null);c===null?u=c=t:c=c.next=t}else u=c=t;n={baseState:a.baseState,firstBaseUpdate:u,lastBaseUpdate:c,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var kc=!1;function Yl(){if(kc){var e=Xo;if(e!==null)throw e}}function Zl(e,t,n,a){kc=!1;var u=e.updateQueue;ba=!1;var c=u.firstBaseUpdate,p=u.lastBaseUpdate,m=u.shared.pending;if(m!==null){u.shared.pending=null;var x=m,j=x.next;x.next=null,p===null?c=j:p.next=j,p=x;var U=e.alternate;U!==null&&(U=U.updateQueue,m=U.lastBaseUpdate,m!==p&&(m===null?U.firstBaseUpdate=j:m.next=j,U.lastBaseUpdate=x))}if(c!==null){var K=u.baseState;p=0,U=j=x=null,m=c;do{var z=m.lane&-536870913,L=z!==m.lane;if(L?(Ue&z)===z:(a&z)===z){z!==0&&z===Jo&&(kc=!0),U!==null&&(U=U.next={lane:0,tag:m.tag,payload:m.payload,callback:null,next:null});e:{var fe=e,Se=m;z=t;var at=n;switch(Se.tag){case 1:if(fe=Se.payload,typeof fe=="function"){K=fe.call(at,K,z);break e}K=fe;break e;case 3:fe.flags=fe.flags&-65537|128;case 0:if(fe=Se.payload,z=typeof fe=="function"?fe.call(at,K,z):fe,z==null)break e;K=k({},K,z);break e;case 2:ba=!0}}z=m.callback,z!==null&&(e.flags|=64,L&&(e.flags|=8192),L=u.callbacks,L===null?u.callbacks=[z]:L.push(z))}else L={lane:z,tag:m.tag,payload:m.payload,callback:m.callback,next:null},U===null?(j=U=L,x=K):U=U.next=L,p|=z;if(m=m.next,m===null){if(m=u.shared.pending,m===null)break;L=m,m=L.next,L.next=null,u.lastBaseUpdate=L,u.shared.pending=null}}while(!0);U===null&&(x=K),u.baseState=x,u.firstBaseUpdate=j,u.lastBaseUpdate=U,c===null&&(u.shared.lanes=0),Fa|=p,e.lanes=p,e.memoizedState=K}}function Bp(e,t){if(typeof e!="function")throw Error(s(191,e));e.call(t)}function Np(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)Bp(n[e],t)}var Zo=w(null),su=w(0);function _p(e,t){e=Qn,X(su,e),X(Zo,t),Qn=e|t.baseLanes}function wc(){X(su,Qn),X(Zo,Zo.current)}function xc(){Qn=su.current,T(Zo),T(su)}var _r=w(null),ln=null;function wa(e){var t=e.alternate;X(Ct,Ct.current&1),X(_r,e),ln===null&&(t===null||Zo.current!==null||t.memoizedState!==null)&&(ln=e)}function Ec(e){X(Ct,Ct.current),X(_r,e),ln===null&&(ln=e)}function jp(e){e.tag===22?(X(Ct,Ct.current),X(_r,e),ln===null&&(ln=e)):xa()}function xa(){X(Ct,Ct.current),X(_r,_r.current)}function jr(e){T(_r),ln===e&&(ln=null),T(Ct)}var Ct=w(0);function cu(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||Dd(n)||Ad(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var In=0,Ne=null,rt=null,Nt=null,du=!1,el=!1,po=!1,fu=0,ei=0,tl=null,ly=0;function bt(){throw Error(s(321))}function Cc(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!Br(e[n],t[n]))return!1;return!0}function Fc(e,t,n,a,u,c){return In=c,Ne=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,q.H=e===null||e.memoizedState===null?mh:Mc,po=!1,c=n(a,u),po=!1,el&&(c=Op(t,n,a,u)),Rp(e),c}function Rp(e){q.H=ni;var t=rt!==null&&rt.next!==null;if(In=0,Nt=rt=Ne=null,du=!1,ei=0,tl=null,t)throw Error(s(300));e===null||_t||(e=e.dependencies,e!==null&&ru(e)&&(_t=!0))}function Op(e,t,n,a){Ne=e;var u=0;do{if(el&&(tl=null),ei=0,el=!1,25<=u)throw Error(s(301));if(u+=1,Nt=rt=null,e.updateQueue!=null){var c=e.updateQueue;c.lastEffect=null,c.events=null,c.stores=null,c.memoCache!=null&&(c.memoCache.index=0)}q.H=gh,c=t(n,a)}while(el);return c}function iy(){var e=q.H,t=e.useState()[0];return t=typeof t.then=="function"?ti(t):t,e=e.useState()[0],(rt!==null?rt.memoizedState:null)!==e&&(Ne.flags|=1024),t}function Sc(){var e=fu!==0;return fu=0,e}function Dc(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function Ac(e){if(du){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}du=!1}In=0,Nt=rt=Ne=null,el=!1,ei=fu=0,tl=null}function ir(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return Nt===null?Ne.memoizedState=Nt=e:Nt=Nt.next=e,Nt}function Ft(){if(rt===null){var e=Ne.alternate;e=e!==null?e.memoizedState:null}else e=rt.next;var t=Nt===null?Ne.memoizedState:Nt.next;if(t!==null)Nt=t,rt=e;else{if(e===null)throw Ne.alternate===null?Error(s(467)):Error(s(310));rt=e,e={memoizedState:rt.memoizedState,baseState:rt.baseState,baseQueue:rt.baseQueue,queue:rt.queue,next:null},Nt===null?Ne.memoizedState=Nt=e:Nt=Nt.next=e}return Nt}function pu(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function ti(e){var t=ei;return ei+=1,tl===null&&(tl=[]),e=Cp(tl,e,t),t=Ne,(Nt===null?t.memoizedState:Nt.next)===null&&(t=t.alternate,q.H=t===null||t.memoizedState===null?mh:Mc),e}function hu(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return ti(e);if(e.$$typeof===$)return Kt(e)}throw Error(s(438,String(e)))}function Bc(e){var t=null,n=Ne.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=Ne.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(u){return u.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=pu(),Ne.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=ke;return t.index++,n}function Mn(e,t){return typeof t=="function"?t(e):t}function mu(e){var t=Ft();return Nc(t,rt,e)}function Nc(e,t,n){var a=e.queue;if(a===null)throw Error(s(311));a.lastRenderedReducer=n;var u=e.baseQueue,c=a.pending;if(c!==null){if(u!==null){var p=u.next;u.next=c.next,c.next=p}t.baseQueue=u=c,a.pending=null}if(c=e.baseState,u===null)e.memoizedState=c;else{t=u.next;var m=p=null,x=null,j=t,U=!1;do{var K=j.lane&-536870913;if(K!==j.lane?(Ue&K)===K:(In&K)===K){var z=j.revertLane;if(z===0)x!==null&&(x=x.next={lane:0,revertLane:0,gesture:null,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null}),K===Jo&&(U=!0);else if((In&z)===z){j=j.next,z===Jo&&(U=!0);continue}else K={lane:0,revertLane:j.revertLane,gesture:null,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null},x===null?(m=x=K,p=c):x=x.next=K,Ne.lanes|=z,Fa|=z;K=j.action,po&&n(c,K),c=j.hasEagerState?j.eagerState:n(c,K)}else z={lane:K,revertLane:j.revertLane,gesture:j.gesture,action:j.action,hasEagerState:j.hasEagerState,eagerState:j.eagerState,next:null},x===null?(m=x=z,p=c):x=x.next=z,Ne.lanes|=K,Fa|=K;j=j.next}while(j!==null&&j!==t);if(x===null?p=c:x.next=m,!Br(c,e.memoizedState)&&(_t=!0,U&&(n=Xo,n!==null)))throw n;e.memoizedState=c,e.baseState=p,e.baseQueue=x,a.lastRenderedState=c}return u===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function _c(e){var t=Ft(),n=t.queue;if(n===null)throw Error(s(311));n.lastRenderedReducer=e;var a=n.dispatch,u=n.pending,c=t.memoizedState;if(u!==null){n.pending=null;var p=u=u.next;do c=e(c,p.action),p=p.next;while(p!==u);Br(c,t.memoizedState)||(_t=!0),t.memoizedState=c,t.baseQueue===null&&(t.baseState=c),n.lastRenderedState=c}return[c,a]}function zp(e,t,n){var a=Ne,u=Ft(),c=Ve;if(c){if(n===void 0)throw Error(s(407));n=n()}else n=t();var p=!Br((rt||u).memoizedState,n);if(p&&(u.memoizedState=n,_t=!0),u=u.queue,Oc(Lp.bind(null,a,u,e),[e]),u.getSnapshot!==t||p||Nt!==null&&Nt.memoizedState.tag&1){if(a.flags|=2048,rl(9,{destroy:void 0},Tp.bind(null,a,u,n,t),null),lt===null)throw Error(s(349));c||(In&127)!==0||Pp(a,t,n)}return n}function Pp(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=Ne.updateQueue,t===null?(t=pu(),Ne.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Tp(e,t,n,a){t.value=n,t.getSnapshot=a,Ip(t)&&Mp(e)}function Lp(e,t,n){return n(function(){Ip(t)&&Mp(e)})}function Ip(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!Br(e,n)}catch{return!0}}function Mp(e){var t=no(e,2);t!==null&&wr(t,e,2)}function jc(e){var t=ir();if(typeof e=="function"){var n=e;if(e=n(),po){Zr(!0);try{n()}finally{Zr(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Mn,lastRenderedState:e},t}function $p(e,t,n,a){return e.baseState=n,Nc(e,rt,typeof a=="function"?a:Mn)}function uy(e,t,n,a,u){if(bu(e))throw Error(s(485));if(e=t.action,e!==null){var c={payload:u,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){c.listeners.push(p)}};q.T!==null?n(!0):c.isTransition=!1,a(c),n=t.pending,n===null?(c.next=t.pending=c,Up(t,c)):(c.next=n.next,t.pending=n.next=c)}}function Up(e,t){var n=t.action,a=t.payload,u=e.state;if(t.isTransition){var c=q.T,p={};q.T=p;try{var m=n(u,a),x=q.S;x!==null&&x(p,m),qp(e,t,m)}catch(j){Rc(e,t,j)}finally{c!==null&&p.types!==null&&(c.types=p.types),q.T=c}}else try{c=n(u,a),qp(e,t,c)}catch(j){Rc(e,t,j)}}function qp(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){Wp(e,t,a)},function(a){return Rc(e,t,a)}):Wp(e,t,n)}function Wp(e,t,n){t.status="fulfilled",t.value=n,Vp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,Up(e,n)))}function Rc(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Vp(t),t=t.next;while(t!==a)}e.action=null}function Vp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function Hp(e,t){return t}function Qp(e,t){if(Ve){var n=lt.formState;if(n!==null){e:{var a=Ne;if(Ve){if(ut){t:{for(var u=ut,c=Qr;u.nodeType!==8;){if(!c){u=null;break t}if(u=Kr(u.nextSibling),u===null){u=null;break t}}c=u.data,u=c==="F!"||c==="F"?u:null}if(u){ut=Kr(u.nextSibling),a=u.data==="F!";break e}}ga(a)}a=!1}a&&(t=n[0])}}return n=ir(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:Hp,lastRenderedState:t},n.queue=a,n=fh.bind(null,Ne,a),a.dispatch=n,a=jc(!1),c=Ic.bind(null,Ne,!1,a.queue),a=ir(),u={state:t,dispatch:null,action:e,pending:null},a.queue=u,n=uy.bind(null,Ne,u,c,n),u.dispatch=n,a.memoizedState=e,[t,n,!1]}function Kp(e){var t=Ft();return Jp(t,rt,e)}function Jp(e,t,n){if(t=Nc(e,t,Hp)[0],e=mu(Mn)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=ti(t)}catch(p){throw p===Go?ou:p}else a=t;t=Ft();var u=t.queue,c=u.dispatch;return n!==t.memoizedState&&(Ne.flags|=2048,rl(9,{destroy:void 0},sy.bind(null,u,n),null)),[a,c,e]}function sy(e,t){e.action=t}function Xp(e){var t=Ft(),n=rt;if(n!==null)return Jp(t,n,e);Ft(),t=t.memoizedState,n=Ft();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function rl(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=Ne.updateQueue,t===null&&(t=pu(),Ne.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function Gp(){return Ft().memoizedState}function gu(e,t,n,a){var u=ir();Ne.flags|=e,u.memoizedState=rl(1|t,{destroy:void 0},n,a===void 0?null:a)}function vu(e,t,n,a){var u=Ft();a=a===void 0?null:a;var c=u.memoizedState.inst;rt!==null&&a!==null&&Cc(a,rt.memoizedState.deps)?u.memoizedState=rl(t,c,n,a):(Ne.flags|=e,u.memoizedState=rl(1|t,c,n,a))}function Yp(e,t){gu(8390656,8,e,t)}function Oc(e,t){vu(2048,8,e,t)}function cy(e){Ne.flags|=4;var t=Ne.updateQueue;if(t===null)t=pu(),Ne.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function Zp(e){var t=Ft().memoizedState;return cy({ref:t,nextImpl:e}),function(){if((Ze&2)!==0)throw Error(s(440));return t.impl.apply(void 0,arguments)}}function eh(e,t){return vu(4,2,e,t)}function th(e,t){return vu(4,4,e,t)}function rh(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function nh(e,t,n){n=n!=null?n.concat([e]):null,vu(4,4,rh.bind(null,t,e),n)}function zc(){}function ah(e,t){var n=Ft();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&Cc(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function oh(e,t){var n=Ft();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&Cc(t,a[1]))return a[0];if(a=e(),po){Zr(!0);try{e()}finally{Zr(!1)}}return n.memoizedState=[a,t],a}function Pc(e,t,n){return n===void 0||(In&1073741824)!==0&&(Ue&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=lm(),Ne.lanes|=e,Fa|=e,n)}function lh(e,t,n,a){return Br(n,t)?n:Zo.current!==null?(e=Pc(e,n,a),Br(e,t)||(_t=!0),e):(In&42)===0||(In&1073741824)!==0&&(Ue&261930)===0?(_t=!0,e.memoizedState=n):(e=lm(),Ne.lanes|=e,Fa|=e,t)}function ih(e,t,n,a,u){var c=I.p;I.p=c!==0&&8>c?c:8;var p=q.T,m={};q.T=m,Ic(e,!1,t,n);try{var x=u(),j=q.S;if(j!==null&&j(m,x),x!==null&&typeof x=="object"&&typeof x.then=="function"){var U=oy(x,a);ri(e,t,U,zr(e))}else ri(e,t,a,zr(e))}catch(K){ri(e,t,{then:function(){},status:"rejected",reason:K},zr())}finally{I.p=c,p!==null&&m.types!==null&&(p.types=m.types),q.T=p}}function dy(){}function Tc(e,t,n,a){if(e.tag!==5)throw Error(s(476));var u=uh(e).queue;ih(e,u,t,ve,n===null?dy:function(){return sh(e),n(a)})}function uh(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:ve,baseState:ve,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Mn,lastRenderedState:ve},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:Mn,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function sh(e){var t=uh(e);t.next===null&&(t=e.alternate.memoizedState),ri(e,t.next.queue,{},zr())}function Lc(){return Kt(yi)}function ch(){return Ft().memoizedState}function dh(){return Ft().memoizedState}function fy(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=zr();e=ya(n);var a=ka(t,e,n);a!==null&&(wr(a,t,n),Gl(a,t,n)),t={cache:pc()},e.payload=t;return}t=t.return}}function py(e,t,n){var a=zr();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},bu(e)?ph(t,n):(n=rc(e,t,n,a),n!==null&&(wr(n,e,a),hh(n,t,a)))}function fh(e,t,n){var a=zr();ri(e,t,n,a)}function ri(e,t,n,a){var u={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(bu(e))ph(t,u);else{var c=e.alternate;if(e.lanes===0&&(c===null||c.lanes===0)&&(c=t.lastRenderedReducer,c!==null))try{var p=t.lastRenderedState,m=c(p,n);if(u.hasEagerState=!0,u.eagerState=m,Br(m,p))return Yi(e,t,u,0),lt===null&&Gi(),!1}catch{}finally{}if(n=rc(e,t,u,a),n!==null)return wr(n,e,a),hh(n,t,a),!0}return!1}function Ic(e,t,n,a){if(a={lane:2,revertLane:vd(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},bu(e)){if(t)throw Error(s(479))}else t=rc(e,n,a,2),t!==null&&wr(t,e,2)}function bu(e){var t=e.alternate;return e===Ne||t!==null&&t===Ne}function ph(e,t){el=du=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function hh(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,Pl(e,n)}}var ni={readContext:Kt,use:hu,useCallback:bt,useContext:bt,useEffect:bt,useImperativeHandle:bt,useLayoutEffect:bt,useInsertionEffect:bt,useMemo:bt,useReducer:bt,useRef:bt,useState:bt,useDebugValue:bt,useDeferredValue:bt,useTransition:bt,useSyncExternalStore:bt,useId:bt,useHostTransitionStatus:bt,useFormState:bt,useActionState:bt,useOptimistic:bt,useMemoCache:bt,useCacheRefresh:bt};ni.useEffectEvent=bt;var mh={readContext:Kt,use:hu,useCallback:function(e,t){return ir().memoizedState=[e,t===void 0?null:t],e},useContext:Kt,useEffect:Yp,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,gu(4194308,4,rh.bind(null,t,e),n)},useLayoutEffect:function(e,t){return gu(4194308,4,e,t)},useInsertionEffect:function(e,t){gu(4,2,e,t)},useMemo:function(e,t){var n=ir();t=t===void 0?null:t;var a=e();if(po){Zr(!0);try{e()}finally{Zr(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=ir();if(n!==void 0){var u=n(t);if(po){Zr(!0);try{n(t)}finally{Zr(!1)}}}else u=t;return a.memoizedState=a.baseState=u,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:u},a.queue=e,e=e.dispatch=py.bind(null,Ne,e),[a.memoizedState,e]},useRef:function(e){var t=ir();return e={current:e},t.memoizedState=e},useState:function(e){e=jc(e);var t=e.queue,n=fh.bind(null,Ne,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:zc,useDeferredValue:function(e,t){var n=ir();return Pc(n,e,t)},useTransition:function(){var e=jc(!1);return e=ih.bind(null,Ne,e.queue,!0,!1),ir().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=Ne,u=ir();if(Ve){if(n===void 0)throw Error(s(407));n=n()}else{if(n=t(),lt===null)throw Error(s(349));(Ue&127)!==0||Pp(a,t,n)}u.memoizedState=n;var c={value:n,getSnapshot:t};return u.queue=c,Yp(Lp.bind(null,a,c,e),[e]),a.flags|=2048,rl(9,{destroy:void 0},Tp.bind(null,a,c,n,t),null),n},useId:function(){var e=ir(),t=lt.identifierPrefix;if(Ve){var n=yn,a=bn;n=(a&~(1<<32-Zt(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=fu++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=ly++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:Lc,useFormState:Qp,useActionState:Qp,useOptimistic:function(e){var t=ir();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=Ic.bind(null,Ne,!0,n),n.dispatch=t,[e,t]},useMemoCache:Bc,useCacheRefresh:function(){return ir().memoizedState=fy.bind(null,Ne)},useEffectEvent:function(e){var t=ir(),n={impl:e};return t.memoizedState=n,function(){if((Ze&2)!==0)throw Error(s(440));return n.impl.apply(void 0,arguments)}}},Mc={readContext:Kt,use:hu,useCallback:ah,useContext:Kt,useEffect:Oc,useImperativeHandle:nh,useInsertionEffect:eh,useLayoutEffect:th,useMemo:oh,useReducer:mu,useRef:Gp,useState:function(){return mu(Mn)},useDebugValue:zc,useDeferredValue:function(e,t){var n=Ft();return lh(n,rt.memoizedState,e,t)},useTransition:function(){var e=mu(Mn)[0],t=Ft().memoizedState;return[typeof e=="boolean"?e:ti(e),t]},useSyncExternalStore:zp,useId:ch,useHostTransitionStatus:Lc,useFormState:Kp,useActionState:Kp,useOptimistic:function(e,t){var n=Ft();return $p(n,rt,e,t)},useMemoCache:Bc,useCacheRefresh:dh};Mc.useEffectEvent=Zp;var gh={readContext:Kt,use:hu,useCallback:ah,useContext:Kt,useEffect:Oc,useImperativeHandle:nh,useInsertionEffect:eh,useLayoutEffect:th,useMemo:oh,useReducer:_c,useRef:Gp,useState:function(){return _c(Mn)},useDebugValue:zc,useDeferredValue:function(e,t){var n=Ft();return rt===null?Pc(n,e,t):lh(n,rt.memoizedState,e,t)},useTransition:function(){var e=_c(Mn)[0],t=Ft().memoizedState;return[typeof e=="boolean"?e:ti(e),t]},useSyncExternalStore:zp,useId:ch,useHostTransitionStatus:Lc,useFormState:Xp,useActionState:Xp,useOptimistic:function(e,t){var n=Ft();return rt!==null?$p(n,rt,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:Bc,useCacheRefresh:dh};gh.useEffectEvent=Zp;function $c(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:k({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var Uc={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=zr(),u=ya(a);u.payload=t,n!=null&&(u.callback=n),t=ka(e,u,a),t!==null&&(wr(t,e,a),Gl(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=zr(),u=ya(a);u.tag=1,u.payload=t,n!=null&&(u.callback=n),t=ka(e,u,a),t!==null&&(wr(t,e,a),Gl(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=zr(),a=ya(n);a.tag=2,t!=null&&(a.callback=t),t=ka(e,a,n),t!==null&&(wr(t,e,n),Gl(t,e,n))}};function vh(e,t,n,a,u,c,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,c,p):t.prototype&&t.prototype.isPureReactComponent?!ql(n,a)||!ql(u,c):!0}function bh(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&Uc.enqueueReplaceState(t,t.state,null)}function ho(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=k({},n));for(var u in e)n[u]===void 0&&(n[u]=e[u])}return n}function yh(e){Xi(e)}function kh(e){console.error(e)}function wh(e){Xi(e)}function yu(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function xh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(u){setTimeout(function(){throw u})}}function qc(e,t,n){return n=ya(n),n.tag=3,n.payload={element:null},n.callback=function(){yu(e,t)},n}function Eh(e){return e=ya(e),e.tag=3,e}function Ch(e,t,n,a){var u=n.type.getDerivedStateFromError;if(typeof u=="function"){var c=a.value;e.payload=function(){return u(c)},e.callback=function(){xh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){xh(t,n,a),typeof u!="function"&&(Sa===null?Sa=new Set([this]):Sa.add(this));var m=a.stack;this.componentDidCatch(a.value,{componentStack:m!==null?m:""})})}function hy(e,t,n,a,u){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&Ko(t,n,u,!0),n=_r.current,n!==null){switch(n.tag){case 31:case 13:return ln===null?_u():n.alternate===null&&yt===0&&(yt=3),n.flags&=-257,n.flags|=65536,n.lanes=u,a===lu?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),hd(e,a,u)),!1;case 22:return n.flags|=65536,a===lu?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),hd(e,a,u)),!1}throw Error(s(435,n.tag))}return hd(e,a,u),_u(),!1}if(Ve)return t=_r.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=u,a!==uc&&(e=Error(s(422),{cause:a}),Hl(Wr(e,n)))):(a!==uc&&(t=Error(s(423),{cause:a}),Hl(Wr(t,n))),e=e.current.alternate,e.flags|=65536,u&=-u,e.lanes|=u,a=Wr(a,n),u=qc(e.stateNode,a,u),yc(e,u),yt!==4&&(yt=2)),!1;var c=Error(s(520),{cause:a});if(c=Wr(c,n),di===null?di=[c]:di.push(c),yt!==4&&(yt=2),t===null)return!0;a=Wr(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=u&-u,n.lanes|=e,e=qc(n.stateNode,a,e),yc(n,e),!1;case 1:if(t=n.type,c=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||c!==null&&typeof c.componentDidCatch=="function"&&(Sa===null||!Sa.has(c))))return n.flags|=65536,u&=-u,n.lanes|=u,u=Eh(u),Ch(u,e,n,a),yc(n,u),!1}n=n.return}while(n!==null);return!1}var Wc=Error(s(461)),_t=!1;function Jt(e,t,n,a){t.child=e===null?Ap(t,null,n,a):fo(t,e.child,n,a)}function Fh(e,t,n,a,u){n=n.render;var c=t.ref;if("ref"in a){var p={};for(var m in a)m!=="ref"&&(p[m]=a[m])}else p=a;return io(t),a=Fc(e,t,n,p,c,u),m=Sc(),e!==null&&!_t?(Dc(e,t,u),$n(e,t,u)):(Ve&&m&&lc(t),t.flags|=1,Jt(e,t,a,u),t.child)}function Sh(e,t,n,a,u){if(e===null){var c=n.type;return typeof c=="function"&&!nc(c)&&c.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=c,Dh(e,t,c,a,u)):(e=eu(n.type,null,a,t,t.mode,u),e.ref=t.ref,e.return=t,t.child=e)}if(c=e.child,!Yc(e,u)){var p=c.memoizedProps;if(n=n.compare,n=n!==null?n:ql,n(p,a)&&e.ref===t.ref)return $n(e,t,u)}return t.flags|=1,e=zn(c,a),e.ref=t.ref,e.return=t,t.child=e}function Dh(e,t,n,a,u){if(e!==null){var c=e.memoizedProps;if(ql(c,a)&&e.ref===t.ref)if(_t=!1,t.pendingProps=a=c,Yc(e,u))(e.flags&131072)!==0&&(_t=!0);else return t.lanes=e.lanes,$n(e,t,u)}return Vc(e,t,n,a,u)}function Ah(e,t,n,a){var u=a.children,c=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(c=c!==null?c.baseLanes|n:n,e!==null){for(a=t.child=e.child,u=0;a!==null;)u=u|a.lanes|a.childLanes,a=a.sibling;a=u&~c}else a=0,t.child=null;return Bh(e,t,c,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&au(t,c!==null?c.cachePool:null),c!==null?_p(t,c):wc(),jp(t);else return a=t.lanes=536870912,Bh(e,t,c!==null?c.baseLanes|n:n,n,a)}else c!==null?(au(t,c.cachePool),_p(t,c),xa(),t.memoizedState=null):(e!==null&&au(t,null),wc(),xa());return Jt(e,t,u,n),t.child}function ai(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Bh(e,t,n,a,u){var c=mc();return c=c===null?null:{parent:Bt._currentValue,pool:c},t.memoizedState={baseLanes:n,cachePool:c},e!==null&&au(t,null),wc(),jp(t),e!==null&&Ko(e,t,a,!0),t.childLanes=u,null}function ku(e,t){return t=xu({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Nh(e,t,n){return fo(t,e.child,null,n),e=ku(t,t.pendingProps),e.flags|=2,jr(t),t.memoizedState=null,e}function my(e,t,n){var a=t.pendingProps,u=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(Ve){if(a.mode==="hidden")return e=ku(t,a),t.lanes=536870912,ai(null,e);if(Ec(t),(e=ut)?(e=Wm(e,Qr),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:ha!==null?{id:bn,overflow:yn}:null,retryLane:536870912,hydrationErrors:null},n=pp(e),n.return=t,t.child=n,Qt=t,ut=null)):e=null,e===null)throw ga(t);return t.lanes=536870912,null}return ku(t,a)}var c=e.memoizedState;if(c!==null){var p=c.dehydrated;if(Ec(t),u)if(t.flags&256)t.flags&=-257,t=Nh(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(s(558));else if(_t||Ko(e,t,n,!1),u=(n&e.childLanes)!==0,_t||u){if(a=lt,a!==null&&(p=An(a,n),p!==0&&p!==c.retryLane))throw c.retryLane=p,no(e,p),wr(a,e,p),Wc;_u(),t=Nh(e,t,n)}else e=c.treeContext,ut=Kr(p.nextSibling),Qt=t,Ve=!0,ma=null,Qr=!1,e!==null&&gp(t,e),t=ku(t,a),t.flags|=4096;return t}return e=zn(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function wu(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(s(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function Vc(e,t,n,a,u){return io(t),n=Fc(e,t,n,a,void 0,u),a=Sc(),e!==null&&!_t?(Dc(e,t,u),$n(e,t,u)):(Ve&&a&&lc(t),t.flags|=1,Jt(e,t,n,u),t.child)}function _h(e,t,n,a,u,c){return io(t),t.updateQueue=null,n=Op(t,a,n,u),Rp(e),a=Sc(),e!==null&&!_t?(Dc(e,t,c),$n(e,t,c)):(Ve&&a&&lc(t),t.flags|=1,Jt(e,t,n,c),t.child)}function jh(e,t,n,a,u){if(io(t),t.stateNode===null){var c=Wo,p=n.contextType;typeof p=="object"&&p!==null&&(c=Kt(p)),c=new n(a,c),t.memoizedState=c.state!==null&&c.state!==void 0?c.state:null,c.updater=Uc,t.stateNode=c,c._reactInternals=t,c=t.stateNode,c.props=a,c.state=t.memoizedState,c.refs={},vc(t),p=n.contextType,c.context=typeof p=="object"&&p!==null?Kt(p):Wo,c.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&($c(t,n,p,a),c.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof c.getSnapshotBeforeUpdate=="function"||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(p=c.state,typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount(),p!==c.state&&Uc.enqueueReplaceState(c,c.state,null),Zl(t,a,c,u),Yl(),c.state=t.memoizedState),typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){c=t.stateNode;var m=t.memoizedProps,x=ho(n,m);c.props=x;var j=c.context,U=n.contextType;p=Wo,typeof U=="object"&&U!==null&&(p=Kt(U));var K=n.getDerivedStateFromProps;U=typeof K=="function"||typeof c.getSnapshotBeforeUpdate=="function",m=t.pendingProps!==m,U||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(m||j!==p)&&bh(t,c,a,p),ba=!1;var z=t.memoizedState;c.state=z,Zl(t,a,c,u),Yl(),j=t.memoizedState,m||z!==j||ba?(typeof K=="function"&&($c(t,n,K,a),j=t.memoizedState),(x=ba||vh(t,n,x,a,z,j,p))?(U||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount()),typeof c.componentDidMount=="function"&&(t.flags|=4194308)):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=j),c.props=a,c.state=j,c.context=p,a=x):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{c=t.stateNode,bc(e,t),p=t.memoizedProps,U=ho(n,p),c.props=U,K=t.pendingProps,z=c.context,j=n.contextType,x=Wo,typeof j=="object"&&j!==null&&(x=Kt(j)),m=n.getDerivedStateFromProps,(j=typeof m=="function"||typeof c.getSnapshotBeforeUpdate=="function")||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(p!==K||z!==x)&&bh(t,c,a,x),ba=!1,z=t.memoizedState,c.state=z,Zl(t,a,c,u),Yl();var L=t.memoizedState;p!==K||z!==L||ba||e!==null&&e.dependencies!==null&&ru(e.dependencies)?(typeof m=="function"&&($c(t,n,m,a),L=t.memoizedState),(U=ba||vh(t,n,U,a,z,L,x)||e!==null&&e.dependencies!==null&&ru(e.dependencies))?(j||typeof c.UNSAFE_componentWillUpdate!="function"&&typeof c.componentWillUpdate!="function"||(typeof c.componentWillUpdate=="function"&&c.componentWillUpdate(a,L,x),typeof c.UNSAFE_componentWillUpdate=="function"&&c.UNSAFE_componentWillUpdate(a,L,x)),typeof c.componentDidUpdate=="function"&&(t.flags|=4),typeof c.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&z===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&z===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=L),c.props=a,c.state=L,c.context=x,a=U):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&z===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&z===e.memoizedState||(t.flags|=1024),a=!1)}return c=a,wu(e,t),a=(t.flags&128)!==0,c||a?(c=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:c.render(),t.flags|=1,e!==null&&a?(t.child=fo(t,e.child,null,u),t.child=fo(t,null,n,u)):Jt(e,t,n,u),t.memoizedState=c.state,e=t.child):e=$n(e,t,u),e}function Rh(e,t,n,a){return oo(),t.flags|=256,Jt(e,t,n,a),t.child}var Hc={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function Qc(e){return{baseLanes:e,cachePool:xp()}}function Kc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=Or),e}function Oh(e,t,n){var a=t.pendingProps,u=!1,c=(t.flags&128)!==0,p;if((p=c)||(p=e!==null&&e.memoizedState===null?!1:(Ct.current&2)!==0),p&&(u=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(Ve){if(u?wa(t):xa(),(e=ut)?(e=Wm(e,Qr),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:ha!==null?{id:bn,overflow:yn}:null,retryLane:536870912,hydrationErrors:null},n=pp(e),n.return=t,t.child=n,Qt=t,ut=null)):e=null,e===null)throw ga(t);return Ad(e)?t.lanes=32:t.lanes=536870912,null}var m=a.children;return a=a.fallback,u?(xa(),u=t.mode,m=xu({mode:"hidden",children:m},u),a=ao(a,u,n,null),m.return=t,a.return=t,m.sibling=a,t.child=m,a=t.child,a.memoizedState=Qc(n),a.childLanes=Kc(e,p,n),t.memoizedState=Hc,ai(null,a)):(wa(t),Jc(t,m))}var x=e.memoizedState;if(x!==null&&(m=x.dehydrated,m!==null)){if(c)t.flags&256?(wa(t),t.flags&=-257,t=Xc(e,t,n)):t.memoizedState!==null?(xa(),t.child=e.child,t.flags|=128,t=null):(xa(),m=a.fallback,u=t.mode,a=xu({mode:"visible",children:a.children},u),m=ao(m,u,n,null),m.flags|=2,a.return=t,m.return=t,a.sibling=m,t.child=a,fo(t,e.child,null,n),a=t.child,a.memoizedState=Qc(n),a.childLanes=Kc(e,p,n),t.memoizedState=Hc,t=ai(null,a));else if(wa(t),Ad(m)){if(p=m.nextSibling&&m.nextSibling.dataset,p)var j=p.dgst;p=j,a=Error(s(419)),a.stack="",a.digest=p,Hl({value:a,source:null,stack:null}),t=Xc(e,t,n)}else if(_t||Ko(e,t,n,!1),p=(n&e.childLanes)!==0,_t||p){if(p=lt,p!==null&&(a=An(p,n),a!==0&&a!==x.retryLane))throw x.retryLane=a,no(e,a),wr(p,e,a),Wc;Dd(m)||_u(),t=Xc(e,t,n)}else Dd(m)?(t.flags|=192,t.child=e.child,t=null):(e=x.treeContext,ut=Kr(m.nextSibling),Qt=t,Ve=!0,ma=null,Qr=!1,e!==null&&gp(t,e),t=Jc(t,a.children),t.flags|=4096);return t}return u?(xa(),m=a.fallback,u=t.mode,x=e.child,j=x.sibling,a=zn(x,{mode:"hidden",children:a.children}),a.subtreeFlags=x.subtreeFlags&65011712,j!==null?m=zn(j,m):(m=ao(m,u,n,null),m.flags|=2),m.return=t,a.return=t,a.sibling=m,t.child=a,ai(null,a),a=t.child,m=e.child.memoizedState,m===null?m=Qc(n):(u=m.cachePool,u!==null?(x=Bt._currentValue,u=u.parent!==x?{parent:x,pool:x}:u):u=xp(),m={baseLanes:m.baseLanes|n,cachePool:u}),a.memoizedState=m,a.childLanes=Kc(e,p,n),t.memoizedState=Hc,ai(e.child,a)):(wa(t),n=e.child,e=n.sibling,n=zn(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function Jc(e,t){return t=xu({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function xu(e,t){return e=Nr(22,e,null,t),e.lanes=0,e}function Xc(e,t,n){return fo(t,e.child,null,n),e=Jc(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function zh(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),dc(e.return,t,n)}function Gc(e,t,n,a,u,c){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:u,treeForkCount:c}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=u,p.treeForkCount=c)}function Ph(e,t,n){var a=t.pendingProps,u=a.revealOrder,c=a.tail;a=a.children;var p=Ct.current,m=(p&2)!==0;if(m?(p=p&1|2,t.flags|=128):p&=1,X(Ct,p),Jt(e,t,a,n),a=Ve?Vl:0,!m&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&zh(e,n,t);else if(e.tag===19)zh(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(u){case"forwards":for(n=t.child,u=null;n!==null;)e=n.alternate,e!==null&&cu(e)===null&&(u=n),n=n.sibling;n=u,n===null?(u=t.child,t.child=null):(u=n.sibling,n.sibling=null),Gc(t,!1,u,n,c,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,u=t.child,t.child=null;u!==null;){if(e=u.alternate,e!==null&&cu(e)===null){t.child=u;break}e=u.sibling,u.sibling=n,n=u,u=e}Gc(t,!0,n,null,c,a);break;case"together":Gc(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function $n(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),Fa|=t.lanes,(n&t.childLanes)===0)if(e!==null){if(Ko(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(s(153));if(t.child!==null){for(e=t.child,n=zn(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=zn(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function Yc(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&ru(e)))}function gy(e,t,n){switch(t.tag){case 3:Je(t,t.stateNode.containerInfo),va(t,Bt,e.memoizedState.cache),oo();break;case 27:case 5:ft(t);break;case 4:Je(t,t.stateNode.containerInfo);break;case 10:va(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,Ec(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(wa(t),t.flags|=128,null):(n&t.child.childLanes)!==0?Oh(e,t,n):(wa(t),e=$n(e,t,n),e!==null?e.sibling:null);wa(t);break;case 19:var u=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||(Ko(e,t,n,!1),a=(n&t.childLanes)!==0),u){if(a)return Ph(e,t,n);t.flags|=128}if(u=t.memoizedState,u!==null&&(u.rendering=null,u.tail=null,u.lastEffect=null),X(Ct,Ct.current),a)break;return null;case 22:return t.lanes=0,Ah(e,t,n,t.pendingProps);case 24:va(t,Bt,e.memoizedState.cache)}return $n(e,t,n)}function Th(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)_t=!0;else{if(!Yc(e,n)&&(t.flags&128)===0)return _t=!1,gy(e,t,n);_t=(e.flags&131072)!==0}else _t=!1,Ve&&(t.flags&1048576)!==0&&mp(t,Vl,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=so(t.elementType),t.type=e,typeof e=="function")nc(e)?(a=ho(e,a),t.tag=1,t=jh(null,t,e,a,n)):(t.tag=0,t=Vc(null,t,e,a,n));else{if(e!=null){var u=e.$$typeof;if(u===F){t.tag=11,t=Fh(null,t,e,a,n);break e}else if(u===J){t.tag=14,t=Sh(null,t,e,a,n);break e}}throw t=we(e)||e,Error(s(306,t,""))}}return t;case 0:return Vc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,u=ho(a,t.pendingProps),jh(e,t,a,u,n);case 3:e:{if(Je(t,t.stateNode.containerInfo),e===null)throw Error(s(387));a=t.pendingProps;var c=t.memoizedState;u=c.element,bc(e,t),Zl(t,a,null,n);var p=t.memoizedState;if(a=p.cache,va(t,Bt,a),a!==c.cache&&fc(t,[Bt],n,!0),Yl(),a=p.element,c.isDehydrated)if(c={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=c,t.memoizedState=c,t.flags&256){t=Rh(e,t,a,n);break e}else if(a!==u){u=Wr(Error(s(424)),t),Hl(u),t=Rh(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(ut=Kr(e.firstChild),Qt=t,Ve=!0,ma=null,Qr=!0,n=Ap(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(oo(),a===u){t=$n(e,t,n);break e}Jt(e,t,a,n)}t=t.child}return t;case 26:return wu(e,t),e===null?(n=Xm(t.type,null,t.pendingProps,null))?t.memoizedState=n:Ve||(n=t.type,e=t.pendingProps,a=Mu(ne.current).createElement(n),a[At]=t,a[wt]=e,Xt(a,n,e),xt(a),t.stateNode=a):t.memoizedState=Xm(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return ft(t),e===null&&Ve&&(a=t.stateNode=Qm(t.type,t.pendingProps,ne.current),Qt=t,Qr=!0,u=ut,Na(t.type)?(Bd=u,ut=Kr(a.firstChild)):ut=u),Jt(e,t,t.pendingProps.children,n),wu(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&Ve&&((u=a=ut)&&(a=Wy(a,t.type,t.pendingProps,Qr),a!==null?(t.stateNode=a,Qt=t,ut=Kr(a.firstChild),Qr=!1,u=!0):u=!1),u||ga(t)),ft(t),u=t.type,c=t.pendingProps,p=e!==null?e.memoizedProps:null,a=c.children,Cd(u,c)?a=null:p!==null&&Cd(u,p)&&(t.flags|=32),t.memoizedState!==null&&(u=Fc(e,t,iy,null,null,n),yi._currentValue=u),wu(e,t),Jt(e,t,a,n),t.child;case 6:return e===null&&Ve&&((e=n=ut)&&(n=Vy(n,t.pendingProps,Qr),n!==null?(t.stateNode=n,Qt=t,ut=null,e=!0):e=!1),e||ga(t)),null;case 13:return Oh(e,t,n);case 4:return Je(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=fo(t,null,a,n):Jt(e,t,a,n),t.child;case 11:return Fh(e,t,t.type,t.pendingProps,n);case 7:return Jt(e,t,t.pendingProps,n),t.child;case 8:return Jt(e,t,t.pendingProps.children,n),t.child;case 12:return Jt(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,va(t,t.type,a.value),Jt(e,t,a.children,n),t.child;case 9:return u=t.type._context,a=t.pendingProps.children,io(t),u=Kt(u),a=a(u),t.flags|=1,Jt(e,t,a,n),t.child;case 14:return Sh(e,t,t.type,t.pendingProps,n);case 15:return Dh(e,t,t.type,t.pendingProps,n);case 19:return Ph(e,t,n);case 31:return my(e,t,n);case 22:return Ah(e,t,n,t.pendingProps);case 24:return io(t),a=Kt(Bt),e===null?(u=mc(),u===null&&(u=lt,c=pc(),u.pooledCache=c,c.refCount++,c!==null&&(u.pooledCacheLanes|=n),u=c),t.memoizedState={parent:a,cache:u},vc(t),va(t,Bt,u)):((e.lanes&n)!==0&&(bc(e,t),Zl(t,null,null,n),Yl()),u=e.memoizedState,c=t.memoizedState,u.parent!==a?(u={parent:a,cache:a},t.memoizedState=u,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=u),va(t,Bt,a)):(a=c.cache,va(t,Bt,a),a!==u.cache&&fc(t,[Bt],n,!0))),Jt(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(s(156,t.tag))}function Un(e){e.flags|=4}function Zc(e,t,n,a,u){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(u&335544128)===u)if(e.stateNode.complete)e.flags|=8192;else if(cm())e.flags|=8192;else throw co=lu,gc}else e.flags&=-16777217}function Lh(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!tg(t))if(cm())e.flags|=8192;else throw co=lu,gc}function Eu(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?zt():536870912,e.lanes|=t,ll|=t)}function oi(e,t){if(!Ve)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function st(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var u=e.child;u!==null;)n|=u.lanes|u.childLanes,a|=u.subtreeFlags&65011712,a|=u.flags&65011712,u.return=e,u=u.sibling;else for(u=e.child;u!==null;)n|=u.lanes|u.childLanes,a|=u.subtreeFlags,a|=u.flags,u.return=e,u=u.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function vy(e,t,n){var a=t.pendingProps;switch(ic(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return st(t),null;case 1:return st(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),Ln(Bt),Te(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(Qo(t)?Un(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,sc())),st(t),null;case 26:var u=t.type,c=t.memoizedState;return e===null?(Un(t),c!==null?(st(t),Lh(t,c)):(st(t),Zc(t,u,null,a,n))):c?c!==e.memoizedState?(Un(t),st(t),Lh(t,c)):(st(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&Un(t),st(t),Zc(t,u,e,a,n)),null;case 27:if(He(t),n=ne.current,u=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&Un(t);else{if(!a){if(t.stateNode===null)throw Error(s(166));return st(t),null}e=Z.current,Qo(t)?vp(t):(e=Qm(u,a,n),t.stateNode=e,Un(t))}return st(t),null;case 5:if(He(t),u=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&Un(t);else{if(!a){if(t.stateNode===null)throw Error(s(166));return st(t),null}if(c=Z.current,Qo(t))vp(t);else{var p=Mu(ne.current);switch(c){case 1:c=p.createElementNS("http://www.w3.org/2000/svg",u);break;case 2:c=p.createElementNS("http://www.w3.org/1998/Math/MathML",u);break;default:switch(u){case"svg":c=p.createElementNS("http://www.w3.org/2000/svg",u);break;case"math":c=p.createElementNS("http://www.w3.org/1998/Math/MathML",u);break;case"script":c=p.createElement("div"),c.innerHTML="<script><\/script>",c=c.removeChild(c.firstChild);break;case"select":c=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?c.multiple=!0:a.size&&(c.size=a.size);break;default:c=typeof a.is=="string"?p.createElement(u,{is:a.is}):p.createElement(u)}}c[At]=t,c[wt]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)c.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=c;e:switch(Xt(c,u,a),u){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&Un(t)}}return st(t),Zc(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&Un(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(s(166));if(e=ne.current,Qo(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,u=Qt,u!==null)switch(u.tag){case 27:case 5:a=u.memoizedProps}e[At]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||Pm(e.nodeValue,n)),e||ga(t,!0)}else e=Mu(e).createTextNode(a),e[At]=t,t.stateNode=e}return st(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=Qo(t),n!==null){if(e===null){if(!a)throw Error(s(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(s(557));e[At]=t}else oo(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;st(t),e=!1}else n=sc(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(jr(t),t):(jr(t),null);if((t.flags&128)!==0)throw Error(s(558))}return st(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(u=Qo(t),a!==null&&a.dehydrated!==null){if(e===null){if(!u)throw Error(s(318));if(u=t.memoizedState,u=u!==null?u.dehydrated:null,!u)throw Error(s(317));u[At]=t}else oo(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;st(t),u=!1}else u=sc(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=u),u=!0;if(!u)return t.flags&256?(jr(t),t):(jr(t),null)}return jr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,u=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(u=a.alternate.memoizedState.cachePool.pool),c=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(c=a.memoizedState.cachePool.pool),c!==u&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),Eu(t,t.updateQueue),st(t),null);case 4:return Te(),e===null&&yd(t.stateNode.containerInfo),st(t),null;case 10:return Ln(t.type),st(t),null;case 19:if(T(Ct),a=t.memoizedState,a===null)return st(t),null;if(u=(t.flags&128)!==0,c=a.rendering,c===null)if(u)oi(a,!1);else{if(yt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(c=cu(e),c!==null){for(t.flags|=128,oi(a,!1),e=c.updateQueue,t.updateQueue=e,Eu(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)fp(n,e),n=n.sibling;return X(Ct,Ct.current&1|2),Ve&&Pn(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&$t()>Au&&(t.flags|=128,u=!0,oi(a,!1),t.lanes=4194304)}else{if(!u)if(e=cu(c),e!==null){if(t.flags|=128,u=!0,e=e.updateQueue,t.updateQueue=e,Eu(t,e),oi(a,!0),a.tail===null&&a.tailMode==="hidden"&&!c.alternate&&!Ve)return st(t),null}else 2*$t()-a.renderingStartTime>Au&&n!==536870912&&(t.flags|=128,u=!0,oi(a,!1),t.lanes=4194304);a.isBackwards?(c.sibling=t.child,t.child=c):(e=a.last,e!==null?e.sibling=c:t.child=c,a.last=c)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=$t(),e.sibling=null,n=Ct.current,X(Ct,u?n&1|2:n&1),Ve&&Pn(t,a.treeForkCount),e):(st(t),null);case 22:case 23:return jr(t),xc(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(st(t),t.subtreeFlags&6&&(t.flags|=8192)):st(t),n=t.updateQueue,n!==null&&Eu(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&T(uo),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),Ln(Bt),st(t),null;case 25:return null;case 30:return null}throw Error(s(156,t.tag))}function by(e,t){switch(ic(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return Ln(Bt),Te(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return He(t),null;case 31:if(t.memoizedState!==null){if(jr(t),t.alternate===null)throw Error(s(340));oo()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(jr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(s(340));oo()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return T(Ct),null;case 4:return Te(),null;case 10:return Ln(t.type),null;case 22:case 23:return jr(t),xc(),e!==null&&T(uo),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return Ln(Bt),null;case 25:return null;default:return null}}function Ih(e,t){switch(ic(t),t.tag){case 3:Ln(Bt),Te();break;case 26:case 27:case 5:He(t);break;case 4:Te();break;case 31:t.memoizedState!==null&&jr(t);break;case 13:jr(t);break;case 19:T(Ct);break;case 10:Ln(t.type);break;case 22:case 23:jr(t),xc(),e!==null&&T(uo);break;case 24:Ln(Bt)}}function li(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var u=a.next;n=u;do{if((n.tag&e)===e){a=void 0;var c=n.create,p=n.inst;a=c(),p.destroy=a}n=n.next}while(n!==u)}}catch(m){tt(t,t.return,m)}}function Ea(e,t,n){try{var a=t.updateQueue,u=a!==null?a.lastEffect:null;if(u!==null){var c=u.next;a=c;do{if((a.tag&e)===e){var p=a.inst,m=p.destroy;if(m!==void 0){p.destroy=void 0,u=t;var x=n,j=m;try{j()}catch(U){tt(u,x,U)}}}a=a.next}while(a!==c)}}catch(U){tt(t,t.return,U)}}function Mh(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{Np(t,n)}catch(a){tt(e,e.return,a)}}}function $h(e,t,n){n.props=ho(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){tt(e,t,a)}}function ii(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(u){tt(e,t,u)}}function kn(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(u){tt(e,t,u)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(u){tt(e,t,u)}else n.current=null}function Uh(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(u){tt(e,e.return,u)}}function ed(e,t,n){try{var a=e.stateNode;Ly(a,e.type,n,t),a[wt]=t}catch(u){tt(e,e.return,u)}}function qh(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&Na(e.type)||e.tag===4}function td(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||qh(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&Na(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function rd(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=nn));else if(a!==4&&(a===27&&Na(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(rd(e,t,n),e=e.sibling;e!==null;)rd(e,t,n),e=e.sibling}function Cu(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&Na(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(Cu(e,t,n),e=e.sibling;e!==null;)Cu(e,t,n),e=e.sibling}function Wh(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,u=t.attributes;u.length;)t.removeAttributeNode(u[0]);Xt(t,a,n),t[At]=e,t[wt]=n}catch(c){tt(e,e.return,c)}}var qn=!1,jt=!1,nd=!1,Vh=typeof WeakSet=="function"?WeakSet:Set,Wt=null;function yy(e,t){if(e=e.containerInfo,xd=Qu,e=np(e),Xs(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var u=a.anchorOffset,c=a.focusNode;a=a.focusOffset;try{n.nodeType,c.nodeType}catch{n=null;break e}var p=0,m=-1,x=-1,j=0,U=0,K=e,z=null;t:for(;;){for(var L;K!==n||u!==0&&K.nodeType!==3||(m=p+u),K!==c||a!==0&&K.nodeType!==3||(x=p+a),K.nodeType===3&&(p+=K.nodeValue.length),(L=K.firstChild)!==null;)z=K,K=L;for(;;){if(K===e)break t;if(z===n&&++j===u&&(m=p),z===c&&++U===a&&(x=p),(L=K.nextSibling)!==null)break;K=z,z=K.parentNode}K=L}n=m===-1||x===-1?null:{start:m,end:x}}else n=null}n=n||{start:0,end:0}}else n=null;for(Ed={focusedElem:e,selectionRange:n},Qu=!1,Wt=t;Wt!==null;)if(t=Wt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Wt=e;else for(;Wt!==null;){switch(t=Wt,c=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)u=e[n],u.ref.impl=u.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&c!==null){e=void 0,n=t,u=c.memoizedProps,c=c.memoizedState,a=n.stateNode;try{var fe=ho(n.type,u);e=a.getSnapshotBeforeUpdate(fe,c),a.__reactInternalSnapshotBeforeUpdate=e}catch(Se){tt(n,n.return,Se)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)Sd(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":Sd(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(s(163))}if(e=t.sibling,e!==null){e.return=t.return,Wt=e;break}Wt=t.return}}function Hh(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:Vn(e,n),a&4&&li(5,n);break;case 1:if(Vn(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){tt(n,n.return,p)}else{var u=ho(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(u,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){tt(n,n.return,p)}}a&64&&Mh(n),a&512&&ii(n,n.return);break;case 3:if(Vn(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{Np(e,t)}catch(p){tt(n,n.return,p)}}break;case 27:t===null&&a&4&&Wh(n);case 26:case 5:Vn(e,n),t===null&&a&4&&Uh(n),a&512&&ii(n,n.return);break;case 12:Vn(e,n);break;case 31:Vn(e,n),a&4&&Jh(e,n);break;case 13:Vn(e,n),a&4&&Xh(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Ay.bind(null,n),Hy(e,n))));break;case 22:if(a=n.memoizedState!==null||qn,!a){t=t!==null&&t.memoizedState!==null||jt,u=qn;var c=jt;qn=a,(jt=t)&&!c?Hn(e,n,(n.subtreeFlags&8772)!==0):Vn(e,n),qn=u,jt=c}break;case 30:break;default:Vn(e,n)}}function Qh(e){var t=e.alternate;t!==null&&(e.alternate=null,Qh(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&gn(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var ht=null,vr=!1;function Wn(e,t,n){for(n=n.child;n!==null;)Kh(e,t,n),n=n.sibling}function Kh(e,t,n){if(Ot&&typeof Ot.onCommitFiberUnmount=="function")try{Ot.onCommitFiberUnmount(dn,n)}catch{}switch(n.tag){case 26:jt||kn(n,t),Wn(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:jt||kn(n,t);var a=ht,u=vr;Na(n.type)&&(ht=n.stateNode,vr=!1),Wn(e,t,n),gi(n.stateNode),ht=a,vr=u;break;case 5:jt||kn(n,t);case 6:if(a=ht,u=vr,ht=null,Wn(e,t,n),ht=a,vr=u,ht!==null)if(vr)try{(ht.nodeType===9?ht.body:ht.nodeName==="HTML"?ht.ownerDocument.body:ht).removeChild(n.stateNode)}catch(c){tt(n,t,c)}else try{ht.removeChild(n.stateNode)}catch(c){tt(n,t,c)}break;case 18:ht!==null&&(vr?(e=ht,Um(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),hl(e)):Um(ht,n.stateNode));break;case 4:a=ht,u=vr,ht=n.stateNode.containerInfo,vr=!0,Wn(e,t,n),ht=a,vr=u;break;case 0:case 11:case 14:case 15:Ea(2,n,t),jt||Ea(4,n,t),Wn(e,t,n);break;case 1:jt||(kn(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&$h(n,t,a)),Wn(e,t,n);break;case 21:Wn(e,t,n);break;case 22:jt=(a=jt)||n.memoizedState!==null,Wn(e,t,n),jt=a;break;default:Wn(e,t,n)}}function Jh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{hl(e)}catch(n){tt(t,t.return,n)}}}function Xh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{hl(e)}catch(n){tt(t,t.return,n)}}function ky(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Vh),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Vh),t;default:throw Error(s(435,e.tag))}}function Fu(e,t){var n=ky(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var u=By.bind(null,e,a);a.then(u,u)}})}function br(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var u=n[a],c=e,p=t,m=p;e:for(;m!==null;){switch(m.tag){case 27:if(Na(m.type)){ht=m.stateNode,vr=!1;break e}break;case 5:ht=m.stateNode,vr=!1;break e;case 3:case 4:ht=m.stateNode.containerInfo,vr=!0;break e}m=m.return}if(ht===null)throw Error(s(160));Kh(c,p,u),ht=null,vr=!1,c=u.alternate,c!==null&&(c.return=null),u.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Gh(t,e),t=t.sibling}var un=null;function Gh(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:br(t,e),yr(e),a&4&&(Ea(3,e,e.return),li(3,e),Ea(5,e,e.return));break;case 1:br(t,e),yr(e),a&512&&(jt||n===null||kn(n,n.return)),a&64&&qn&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var u=un;if(br(t,e),yr(e),a&512&&(jt||n===null||kn(n,n.return)),a&4){var c=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,u=u.ownerDocument||u;t:switch(a){case"title":c=u.getElementsByTagName("title")[0],(!c||c[mn]||c[At]||c.namespaceURI==="http://www.w3.org/2000/svg"||c.hasAttribute("itemprop"))&&(c=u.createElement(a),u.head.insertBefore(c,u.querySelector("head > title"))),Xt(c,a,n),c[At]=e,xt(c),a=c;break e;case"link":var p=Zm("link","href",u).get(a+(n.href||""));if(p){for(var m=0;m<p.length;m++)if(c=p[m],c.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&c.getAttribute("rel")===(n.rel==null?null:n.rel)&&c.getAttribute("title")===(n.title==null?null:n.title)&&c.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(m,1);break t}}c=u.createElement(a),Xt(c,a,n),u.head.appendChild(c);break;case"meta":if(p=Zm("meta","content",u).get(a+(n.content||""))){for(m=0;m<p.length;m++)if(c=p[m],c.getAttribute("content")===(n.content==null?null:""+n.content)&&c.getAttribute("name")===(n.name==null?null:n.name)&&c.getAttribute("property")===(n.property==null?null:n.property)&&c.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&c.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(m,1);break t}}c=u.createElement(a),Xt(c,a,n),u.head.appendChild(c);break;default:throw Error(s(468,a))}c[At]=e,xt(c),a=c}e.stateNode=a}else eg(u,e.type,e.stateNode);else e.stateNode=Ym(u,a,e.memoizedProps);else c!==a?(c===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):c.count--,a===null?eg(u,e.type,e.stateNode):Ym(u,a,e.memoizedProps)):a===null&&e.stateNode!==null&&ed(e,e.memoizedProps,n.memoizedProps)}break;case 27:br(t,e),yr(e),a&512&&(jt||n===null||kn(n,n.return)),n!==null&&a&4&&ed(e,e.memoizedProps,n.memoizedProps);break;case 5:if(br(t,e),yr(e),a&512&&(jt||n===null||kn(n,n.return)),e.flags&32){u=e.stateNode;try{gr(u,"")}catch(fe){tt(e,e.return,fe)}}a&4&&e.stateNode!=null&&(u=e.memoizedProps,ed(e,u,n!==null?n.memoizedProps:u)),a&1024&&(nd=!0);break;case 6:if(br(t,e),yr(e),a&4){if(e.stateNode===null)throw Error(s(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(fe){tt(e,e.return,fe)}}break;case 3:if(qu=null,u=un,un=$u(t.containerInfo),br(t,e),un=u,yr(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{hl(t.containerInfo)}catch(fe){tt(e,e.return,fe)}nd&&(nd=!1,Yh(e));break;case 4:a=un,un=$u(e.stateNode.containerInfo),br(t,e),yr(e),un=a;break;case 12:br(t,e),yr(e);break;case 31:br(t,e),yr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fu(e,a)));break;case 13:br(t,e),yr(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(Du=$t()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fu(e,a)));break;case 22:u=e.memoizedState!==null;var x=n!==null&&n.memoizedState!==null,j=qn,U=jt;if(qn=j||u,jt=U||x,br(t,e),jt=U,qn=j,yr(e),a&8192)e:for(t=e.stateNode,t._visibility=u?t._visibility&-2:t._visibility|1,u&&(n===null||x||qn||jt||mo(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){x=n=t;try{if(c=x.stateNode,u)p=c.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{m=x.stateNode;var K=x.memoizedProps.style,z=K!=null&&K.hasOwnProperty("display")?K.display:null;m.style.display=z==null||typeof z=="boolean"?"":(""+z).trim()}}catch(fe){tt(x,x.return,fe)}}}else if(t.tag===6){if(n===null){x=t;try{x.stateNode.nodeValue=u?"":x.memoizedProps}catch(fe){tt(x,x.return,fe)}}}else if(t.tag===18){if(n===null){x=t;try{var L=x.stateNode;u?qm(L,!0):qm(x.stateNode,!1)}catch(fe){tt(x,x.return,fe)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,Fu(e,n))));break;case 19:br(t,e),yr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,Fu(e,a)));break;case 30:break;case 21:break;default:br(t,e),yr(e)}}function yr(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(qh(a)){n=a;break}a=a.return}if(n==null)throw Error(s(160));switch(n.tag){case 27:var u=n.stateNode,c=td(e);Cu(e,c,u);break;case 5:var p=n.stateNode;n.flags&32&&(gr(p,""),n.flags&=-33);var m=td(e);Cu(e,m,p);break;case 3:case 4:var x=n.stateNode.containerInfo,j=td(e);rd(e,j,x);break;default:throw Error(s(161))}}catch(U){tt(e,e.return,U)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Yh(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Yh(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function Vn(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)Hh(e,t.alternate,t),t=t.sibling}function mo(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:Ea(4,t,t.return),mo(t);break;case 1:kn(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&$h(t,t.return,n),mo(t);break;case 27:gi(t.stateNode);case 26:case 5:kn(t,t.return),mo(t);break;case 22:t.memoizedState===null&&mo(t);break;case 30:mo(t);break;default:mo(t)}e=e.sibling}}function Hn(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,u=e,c=t,p=c.flags;switch(c.tag){case 0:case 11:case 15:Hn(u,c,n),li(4,c);break;case 1:if(Hn(u,c,n),a=c,u=a.stateNode,typeof u.componentDidMount=="function")try{u.componentDidMount()}catch(j){tt(a,a.return,j)}if(a=c,u=a.updateQueue,u!==null){var m=a.stateNode;try{var x=u.shared.hiddenCallbacks;if(x!==null)for(u.shared.hiddenCallbacks=null,u=0;u<x.length;u++)Bp(x[u],m)}catch(j){tt(a,a.return,j)}}n&&p&64&&Mh(c),ii(c,c.return);break;case 27:Wh(c);case 26:case 5:Hn(u,c,n),n&&a===null&&p&4&&Uh(c),ii(c,c.return);break;case 12:Hn(u,c,n);break;case 31:Hn(u,c,n),n&&p&4&&Jh(u,c);break;case 13:Hn(u,c,n),n&&p&4&&Xh(u,c);break;case 22:c.memoizedState===null&&Hn(u,c,n),ii(c,c.return);break;case 30:break;default:Hn(u,c,n)}t=t.sibling}}function ad(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&Ql(n))}function od(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ql(e))}function sn(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Zh(e,t,n,a),t=t.sibling}function Zh(e,t,n,a){var u=t.flags;switch(t.tag){case 0:case 11:case 15:sn(e,t,n,a),u&2048&&li(9,t);break;case 1:sn(e,t,n,a);break;case 3:sn(e,t,n,a),u&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Ql(e)));break;case 12:if(u&2048){sn(e,t,n,a),e=t.stateNode;try{var c=t.memoizedProps,p=c.id,m=c.onPostCommit;typeof m=="function"&&m(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(x){tt(t,t.return,x)}}else sn(e,t,n,a);break;case 31:sn(e,t,n,a);break;case 13:sn(e,t,n,a);break;case 23:break;case 22:c=t.stateNode,p=t.alternate,t.memoizedState!==null?c._visibility&2?sn(e,t,n,a):ui(e,t):c._visibility&2?sn(e,t,n,a):(c._visibility|=2,nl(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),u&2048&&ad(p,t);break;case 24:sn(e,t,n,a),u&2048&&od(t.alternate,t);break;default:sn(e,t,n,a)}}function nl(e,t,n,a,u){for(u=u&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var c=e,p=t,m=n,x=a,j=p.flags;switch(p.tag){case 0:case 11:case 15:nl(c,p,m,x,u),li(8,p);break;case 23:break;case 22:var U=p.stateNode;p.memoizedState!==null?U._visibility&2?nl(c,p,m,x,u):ui(c,p):(U._visibility|=2,nl(c,p,m,x,u)),u&&j&2048&&ad(p.alternate,p);break;case 24:nl(c,p,m,x,u),u&&j&2048&&od(p.alternate,p);break;default:nl(c,p,m,x,u)}t=t.sibling}}function ui(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,u=a.flags;switch(a.tag){case 22:ui(n,a),u&2048&&ad(a.alternate,a);break;case 24:ui(n,a),u&2048&&od(a.alternate,a);break;default:ui(n,a)}t=t.sibling}}var si=8192;function al(e,t,n){if(e.subtreeFlags&si)for(e=e.child;e!==null;)em(e,t,n),e=e.sibling}function em(e,t,n){switch(e.tag){case 26:al(e,t,n),e.flags&si&&e.memoizedState!==null&&ak(n,un,e.memoizedState,e.memoizedProps);break;case 5:al(e,t,n);break;case 3:case 4:var a=un;un=$u(e.stateNode.containerInfo),al(e,t,n),un=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=si,si=16777216,al(e,t,n),si=a):al(e,t,n));break;default:al(e,t,n)}}function tm(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function ci(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Wt=a,nm(a,e)}tm(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)rm(e),e=e.sibling}function rm(e){switch(e.tag){case 0:case 11:case 15:ci(e),e.flags&2048&&Ea(9,e,e.return);break;case 3:ci(e);break;case 12:ci(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,Su(e)):ci(e);break;default:ci(e)}}function Su(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Wt=a,nm(a,e)}tm(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:Ea(8,t,t.return),Su(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,Su(t));break;default:Su(t)}e=e.sibling}}function nm(e,t){for(;Wt!==null;){var n=Wt;switch(n.tag){case 0:case 11:case 15:Ea(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:Ql(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,Wt=a;else e:for(n=e;Wt!==null;){a=Wt;var u=a.sibling,c=a.return;if(Qh(a),a===n){Wt=null;break e}if(u!==null){u.return=c,Wt=u;break e}Wt=c}}}var wy={getCacheForType:function(e){var t=Kt(Bt),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return Kt(Bt).controller.signal}},xy=typeof WeakMap=="function"?WeakMap:Map,Ze=0,lt=null,Ie=null,Ue=0,et=0,Rr=null,Ca=!1,ol=!1,ld=!1,Qn=0,yt=0,Fa=0,go=0,id=0,Or=0,ll=0,di=null,kr=null,ud=!1,Du=0,am=0,Au=1/0,Bu=null,Sa=null,Tt=0,Da=null,il=null,Kn=0,sd=0,cd=null,om=null,fi=0,dd=null;function zr(){return(Ze&2)!==0&&Ue!==0?Ue&-Ue:q.T!==null?vd():pn()}function lm(){if(Or===0)if((Ue&536870912)===0||Ve){var e=la;la<<=1,(la&3932160)===0&&(la=262144),Or=e}else Or=536870912;return e=_r.current,e!==null&&(e.flags|=32),Or}function wr(e,t,n){(e===lt&&(et===2||et===9)||e.cancelPendingCommit!==null)&&(ul(e,0),Aa(e,Ue,Or,!1)),en(e,n),((Ze&2)===0||e!==lt)&&(e===lt&&((Ze&2)===0&&(go|=n),yt===4&&Aa(e,Ue,Or,!1)),wn(e))}function im(e,t,n){if((Ze&6)!==0)throw Error(s(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||Dn(e,t),u=a?Fy(e,t):pd(e,t,!0),c=a;do{if(u===0){ol&&!a&&Aa(e,t,0,!1);break}else{if(n=e.current.alternate,c&&!Ey(n)){u=pd(e,t,!1),c=!1;continue}if(u===2){if(c=t,e.errorRecoveryDisabledLanes&c)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var m=e;u=di;var x=m.current.memoizedState.isDehydrated;if(x&&(ul(m,p).flags|=256),p=pd(m,p,!1),p!==2){if(ld&&!x){m.errorRecoveryDisabledLanes|=c,go|=c,u=4;break e}c=kr,kr=u,c!==null&&(kr===null?kr=c:kr.push.apply(kr,c))}u=p}if(c=!1,u!==2)continue}}if(u===1){ul(e,0),Aa(e,t,0,!0);break}e:{switch(a=e,c=u,c){case 0:case 1:throw Error(s(345));case 4:if((t&4194048)!==t)break;case 6:Aa(a,t,Or,!Ca);break e;case 2:kr=null;break;case 3:case 5:break;default:throw Error(s(329))}if((t&62914560)===t&&(u=Du+300-$t(),10<u)){if(Aa(a,t,Or,!Ca),Sn(a,0,!0)!==0)break e;Kn=t,a.timeoutHandle=Mm(um.bind(null,a,n,kr,Bu,ud,t,Or,go,ll,Ca,c,"Throttled",-0,0),u);break e}um(a,n,kr,Bu,ud,t,Or,go,ll,Ca,c,null,-0,0)}}break}while(!0);wn(e)}function um(e,t,n,a,u,c,p,m,x,j,U,K,z,L){if(e.timeoutHandle=-1,K=t.subtreeFlags,K&8192||(K&16785408)===16785408){K={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:nn},em(t,c,K);var fe=(c&62914560)===c?Du-$t():(c&4194048)===c?am-$t():0;if(fe=ok(K,fe),fe!==null){Kn=c,e.cancelPendingCommit=fe(gm.bind(null,e,t,c,n,a,u,p,m,x,U,K,null,z,L)),Aa(e,c,p,!j);return}}gm(e,t,c,n,a,u,p,m,x)}function Ey(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var u=n[a],c=u.getSnapshot;u=u.value;try{if(!Br(c(),u))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function Aa(e,t,n,a){t&=~id,t&=~go,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var u=t;0<u;){var c=31-Zt(u),p=1<<c;a[c]=-1,u&=~p}n!==0&&Sr(e,n,t)}function Nu(){return(Ze&6)===0?(pi(0),!1):!0}function fd(){if(Ie!==null){if(et===0)var e=Ie.return;else e=Ie,Tn=lo=null,Ac(e),Yo=null,Jl=0,e=Ie;for(;e!==null;)Ih(e.alternate,e),e=e.return;Ie=null}}function ul(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,$y(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),Kn=0,fd(),lt=e,Ie=n=zn(e.current,null),Ue=t,et=0,Rr=null,Ca=!1,ol=Dn(e,t),ld=!1,ll=Or=id=go=Fa=yt=0,kr=di=null,ud=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var u=31-Zt(a),c=1<<u;t|=e[u],a&=~c}return Qn=t,Gi(),n}function sm(e,t){Ne=null,q.H=ni,t===Go||t===ou?(t=Fp(),et=3):t===gc?(t=Fp(),et=4):et=t===Wc?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,Rr=t,Ie===null&&(yt=1,yu(e,Wr(t,e.current)))}function cm(){var e=_r.current;return e===null?!0:(Ue&4194048)===Ue?ln===null:(Ue&62914560)===Ue||(Ue&536870912)!==0?e===ln:!1}function dm(){var e=q.H;return q.H=ni,e===null?ni:e}function fm(){var e=q.A;return q.A=wy,e}function _u(){yt=4,Ca||(Ue&4194048)!==Ue&&_r.current!==null||(ol=!0),(Fa&134217727)===0&&(go&134217727)===0||lt===null||Aa(lt,Ue,Or,!1)}function pd(e,t,n){var a=Ze;Ze|=2;var u=dm(),c=fm();(lt!==e||Ue!==t)&&(Bu=null,ul(e,t)),t=!1;var p=yt;e:do try{if(et!==0&&Ie!==null){var m=Ie,x=Rr;switch(et){case 8:fd(),p=6;break e;case 3:case 2:case 9:case 6:_r.current===null&&(t=!0);var j=et;if(et=0,Rr=null,sl(e,m,x,j),n&&ol){p=0;break e}break;default:j=et,et=0,Rr=null,sl(e,m,x,j)}}Cy(),p=yt;break}catch(U){sm(e,U)}while(!0);return t&&e.shellSuspendCounter++,Tn=lo=null,Ze=a,q.H=u,q.A=c,Ie===null&&(lt=null,Ue=0,Gi()),p}function Cy(){for(;Ie!==null;)pm(Ie)}function Fy(e,t){var n=Ze;Ze|=2;var a=dm(),u=fm();lt!==e||Ue!==t?(Bu=null,Au=$t()+500,ul(e,t)):ol=Dn(e,t);e:do try{if(et!==0&&Ie!==null){t=Ie;var c=Rr;t:switch(et){case 1:et=0,Rr=null,sl(e,t,c,1);break;case 2:case 9:if(Ep(c)){et=0,Rr=null,hm(t);break}t=function(){et!==2&&et!==9||lt!==e||(et=7),wn(e)},c.then(t,t);break e;case 3:et=7;break e;case 4:et=5;break e;case 7:Ep(c)?(et=0,Rr=null,hm(t)):(et=0,Rr=null,sl(e,t,c,7));break;case 5:var p=null;switch(Ie.tag){case 26:p=Ie.memoizedState;case 5:case 27:var m=Ie;if(p?tg(p):m.stateNode.complete){et=0,Rr=null;var x=m.sibling;if(x!==null)Ie=x;else{var j=m.return;j!==null?(Ie=j,ju(j)):Ie=null}break t}}et=0,Rr=null,sl(e,t,c,5);break;case 6:et=0,Rr=null,sl(e,t,c,6);break;case 8:fd(),yt=6;break e;default:throw Error(s(462))}}Sy();break}catch(U){sm(e,U)}while(!0);return Tn=lo=null,q.H=a,q.A=u,Ze=n,Ie!==null?0:(lt=null,Ue=0,Gi(),yt)}function Sy(){for(;Ie!==null&&!kt();)pm(Ie)}function pm(e){var t=Th(e.alternate,e,Qn);e.memoizedProps=e.pendingProps,t===null?ju(e):Ie=t}function hm(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=_h(n,t,t.pendingProps,t.type,void 0,Ue);break;case 11:t=_h(n,t,t.pendingProps,t.type.render,t.ref,Ue);break;case 5:Ac(t);default:Ih(n,t),t=Ie=fp(t,Qn),t=Th(n,t,Qn)}e.memoizedProps=e.pendingProps,t===null?ju(e):Ie=t}function sl(e,t,n,a){Tn=lo=null,Ac(t),Yo=null,Jl=0;var u=t.return;try{if(hy(e,u,t,n,Ue)){yt=1,yu(e,Wr(n,e.current)),Ie=null;return}}catch(c){if(u!==null)throw Ie=u,c;yt=1,yu(e,Wr(n,e.current)),Ie=null;return}t.flags&32768?(Ve||a===1?e=!0:ol||(Ue&536870912)!==0?e=!1:(Ca=e=!0,(a===2||a===9||a===3||a===6)&&(a=_r.current,a!==null&&a.tag===13&&(a.flags|=16384))),mm(t,e)):ju(t)}function ju(e){var t=e;do{if((t.flags&32768)!==0){mm(t,Ca);return}e=t.return;var n=vy(t.alternate,t,Qn);if(n!==null){Ie=n;return}if(t=t.sibling,t!==null){Ie=t;return}Ie=t=e}while(t!==null);yt===0&&(yt=5)}function mm(e,t){do{var n=by(e.alternate,e);if(n!==null){n.flags&=32767,Ie=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Ie=e;return}Ie=e=n}while(e!==null);yt=6,Ie=null}function gm(e,t,n,a,u,c,p,m,x){e.cancelPendingCommit=null;do Ru();while(Tt!==0);if((Ze&6)!==0)throw Error(s(327));if(t!==null){if(t===e.current)throw Error(s(177));if(c=t.lanes|t.childLanes,c|=tc,zl(e,n,c,p,m,x),e===lt&&(Ie=lt=null,Ue=0),il=t,Da=e,Kn=n,sd=c,cd=u,om=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,Ny(We,function(){return wm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=q.T,q.T=null,u=I.p,I.p=2,p=Ze,Ze|=4;try{yy(e,t,n)}finally{Ze=p,I.p=u,q.T=a}}Tt=1,vm(),bm(),ym()}}function vm(){if(Tt===1){Tt=0;var e=Da,t=il,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=q.T,q.T=null;var a=I.p;I.p=2;var u=Ze;Ze|=4;try{Gh(t,e);var c=Ed,p=np(e.containerInfo),m=c.focusedElem,x=c.selectionRange;if(p!==m&&m&&m.ownerDocument&&rp(m.ownerDocument.documentElement,m)){if(x!==null&&Xs(m)){var j=x.start,U=x.end;if(U===void 0&&(U=j),"selectionStart"in m)m.selectionStart=j,m.selectionEnd=Math.min(U,m.value.length);else{var K=m.ownerDocument||document,z=K&&K.defaultView||window;if(z.getSelection){var L=z.getSelection(),fe=m.textContent.length,Se=Math.min(x.start,fe),at=x.end===void 0?Se:Math.min(x.end,fe);!L.extend&&Se>at&&(p=at,at=Se,Se=p);var B=tp(m,Se),S=tp(m,at);if(B&&S&&(L.rangeCount!==1||L.anchorNode!==B.node||L.anchorOffset!==B.offset||L.focusNode!==S.node||L.focusOffset!==S.offset)){var _=K.createRange();_.setStart(B.node,B.offset),L.removeAllRanges(),Se>at?(L.addRange(_),L.extend(S.node,S.offset)):(_.setEnd(S.node,S.offset),L.addRange(_))}}}}for(K=[],L=m;L=L.parentNode;)L.nodeType===1&&K.push({element:L,left:L.scrollLeft,top:L.scrollTop});for(typeof m.focus=="function"&&m.focus(),m=0;m<K.length;m++){var V=K[m];V.element.scrollLeft=V.left,V.element.scrollTop=V.top}}Qu=!!xd,Ed=xd=null}finally{Ze=u,I.p=a,q.T=n}}e.current=t,Tt=2}}function bm(){if(Tt===2){Tt=0;var e=Da,t=il,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=q.T,q.T=null;var a=I.p;I.p=2;var u=Ze;Ze|=4;try{Hh(e,t.alternate,t)}finally{Ze=u,I.p=a,q.T=n}}Tt=3}}function ym(){if(Tt===4||Tt===3){Tt=0,Lr();var e=Da,t=il,n=Kn,a=om;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?Tt=5:(Tt=0,il=Da=null,km(e,e.pendingLanes));var u=e.pendingLanes;if(u===0&&(Sa=null),Dt(n),t=t.stateNode,Ot&&typeof Ot.onCommitFiberRoot=="function")try{Ot.onCommitFiberRoot(dn,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=q.T,u=I.p,I.p=2,q.T=null;try{for(var c=e.onRecoverableError,p=0;p<a.length;p++){var m=a[p];c(m.value,{componentStack:m.stack})}}finally{q.T=t,I.p=u}}(Kn&3)!==0&&Ru(),wn(e),u=e.pendingLanes,(n&261930)!==0&&(u&42)!==0?e===dd?fi++:(fi=0,dd=e):fi=0,pi(0)}}function km(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Ql(t)))}function Ru(){return vm(),bm(),ym(),wm()}function wm(){if(Tt!==5)return!1;var e=Da,t=sd;sd=0;var n=Dt(Kn),a=q.T,u=I.p;try{I.p=32>n?32:n,q.T=null,n=cd,cd=null;var c=Da,p=Kn;if(Tt=0,il=Da=null,Kn=0,(Ze&6)!==0)throw Error(s(331));var m=Ze;if(Ze|=4,rm(c.current),Zh(c,c.current,p,n),Ze=m,pi(0,!1),Ot&&typeof Ot.onPostCommitFiberRoot=="function")try{Ot.onPostCommitFiberRoot(dn,c)}catch{}return!0}finally{I.p=u,q.T=a,km(e,t)}}function xm(e,t,n){t=Wr(n,t),t=qc(e.stateNode,t,2),e=ka(e,t,2),e!==null&&(en(e,2),wn(e))}function tt(e,t,n){if(e.tag===3)xm(e,e,n);else for(;t!==null;){if(t.tag===3){xm(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(Sa===null||!Sa.has(a))){e=Wr(n,e),n=Eh(2),a=ka(t,n,2),a!==null&&(Ch(n,a,t,e),en(a,2),wn(a));break}}t=t.return}}function hd(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new xy;var u=new Set;a.set(t,u)}else u=a.get(t),u===void 0&&(u=new Set,a.set(t,u));u.has(n)||(ld=!0,u.add(n),e=Dy.bind(null,e,t,n),t.then(e,e))}function Dy(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,lt===e&&(Ue&n)===n&&(yt===4||yt===3&&(Ue&62914560)===Ue&&300>$t()-Du?(Ze&2)===0&&ul(e,0):id|=n,ll===Ue&&(ll=0)),wn(e)}function Em(e,t){t===0&&(t=zt()),e=no(e,t),e!==null&&(en(e,t),wn(e))}function Ay(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),Em(e,n)}function By(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,u=e.memoizedState;u!==null&&(n=u.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(s(314))}a!==null&&a.delete(t),Em(e,n)}function Ny(e,t){return Be(e,t)}var Ou=null,cl=null,md=!1,zu=!1,gd=!1,Ba=0;function wn(e){e!==cl&&e.next===null&&(cl===null?Ou=cl=e:cl=cl.next=e),zu=!0,md||(md=!0,jy())}function pi(e,t){if(!gd&&zu){gd=!0;do for(var n=!1,a=Ou;a!==null;){if(e!==0){var u=a.pendingLanes;if(u===0)var c=0;else{var p=a.suspendedLanes,m=a.pingedLanes;c=(1<<31-Zt(42|e)+1)-1,c&=u&~(p&~m),c=c&201326741?c&201326741|1:c?c|2:0}c!==0&&(n=!0,Dm(a,c))}else c=Ue,c=Sn(a,a===lt?c:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(c&3)===0||Dn(a,c)||(n=!0,Dm(a,c));a=a.next}while(n);gd=!1}}function _y(){Cm()}function Cm(){zu=md=!1;var e=0;Ba!==0&&My()&&(e=Ba);for(var t=$t(),n=null,a=Ou;a!==null;){var u=a.next,c=Fm(a,t);c===0?(a.next=null,n===null?Ou=u:n.next=u,u===null&&(cl=n)):(n=a,(e!==0||(c&3)!==0)&&(zu=!0)),a=u}Tt!==0&&Tt!==5||pi(e),Ba!==0&&(Ba=0)}function Fm(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,u=e.expirationTimes,c=e.pendingLanes&-62914561;0<c;){var p=31-Zt(c),m=1<<p,x=u[p];x===-1?((m&n)===0||(m&a)!==0)&&(u[p]=jo(m,t)):x<=t&&(e.expiredLanes|=m),c&=~m}if(t=lt,n=Ue,n=Sn(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(et===2||et===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&$e(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||Dn(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&$e(a),Dt(n)){case 2:case 8:n=Ha;break;case 32:n=We;break;case 268435456:n=No;break;default:n=We}return a=Sm.bind(null,e),n=Be(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&$e(a),e.callbackPriority=2,e.callbackNode=null,2}function Sm(e,t){if(Tt!==0&&Tt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(Ru()&&e.callbackNode!==n)return null;var a=Ue;return a=Sn(e,e===lt?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(im(e,a,t),Fm(e,$t()),e.callbackNode!=null&&e.callbackNode===n?Sm.bind(null,e):null)}function Dm(e,t){if(Ru())return null;im(e,t,!0)}function jy(){Uy(function(){(Ze&6)!==0?Be(Va,_y):Cm()})}function vd(){if(Ba===0){var e=Jo;e===0&&(e=oa,oa<<=1,(oa&261888)===0&&(oa=256)),Ba=e}return Ba}function Am(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:Po(""+e)}function Bm(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function Ry(e,t,n,a,u){if(t==="submit"&&n&&n.stateNode===u){var c=Am((u[wt]||null).action),p=a.submitter;p&&(t=(t=p[wt]||null)?Am(t.formAction):p.getAttribute("formAction"),t!==null&&(c=t,p=null));var m=new se("action","action",null,a,u);e.push({event:m,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if(Ba!==0){var x=p?Bm(u,p):new FormData(u);Tc(n,{pending:!0,data:x,method:u.method,action:c},null,x)}}else typeof c=="function"&&(m.preventDefault(),x=p?Bm(u,p):new FormData(u),Tc(n,{pending:!0,data:x,method:u.method,action:c},c,x))},currentTarget:u}]})}}for(Tu=0;Tu<ec.length;Tu++)Pu=ec[Tu],Nm=Pu.toLowerCase(),_m=Pu[0].toUpperCase()+Pu.slice(1),on(Nm,"on"+_m);var Pu,Nm,_m,Tu;on(lp,"onAnimationEnd"),on(ip,"onAnimationIteration"),on(up,"onAnimationStart"),on("dblclick","onDoubleClick"),on("focusin","onFocus"),on("focusout","onBlur"),on(Gb,"onTransitionRun"),on(Yb,"onTransitionStart"),on(Zb,"onTransitionCancel"),on(sp,"onTransitionEnd"),gt("onMouseEnter",["mouseout","mouseover"]),gt("onMouseLeave",["mouseout","mouseover"]),gt("onPointerEnter",["pointerout","pointerover"]),gt("onPointerLeave",["pointerout","pointerover"]),Ir("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),Ir("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),Ir("onBeforeInput",["compositionend","keypress","textInput","paste"]),Ir("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),Ir("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),Ir("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var hi="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Oy=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(hi));function jm(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],u=a.event;a=a.listeners;e:{var c=void 0;if(t)for(var p=a.length-1;0<=p;p--){var m=a[p],x=m.instance,j=m.currentTarget;if(m=m.listener,x!==c&&u.isPropagationStopped())break e;c=m,u.currentTarget=j;try{c(u)}catch(U){Xi(U)}u.currentTarget=null,c=x}else for(p=0;p<a.length;p++){if(m=a[p],x=m.instance,j=m.currentTarget,m=m.listener,x!==c&&u.isPropagationStopped())break e;c=m,u.currentTarget=j;try{c(u)}catch(U){Xi(U)}u.currentTarget=null,c=x}}}}function Me(e,t){var n=t[hn];n===void 0&&(n=t[hn]=new Set);var a=e+"__bubble";n.has(a)||(Rm(t,e,2,!1),n.add(a))}function bd(e,t,n){var a=0;t&&(a|=4),Rm(n,e,a,t)}var Lu="_reactListening"+Math.random().toString(36).slice(2);function yd(e){if(!e[Lu]){e[Lu]=!0,sa.forEach(function(n){n!=="selectionchange"&&(Oy.has(n)||bd(n,!1,e),bd(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Lu]||(t[Lu]=!0,bd("selectionchange",!1,t))}}function Rm(e,t,n,a){switch(ug(t)){case 2:var u=uk;break;case 8:u=sk;break;default:u=Od}n=u.bind(null,t,n,e),u=void 0,!Rn||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(u=!0),a?u!==void 0?e.addEventListener(t,n,{capture:!0,passive:u}):e.addEventListener(t,n,!0):u!==void 0?e.addEventListener(t,n,{passive:u}):e.addEventListener(t,n,!1)}function kd(e,t,n,a,u){var c=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var m=a.stateNode.containerInfo;if(m===u)break;if(p===4)for(p=a.return;p!==null;){var x=p.tag;if((x===3||x===4)&&p.stateNode.containerInfo===u)return;p=p.return}for(;m!==null;){if(p=Nn(m),p===null)return;if(x=p.tag,x===5||x===6||x===26||x===27){a=c=p;continue e}m=m.parentNode}}a=a.return}Ll(function(){var j=c,U=To(n),K=[];e:{var z=cp.get(e);if(z!==void 0){var L=se,fe=e;switch(e){case"keypress":if(eo(n)===0)break e;case"keydown":case"keyup":L=Bb;break;case"focusin":fe="focus",L=Vs;break;case"focusout":fe="blur",L=Vs;break;case"beforeblur":case"afterblur":L=Vs;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":L=Mf;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":L=vb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":L=jb;break;case lp:case ip:case up:L=kb;break;case sp:L=Ob;break;case"scroll":case"scrollend":L=it;break;case"wheel":L=Pb;break;case"copy":case"cut":case"paste":L=xb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":L=Uf;break;case"toggle":case"beforetoggle":L=Lb}var Se=(t&4)!==0,at=!Se&&(e==="scroll"||e==="scrollend"),B=Se?z!==null?z+"Capture":null:z;Se=[];for(var S=j,_;S!==null;){var V=S;if(_=V.stateNode,V=V.tag,V!==5&&V!==26&&V!==27||_===null||B===null||(V=Ya(S,B),V!=null&&Se.push(mi(S,V,_))),at)break;S=S.return}0<Se.length&&(z=new L(z,fe,null,n,U),K.push({event:z,listeners:Se}))}}if((t&7)===0){e:{if(z=e==="mouseover"||e==="pointerover",L=e==="mouseout"||e==="pointerout",z&&n!==Ga&&(fe=n.relatedTarget||n.fromElement)&&(Nn(fe)||fe[pr]))break e;if((L||z)&&(z=U.window===U?U:(z=U.ownerDocument)?z.defaultView||z.parentWindow:window,L?(fe=n.relatedTarget||n.toElement,L=j,fe=fe?Nn(fe):null,fe!==null&&(at=f(fe),Se=fe.tag,fe!==at||Se!==5&&Se!==27&&Se!==6)&&(fe=null)):(L=null,fe=j),L!==fe)){if(Se=Mf,V="onMouseLeave",B="onMouseEnter",S="mouse",(e==="pointerout"||e==="pointerover")&&(Se=Uf,V="onPointerLeave",B="onPointerEnter",S="pointer"),at=L==null?z:De(L),_=fe==null?z:De(fe),z=new Se(V,S+"leave",L,n,U),z.target=at,z.relatedTarget=_,V=null,Nn(U)===j&&(Se=new Se(B,S+"enter",fe,n,U),Se.target=_,Se.relatedTarget=at,V=Se),at=V,L&&fe)t:{for(Se=zy,B=L,S=fe,_=0,V=B;V;V=Se(V))_++;V=0;for(var ye=S;ye;ye=Se(ye))V++;for(;0<_-V;)B=Se(B),_--;for(;0<V-_;)S=Se(S),V--;for(;_--;){if(B===S||S!==null&&B===S.alternate){Se=B;break t}B=Se(B),S=Se(S)}Se=null}else Se=null;L!==null&&Om(K,z,L,Se,!1),fe!==null&&at!==null&&Om(K,at,fe,Se,!0)}}e:{if(z=j?De(j):window,L=z.nodeName&&z.nodeName.toLowerCase(),L==="select"||L==="input"&&z.type==="file")var Ge=Xf;else if(Kf(z))if(Gf)Ge=Kb;else{Ge=Hb;var me=Vb}else L=z.nodeName,!L||L.toLowerCase()!=="input"||z.type!=="checkbox"&&z.type!=="radio"?j&&zo(j.elementType)&&(Ge=Xf):Ge=Qb;if(Ge&&(Ge=Ge(e,j))){Jf(K,Ge,n,U);break e}me&&me(e,z,j),e==="focusout"&&j&&z.type==="number"&&j.memoizedProps.value!=null&&Ro(z,"number",z.value)}switch(me=j?De(j):window,e){case"focusin":(Kf(me)||me.contentEditable==="true")&&($o=me,Gs=j,Wl=null);break;case"focusout":Wl=Gs=$o=null;break;case"mousedown":Ys=!0;break;case"contextmenu":case"mouseup":case"dragend":Ys=!1,ap(K,n,U);break;case"selectionchange":if(Xb)break;case"keydown":case"keyup":ap(K,n,U)}var je;if(Qs)e:{switch(e){case"compositionstart":var qe="onCompositionStart";break e;case"compositionend":qe="onCompositionEnd";break e;case"compositionupdate":qe="onCompositionUpdate";break e}qe=void 0}else Mo?Hf(e,n)&&(qe="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(qe="onCompositionStart");qe&&(qf&&n.locale!=="ko"&&(Mo||qe!=="onCompositionStart"?qe==="onCompositionEnd"&&Mo&&(je=Il()):(an=U,Io="value"in an?an.value:an.textContent,Mo=!0)),me=Iu(j,qe),0<me.length&&(qe=new $f(qe,e,null,n,U),K.push({event:qe,listeners:me}),je?qe.data=je:(je=Qf(n),je!==null&&(qe.data=je)))),(je=Mb?$b(e,n):Ub(e,n))&&(qe=Iu(j,"onBeforeInput"),0<qe.length&&(me=new $f("onBeforeInput","beforeinput",null,n,U),K.push({event:me,listeners:qe}),me.data=je)),Ry(K,e,j,n,U)}jm(K,t)})}function mi(e,t,n){return{instance:e,listener:t,currentTarget:n}}function Iu(e,t){for(var n=t+"Capture",a=[];e!==null;){var u=e,c=u.stateNode;if(u=u.tag,u!==5&&u!==26&&u!==27||c===null||(u=Ya(e,n),u!=null&&a.unshift(mi(e,u,c)),u=Ya(e,t),u!=null&&a.push(mi(e,u,c))),e.tag===3)return a;e=e.return}return[]}function zy(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Om(e,t,n,a,u){for(var c=t._reactName,p=[];n!==null&&n!==a;){var m=n,x=m.alternate,j=m.stateNode;if(m=m.tag,x!==null&&x===a)break;m!==5&&m!==26&&m!==27||j===null||(x=j,u?(j=Ya(n,c),j!=null&&p.unshift(mi(n,j,x))):u||(j=Ya(n,c),j!=null&&p.push(mi(n,j,x)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var Py=/\r\n?/g,Ty=/\u0000|\uFFFD/g;function zm(e){return(typeof e=="string"?e:""+e).replace(Py,`
`).replace(Ty,"")}function Pm(e,t){return t=zm(t),zm(e)===t}function nt(e,t,n,a,u,c){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||gr(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&gr(e,""+a);break;case"className":Xa(e,"class",a);break;case"tabIndex":Xa(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":Xa(e,n,a);break;case"style":Qi(e,a,c);break;case"data":if(t!=="object"){Xa(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=Po(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof c=="function"&&(n==="formAction"?(t!=="input"&&nt(e,t,"name",u.name,u,null),nt(e,t,"formEncType",u.formEncType,u,null),nt(e,t,"formMethod",u.formMethod,u,null),nt(e,t,"formTarget",u.formTarget,u,null)):(nt(e,t,"encType",u.encType,u,null),nt(e,t,"method",u.method,u,null),nt(e,t,"target",u.target,u,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=Po(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=nn);break;case"onScroll":a!=null&&Me("scroll",e);break;case"onScrollEnd":a!=null&&Me("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(s(61));if(n=a.__html,n!=null){if(u.children!=null)throw Error(s(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=Po(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":Me("beforetoggle",e),Me("toggle",e),Mr(e,"popover",a);break;case"xlinkActuate":rn(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":rn(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":rn(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":rn(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":rn(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":rn(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":rn(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":rn(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":rn(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":Mr(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=qs.get(n)||n,Mr(e,n,a))}}function wd(e,t,n,a,u,c){switch(n){case"style":Qi(e,a,c);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(s(61));if(n=a.__html,n!=null){if(u.children!=null)throw Error(s(60));e.innerHTML=n}}break;case"children":typeof a=="string"?gr(e,a):(typeof a=="number"||typeof a=="bigint")&&gr(e,""+a);break;case"onScroll":a!=null&&Me("scroll",e);break;case"onScrollEnd":a!=null&&Me("scrollend",e);break;case"onClick":a!=null&&(e.onclick=nn);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!vn.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(u=n.endsWith("Capture"),t=n.slice(2,u?n.length-7:void 0),c=e[wt]||null,c=c!=null?c[n]:null,typeof c=="function"&&e.removeEventListener(t,c,u),typeof a=="function")){typeof c!="function"&&c!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,u);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):Mr(e,n,a)}}}function Xt(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":Me("error",e),Me("load",e);var a=!1,u=!1,c;for(c in n)if(n.hasOwnProperty(c)){var p=n[c];if(p!=null)switch(c){case"src":a=!0;break;case"srcSet":u=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(s(137,t));default:nt(e,t,c,p,n,null)}}u&&nt(e,t,"srcSet",n.srcSet,n,null),a&&nt(e,t,"src",n.src,n,null);return;case"input":Me("invalid",e);var m=c=p=u=null,x=null,j=null;for(a in n)if(n.hasOwnProperty(a)){var U=n[a];if(U!=null)switch(a){case"name":u=U;break;case"type":p=U;break;case"checked":x=U;break;case"defaultChecked":j=U;break;case"value":c=U;break;case"defaultValue":m=U;break;case"children":case"dangerouslySetInnerHTML":if(U!=null)throw Error(s(137,t));break;default:nt(e,t,a,U,n,null)}}jn(e,c,m,x,j,p,u,!1);return;case"select":Me("invalid",e),a=p=c=null;for(u in n)if(n.hasOwnProperty(u)&&(m=n[u],m!=null))switch(u){case"value":c=m;break;case"defaultValue":p=m;break;case"multiple":a=m;default:nt(e,t,u,m,n,null)}t=c,n=p,e.multiple=!!a,t!=null?Ur(e,!!a,t,!1):n!=null&&Ur(e,!!a,n,!0);return;case"textarea":Me("invalid",e),c=u=a=null;for(p in n)if(n.hasOwnProperty(p)&&(m=n[p],m!=null))switch(p){case"value":a=m;break;case"defaultValue":u=m;break;case"children":c=m;break;case"dangerouslySetInnerHTML":if(m!=null)throw Error(s(91));break;default:nt(e,t,p,m,n,null)}Oo(e,a,u,c);return;case"option":for(x in n)if(n.hasOwnProperty(x)&&(a=n[x],a!=null))switch(x){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:nt(e,t,x,a,n,null)}return;case"dialog":Me("beforetoggle",e),Me("toggle",e),Me("cancel",e),Me("close",e);break;case"iframe":case"object":Me("load",e);break;case"video":case"audio":for(a=0;a<hi.length;a++)Me(hi[a],e);break;case"image":Me("error",e),Me("load",e);break;case"details":Me("toggle",e);break;case"embed":case"source":case"link":Me("error",e),Me("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(j in n)if(n.hasOwnProperty(j)&&(a=n[j],a!=null))switch(j){case"children":case"dangerouslySetInnerHTML":throw Error(s(137,t));default:nt(e,t,j,a,n,null)}return;default:if(zo(t)){for(U in n)n.hasOwnProperty(U)&&(a=n[U],a!==void 0&&wd(e,t,U,a,n,void 0));return}}for(m in n)n.hasOwnProperty(m)&&(a=n[m],a!=null&&nt(e,t,m,a,n,null))}function Ly(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var u=null,c=null,p=null,m=null,x=null,j=null,U=null;for(L in n){var K=n[L];if(n.hasOwnProperty(L)&&K!=null)switch(L){case"checked":break;case"value":break;case"defaultValue":x=K;default:a.hasOwnProperty(L)||nt(e,t,L,null,a,K)}}for(var z in a){var L=a[z];if(K=n[z],a.hasOwnProperty(z)&&(L!=null||K!=null))switch(z){case"type":c=L;break;case"name":u=L;break;case"checked":j=L;break;case"defaultChecked":U=L;break;case"value":p=L;break;case"defaultValue":m=L;break;case"children":case"dangerouslySetInnerHTML":if(L!=null)throw Error(s(137,t));break;default:L!==K&&nt(e,t,z,L,a,K)}}$r(e,p,m,x,j,U,c,u);return;case"select":L=p=m=z=null;for(c in n)if(x=n[c],n.hasOwnProperty(c)&&x!=null)switch(c){case"value":break;case"multiple":L=x;default:a.hasOwnProperty(c)||nt(e,t,c,null,a,x)}for(u in a)if(c=a[u],x=n[u],a.hasOwnProperty(u)&&(c!=null||x!=null))switch(u){case"value":z=c;break;case"defaultValue":m=c;break;case"multiple":p=c;default:c!==x&&nt(e,t,u,c,a,x)}t=m,n=p,a=L,z!=null?Ur(e,!!n,z,!1):!!a!=!!n&&(t!=null?Ur(e,!!n,t,!0):Ur(e,!!n,n?[]:"",!1));return;case"textarea":L=z=null;for(m in n)if(u=n[m],n.hasOwnProperty(m)&&u!=null&&!a.hasOwnProperty(m))switch(m){case"value":break;case"children":break;default:nt(e,t,m,null,a,u)}for(p in a)if(u=a[p],c=n[p],a.hasOwnProperty(p)&&(u!=null||c!=null))switch(p){case"value":z=u;break;case"defaultValue":L=u;break;case"children":break;case"dangerouslySetInnerHTML":if(u!=null)throw Error(s(91));break;default:u!==c&&nt(e,t,p,u,a,c)}Wi(e,z,L);return;case"option":for(var fe in n)if(z=n[fe],n.hasOwnProperty(fe)&&z!=null&&!a.hasOwnProperty(fe))switch(fe){case"selected":e.selected=!1;break;default:nt(e,t,fe,null,a,z)}for(x in a)if(z=a[x],L=n[x],a.hasOwnProperty(x)&&z!==L&&(z!=null||L!=null))switch(x){case"selected":e.selected=z&&typeof z!="function"&&typeof z!="symbol";break;default:nt(e,t,x,z,a,L)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var Se in n)z=n[Se],n.hasOwnProperty(Se)&&z!=null&&!a.hasOwnProperty(Se)&&nt(e,t,Se,null,a,z);for(j in a)if(z=a[j],L=n[j],a.hasOwnProperty(j)&&z!==L&&(z!=null||L!=null))switch(j){case"children":case"dangerouslySetInnerHTML":if(z!=null)throw Error(s(137,t));break;default:nt(e,t,j,z,a,L)}return;default:if(zo(t)){for(var at in n)z=n[at],n.hasOwnProperty(at)&&z!==void 0&&!a.hasOwnProperty(at)&&wd(e,t,at,void 0,a,z);for(U in a)z=a[U],L=n[U],!a.hasOwnProperty(U)||z===L||z===void 0&&L===void 0||wd(e,t,U,z,a,L);return}}for(var B in n)z=n[B],n.hasOwnProperty(B)&&z!=null&&!a.hasOwnProperty(B)&&nt(e,t,B,null,a,z);for(K in a)z=a[K],L=n[K],!a.hasOwnProperty(K)||z===L||z==null&&L==null||nt(e,t,K,z,a,L)}function Tm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function Iy(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var u=n[a],c=u.transferSize,p=u.initiatorType,m=u.duration;if(c&&m&&Tm(p)){for(p=0,m=u.responseEnd,a+=1;a<n.length;a++){var x=n[a],j=x.startTime;if(j>m)break;var U=x.transferSize,K=x.initiatorType;U&&Tm(K)&&(x=x.responseEnd,p+=U*(x<m?1:(m-j)/(x-j)))}if(--a,t+=8*(c+p)/(u.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var xd=null,Ed=null;function Mu(e){return e.nodeType===9?e:e.ownerDocument}function Lm(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Im(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function Cd(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var Fd=null;function My(){var e=window.event;return e&&e.type==="popstate"?e===Fd?!1:(Fd=e,!0):(Fd=null,!1)}var Mm=typeof setTimeout=="function"?setTimeout:void 0,$y=typeof clearTimeout=="function"?clearTimeout:void 0,$m=typeof Promise=="function"?Promise:void 0,Uy=typeof queueMicrotask=="function"?queueMicrotask:typeof $m<"u"?function(e){return $m.resolve(null).then(e).catch(qy)}:Mm;function qy(e){setTimeout(function(){throw e})}function Na(e){return e==="head"}function Um(e,t){var n=t,a=0;do{var u=n.nextSibling;if(e.removeChild(n),u&&u.nodeType===8)if(n=u.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(u),hl(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")gi(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,gi(n);for(var c=n.firstChild;c;){var p=c.nextSibling,m=c.nodeName;c[mn]||m==="SCRIPT"||m==="STYLE"||m==="LINK"&&c.rel.toLowerCase()==="stylesheet"||n.removeChild(c),c=p}}else n==="body"&&gi(e.ownerDocument.body);n=u}while(n);hl(t)}function qm(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function Sd(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":Sd(n),gn(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function Wy(e,t,n,a){for(;e.nodeType===1;){var u=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[mn])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(c=e.getAttribute("rel"),c==="stylesheet"&&e.hasAttribute("data-precedence")||c!==u.rel||e.getAttribute("href")!==(u.href==null||u.href===""?null:u.href)||e.getAttribute("crossorigin")!==(u.crossOrigin==null?null:u.crossOrigin)||e.getAttribute("title")!==(u.title==null?null:u.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(c=e.getAttribute("src"),(c!==(u.src==null?null:u.src)||e.getAttribute("type")!==(u.type==null?null:u.type)||e.getAttribute("crossorigin")!==(u.crossOrigin==null?null:u.crossOrigin))&&c&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var c=u.name==null?null:""+u.name;if(u.type==="hidden"&&e.getAttribute("name")===c)return e}else return e;if(e=Kr(e.nextSibling),e===null)break}return null}function Vy(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Kr(e.nextSibling),e===null))return null;return e}function Wm(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Kr(e.nextSibling),e===null))return null;return e}function Dd(e){return e.data==="$?"||e.data==="$~"}function Ad(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function Hy(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Kr(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var Bd=null;function Vm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Kr(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function Hm(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function Qm(e,t,n){switch(t=Mu(n),e){case"html":if(e=t.documentElement,!e)throw Error(s(452));return e;case"head":if(e=t.head,!e)throw Error(s(453));return e;case"body":if(e=t.body,!e)throw Error(s(454));return e;default:throw Error(s(451))}}function gi(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);gn(e)}var Jr=new Map,Km=new Set;function $u(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var Jn=I.d;I.d={f:Qy,r:Ky,D:Jy,C:Xy,L:Gy,m:Yy,X:ek,S:Zy,M:tk};function Qy(){var e=Jn.f(),t=Nu();return e||t}function Ky(e){var t=Dr(e);t!==null&&t.tag===5&&t.type==="form"?sh(t):Jn.r(e)}var dl=typeof document>"u"?null:document;function Jm(e,t,n){var a=dl;if(a&&typeof t=="string"&&t){var u=mr(t);u='link[rel="'+e+'"][href="'+u+'"]',typeof n=="string"&&(u+='[crossorigin="'+n+'"]'),Km.has(u)||(Km.add(u),e={rel:e,crossOrigin:n,href:t},a.querySelector(u)===null&&(t=a.createElement("link"),Xt(t,"link",e),xt(t),a.head.appendChild(t)))}}function Jy(e){Jn.D(e),Jm("dns-prefetch",e,null)}function Xy(e,t){Jn.C(e,t),Jm("preconnect",e,t)}function Gy(e,t,n){Jn.L(e,t,n);var a=dl;if(a&&e&&t){var u='link[rel="preload"][as="'+mr(t)+'"]';t==="image"&&n&&n.imageSrcSet?(u+='[imagesrcset="'+mr(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(u+='[imagesizes="'+mr(n.imageSizes)+'"]')):u+='[href="'+mr(e)+'"]';var c=u;switch(t){case"style":c=fl(e);break;case"script":c=pl(e)}Jr.has(c)||(e=k({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),Jr.set(c,e),a.querySelector(u)!==null||t==="style"&&a.querySelector(vi(c))||t==="script"&&a.querySelector(bi(c))||(t=a.createElement("link"),Xt(t,"link",e),xt(t),a.head.appendChild(t)))}}function Yy(e,t){Jn.m(e,t);var n=dl;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",u='link[rel="modulepreload"][as="'+mr(a)+'"][href="'+mr(e)+'"]',c=u;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":c=pl(e)}if(!Jr.has(c)&&(e=k({rel:"modulepreload",href:e},t),Jr.set(c,e),n.querySelector(u)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(bi(c)))return}a=n.createElement("link"),Xt(a,"link",e),xt(a),n.head.appendChild(a)}}}function Zy(e,t,n){Jn.S(e,t,n);var a=dl;if(a&&e){var u=ua(a).hoistableStyles,c=fl(e);t=t||"default";var p=u.get(c);if(!p){var m={loading:0,preload:null};if(p=a.querySelector(vi(c)))m.loading=5;else{e=k({rel:"stylesheet",href:e,"data-precedence":t},n),(n=Jr.get(c))&&Nd(e,n);var x=p=a.createElement("link");xt(x),Xt(x,"link",e),x._p=new Promise(function(j,U){x.onload=j,x.onerror=U}),x.addEventListener("load",function(){m.loading|=1}),x.addEventListener("error",function(){m.loading|=2}),m.loading|=4,Uu(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:m},u.set(c,p)}}}function ek(e,t){Jn.X(e,t);var n=dl;if(n&&e){var a=ua(n).hoistableScripts,u=pl(e),c=a.get(u);c||(c=n.querySelector(bi(u)),c||(e=k({src:e,async:!0},t),(t=Jr.get(u))&&_d(e,t),c=n.createElement("script"),xt(c),Xt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(u,c))}}function tk(e,t){Jn.M(e,t);var n=dl;if(n&&e){var a=ua(n).hoistableScripts,u=pl(e),c=a.get(u);c||(c=n.querySelector(bi(u)),c||(e=k({src:e,async:!0,type:"module"},t),(t=Jr.get(u))&&_d(e,t),c=n.createElement("script"),xt(c),Xt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(u,c))}}function Xm(e,t,n,a){var u=(u=ne.current)?$u(u):null;if(!u)throw Error(s(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=fl(n.href),n=ua(u).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=fl(n.href);var c=ua(u).hoistableStyles,p=c.get(e);if(p||(u=u.ownerDocument||u,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},c.set(e,p),(c=u.querySelector(vi(e)))&&!c._p&&(p.instance=c,p.state.loading=5),Jr.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},Jr.set(e,n),c||rk(u,e,n,p.state))),t&&a===null)throw Error(s(528,""));return p}if(t&&a!==null)throw Error(s(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=pl(n),n=ua(u).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(s(444,e))}}function fl(e){return'href="'+mr(e)+'"'}function vi(e){return'link[rel="stylesheet"]['+e+"]"}function Gm(e){return k({},e,{"data-precedence":e.precedence,precedence:null})}function rk(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),Xt(t,"link",n),xt(t),e.head.appendChild(t))}function pl(e){return'[src="'+mr(e)+'"]'}function bi(e){return"script[async]"+e}function Ym(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+mr(n.href)+'"]');if(a)return t.instance=a,xt(a),a;var u=k({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),xt(a),Xt(a,"style",u),Uu(a,n.precedence,e),t.instance=a;case"stylesheet":u=fl(n.href);var c=e.querySelector(vi(u));if(c)return t.state.loading|=4,t.instance=c,xt(c),c;a=Gm(n),(u=Jr.get(u))&&Nd(a,u),c=(e.ownerDocument||e).createElement("link"),xt(c);var p=c;return p._p=new Promise(function(m,x){p.onload=m,p.onerror=x}),Xt(c,"link",a),t.state.loading|=4,Uu(c,n.precedence,e),t.instance=c;case"script":return c=pl(n.src),(u=e.querySelector(bi(c)))?(t.instance=u,xt(u),u):(a=n,(u=Jr.get(c))&&(a=k({},n),_d(a,u)),e=e.ownerDocument||e,u=e.createElement("script"),xt(u),Xt(u,"link",a),e.head.appendChild(u),t.instance=u);case"void":return null;default:throw Error(s(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,Uu(a,n.precedence,e));return t.instance}function Uu(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),u=a.length?a[a.length-1]:null,c=u,p=0;p<a.length;p++){var m=a[p];if(m.dataset.precedence===t)c=m;else if(c!==u)break}c?c.parentNode.insertBefore(e,c.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function Nd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function _d(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var qu=null;function Zm(e,t,n){if(qu===null){var a=new Map,u=qu=new Map;u.set(n,a)}else u=qu,a=u.get(n),a||(a=new Map,u.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),u=0;u<n.length;u++){var c=n[u];if(!(c[mn]||c[At]||e==="link"&&c.getAttribute("rel")==="stylesheet")&&c.namespaceURI!=="http://www.w3.org/2000/svg"){var p=c.getAttribute(t)||"";p=e+p;var m=a.get(p);m?m.push(c):a.set(p,[c])}}return a}function eg(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function nk(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function tg(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function ak(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var u=fl(a.href),c=t.querySelector(vi(u));if(c){t=c._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=Wu.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=c,xt(c);return}c=t.ownerDocument||t,a=Gm(a),(u=Jr.get(u))&&Nd(a,u),c=c.createElement("link"),xt(c);var p=c;p._p=new Promise(function(m,x){p.onload=m,p.onerror=x}),Xt(c,"link",a),n.instance=c}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=Wu.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var jd=0;function ok(e,t){return e.stylesheets&&e.count===0&&Hu(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&Hu(e,e.stylesheets),e.unsuspend){var c=e.unsuspend;e.unsuspend=null,c()}},6e4+t);0<e.imgBytes&&jd===0&&(jd=62500*Iy());var u=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Hu(e,e.stylesheets),e.unsuspend)){var c=e.unsuspend;e.unsuspend=null,c()}},(e.imgBytes>jd?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(u)}}:null}function Wu(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Hu(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Vu=null;function Hu(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Vu=new Map,t.forEach(lk,e),Vu=null,Wu.call(e))}function lk(e,t){if(!(t.state.loading&4)){var n=Vu.get(e);if(n)var a=n.get(null);else{n=new Map,Vu.set(e,n);for(var u=e.querySelectorAll("link[data-precedence],style[data-precedence]"),c=0;c<u.length;c++){var p=u[c];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}u=t.instance,p=u.getAttribute("data-precedence"),c=n.get(p)||a,c===a&&n.set(null,u),n.set(p,u),this.count++,a=Wu.bind(this),u.addEventListener("load",a),u.addEventListener("error",a),c?c.parentNode.insertBefore(u,c.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(u,e.firstChild)),t.state.loading|=4}}var yi={$$typeof:$,Provider:null,Consumer:null,_currentValue:ve,_currentValue2:ve,_threadCount:0};function ik(e,t,n,a,u,c,p,m,x){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=ze(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=ze(0),this.hiddenUpdates=ze(null),this.identifierPrefix=a,this.onUncaughtError=u,this.onCaughtError=c,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=x,this.incompleteTransitions=new Map}function rg(e,t,n,a,u,c,p,m,x,j,U,K){return e=new ik(e,t,n,p,x,j,U,K,m),t=1,c===!0&&(t|=24),c=Nr(3,null,null,t),e.current=c,c.stateNode=e,t=pc(),t.refCount++,e.pooledCache=t,t.refCount++,c.memoizedState={element:a,isDehydrated:n,cache:t},vc(c),e}function ng(e){return e?(e=Wo,e):Wo}function ag(e,t,n,a,u,c){u=ng(u),a.context===null?a.context=u:a.pendingContext=u,a=ya(t),a.payload={element:n},c=c===void 0?null:c,c!==null&&(a.callback=c),n=ka(e,a,t),n!==null&&(wr(n,e,t),Gl(n,e,t))}function og(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function Rd(e,t){og(e,t),(e=e.alternate)&&og(e,t)}function lg(e){if(e.tag===13||e.tag===31){var t=no(e,67108864);t!==null&&wr(t,e,67108864),Rd(e,67108864)}}function ig(e){if(e.tag===13||e.tag===31){var t=zr();t=Bn(t);var n=no(e,t);n!==null&&wr(n,e,t),Rd(e,t)}}var Qu=!0;function uk(e,t,n,a){var u=q.T;q.T=null;var c=I.p;try{I.p=2,Od(e,t,n,a)}finally{I.p=c,q.T=u}}function sk(e,t,n,a){var u=q.T;q.T=null;var c=I.p;try{I.p=8,Od(e,t,n,a)}finally{I.p=c,q.T=u}}function Od(e,t,n,a){if(Qu){var u=zd(a);if(u===null)kd(e,t,a,Ku,n),sg(e,a);else if(dk(u,e,t,n,a))a.stopPropagation();else if(sg(e,a),t&4&&-1<ck.indexOf(e)){for(;u!==null;){var c=Dr(u);if(c!==null)switch(c.tag){case 3:if(c=c.stateNode,c.current.memoizedState.isDehydrated){var p=fn(c.pendingLanes);if(p!==0){var m=c;for(m.pendingLanes|=2,m.entangledLanes|=2;p;){var x=1<<31-Zt(p);m.entanglements[1]|=x,p&=~x}wn(c),(Ze&6)===0&&(Au=$t()+500,pi(0))}}break;case 31:case 13:m=no(c,2),m!==null&&wr(m,c,2),Nu(),Rd(c,2)}if(c=zd(a),c===null&&kd(e,t,a,Ku,n),c===u)break;u=c}u!==null&&a.stopPropagation()}else kd(e,t,a,null,n)}}function zd(e){return e=To(e),Pd(e)}var Ku=null;function Pd(e){if(Ku=null,e=Nn(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=b(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Ku=e,null}function ug(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(Cn()){case Va:return 2;case Ha:return 8;case We:case Bo:return 32;case No:return 268435456;default:return 32}default:return 32}}var Td=!1,_a=null,ja=null,Ra=null,ki=new Map,wi=new Map,Oa=[],ck="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function sg(e,t){switch(e){case"focusin":case"focusout":_a=null;break;case"dragenter":case"dragleave":ja=null;break;case"mouseover":case"mouseout":Ra=null;break;case"pointerover":case"pointerout":ki.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":wi.delete(t.pointerId)}}function xi(e,t,n,a,u,c){return e===null||e.nativeEvent!==c?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:c,targetContainers:[u]},t!==null&&(t=Dr(t),t!==null&&lg(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,u!==null&&t.indexOf(u)===-1&&t.push(u),e)}function dk(e,t,n,a,u){switch(t){case"focusin":return _a=xi(_a,e,t,n,a,u),!0;case"dragenter":return ja=xi(ja,e,t,n,a,u),!0;case"mouseover":return Ra=xi(Ra,e,t,n,a,u),!0;case"pointerover":var c=u.pointerId;return ki.set(c,xi(ki.get(c)||null,e,t,n,a,u)),!0;case"gotpointercapture":return c=u.pointerId,wi.set(c,xi(wi.get(c)||null,e,t,n,a,u)),!0}return!1}function cg(e){var t=Nn(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,Ka(e.priority,function(){ig(n)});return}}else if(t===31){if(t=b(n),t!==null){e.blockedOn=t,Ka(e.priority,function(){ig(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Ju(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=zd(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);Ga=a,n.target.dispatchEvent(a),Ga=null}else return t=Dr(n),t!==null&&lg(t),e.blockedOn=n,!1;t.shift()}return!0}function dg(e,t,n){Ju(e)&&n.delete(t)}function fk(){Td=!1,_a!==null&&Ju(_a)&&(_a=null),ja!==null&&Ju(ja)&&(ja=null),Ra!==null&&Ju(Ra)&&(Ra=null),ki.forEach(dg),wi.forEach(dg)}function Xu(e,t){e.blockedOn===t&&(e.blockedOn=null,Td||(Td=!0,o.unstable_scheduleCallback(o.unstable_NormalPriority,fk)))}var Gu=null;function fg(e){Gu!==e&&(Gu=e,o.unstable_scheduleCallback(o.unstable_NormalPriority,function(){Gu===e&&(Gu=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],u=e[t+2];if(typeof a!="function"){if(Pd(a||n)===null)continue;break}var c=Dr(n);c!==null&&(e.splice(t,3),t-=3,Tc(c,{pending:!0,data:u,method:n.method,action:a},a,u))}}))}function hl(e){function t(x){return Xu(x,e)}_a!==null&&Xu(_a,e),ja!==null&&Xu(ja,e),Ra!==null&&Xu(Ra,e),ki.forEach(t),wi.forEach(t);for(var n=0;n<Oa.length;n++){var a=Oa[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<Oa.length&&(n=Oa[0],n.blockedOn===null);)cg(n),n.blockedOn===null&&Oa.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var u=n[a],c=n[a+1],p=u[wt]||null;if(typeof c=="function")p||fg(n);else if(p){var m=null;if(c&&c.hasAttribute("formAction")){if(u=c,p=c[wt]||null)m=p.formAction;else if(Pd(u)!==null)continue}else m=p.action;typeof m=="function"?n[a+1]=m:(n.splice(a,3),a-=3),fg(n)}}}function pg(){function e(c){c.canIntercept&&c.info==="react-transition"&&c.intercept({handler:function(){return new Promise(function(p){return u=p})},focusReset:"manual",scroll:"manual"})}function t(){u!==null&&(u(),u=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var c=navigation.currentEntry;c&&c.url!=null&&navigation.navigate(c.url,{state:c.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,u=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),u!==null&&(u(),u=null)}}}function Ld(e){this._internalRoot=e}Yu.prototype.render=Ld.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(s(409));var n=t.current,a=zr();ag(n,a,e,t,null,null)},Yu.prototype.unmount=Ld.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;ag(e.current,2,null,e,null,null),Nu(),t[pr]=null}};function Yu(e){this._internalRoot=e}Yu.prototype.unstable_scheduleHydration=function(e){if(e){var t=pn();e={blockedOn:null,target:e,priority:t};for(var n=0;n<Oa.length&&t!==0&&t<Oa[n].priority;n++);Oa.splice(n,0,e),n===0&&cg(e)}};var hg=l.version;if(hg!=="19.2.4")throw Error(s(527,hg,"19.2.4"));I.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(s(188)):(e=Object.keys(e).join(","),Error(s(268,e)));return e=v(t),e=e!==null?y(e):null,e=e===null?null:e.stateNode,e};var pk={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:q,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(Ei=__REACT_DEVTOOLS_GLOBAL_HOOK__,!Ei.isDisabled&&Ei.supportsFiber))try{dn=Ei.inject(pk),Ot=Ei}catch{}var Ei;r.createRoot=function(e,t){if(!d(e))throw Error(s(299));var n=!1,a="",u=yh,c=kh,p=wh;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(u=t.onUncaughtError),t.onCaughtError!==void 0&&(c=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=rg(e,1,!1,null,null,n,a,null,u,c,p,pg),e[pr]=t.current,yd(e),new Ld(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(s(299));var a=!1,u="",c=yh,p=kh,m=wh,x=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(u=n.identifierPrefix),n.onUncaughtError!==void 0&&(c=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(m=n.onRecoverableError),n.formState!==void 0&&(x=n.formState)),t=rg(e,1,!0,t,n??null,a,u,x,c,p,m,pg),t.context=ng(null),n=t.current,a=zr(),a=Bn(a),u=ya(a),u.callback=null,ka(n,u,a),n=a,t.current.lanes=n,en(t,n),wn(t),e[pr]=t.current,yd(e),new Yu(t)},r.version="19.2.4"}),ew=En((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Zk()}),tw=En(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.fragment");function i(s,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var b in d)b!=="key"&&(f[b]=d[b])}else f=d;return d=f.ref,{$$typeof:o,type:s,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=l,r.jsx=i,r.jsxs=i}),vt=En((r,o)=>{o.exports=tw()}),or=de(_e(),1),rw=de(ew(),1),R0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],O0=de(_e(),1),Cf=(0,O0.createContext)(null);function As(){let r=(0,O0.useContext)(Cf);if(!r)throw new Error("未取得灯塔盘点身份");return r}var nw=de(_e(),1),Ff=(0,nw.createContext)(null),sr=de(_e(),1),aw=de(_e(),1);function Cg(r,o){if(typeof r=="function")return r(o);r!=null&&(r.current=o)}function Bs(...r){return o=>{let l=!1,i=r.map(s=>{let d=Cg(s,o);return!l&&typeof d=="function"&&(l=!0),d});if(l)return()=>{for(let s=0;s<i.length;s++){let d=i[s];typeof d=="function"?d():Cg(r[s],null)}}}}function Do(...r){return aw.useCallback(Bs(...r),r)}var Fg=de(vt(),1),ow=Symbol.for("react.lazy"),vs=sr[" use ".trim().toString()];function lw(r){return typeof r=="object"&&r!==null&&"then"in r}function z0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===ow&&"_payload"in r&&lw(r._payload)}function iw(r){let o=uw(r),l=sr.forwardRef((i,s)=>{let{children:d,...f}=i;z0(d)&&typeof vs=="function"&&(d=vs(d._payload));let h=sr.Children.toArray(d),b=h.find(cw);if(b){let g=b.props.children,v=h.map(y=>y===b?sr.Children.count(g)>1?sr.Children.only(null):sr.isValidElement(g)?g.props.children:null:y);return(0,Fg.jsx)(o,{...f,ref:s,children:sr.isValidElement(g)?sr.cloneElement(g,void 0,v):null})}return(0,Fg.jsx)(o,{...f,ref:s,children:d})});return l.displayName=`${r}.Slot`,l}var P0=iw("Slot");function uw(r){let o=sr.forwardRef((l,i)=>{let{children:s,...d}=l;if(z0(s)&&typeof vs=="function"&&(s=vs(s._payload)),sr.isValidElement(s)){let f=fw(s),h=dw(d,s.props);return s.type!==sr.Fragment&&(h.ref=i?Bs(i,f):f),sr.cloneElement(s,h)}return sr.Children.count(s)>1?sr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var sw=Symbol("radix.slottable");function cw(r){return sr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===sw}function dw(r,o){let l={...o};for(let i in o){let s=r[i],d=o[i];/^on[A-Z]/.test(i)?s&&d?l[i]=(...f)=>{let h=d(...f);return s(...f),h}:s&&(l[i]=s):i==="style"?l[i]={...s,...d}:i==="className"&&(l[i]=[s,d].filter(Boolean).join(" "))}return{...r,...l}}function fw(r){var i,s;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(s=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:s.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}function T0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var s=r.length;for(o=0;o<s;o++)r[o]&&(l=T0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function pw(){for(var r,o,l=0,i="",s=arguments.length;l<s;l++)(r=arguments[l])&&(o=T0(r))&&(i&&(i+=" "),i+=o);return i}var Sg=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,Dg=pw,L0=(r,o)=>l=>{var i;if((o==null?void 0:o.variants)==null)return Dg(r,l==null?void 0:l.class,l==null?void 0:l.className);let{variants:s,defaultVariants:d}=o,f=Object.keys(s).map(g=>{let v=l==null?void 0:l[g],y=d==null?void 0:d[g];if(v===null)return null;let k=Sg(v)||Sg(y);return s[g][k]}),h=l&&Object.entries(l).reduce((g,v)=>{let[y,k]=v;return k===void 0||(g[y]=k),g},{}),b=o==null||(i=o.compoundVariants)===null||i===void 0?void 0:i.reduce((g,v)=>{let{class:y,className:k,...N}=v;return Object.entries(N).every(O=>{let[C,M]=O;return Array.isArray(M)?M.includes({...d,...h}[C]):{...d,...h}[C]===M})?[...g,y,k]:g},[]);return Dg(r,f,b,l==null?void 0:l.class,l==null?void 0:l.className)};function I0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var s=r.length;for(o=0;o<s;o++)r[o]&&(l=I0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function hw(){for(var r,o,l=0,i="",s=arguments.length;l<s;l++)(r=arguments[l])&&(o=I0(r))&&(i&&(i+=" "),i+=o);return i}var mw=(r,o)=>{let l=new Array(r.length+o.length);for(let i=0;i<r.length;i++)l[i]=r[i];for(let i=0;i<o.length;i++)l[r.length+i]=o[i];return l},gw=(r,o)=>({classGroupId:r,validator:o}),M0=(r=new Map,o=null,l)=>({nextPart:r,validators:o,classGroupId:l}),Ag=[],vw="arbitrary..",bw=r=>{let o=kw(r),{conflictingClassGroups:l,conflictingClassGroupModifiers:i}=r;return{getClassGroupId:s=>{if(s.startsWith("[")&&s.endsWith("]"))return yw(s);let d=s.split("-"),f=d[0]===""&&d.length>1?1:0;return $0(d,f,o)},getConflictingClassGroupIds:(s,d)=>{if(d){let f=i[s],h=l[s];return f?h?mw(h,f):f:h||Ag}return l[s]||Ag}}},$0=(r,o,l)=>{if(r.length-o===0)return l.classGroupId;let i=r[o],s=l.nextPart.get(i);if(s){let b=$0(r,o+1,s);if(b)return b}let d=l.validators;if(d===null)return;let f=o===0?r.join("-"):r.slice(o).join("-"),h=d.length;for(let b=0;b<h;b++){let g=d[b];if(g.validator(f))return g.classGroupId}},yw=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let o=r.slice(1,-1),l=o.indexOf(":"),i=o.slice(0,l);return i?vw+i:void 0})(),kw=r=>{let{theme:o,classGroups:l}=r;return ww(l,o)},ww=(r,o)=>{let l=M0();for(let i in r){let s=r[i];Sf(s,l,i,o)}return l},Sf=(r,o,l,i)=>{let s=r.length;for(let d=0;d<s;d++){let f=r[d];xw(f,o,l,i)}},xw=(r,o,l,i)=>{if(typeof r=="string"){Ew(r,o,l);return}if(typeof r=="function"){Cw(r,o,l,i);return}Fw(r,o,l,i)},Ew=(r,o,l)=>{let i=r===""?o:U0(o,r);i.classGroupId=l},Cw=(r,o,l,i)=>{if(Sw(r)){Sf(r(i),o,l,i);return}o.validators===null&&(o.validators=[]),o.validators.push(gw(l,r))},Fw=(r,o,l,i)=>{let s=Object.entries(r),d=s.length;for(let f=0;f<d;f++){let[h,b]=s[f];Sf(b,U0(o,h),l,i)}},U0=(r,o)=>{let l=r,i=o.split("-"),s=i.length;for(let d=0;d<s;d++){let f=i[d],h=l.nextPart.get(f);h||(h=M0(),l.nextPart.set(f,h)),l=h}return l},Sw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,Dw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let o=0,l=Object.create(null),i=Object.create(null),s=(d,f)=>{l[d]=f,o++,o>r&&(o=0,i=l,l=Object.create(null))};return{get(d){let f=l[d];if(f!==void 0)return f;if((f=i[d])!==void 0)return s(d,f),f},set(d,f){d in l?l[d]=f:s(d,f)}}},Aw=[],Bg=(r,o,l,i,s)=>({modifiers:r,hasImportantModifier:o,baseClassName:l,maybePostfixModifierPosition:i,isExternal:s}),Bw=r=>{let{prefix:o,experimentalParseClassName:l}=r,i=s=>{let d=[],f=0,h=0,b=0,g,v=s.length;for(let C=0;C<v;C++){let M=s[C];if(f===0&&h===0){if(M===":"){d.push(s.slice(b,C)),b=C+1;continue}if(M==="/"){g=C;continue}}M==="["?f++:M==="]"?f--:M==="("?h++:M===")"&&h--}let y=d.length===0?s:s.slice(b),k=y,N=!1;y.endsWith("!")?(k=y.slice(0,-1),N=!0):y.startsWith("!")&&(k=y.slice(1),N=!0);let O=g&&g>b?g-b:void 0;return Bg(d,N,k,O)};if(o){let s=o+":",d=i;i=f=>f.startsWith(s)?d(f.slice(s.length)):Bg(Aw,!1,f,void 0,!0)}if(l){let s=i;i=d=>l({className:d,parseClassName:s})}return i},Nw=r=>{let o=new Map;return r.orderSensitiveModifiers.forEach((l,i)=>{o.set(l,1e6+i)}),l=>{let i=[],s=[];for(let d=0;d<l.length;d++){let f=l[d],h=f[0]==="[",b=o.has(f);h||b?(s.length>0&&(s.sort(),i.push(...s),s=[]),i.push(f)):s.push(f)}return s.length>0&&(s.sort(),i.push(...s)),i}},_w=r=>({cache:Dw(r.cacheSize),parseClassName:Bw(r),sortModifiers:Nw(r),...bw(r)}),jw=/\s+/,Rw=(r,o)=>{let{parseClassName:l,getClassGroupId:i,getConflictingClassGroupIds:s,sortModifiers:d}=o,f=[],h=r.trim().split(jw),b="";for(let g=h.length-1;g>=0;g-=1){let v=h[g],{isExternal:y,modifiers:k,hasImportantModifier:N,baseClassName:O,maybePostfixModifierPosition:C}=l(v);if(y){b=v+(b.length>0?" "+b:b);continue}let M=!!C,A=i(M?O.substring(0,C):O);if(!A){if(!M){b=v+(b.length>0?" "+b:b);continue}if(A=i(O),!A){b=v+(b.length>0?" "+b:b);continue}M=!1}let R=k.length===0?"":k.length===1?k[0]:d(k).join(":"),H=N?R+"!":R,$=H+A;if(f.indexOf($)>-1)continue;f.push($);let F=s(A,M);for(let ue=0;ue<F.length;++ue){let re=F[ue];f.push(H+re)}b=v+(b.length>0?" "+b:b)}return b},Ow=(...r)=>{let o=0,l,i,s="";for(;o<r.length;)(l=r[o++])&&(i=q0(l))&&(s&&(s+=" "),s+=i);return s},q0=r=>{if(typeof r=="string")return r;let o,l="";for(let i=0;i<r.length;i++)r[i]&&(o=q0(r[i]))&&(l&&(l+=" "),l+=o);return l},zw=(r,...o)=>{let l,i,s,d,f=b=>{let g=o.reduce((v,y)=>y(v),r());return l=_w(g),i=l.cache.get,s=l.cache.set,d=h,h(b)},h=b=>{let g=i(b);if(g)return g;let v=Rw(b,l);return s(b,v),v};return d=f,(...b)=>d(Ow(...b))},Pw=[],Lt=r=>{let o=l=>l[r]||Pw;return o.isThemeGetter=!0,o},W0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,V0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Tw=/^\d+\/\d+$/,Lw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Iw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Mw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,$w=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Uw=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,vl=r=>Tw.test(r),Pe=r=>!!r&&!Number.isNaN(Number(r)),Ta=r=>!!r&&Number.isInteger(Number(r)),Md=r=>r.endsWith("%")&&Pe(r.slice(0,-1)),Xn=r=>Lw.test(r),qw=()=>!0,Ww=r=>Iw.test(r)&&!Mw.test(r),H0=()=>!1,Vw=r=>$w.test(r),Hw=r=>Uw.test(r),Qw=r=>!pe(r)&&!he(r),Kw=r=>Al(r,J0,H0),pe=r=>W0.test(r),vo=r=>Al(r,X0,Ww),$d=r=>Al(r,Zw,Pe),Ng=r=>Al(r,Q0,H0),Jw=r=>Al(r,K0,Hw),Zu=r=>Al(r,G0,Vw),he=r=>V0.test(r),Ci=r=>Bl(r,X0),Xw=r=>Bl(r,e1),_g=r=>Bl(r,Q0),Gw=r=>Bl(r,J0),Yw=r=>Bl(r,K0),es=r=>Bl(r,G0,!0),Al=(r,o,l)=>{let i=W0.exec(r);return i?i[1]?o(i[1]):l(i[2]):!1},Bl=(r,o,l=!1)=>{let i=V0.exec(r);return i?i[1]?o(i[1]):l:!1},Q0=r=>r==="position"||r==="percentage",K0=r=>r==="image"||r==="url",J0=r=>r==="length"||r==="size"||r==="bg-size",X0=r=>r==="length",Zw=r=>r==="number",e1=r=>r==="family-name",G0=r=>r==="shadow",t1=()=>{let r=Lt("color"),o=Lt("font"),l=Lt("text"),i=Lt("font-weight"),s=Lt("tracking"),d=Lt("leading"),f=Lt("breakpoint"),h=Lt("container"),b=Lt("spacing"),g=Lt("radius"),v=Lt("shadow"),y=Lt("inset-shadow"),k=Lt("text-shadow"),N=Lt("drop-shadow"),O=Lt("blur"),C=Lt("perspective"),M=Lt("aspect"),A=Lt("ease"),R=Lt("animate"),H=()=>["auto","avoid","all","avoid-page","page","left","right","column"],$=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],F=()=>[...$(),he,pe],ue=()=>["auto","hidden","clip","visible","scroll"],re=()=>["auto","contain","none"],J=()=>[he,pe,b],Ce=()=>[vl,"full","auto",...J()],Oe=()=>[Ta,"none","subgrid",he,pe],ke=()=>["auto",{span:["full",Ta,he,pe]},Ta,he,pe],Ee=()=>[Ta,"auto",he,pe],Y=()=>["auto","min","max","fr",he,pe],ae=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],we=()=>["start","end","center","stretch","center-safe","end-safe"],Q=()=>["auto",...J()],q=()=>[vl,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...J()],I=()=>[r,he,pe],ve=()=>[...$(),_g,Ng,{position:[he,pe]}],be=()=>["no-repeat",{repeat:["","x","y","space","round"]}],oe=()=>["auto","cover","contain",Gw,Kw,{size:[he,pe]}],w=()=>[Md,Ci,vo],T=()=>["","none","full",g,he,pe],X=()=>["",Pe,Ci,vo],Z=()=>["solid","dashed","dotted","double"],te=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],ne=()=>[Pe,Md,_g,Ng],xe=()=>["","none",O,he,pe],Je=()=>["none",Pe,he,pe],Te=()=>["none",Pe,he,pe],ft=()=>[Pe,he,pe],He=()=>[vl,"full",...J()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[Xn],breakpoint:[Xn],color:[qw],container:[Xn],"drop-shadow":[Xn],ease:["in","out","in-out"],font:[Qw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[Xn],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[Xn],shadow:[Xn],spacing:["px",Pe],text:[Xn],"text-shadow":[Xn],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",vl,pe,he,M]}],container:["container"],columns:[{columns:[Pe,pe,he,h]}],"break-after":[{"break-after":H()}],"break-before":[{"break-before":H()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:F()}],overflow:[{overflow:ue()}],"overflow-x":[{"overflow-x":ue()}],"overflow-y":[{"overflow-y":ue()}],overscroll:[{overscroll:re()}],"overscroll-x":[{"overscroll-x":re()}],"overscroll-y":[{"overscroll-y":re()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:Ce()}],"inset-x":[{"inset-x":Ce()}],"inset-y":[{"inset-y":Ce()}],start:[{start:Ce()}],end:[{end:Ce()}],top:[{top:Ce()}],right:[{right:Ce()}],bottom:[{bottom:Ce()}],left:[{left:Ce()}],visibility:["visible","invisible","collapse"],z:[{z:[Ta,"auto",he,pe]}],basis:[{basis:[vl,"full","auto",h,...J()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[Pe,vl,"auto","initial","none",pe]}],grow:[{grow:["",Pe,he,pe]}],shrink:[{shrink:["",Pe,he,pe]}],order:[{order:[Ta,"first","last","none",he,pe]}],"grid-cols":[{"grid-cols":Oe()}],"col-start-end":[{col:ke()}],"col-start":[{"col-start":Ee()}],"col-end":[{"col-end":Ee()}],"grid-rows":[{"grid-rows":Oe()}],"row-start-end":[{row:ke()}],"row-start":[{"row-start":Ee()}],"row-end":[{"row-end":Ee()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":Y()}],"auto-rows":[{"auto-rows":Y()}],gap:[{gap:J()}],"gap-x":[{"gap-x":J()}],"gap-y":[{"gap-y":J()}],"justify-content":[{justify:[...ae(),"normal"]}],"justify-items":[{"justify-items":[...we(),"normal"]}],"justify-self":[{"justify-self":["auto",...we()]}],"align-content":[{content:["normal",...ae()]}],"align-items":[{items:[...we(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...we(),{baseline:["","last"]}]}],"place-content":[{"place-content":ae()}],"place-items":[{"place-items":[...we(),"baseline"]}],"place-self":[{"place-self":["auto",...we()]}],p:[{p:J()}],px:[{px:J()}],py:[{py:J()}],ps:[{ps:J()}],pe:[{pe:J()}],pt:[{pt:J()}],pr:[{pr:J()}],pb:[{pb:J()}],pl:[{pl:J()}],m:[{m:Q()}],mx:[{mx:Q()}],my:[{my:Q()}],ms:[{ms:Q()}],me:[{me:Q()}],mt:[{mt:Q()}],mr:[{mr:Q()}],mb:[{mb:Q()}],ml:[{ml:Q()}],"space-x":[{"space-x":J()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":J()}],"space-y-reverse":["space-y-reverse"],size:[{size:q()}],w:[{w:[h,"screen",...q()]}],"min-w":[{"min-w":[h,"screen","none",...q()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...q()]}],h:[{h:["screen","lh",...q()]}],"min-h":[{"min-h":["screen","lh","none",...q()]}],"max-h":[{"max-h":["screen","lh",...q()]}],"font-size":[{text:["base",l,Ci,vo]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[i,he,$d]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Md,pe]}],"font-family":[{font:[Xw,pe,o]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[s,he,pe]}],"line-clamp":[{"line-clamp":[Pe,"none",he,$d]}],leading:[{leading:[d,...J()]}],"list-image":[{"list-image":["none",he,pe]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",he,pe]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:I()}],"text-color":[{text:I()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...Z(),"wavy"]}],"text-decoration-thickness":[{decoration:[Pe,"from-font","auto",he,vo]}],"text-decoration-color":[{decoration:I()}],"underline-offset":[{"underline-offset":[Pe,"auto",he,pe]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:J()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",he,pe]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",he,pe]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ve()}],"bg-repeat":[{bg:be()}],"bg-size":[{bg:oe()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},Ta,he,pe],radial:["",he,pe],conic:[Ta,he,pe]},Yw,Jw]}],"bg-color":[{bg:I()}],"gradient-from-pos":[{from:w()}],"gradient-via-pos":[{via:w()}],"gradient-to-pos":[{to:w()}],"gradient-from":[{from:I()}],"gradient-via":[{via:I()}],"gradient-to":[{to:I()}],rounded:[{rounded:T()}],"rounded-s":[{"rounded-s":T()}],"rounded-e":[{"rounded-e":T()}],"rounded-t":[{"rounded-t":T()}],"rounded-r":[{"rounded-r":T()}],"rounded-b":[{"rounded-b":T()}],"rounded-l":[{"rounded-l":T()}],"rounded-ss":[{"rounded-ss":T()}],"rounded-se":[{"rounded-se":T()}],"rounded-ee":[{"rounded-ee":T()}],"rounded-es":[{"rounded-es":T()}],"rounded-tl":[{"rounded-tl":T()}],"rounded-tr":[{"rounded-tr":T()}],"rounded-br":[{"rounded-br":T()}],"rounded-bl":[{"rounded-bl":T()}],"border-w":[{border:X()}],"border-w-x":[{"border-x":X()}],"border-w-y":[{"border-y":X()}],"border-w-s":[{"border-s":X()}],"border-w-e":[{"border-e":X()}],"border-w-t":[{"border-t":X()}],"border-w-r":[{"border-r":X()}],"border-w-b":[{"border-b":X()}],"border-w-l":[{"border-l":X()}],"divide-x":[{"divide-x":X()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":X()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...Z(),"hidden","none"]}],"divide-style":[{divide:[...Z(),"hidden","none"]}],"border-color":[{border:I()}],"border-color-x":[{"border-x":I()}],"border-color-y":[{"border-y":I()}],"border-color-s":[{"border-s":I()}],"border-color-e":[{"border-e":I()}],"border-color-t":[{"border-t":I()}],"border-color-r":[{"border-r":I()}],"border-color-b":[{"border-b":I()}],"border-color-l":[{"border-l":I()}],"divide-color":[{divide:I()}],"outline-style":[{outline:[...Z(),"none","hidden"]}],"outline-offset":[{"outline-offset":[Pe,he,pe]}],"outline-w":[{outline:["",Pe,Ci,vo]}],"outline-color":[{outline:I()}],shadow:[{shadow:["","none",v,es,Zu]}],"shadow-color":[{shadow:I()}],"inset-shadow":[{"inset-shadow":["none",y,es,Zu]}],"inset-shadow-color":[{"inset-shadow":I()}],"ring-w":[{ring:X()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:I()}],"ring-offset-w":[{"ring-offset":[Pe,vo]}],"ring-offset-color":[{"ring-offset":I()}],"inset-ring-w":[{"inset-ring":X()}],"inset-ring-color":[{"inset-ring":I()}],"text-shadow":[{"text-shadow":["none",k,es,Zu]}],"text-shadow-color":[{"text-shadow":I()}],opacity:[{opacity:[Pe,he,pe]}],"mix-blend":[{"mix-blend":[...te(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":te()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[Pe]}],"mask-image-linear-from-pos":[{"mask-linear-from":ne()}],"mask-image-linear-to-pos":[{"mask-linear-to":ne()}],"mask-image-linear-from-color":[{"mask-linear-from":I()}],"mask-image-linear-to-color":[{"mask-linear-to":I()}],"mask-image-t-from-pos":[{"mask-t-from":ne()}],"mask-image-t-to-pos":[{"mask-t-to":ne()}],"mask-image-t-from-color":[{"mask-t-from":I()}],"mask-image-t-to-color":[{"mask-t-to":I()}],"mask-image-r-from-pos":[{"mask-r-from":ne()}],"mask-image-r-to-pos":[{"mask-r-to":ne()}],"mask-image-r-from-color":[{"mask-r-from":I()}],"mask-image-r-to-color":[{"mask-r-to":I()}],"mask-image-b-from-pos":[{"mask-b-from":ne()}],"mask-image-b-to-pos":[{"mask-b-to":ne()}],"mask-image-b-from-color":[{"mask-b-from":I()}],"mask-image-b-to-color":[{"mask-b-to":I()}],"mask-image-l-from-pos":[{"mask-l-from":ne()}],"mask-image-l-to-pos":[{"mask-l-to":ne()}],"mask-image-l-from-color":[{"mask-l-from":I()}],"mask-image-l-to-color":[{"mask-l-to":I()}],"mask-image-x-from-pos":[{"mask-x-from":ne()}],"mask-image-x-to-pos":[{"mask-x-to":ne()}],"mask-image-x-from-color":[{"mask-x-from":I()}],"mask-image-x-to-color":[{"mask-x-to":I()}],"mask-image-y-from-pos":[{"mask-y-from":ne()}],"mask-image-y-to-pos":[{"mask-y-to":ne()}],"mask-image-y-from-color":[{"mask-y-from":I()}],"mask-image-y-to-color":[{"mask-y-to":I()}],"mask-image-radial":[{"mask-radial":[he,pe]}],"mask-image-radial-from-pos":[{"mask-radial-from":ne()}],"mask-image-radial-to-pos":[{"mask-radial-to":ne()}],"mask-image-radial-from-color":[{"mask-radial-from":I()}],"mask-image-radial-to-color":[{"mask-radial-to":I()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":$()}],"mask-image-conic-pos":[{"mask-conic":[Pe]}],"mask-image-conic-from-pos":[{"mask-conic-from":ne()}],"mask-image-conic-to-pos":[{"mask-conic-to":ne()}],"mask-image-conic-from-color":[{"mask-conic-from":I()}],"mask-image-conic-to-color":[{"mask-conic-to":I()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ve()}],"mask-repeat":[{mask:be()}],"mask-size":[{mask:oe()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",he,pe]}],filter:[{filter:["","none",he,pe]}],blur:[{blur:xe()}],brightness:[{brightness:[Pe,he,pe]}],contrast:[{contrast:[Pe,he,pe]}],"drop-shadow":[{"drop-shadow":["","none",N,es,Zu]}],"drop-shadow-color":[{"drop-shadow":I()}],grayscale:[{grayscale:["",Pe,he,pe]}],"hue-rotate":[{"hue-rotate":[Pe,he,pe]}],invert:[{invert:["",Pe,he,pe]}],saturate:[{saturate:[Pe,he,pe]}],sepia:[{sepia:["",Pe,he,pe]}],"backdrop-filter":[{"backdrop-filter":["","none",he,pe]}],"backdrop-blur":[{"backdrop-blur":xe()}],"backdrop-brightness":[{"backdrop-brightness":[Pe,he,pe]}],"backdrop-contrast":[{"backdrop-contrast":[Pe,he,pe]}],"backdrop-grayscale":[{"backdrop-grayscale":["",Pe,he,pe]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[Pe,he,pe]}],"backdrop-invert":[{"backdrop-invert":["",Pe,he,pe]}],"backdrop-opacity":[{"backdrop-opacity":[Pe,he,pe]}],"backdrop-saturate":[{"backdrop-saturate":[Pe,he,pe]}],"backdrop-sepia":[{"backdrop-sepia":["",Pe,he,pe]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":J()}],"border-spacing-x":[{"border-spacing-x":J()}],"border-spacing-y":[{"border-spacing-y":J()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",he,pe]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[Pe,"initial",he,pe]}],ease:[{ease:["linear","initial",A,he,pe]}],delay:[{delay:[Pe,he,pe]}],animate:[{animate:["none",R,he,pe]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[C,he,pe]}],"perspective-origin":[{"perspective-origin":F()}],rotate:[{rotate:Je()}],"rotate-x":[{"rotate-x":Je()}],"rotate-y":[{"rotate-y":Je()}],"rotate-z":[{"rotate-z":Je()}],scale:[{scale:Te()}],"scale-x":[{"scale-x":Te()}],"scale-y":[{"scale-y":Te()}],"scale-z":[{"scale-z":Te()}],"scale-3d":["scale-3d"],skew:[{skew:ft()}],"skew-x":[{"skew-x":ft()}],"skew-y":[{"skew-y":ft()}],transform:[{transform:[he,pe,"","none","gpu","cpu"]}],"transform-origin":[{origin:F()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:He()}],"translate-x":[{"translate-x":He()}],"translate-y":[{"translate-y":He()}],"translate-z":[{"translate-z":He()}],"translate-none":["translate-none"],accent:[{accent:I()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:I()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",he,pe]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":J()}],"scroll-mx":[{"scroll-mx":J()}],"scroll-my":[{"scroll-my":J()}],"scroll-ms":[{"scroll-ms":J()}],"scroll-me":[{"scroll-me":J()}],"scroll-mt":[{"scroll-mt":J()}],"scroll-mr":[{"scroll-mr":J()}],"scroll-mb":[{"scroll-mb":J()}],"scroll-ml":[{"scroll-ml":J()}],"scroll-p":[{"scroll-p":J()}],"scroll-px":[{"scroll-px":J()}],"scroll-py":[{"scroll-py":J()}],"scroll-ps":[{"scroll-ps":J()}],"scroll-pe":[{"scroll-pe":J()}],"scroll-pt":[{"scroll-pt":J()}],"scroll-pr":[{"scroll-pr":J()}],"scroll-pb":[{"scroll-pb":J()}],"scroll-pl":[{"scroll-pl":J()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",he,pe]}],fill:[{fill:["none",...I()]}],"stroke-w":[{stroke:[Pe,Ci,vo,$d]}],stroke:[{stroke:["none",...I()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},r1=zw(t1);function cr(...r){return r1(hw(r))}var n1=de(vt(),1),a1=L0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function Re({className:r,variant:o,size:l,asChild:i=!1,...s}){return(0,n1.jsx)(i?P0:"button",{"data-slot":"button",className:cr(a1({variant:o,size:l,className:r})),...s})}var o1=de(vt(),1);function Sl({className:r,type:o,...l}){return(0,o1.jsx)("input",{type:o,"data-slot":"input",className:cr("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...l})}function Y0(r,o){return function(){return r.apply(o,arguments)}}var{toString:l1}=Object.prototype,{getPrototypeOf:Dl}=Object,{iterator:zi,toStringTag:Z0}=Symbol,bs=(({hasOwnProperty:r})=>(o,l)=>r.call(o,l))(Object.prototype),_i=(r,o)=>{let l=r,i=[];for(;l!=null&&l!==Object.prototype;){if(i.indexOf(l)!==-1)return!1;if(i.push(l),bs(l,o))return!0;l=Dl(l)}return!1},i1=(r,o)=>r!=null&&_i(r,o)?r[o]:void 0,Df=(r=>o=>{let l=l1.call(o);return r[l]||(r[l]=l.slice(8,-1).toLowerCase())})(Object.create(null)),Yr=r=>(r=r.toLowerCase(),o=>Df(o)===r),Ns=r=>o=>typeof o===r,{isArray:Eo}=Array,Co=Ns("undefined");function Nl(r){return r!==null&&!Co(r)&&r.constructor!==null&&!Co(r.constructor)&&Fr(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var ev=Yr("ArrayBuffer");function u1(r){let o;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?o=ArrayBuffer.isView(r):o=r&&r.buffer&&ev(r.buffer),o}var s1=Ns("string"),Fr=Ns("function"),tv=Ns("number"),_l=r=>r!==null&&typeof r=="object",c1=r=>r===!0||r===!1,us=r=>{if(!_l(r))return!1;let o=Dl(r);return(o===null||o===Object.prototype||Dl(o)===null)&&!_i(r,Z0)&&!_i(r,zi)},d1=r=>{if(!_l(r)||Nl(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},f1=Yr("Date"),p1=Yr("File"),h1=r=>!!(r&&typeof r.uri<"u"),m1=r=>r&&typeof r.getParts<"u",g1=Yr("Blob"),v1=Yr("FileList"),b1=Yr("Set"),y1=r=>_l(r)&&Fr(r.pipe);function k1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var jg=k1(),Rg=typeof jg.FormData<"u"?jg.FormData:void 0,w1=r=>{if(!r)return!1;if(Rg&&r instanceof Rg)return!0;let o=Dl(r);if(!o||o===Object.prototype||!Fr(r.append))return!1;let l=Df(r);return l==="formdata"||l==="object"&&Fr(r.toString)&&r.toString()==="[object FormData]"},x1=Yr("URLSearchParams"),[E1,C1,F1,S1]=["ReadableStream","Request","Response","Headers"].map(Yr),D1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function Pi(r,o,{allOwnKeys:l=!1}={}){if(r===null||typeof r>"u")return;let i,s;if(typeof r!="object"&&(r=[r]),Eo(r))for(i=0,s=r.length;i<s;i++)o.call(null,r[i],i,r);else{if(Nl(r))return;let d=l?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(i=0;i<f;i++)h=d[i],o.call(null,r[h],h,r)}}function rv(r,o){if(Nl(r))return null;o=o.toLowerCase();let l=Object.keys(r),i=l.length,s;for(;i-- >0;)if(s=l[i],o===s.toLowerCase())return s;return null}var yo=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,nv=r=>!Co(r)&&r!==yo;function df(...r){let{caseless:o,skipUndefined:l}=nv(this)&&this||{},i={},s=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=o&&typeof f=="string"&&rv(i,f)||f,b=bs(i,h)?i[h]:void 0;us(b)&&us(d)?i[h]=df(b,d):us(d)?i[h]=df({},d):Eo(d)?i[h]=d.slice():(!l||!Co(d))&&(i[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||Nl(h)||(Pi(h,s),typeof h!="object"||Eo(h)))continue;let b=Object.getOwnPropertySymbols(h);for(let g=0;g<b.length;g++){let v=b[g];I1.call(h,v)&&s(h[v],v)}}return i}var A1=(r,o,l,{allOwnKeys:i}={})=>(Pi(o,(s,d)=>{l&&Fr(s)?Object.defineProperty(r,d,{__proto__:null,value:Y0(s,l),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:s,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:i}),r),B1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),N1=(r,o,l,i)=>{r.prototype=Object.create(o.prototype,i),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:o.prototype}),l&&Object.assign(r.prototype,l)},_1=(r,o,l,i)=>{let s,d,f,h={};if(o=o||{},r==null)return o;do{for(s=Object.getOwnPropertyNames(r),d=s.length;d-- >0;)f=s[d],(!i||i(f,r,o))&&!h[f]&&(o[f]=r[f],h[f]=!0);r=l!==!1&&Dl(r)}while(r&&(!l||l(r,o))&&r!==Object.prototype);return o},j1=(r,o,l)=>{r=String(r),(l===void 0||l>r.length)&&(l=r.length),l-=o.length;let i=r.indexOf(o,l);return i!==-1&&i===l},R1=r=>{if(!r)return null;if(Eo(r))return r;let o=r.length;if(!tv(o))return null;let l=new Array(o);for(;o-- >0;)l[o]=r[o];return l},O1=(r=>o=>r&&o instanceof r)(typeof Uint8Array<"u"&&Dl(Uint8Array)),z1=(r,o)=>{let l=(r&&r[zi]).call(r),i;for(;(i=l.next())&&!i.done;){let s=i.value;o.call(r,s[0],s[1])}},P1=(r,o)=>{let l,i=[];for(;(l=r.exec(o))!==null;)i.push(l);return i},T1=Yr("HTMLFormElement"),L1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(o,l,i){return l.toUpperCase()+i}),{propertyIsEnumerable:I1}=Object.prototype,M1=Yr("RegExp"),av=(r,o)=>{let l=Object.getOwnPropertyDescriptors(r),i={};Pi(l,(s,d)=>{let f;(f=o(s,d,r))!==!1&&(i[d]=f||s)}),Object.defineProperties(r,i)},$1=r=>{av(r,(o,l)=>{if(Fr(r)&&["arguments","caller","callee"].includes(l))return!1;let i=r[l];if(Fr(i)){if(o.enumerable=!1,"writable"in o){o.writable=!1;return}o.set||(o.set=()=>{throw Error("Can not rewrite read-only method '"+l+"'")})}})},U1=(r,o)=>{let l={},i=s=>{s.forEach(d=>{l[d]=!0})};return Eo(r)?i(r):i(String(r).split(o)),l},q1=()=>{},W1=(r,o)=>r!=null&&Number.isFinite(r=+r)?r:o;function V1(r){return!!(r&&Fr(r.append)&&r[Z0]==="FormData"&&r[zi])}var H1=r=>{let o=new WeakSet,l=i=>{if(_l(i)){if(o.has(i))return;if(Nl(i))return i;if(!("toJSON"in i)){o.add(i);let s;if(b1(i)){s=[];for(let d of i){let f=l(d);!Co(f)&&s.push(f)}}else s=Eo(i)?[]:{},Pi(i,(d,f)=>{let h=l(d);!Co(h)&&(s[f]=h)});return o.delete(i),s}}return i};return l(r)},Q1=Yr("AsyncFunction"),K1=r=>r&&(_l(r)||Fr(r))&&Fr(r.then)&&Fr(r.catch),ov=((r,o)=>r?setImmediate:o?((l,i)=>(yo.addEventListener("message",({source:s,data:d})=>{s===yo&&d===l&&i.length&&i.shift()()},!1),s=>{i.push(s),yo.postMessage(l,"*")}))(`axios@${Math.random()}`,[]):l=>setTimeout(l))(typeof setImmediate=="function",Fr(yo.postMessage)),J1=typeof queueMicrotask<"u"?queueMicrotask.bind(yo):typeof process<"u"&&process.nextTick||ov,lv=r=>r!=null&&Fr(r[zi]),X1=r=>r!=null&&_i(r,zi)&&lv(r),D={isArray:Eo,isArrayBuffer:ev,isBuffer:Nl,isFormData:w1,isArrayBufferView:u1,isString:s1,isNumber:tv,isBoolean:c1,isObject:_l,isPlainObject:us,isEmptyObject:d1,isReadableStream:E1,isRequest:C1,isResponse:F1,isHeaders:S1,isUndefined:Co,isDate:f1,isFile:p1,isReactNativeBlob:h1,isReactNative:m1,isBlob:g1,isRegExp:M1,isFunction:Fr,isStream:y1,isURLSearchParams:x1,isTypedArray:O1,isFileList:v1,forEach:Pi,merge:df,extend:A1,trim:D1,stripBOM:B1,inherits:N1,toFlatObject:_1,kindOf:Df,kindOfTest:Yr,endsWith:j1,toArray:R1,forEachEntry:z1,matchAll:P1,isHTMLForm:T1,hasOwnProperty:bs,hasOwnProp:bs,hasOwnInPrototypeChain:_i,getSafeProp:i1,reduceDescriptors:av,freezeMethods:$1,toObjectSet:U1,toCamelCase:L1,noop:q1,toFiniteNumber:W1,findKey:rv,global:yo,isContextDefined:nv,isSpecCompliantForm:V1,toJSONObject:H1,isAsyncFn:Q1,isThenable:K1,setImmediate:ov,asap:J1,isIterable:lv,isSafeIterable:X1},G1=D.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),Y1=r=>{let o={},l,i,s;return r&&r.split(`
`).forEach(function(d){s=d.indexOf(":"),l=d.substring(0,s).trim().toLowerCase(),i=d.substring(s+1).trim();let f=D.hasOwnProp(o,l);!l||f&&D.hasOwnProp(G1,l)||(l==="set-cookie"?f?o[l].push(i):o[l]=[i]:o[l]=f?o[l]+", "+i:i)}),o};function Z1(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}var e5=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),t5=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function Af(r,o){return D.isArray(r)?r.map(l=>Af(l,o)):Z1(String(r).replace(o,""))}var r5=r=>Af(r,e5),n5=r=>Af(r,t5);function iv(r){let o=Object.create(null);return D.forEach(r.toJSON(),(l,i)=>{o[i]=n5(l)}),o}var Og=Symbol("internals");function Fi(r){return r&&String(r).trim().toLowerCase()}function ss(r){return r===!1||r==null?r:D.isArray(r)?r.map(ss):r5(String(r))}function a5(r){let o=Object.create(null),l=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,i;for(;i=l.exec(r);)o[i[1]]=i[2];return o}var o5=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function Ud(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}function l5(r){let o=r.length-1;if(o<1||r.charCodeAt(0)!==34||r.charCodeAt(o)!==34)return r;let l="";for(let i=1;i<o;i++){let s=r.charCodeAt(i);if(s===34||s===92&&(i+=1,i>=o))return r;l+=r[i]}return l}function i5(r){let o=Object.create(null),l=String(r),i=0,s=!1,d=!1;function f(h){let b=Ud(l.slice(i,h)),g=b.indexOf("=");if(g<1)return;let v=Ud(b.slice(0,g));if(!o5.test(v))return;let y=v.toLowerCase();if(y==="__proto__"||y==="constructor"||y==="prototype")return;let k=Ud(b.slice(g+1));o[y]=l5(k)}for(let h=0;h<l.length;h++){let b=l.charCodeAt(h);s?d?d=!1:b===92?d=!0:b===34&&(s=!1):b===34?s=!0:(b===44||b===59)&&(f(h),i=h+1)}return f(l.length),o}var u5=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function qd(r,o,l,i,s){if(D.isFunction(i))return i.call(this,o,l);if(s&&(o=l),!!D.isString(o)){if(D.isString(i))return o.indexOf(i)!==-1;if(D.isRegExp(i))return i.test(o)}}function s5(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(o,l,i)=>l.toUpperCase()+i)}function c5(r,o){let l=D.toCamelCase(" "+o);["get","set","has"].forEach(i=>{Object.defineProperty(r,i+l,{__proto__:null,value:function(s,d,f){return this[i].call(this,o,s,d,f)},configurable:!0})})}var _s=class{constructor(r){r&&this.set(r)}set(r,o,l){let i=this;function s(f,h,b){let g=Fi(h);if(!g)return;let v=D.findKey(i,g);(!v||i[v]===void 0||b===!0||b===void 0&&i[v]!==!1)&&(i[v||h]=ss(f))}let d=(f,h)=>D.forEach(f,(b,g)=>s(b,g,h));if(D.isPlainObject(r)||r instanceof this.constructor)d(r,o);else if(D.isString(r)&&(r=r.trim())&&!u5(r))d(Y1(r),o);else if(D.isObject(r)&&D.isSafeIterable(r)){let f=Object.create(null),h,b;for(let g of r){if(!D.isArray(g))throw new TypeError("Object iterator must return a key-value pair");b=g[0],D.hasOwnProp(f,b)?(h=f[b],f[b]=D.isArray(h)?[...h,g[1]]:[h,g[1]]):f[b]=g[1]}d(f,o)}else r!=null&&s(o,r,l);return this}get(r,o){if(r=Fi(r),r){let l=D.findKey(this,r);if(l){let i=this[l];if(!o)return i;if(o===!0)return a5(i);if(D.isFunction(o))return o.call(this,i,l);if(D.isRegExp(o))return o.exec(i);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,o){if(r=Fi(r),r){let l=D.findKey(this,r);return!!(l&&this[l]!==void 0&&(!o||qd(this,this[l],l,o)))}return!1}delete(r,o){let l=this,i=!1;function s(d){if(d=Fi(d),d){let f=D.findKey(l,d);f&&(!o||qd(l,l[f],f,o))&&(delete l[f],i=!0)}}return D.isArray(r)?r.forEach(s):s(r),i}clear(r){let o=Object.keys(this),l=o.length,i=!1;for(;l--;){let s=o[l];(!r||qd(this,this[s],s,r,!0))&&(delete this[s],i=!0)}return i}normalize(r){let o=this,l={};return D.forEach(this,(i,s)=>{let d=D.findKey(l,s);if(d){o[d]=ss(i),delete o[s];return}let f=r?s5(s):String(s).trim();f!==s&&delete o[s],o[f]=ss(i),l[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let o=Object.create(null);return D.forEach(this,(l,i)=>{l!=null&&l!==!1&&(o[i]=r&&D.isArray(l)?l.join(", "):l)}),o}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,o])=>r+": "+o).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return D.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return i5(r)}static concat(r,...o){let l=new this(r);return o.forEach(i=>l.set(i)),l}static accessor(r){let o=(this[Og]=this[Og]={accessors:{}}).accessors,l=this.prototype;function i(s){let d=Fi(s);o[d]||(c5(l,s),o[d]=!0)}return D.isArray(r)?r.forEach(i):i(r),this}};_s.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);D.reduceDescriptors(_s.prototype,({value:r},o)=>{let l=o[0].toUpperCase()+o.slice(1);return{get:()=>r,set(i){this[l]=i}}});D.freezeMethods(_s);var Tr=_s,ys="[REDACTED ****]";function d5(r){if(D.hasOwnProp(r,"toJSON"))return!0;let o=Object.getPrototypeOf(r);for(;o&&o!==Object.prototype;){if(D.hasOwnProp(o,"toJSON"))return!0;o=Object.getPrototypeOf(o)}return!1}function f5(r,o){let l=new Set(o.map(d=>String(d).toLowerCase())),i=[],s=d=>{if(d===null||typeof d!="object"||D.isBuffer(d))return d;if(i.indexOf(d)!==-1)return;d instanceof Tr&&(d=d.toJSON()),i.push(d);let f;if(D.isArray(d))f=[],d.forEach((h,b)=>{let g=s(h);D.isUndefined(g)||(f[b]=g)});else{if(!D.isPlainObject(d)&&d5(d))return i.pop(),d;f=Object.create(null);for(let[h,b]of Object.entries(d)){let g=l.has(h.toLowerCase())?ys:s(b);D.isUndefined(g)||(f[h]=g)}}return i.pop(),f};return s(r)}function zg(r){try{return String(r)}catch{return""}}function p5(r){return r.errors.map(o=>{try{return o&&o.message?zg(o.message):zg(o)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var dr=class uv extends Error{static from(o,l,i,s,d,f){let h=o.message;!h&&D.isArray(o.errors)&&o.errors.length&&(h=p5(o));let b=new uv(h,l||o.code,i,s,d);return Object.defineProperty(b,"cause",{__proto__:null,value:o,writable:!0,enumerable:!1,configurable:!0}),b.name=o.name,o.status!=null&&b.status==null&&(b.status=o.status),f&&Object.assign(b,f),b}constructor(o,l,i,s,d){super(o),Object.defineProperty(this,"message",{__proto__:null,value:o,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,l&&(this.code=l),i&&(this.config=i),s&&(this.request=s),d&&(this.response=d,this.status=d.status)}toJSON(){let o=this.config,l=o&&D.hasOwnProp(o,"redact")?o.redact:void 0,i=D.isArray(l)&&l.length>0?f5(o,l):D.toJSONObject(o);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:i,code:this.code,status:this.status}}};dr.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";dr.ERR_BAD_OPTION="ERR_BAD_OPTION";dr.ECONNABORTED="ECONNABORTED";dr.ETIMEDOUT="ETIMEDOUT";dr.ECONNREFUSED="ECONNREFUSED";dr.ERR_NETWORK="ERR_NETWORK";dr.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";dr.ERR_DEPRECATED="ERR_DEPRECATED";dr.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";dr.ERR_BAD_REQUEST="ERR_BAD_REQUEST";dr.ERR_CANCELED="ERR_CANCELED";dr.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";dr.ERR_INVALID_URL="ERR_INVALID_URL";dr.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var ge=dr,h5=null,sv=100;function ff(r){return D.isPlainObject(r)||D.isArray(r)}function cv(r){return D.endsWith(r,"[]")?r.slice(0,-2):r}function Wd(r,o,l){return r?r.concat(o).map(function(i,s){return i=cv(i),!l&&s?"["+i+"]":i}).join(l?".":""):o}function m5(r){return D.isArray(r)&&!r.some(ff)}var g5=D.toFlatObject(D,{},null,function(r){return/^is[A-Z]/.test(r)});function v5(r,o,l){if(!D.isObject(r))throw new TypeError("target must be an object");o=o||new FormData,l=D.toFlatObject(l,{metaTokens:!0,dots:!1,indexes:!1},!1,function(A,R){return!D.isUndefined(R[A])});let i=l.metaTokens,s=l.visitor||O,d=l.dots,f=l.indexes,h=l.Blob||typeof Blob<"u"&&Blob,b=l.maxDepth===void 0?sv:l.maxDepth,g=h&&D.isSpecCompliantForm(o),v=[];if(!D.isFunction(s))throw new TypeError("visitor must be a function");function y(A){if(A===null)return"";if(D.isDate(A))return A.toISOString();if(D.isBoolean(A))return A.toString();if(!g&&D.isBlob(A))throw new ge("Blob is not supported. Use a Buffer instead.");if(D.isArrayBuffer(A)||D.isTypedArray(A)){if(g&&typeof h=="function")return new h([A]);throw new ge("Blob is not supported. Use a Buffer instead.",ge.ERR_NOT_SUPPORT)}return A}function k(A){if(A>b)throw new ge("Object is too deeply nested ("+A+" levels). Max depth: "+b,ge.ERR_FORM_DATA_DEPTH_EXCEEDED)}function N(A,R){if(b===1/0)return JSON.stringify(A);let H=[];return JSON.stringify(A,function($,F){if(!D.isObject(F))return F;for(;H.length&&H[H.length-1]!==this;)H.pop();return H.push(F),k(R+H.length-1),F})}function O(A,R,H){let $=A;if(D.isReactNative(o)&&D.isReactNativeBlob(A))return o.append(Wd(H,R,d),y(A)),!1;if(A&&!H&&typeof A=="object"){if(D.endsWith(R,"{}"))R=i?R:R.slice(0,-2),A=N(A,1);else if(D.isArray(A)&&m5(A)||(D.isFileList(A)||D.endsWith(R,"[]"))&&($=D.toArray(A)))return R=cv(R),$.forEach(function(F,ue){!(D.isUndefined(F)||F===null)&&o.append(f===!0?Wd([R],ue,d):f===null?R:R+"[]",y(F))}),!1}return ff(A)?!0:(o.append(Wd(H,R,d),y(A)),!1)}let C=Object.assign(g5,{defaultVisitor:O,convertValue:y,isVisitable:ff});function M(A,R,H=0){if(!D.isUndefined(A)){if(k(H),v.indexOf(A)!==-1)throw new Error("Circular reference detected in "+R.join("."));v.push(A),D.forEach(A,function($,F){(!(D.isUndefined($)||$===null)&&s.call(o,$,D.isString(F)?F.trim():F,R,C))===!0&&M($,R?R.concat(F):[F],H+1)}),v.pop()}}if(!D.isObject(r))throw new TypeError("data must be an object");return M(r),o}var js=v5;function Pg(r){let o={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(l){return o[l]})}function dv(r,o){this._pairs=[],r&&js(r,this,o)}var fv=dv.prototype;fv.append=function(r,o){this._pairs.push([r,o])};fv.toString=function(r){let o=r?l=>r.call(this,l,Pg):Pg;return this._pairs.map(function(l){return o(l[0])+"="+o(l[1])},"").join("&")};var pv=dv;function b5(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function hv(r,o,l){if(!o)return r;r=r||"";let i=D.isFunction(l)?{serialize:l}:l,s=D.getSafeProp(i,"encode")||b5,d=D.getSafeProp(i,"serialize"),f;if(d?f=d(o,i):f=D.isURLSearchParams(o)?o.toString():new pv(o,i).toString(s),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var y5=class{constructor(){this.handlers=[]}use(r,o,l){return this.handlers.push({fulfilled:r,rejected:o,synchronous:l?l.synchronous:!1,runWhen:l?l.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){D.forEach(this.handlers,function(o){o!==null&&r(o)})}},Tg=y5,Bf={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},k5=typeof URLSearchParams<"u"?URLSearchParams:pv,w5=typeof FormData<"u"?FormData:null,x5=typeof Blob<"u"?Blob:null,E5={isBrowser:!0,classes:{URLSearchParams:k5,FormData:w5,Blob:x5},protocols:["http","https","file","blob","url","data"]},mv={};xk(mv,{hasBrowserEnv:()=>Nf,hasStandardBrowserEnv:()=>C5,hasStandardBrowserWebWorkerEnv:()=>F5,navigator:()=>pf,origin:()=>S5});var Nf=typeof window<"u"&&typeof document<"u",pf=typeof navigator=="object"&&navigator||void 0,C5=Nf&&(!pf||["ReactNative","NativeScript","NS"].indexOf(pf.product)<0),F5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",S5=Nf&&window.location.href||"http://localhost",Yt={...mv,...E5};function D5(r,o){return js(r,new Yt.classes.URLSearchParams,{visitor:function(l,i,s,d){return Yt.isNode&&D.isBuffer(l)?(this.append(i,l.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...o})}var Lg=sv;function gv(r){if(r>Lg)throw new ge("FormData field is too deeply nested ("+r+" levels). Max depth: "+Lg,ge.ERR_FORM_DATA_DEPTH_EXCEEDED)}function A5(r){let o=[],l=/[^.[\]]+|\[([^.[\]]*)]/g,i;for(;(i=l.exec(r))!==null;)gv(o.length),o.push(i[0]==="[]"?"":i[1]||i[0]);return o}function B5(r){let o={},l=Object.keys(r),i,s=l.length,d;for(i=0;i<s;i++)d=l[i],o[d]=r[d];return o}function N5(r){function o(l,i,s,d){gv(d);let f=l[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),b=d>=l.length;return f=!f&&D.isArray(s)?s.length:f,b?(D.hasOwnProp(s,f)?s[f]=D.isArray(s[f])?s[f].concat(i):[s[f],i]:s[f]=i,!h):((!D.hasOwnProp(s,f)||!D.isObject(s[f]))&&(s[f]=[]),o(l,i,s[f],d)&&D.isArray(s[f])&&(s[f]=B5(s[f])),!h)}if(D.isFormData(r)&&D.isFunction(r.entries)){let l={};return D.forEachEntry(r,(i,s)=>{o(A5(i),s,l,0)}),l}return null}var vv=N5,bl=(r,o)=>r!=null&&D.hasOwnProp(r,o)?r[o]:void 0;function _5(r,o,l){if(D.isString(r))try{return(o||JSON.parse)(r),D.trim(r)}catch(i){if(i.name!=="SyntaxError")throw i}return(l||JSON.stringify)(r)}var _f={transitional:Bf,adapter:["xhr","http","fetch"],transformRequest:[function(r,o){let l=o.getContentType()||"",i=l.indexOf("application/json")>-1,s=D.isObject(r);if(s&&D.isHTMLForm(r)&&(r=new FormData(r)),D.isFormData(r))return i?JSON.stringify(vv(r)):r;if(D.isArrayBuffer(r)||D.isBuffer(r)||D.isStream(r)||D.isFile(r)||D.isBlob(r)||D.isReadableStream(r))return r;if(D.isArrayBufferView(r))return r.buffer;if(D.isURLSearchParams(r))return o.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(s){let f=bl(this,"formSerializer");if(l.indexOf("application/x-www-form-urlencoded")>-1)return D5(r,f).toString();if((d=D.isFileList(r))||l.indexOf("multipart/form-data")>-1){let h=bl(this,"env"),b=h&&h.FormData;return js(d?{"files[]":r}:r,b&&new b,f)}}return s||i?(o.setContentType("application/json",!1),_5(r)):r}],transformResponse:[function(r){let o=bl(this,"transitional")||_f.transitional,l=o&&o.forcedJSONParsing,i=bl(this,"responseType"),s=i==="json";if(D.isResponse(r)||D.isReadableStream(r))return r;if(r&&D.isString(r)&&(l&&!i||s)){let d=!(o&&o.silentJSONParsing)&&s;try{return JSON.parse(r,bl(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?ge.from(f,ge.ERR_BAD_RESPONSE,this,null,bl(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Yt.classes.FormData,Blob:Yt.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};D.forEach(["delete","get","head","post","put","patch","query"],r=>{_f.headers[r]={}});var jf=_f;function Vd(r,o){let l=this||jf,i=o||l,s=Tr.from(i.headers),d=i.data;return D.forEach(r,function(f){d=f.call(l,d,s.normalize(),o?o.status:void 0)}),s.normalize(),d}function bv(r){return!!(r&&r.__CANCEL__)}var j5=class extends ge{constructor(r,o,l){super(r??"canceled",ge.ERR_CANCELED,o,l),this.name="CanceledError",this.__CANCEL__=!0}},Ti=j5;function yv(r,o,l){let i=l.config.validateStatus;!l.status||!i||i(l.status)?r(l):o(new ge("Request failed with status code "+l.status,l.status>=400&&l.status<500?ge.ERR_BAD_REQUEST:ge.ERR_BAD_RESPONSE,l.config,l.request,l))}function R5(r){let o=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return o&&o[1]||""}function O5(r,o){r=r||10;let l=new Array(r),i=new Array(r),s=0,d=0,f;return o=o!==void 0?o:1e3,function(h){let b=Date.now(),g=i[d];f||(f=b),l[s]=h,i[s]=b;let v=d,y=0;for(;v!==s;)y+=l[v++],v=v%r;if(s=(s+1)%r,s===d&&(d=(d+1)%r),b-f<o)return;let k=g&&b-g;return k?Math.round(y*1e3/k):void 0}}var z5=O5;function P5(r,o){let l=0,i=1e3/o,s,d,f=(h,b=Date.now())=>{l=b,s=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let b=Date.now(),g=b-l;g>=i?f(h,b):(s=h,d||(d=setTimeout(()=>{d=null,f(s)},i-g)))},()=>s&&f(s)]}var T5=P5,ks=(r,o,l=3)=>{let i=0,s=z5(50,250);return T5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,b=Math.max(0,h!=null?Math.min(f,h):f),g=Math.max(0,b-i),v=s(g);i=Math.max(i,b);let y={loaded:b,total:h,progress:h?b/h:void 0,bytes:g,rate:v||void 0,estimated:v&&h?(h-b)/v:void 0,event:d,lengthComputable:h!=null,[o?"download":"upload"]:!0};r(y)},l)},Ig=(r,o)=>{let l=r!=null;return[i=>o[0]({lengthComputable:l,total:r,loaded:i}),o[1]]},Mg=(r,o=D.asap)=>(...l)=>o(()=>r(...l)),L5=Yt.hasStandardBrowserEnv?((r,o)=>l=>(l=new URL(l,Yt.origin),r.protocol===l.protocol&&r.host===l.host&&(o||r.port===l.port)))(new URL(Yt.origin),Yt.navigator&&/(msie|trident)/i.test(Yt.navigator.userAgent)):()=>!0,I5=Yt.hasStandardBrowserEnv?{write(r,o,l,i,s,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(o)}`];D.isNumber(l)&&h.push(`expires=${new Date(l).toUTCString()}`),D.isString(i)&&h.push(`path=${i}`),D.isString(s)&&h.push(`domain=${s}`),d===!0&&h.push("secure"),D.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let o=document.cookie.split(";");for(let l=0;l<o.length;l++){let i=o[l].replace(/^\s+/,""),s=i.indexOf("=");if(s!==-1&&i.slice(0,s)===r)try{return decodeURIComponent(i.slice(s+1))}catch{return i.slice(s+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function M5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function $5(r,o){if(!o)return r;let l=r.length;for(;l>0&&r.charCodeAt(l-1)===47;)l--;return r.slice(0,l)+"/"+o.replace(/^\/+/,"")}var U5=/^https?:(?!\/\/)/i,q5=/[\t\n\r]/g;function W5(r){let o=0;for(;o<r.length&&r.charCodeAt(o)<=32;)o++;return r.slice(o)}function V5(r){return W5(r).replace(q5,"")}function H5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(o,l,i="")=>`${l}${i}${ys}`)}function Q5(r){let o=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${ys}@`),l=o.indexOf("#"),i=(l===-1?o:o.slice(0,l)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${ys}`);return l===-1?i:`${i}#${H5(o.slice(l+1))}`}function $g(r,o){if(typeof r=="string"){let l=V5(r);if(U5.test(l))throw new ge(`Invalid URL ${JSON.stringify(Q5(l))}: missing "//" after protocol`,ge.ERR_INVALID_URL,o)}}function kv(r,o,l,i){$g(o,i);let s=!M5(o);return r&&(s||l===!1)?($g(r,i),$5(r,o)):o}var Ug=r=>r instanceof Tr?{...r}:r,K5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(o=>Object.getOwnPropertyDescriptor(r,o).enumerable)):Object.keys(r);function Fo(r,o){r=r||{},o=o||{};let l=Object.create(null);Object.defineProperty(l,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function i(v,y,k,N){return D.isPlainObject(v)&&D.isPlainObject(y)?D.merge.call({caseless:N},v,y):D.isPlainObject(y)?D.merge({},y):D.isArray(y)?y.slice():y}function s(v,y,k,N){if(D.isUndefined(y)){if(!D.isUndefined(v))return i(void 0,v,k,N)}else return i(v,y,k,N)}function d(v,y){if(!D.isUndefined(y))return i(void 0,y)}function f(v,y){if(D.isUndefined(y)){if(!D.isUndefined(v))return i(void 0,v)}else return i(void 0,y)}function h(v){let y=D.hasOwnProp(o,"transitional")?o.transitional:void 0;if(!D.isUndefined(y))if(D.isPlainObject(y)){if(D.hasOwnProp(y,v))return y[v]}else return;let k=D.hasOwnProp(r,"transitional")?r.transitional:void 0;if(D.isPlainObject(k)&&D.hasOwnProp(k,v))return k[v]}function b(v,y,k){if(D.hasOwnProp(o,k))return i(v,y);if(D.hasOwnProp(r,k))return i(void 0,v)}let g={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:b,headers:(v,y,k)=>s(Ug(v),Ug(y),k,!0)};return D.forEach(K5({...r,...o}),function(v){if(v==="__proto__"||v==="constructor"||v==="prototype")return;let y=D.hasOwnProp(g,v)?g[v]:s,k=D.hasOwnProp(r,v)?r[v]:void 0,N=D.hasOwnProp(o,v)?o[v]:void 0,O=y(k,N,v);D.isUndefined(O)&&y!==b||(l[v]=O)}),D.hasOwnProp(o,"validateStatus")&&D.isUndefined(o.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(D.hasOwnProp(r,"validateStatus")?l.validateStatus=i(void 0,r.validateStatus):delete l.validateStatus),l}var J5=["content-type","content-length"];function X5(r,o,l){if(l!=="content-only"){r.set(o);return}Object.entries(o||{}).forEach(([i,s])=>{J5.includes(i.toLowerCase())&&r.set(i,s)})}var G5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16)));function Y5(r){let o=Fo({},r),l=k=>D.hasOwnProp(o,k)?o[k]:void 0,i=l("data"),s=l("withXSRFToken"),d=l("xsrfHeaderName"),f=l("xsrfCookieName"),h=l("headers"),b=l("auth"),g=l("baseURL"),v=l("allowAbsoluteUrls"),y=l("url");if(o.headers=h=Tr.from(h),o.url=hv(kv(g,y,v,o),l("params"),l("paramsSerializer")),b){let k=D.getSafeProp(b,"username")||"",N=D.getSafeProp(b,"password")||"";try{h.set("Authorization","Basic "+btoa(k+":"+(N?G5(N):"")))}catch(O){throw ge.from(O,ge.ERR_BAD_OPTION_VALUE,r)}}if(D.isFormData(i)&&(Yt.hasStandardBrowserEnv||Yt.hasStandardBrowserWebWorkerEnv||D.isReactNative(i)?h.setContentType(void 0):D.isFunction(i.getHeaders)&&X5(h,i.getHeaders(),l("formDataHeaderPolicy"))),Yt.hasStandardBrowserEnv&&(D.isFunction(s)&&(s=s(o)),s===!0||s==null&&L5(o.url))){let k=d&&f&&I5.read(f);k&&h.set(d,k)}return o}var wv=Y5,Z5=typeof XMLHttpRequest<"u",e2=Z5&&function(r){return new Promise(function(o,l){let i=wv(r),s=i.data,d=Tr.from(i.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:b}=i,g,v,y,k,N;function O(){k&&k(),N&&N(),i.cancelToken&&i.cancelToken.unsubscribe(g),i.signal&&i.signal.removeEventListener("abort",g)}let C=new XMLHttpRequest;C.open(i.method.toUpperCase(),i.url,!0),C.timeout=i.timeout;function M(){if(!C)return;let R=Tr.from("getAllResponseHeaders"in C&&C.getAllResponseHeaders()),H={data:!f||f==="text"||f==="json"?C.responseText:C.response,status:C.status,statusText:C.statusText,headers:R,config:r,request:C};yv(function($){o($),O()},function($){l($),O()},H),C=null}"onloadend"in C?C.onloadend=M:C.onreadystatechange=function(){!C||C.readyState!==4||C.status===0&&!(C.responseURL&&C.responseURL.startsWith("file:"))||setTimeout(M)},C.onabort=function(){C&&(l(new ge("Request aborted",ge.ECONNABORTED,r,C)),O(),C=null)},C.onerror=function(R){let H=R&&R.message?R.message:"Network Error",$=new ge(H,ge.ERR_NETWORK,r,C);$.event=R||null,l($),O(),C=null},C.ontimeout=function(){let R=i.timeout?"timeout of "+i.timeout+"ms exceeded":"timeout exceeded",H=i.transitional||Bf;i.timeoutErrorMessage&&(R=i.timeoutErrorMessage),l(new ge(R,H.clarifyTimeoutError?ge.ETIMEDOUT:ge.ECONNABORTED,r,C)),O(),C=null},s===void 0&&d.setContentType(null),"setRequestHeader"in C&&D.forEach(iv(d),function(R,H){C.setRequestHeader(H,R)}),D.isUndefined(i.withCredentials)||(C.withCredentials=!!i.withCredentials),f&&f!=="json"&&(C.responseType=i.responseType),b&&([y,N]=ks(b,!0),C.addEventListener("progress",y)),h&&C.upload&&([v,k]=ks(h),C.upload.addEventListener("progress",v),C.upload.addEventListener("loadend",k)),(i.cancelToken||i.signal)&&(g=R=>{C&&(l(!R||R.type?new Ti(null,r,C):R),C.abort(),O(),C=null)},i.cancelToken&&i.cancelToken.subscribe(g),i.signal&&(i.signal.aborted?g():i.signal.addEventListener("abort",g)));let A=R5(i.url);if(A&&!Yt.protocols.includes(A)){l(new ge("Unsupported protocol "+A+":",ge.ERR_BAD_REQUEST,r)),O();return}C.send(s||null)})},t2=(r,o)=>{if(r=r?r.filter(Boolean):[],!o&&!r.length)return;let l=new AbortController,i=!1,s=function(b){if(!i){i=!0,f();let g=b instanceof Error?b:this.reason;l.abort(g instanceof ge?g:new Ti(g instanceof Error?g.message:g))}},d=o&&setTimeout(()=>{d=null,s(new ge(`timeout of ${o}ms exceeded`,ge.ETIMEDOUT))},o),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(b=>{b.unsubscribe?b.unsubscribe(s):b.removeEventListener("abort",s)}),r=null)};r.forEach(b=>{if(!i){if(b.aborted){s.call(b);return}b.addEventListener("abort",s,{once:!0})}});let{signal:h}=l;return h.unsubscribe=()=>D.asap(f),h},r2=t2,n2=function*(r,o){let l=r.byteLength;if(l<o){yield r;return}let i=0,s;for(;i<l;)s=i+o,yield r.slice(i,s),i=s},a2=async function*(r,o){for await(let l of o2(r))yield*n2(l,o)},o2=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let o=r.getReader();try{for(;;){let{done:l,value:i}=await o.read();if(l)break;yield i}}finally{await o.cancel()}},qg=(r,o,l,i)=>{let s=a2(r,o),d=0,f,h=b=>{f||(f=!0,i&&i(b))};return new ReadableStream({async pull(b){try{let{done:g,value:v}=await s.next();if(g){h(),b.close();return}let y=v.byteLength;if(l){let k=d+=y;l(k)}b.enqueue(new Uint8Array(v))}catch(g){throw h(g),g}},cancel(b){return h(b),s.return()}},{highWaterMark:2})},Wg=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,xv=(r,o,l)=>o+2<l&&Wg(r.charCodeAt(o+1))&&Wg(r.charCodeAt(o+2)),Vg=r=>r<=57?r-48:(r&223)-55,l2=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,i2=r=>r===9||r===10||r===12||r===13||r===32,u2=r=>{let o=Math.floor(r/4),l=r%4;return o*3+(l===2?1:l===3?2:0)},s2=r=>{let o=r.length,l=0;return o>0&&r.charCodeAt(o-1)===61&&(l++,o>1&&r.charCodeAt(o-2)===61&&l++),Math.floor((o-l)*3/4)},c2=r=>{let o=r.length,l=0,i=0,s=!1;for(let d=0;d<o;d++){let f=r.charCodeAt(d);if(f===37&&xv(r,d,o)&&(f=Vg(r.charCodeAt(d+1))*16+Vg(r.charCodeAt(d+2)),d+=2),!i2(f)){if(f===61){i++;continue}if(!l2(f)||i>0){s=!0;continue}l++}}return s||i>2||i>0&&(l+i)%4!==0||l%4===1?s2(r):u2(l)},d2=(r,o)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let l=r.indexOf(",");if(l<0)return 0;let i=r.slice(5,l),s=r.slice(l+1);if(/;base64/i.test(i))return o(s);let d=0;for(let f=0,h=s.length;f<h;f++){let b=s.charCodeAt(f);if(b===37&&xv(s,f,h))d+=1,f+=2;else if(b<128)d+=1;else if(b<2048)d+=2;else if(b>=55296&&b<=56319&&f+1<h){let g=s.charCodeAt(f+1);g>=56320&&g<=57343?(d+=4,f++):d+=3}else d+=3}return d};function f2(r){let o=typeof r=="string"?r.indexOf("#"):-1;return d2(o===-1?r:r.slice(0,o),c2)}var Rf="1.19.0",Hg=64*1024,{isFunction:ts}=D,p2=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16))),Qg=r=>{if(!D.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},Kg=(r,...o)=>{try{return!!r(...o)}catch{return!1}},h2=r=>{let o=r.indexOf("://"),l=r;return o!==-1&&(l=l.slice(o+3)),l.includes("@")||l.includes(":")},m2=r=>{let o=D.global!==void 0&&D.global!==null?D.global:globalThis,{ReadableStream:l,TextEncoder:i}=o;r=D.merge.call({skipUndefined:!0},{Request:o.Request,Response:o.Response},r);let{fetch:s,Request:d,Response:f}=r,h=s?ts(s):typeof fetch=="function",b=ts(d),g=ts(f);if(!h)return!1;let v=h&&ts(l),y=h&&(typeof i=="function"?(A=>R=>A.encode(R))(new i):async A=>new Uint8Array(await new d(A).arrayBuffer())),k=b&&v&&Kg(()=>{let A=!1,R=new d(Yt.origin,{body:new l,method:"POST",get duplex(){return A=!0,"half"}}),H=R.headers.has("Content-Type");return R.body!=null&&R.body.cancel(),A&&!H}),N=g&&v&&Kg(()=>D.isReadableStream(new f("").body)),O={stream:N&&(A=>A.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(A=>{!O[A]&&(O[A]=(R,H)=>{let $=R&&R[A];if($)return $.call(R);throw new ge(`Response type '${A}' is not supported`,ge.ERR_NOT_SUPPORT,H)})});let C=async A=>{if(A==null)return 0;if(D.isBlob(A))return A.size;if(D.isSpecCompliantForm(A))return(await new d(Yt.origin,{method:"POST",body:A}).arrayBuffer()).byteLength;if(D.isArrayBufferView(A)||D.isArrayBuffer(A))return A.byteLength;if(D.isURLSearchParams(A)&&(A=A+""),D.isString(A))return(await y(A)).byteLength},M=async(A,R)=>D.toFiniteNumber(A.getContentLength())??C(R);return async A=>{let{url:R,method:H,data:$,signal:F,cancelToken:ue,timeout:re,onDownloadProgress:J,onUploadProgress:Ce,responseType:Oe,headers:ke,withCredentials:Ee="same-origin",fetchOptions:Y,maxContentLength:ae,maxBodyLength:we}=wv(A),Q=D.isNumber(ae)&&ae>-1,q=D.isNumber(we)&&we>-1,I=te=>D.hasOwnProp(A,te)?A[te]:void 0,ve=s||fetch;Oe=Oe?(Oe+"").toLowerCase():"text";let be=r2([F,ue&&ue.toAbortSignal()],re),oe=null,w=be&&be.unsubscribe&&(()=>{be.unsubscribe()}),T,X=null,Z=()=>new ge("Request body larger than maxBodyLength limit",ge.ERR_BAD_REQUEST,A,oe);try{let te,ne=I("auth");if(ne){let le=D.getSafeProp(ne,"username")||"",Ae=D.getSafeProp(ne,"password")||"";te={username:le,password:Ae}}if(h2(R)){let le=new URL(R,Yt.origin);if(!te&&(le.username||le.password)){let Ae=Qg(le.username),pt=Qg(le.password);te={username:Ae,password:pt}}(le.username||le.password)&&(le.username="",le.password="",R=le.href)}if(te&&(ke.delete("authorization"),ke.set("Authorization","Basic "+btoa(p2((te.username||"")+":"+(te.password||""))))),Q&&typeof R=="string"&&R.startsWith("data:")&&f2(R)>ae)throw new ge("maxContentLength size of "+ae+" exceeded",ge.ERR_BAD_RESPONSE,A,oe);if(q&&H!=="get"&&H!=="head"){let le=await C($);if(typeof le=="number"&&isFinite(le)&&(T=le,le>we))throw Z()}let xe=q&&(D.isReadableStream($)||D.isStream($)),Je=(le,Ae,pt)=>qg(le,Hg,Xe=>{if(q&&Xe>we)throw X=Z();Ae&&Ae(Xe)},pt);if(k&&H!=="get"&&H!=="head"&&(Ce||xe)){if(T=T??await M(ke,$),T!==0||xe){let le=new d(R,{method:"POST",body:$,duplex:"half"}),Ae;if(D.isFormData($)&&(Ae=le.headers.get("content-type"))&&ke.setContentType(Ae),le.body){let[pt,Xe]=Ce&&Ig(T,ks(Mg(Ce)))||[];$=Je(le.body,pt,Xe)}}}else if(xe&&!b&&v&&H!=="get"&&H!=="head")$=Je($);else if(xe&&b&&!k&&H!=="get"&&H!=="head")throw new ge("Stream request bodies are not supported by the current fetch implementation",ge.ERR_NOT_SUPPORT,A,oe);D.isString(Ee)||(Ee=Ee?"include":"omit");let Te=b&&"credentials"in d.prototype;if(D.isFormData($)){let le=ke.getContentType();le&&/^multipart\/form-data/i.test(le)&&!/boundary=/i.test(le)&&ke.delete("content-type")}ke.set("User-Agent","axios/"+Rf,!1);let ft={...Y,signal:be,method:H.toUpperCase(),headers:iv(ke.normalize()),body:$,duplex:"half",credentials:Te?Ee:void 0};oe=b&&new d(R,ft);let He=await(b?ve(oe,Y):ve(R,ft)),mt=Tr.from(He.headers);if(Q){let le=D.toFiniteNumber(mt.getContentLength());if(le!=null&&le>ae)throw new ge("maxContentLength size of "+ae+" exceeded",ge.ERR_BAD_RESPONSE,A,oe)}let Mt=N&&(Oe==="stream"||Oe==="response");if(N&&He.body&&(J||Q||Mt&&w)){let le={};["status","statusText","headers"].forEach($e=>{le[$e]=He[$e]});let Ae=D.toFiniteNumber(mt.getContentLength()),[pt,Xe]=J&&Ig(Ae,ks(Mg(J),!0))||[],Le=0,Be=$e=>{if(Q&&(Le=$e,Le>ae))throw new ge("maxContentLength size of "+ae+" exceeded",ge.ERR_BAD_RESPONSE,A,oe);pt&&pt($e)};He=new f(qg(He.body,Hg,Be,()=>{Xe&&Xe(),w&&w()}),le)}Oe=Oe||"text";let ot=await O[D.findKey(O,Oe)||"text"](He,A);if(Q&&!N&&!Mt){let le;if(ot!=null&&(typeof ot.byteLength=="number"?le=ot.byteLength:typeof ot.size=="number"?le=ot.size:typeof ot=="string"&&(le=typeof i=="function"?new i().encode(ot).byteLength:ot.length)),typeof le=="number"&&le>ae)throw new ge("maxContentLength size of "+ae+" exceeded",ge.ERR_BAD_RESPONSE,A,oe)}return!Mt&&w&&w(),await new Promise((le,Ae)=>{yv(le,Ae,{data:ot,headers:Tr.from(He.headers),status:He.status,statusText:He.statusText,config:A,request:oe})})}catch(te){if(w&&w(),be&&be.aborted&&be.reason instanceof ge){let ne=be.reason;throw ne.config=A,oe&&(ne.request=oe),te!==ne&&Object.defineProperty(ne,"cause",{__proto__:null,value:te,writable:!0,enumerable:!1,configurable:!0}),ne}if(X)throw oe&&!X.request&&(X.request=oe),X;if(te instanceof ge)throw oe&&!te.request&&(te.request=oe),te;if(te&&te.name==="TypeError"&&/Load failed|fetch/i.test(te.message)){let ne=new ge("Network Error",ge.ERR_NETWORK,A,oe,te&&te.response);throw Object.defineProperty(ne,"cause",{__proto__:null,value:te.cause||te,writable:!0,enumerable:!1,configurable:!0}),ne}throw ge.from(te,te&&te.code,A,oe,te&&te.response)}}},g2=new Map,Ev=r=>{let o=r&&r.env||{},{fetch:l,Request:i,Response:s}=o,d=[i,s,l],f=d.length,h=f,b,g,v=g2;for(;h--;)b=d[h],g=v.get(b),g===void 0&&v.set(b,g=h?new Map:m2(o)),v=g;return g};Ev();var Of={http:h5,xhr:e2,fetch:{get:Ev}};D.forEach(Of,(r,o)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:o})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:o})}});var Jg=r=>`- ${r}`,v2=r=>D.isFunction(r)||r===null||r===!1;function b2(r,o){r=D.isArray(r)?r:[r];let{length:l}=r,i,s,d={};for(let f=0;f<l;f++){i=r[f];let h;if(s=i,!v2(i)&&(s=Of[(h=String(i)).toLowerCase()],s===void 0))throw new ge(`Unknown adapter '${h}'`);if(s&&(D.isFunction(s)||(s=s.get(o))))break;d[h||"#"+f]=s}if(!s){let f=Object.entries(d).map(([b,g])=>`adapter ${b} `+(g===!1?"is not supported by the environment":"is not available in the build")),h=l?f.length>1?`since :
`+f.map(Jg).join(`
`):" "+Jg(f[0]):"as no adapter specified";throw new ge("There is no suitable adapter to dispatch the request "+h,ge.ERR_NOT_SUPPORT)}return s}var Cv={getAdapter:b2,adapters:Of};function Hd(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new Ti(null,r)}function Qd(r){return Hd(r),r.headers=Tr.from(r.headers),r.data=Vd.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),Cv.getAdapter(r.adapter||jf.adapter,r)(r).then(function(o){Hd(r),r.response=o;try{o.data=Vd.call(r,r.transformResponse,o)}finally{delete r.response}return o.headers=Tr.from(o.headers),o},function(o){if(!bv(o)&&(Hd(r),o&&o.response)){r.response=o.response;try{o.response.data=Vd.call(r,r.transformResponse,o.response)}finally{delete r.response}o.response.headers=Tr.from(o.response.headers)}return Promise.reject(o)})}var Rs={};["object","boolean","number","function","string","symbol"].forEach((r,o)=>{Rs[r]=function(l){return typeof l===r||"a"+(o<1?"n ":" ")+r}});var Xg={};Rs.transitional=function(r,o,l){function i(s,d){return"[Axios v"+Rf+"] Transitional option '"+s+"'"+d+(l?". "+l:"")}return(s,d,f)=>{if(r===!1)throw new ge(i(d," has been removed"+(o?" in "+o:"")),ge.ERR_DEPRECATED);return o&&!Xg[d]&&(Xg[d]=!0,console.warn(i(d," has been deprecated since v"+o+" and will be removed in the near future"))),r?r(s,d,f):!0}};Rs.spelling=function(r){return(o,l)=>(console.warn(`${l} is likely a misspelling of ${r}`),!0)};function y2(r,o,l){if(typeof r!="object"||r===null)throw new ge("options must be an object",ge.ERR_BAD_OPTION_VALUE);let i=Object.keys(r),s=i.length;for(;s-- >0;){let d=i[s],f=Object.prototype.hasOwnProperty.call(o,d)?o[d]:void 0;if(f){let h=r[d],b=h===void 0||f(h,d,r);if(b!==!0)throw new ge("option "+d+" must be "+b,ge.ERR_BAD_OPTION_VALUE);continue}if(l!==!0)throw new ge("Unknown option "+d,ge.ERR_BAD_OPTION)}}var cs={assertOptions:y2,validators:Rs},tr=cs.validators,ws=class{constructor(r){this.defaults=r||{},this.interceptors={request:new Tg,response:new Tg}}async request(r,o){try{return await this._request(r,o)}catch(l){if(l instanceof Error){let i={};Error.captureStackTrace?Error.captureStackTrace(i):i=new Error;let s=(()=>{if(!i.stack)return"";let d=i.stack.indexOf(`
`);return d===-1?"":i.stack.slice(d+1)})();try{if(!l.stack)l.stack=s;else if(s){let d=s.indexOf(`
`),f=d===-1?-1:s.indexOf(`
`,d+1),h=f===-1?"":s.slice(f+1);String(l.stack).endsWith(h)||(l.stack+=`
`+s)}}catch{}}throw l}}_request(r,o){typeof r=="string"?(o=o||{},o.url=r):o=r||{},o=Fo(this.defaults,o);let{transitional:l,paramsSerializer:i,headers:s}=o;l!==void 0&&cs.assertOptions(l,{silentJSONParsing:tr.transitional(tr.boolean),forcedJSONParsing:tr.transitional(tr.boolean),clarifyTimeoutError:tr.transitional(tr.boolean),legacyInterceptorReqResOrdering:tr.transitional(tr.boolean),advertiseZstdAcceptEncoding:tr.transitional(tr.boolean),validateStatusUndefinedResolves:tr.transitional(tr.boolean)},!1),i!=null&&(D.isFunction(i)?o.paramsSerializer={serialize:i}:cs.assertOptions(i,{encode:tr.function,serialize:tr.function},!0)),o.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?o.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:o.allowAbsoluteUrls=!0),cs.assertOptions(o,{baseUrl:tr.spelling("baseURL"),withXsrfToken:tr.spelling("withXSRFToken")},!0),o.method=(o.method||this.defaults.method||"get").toLowerCase();let d=s&&D.merge(s.common,s[o.method]);s&&D.forEach(["delete","get","head","post","put","patch","query","common"],N=>{delete s[N]}),o.headers=Tr.concat(d,s);let f=[],h=!0;this.interceptors.request.forEach(function(N){if(typeof N.runWhen=="function"&&N.runWhen(o)===!1)return;h=h&&N.synchronous;let O=o.transitional||Bf;O&&O.legacyInterceptorReqResOrdering?f.unshift(N.fulfilled,N.rejected):f.push(N.fulfilled,N.rejected)});let b=[];this.interceptors.response.forEach(function(N){b.push(N.fulfilled,N.rejected)});let g,v=0,y;if(!h){let N=[Qd.bind(this),void 0];for(N.unshift(...f),N.push(...b),y=N.length,g=Promise.resolve(o);v<y;)g=g.then(N[v++],N[v++]);return g}y=f.length;let k=o;for(;v<y;){let N=f[v++],O=f[v++];try{k=N?N(k):k}catch(C){if(!O){g=Promise.reject(C);break}try{let M=O.call(this,C);D.isThenable(M)&&(g=Promise.resolve(M).then(()=>Qd.call(this,k)))}catch(M){g=Promise.reject(M)}break}}if(!g)try{g=Qd.call(this,k)}catch(N){g=Promise.reject(N)}for(v=0,y=b.length;v<y;)g=g.then(b[v++],b[v++]);return g}getUri(r){r=Fo(this.defaults,r);let o=kv(r.baseURL,r.url,r.allowAbsoluteUrls,r);return hv(o,r.params,r.paramsSerializer)}};D.forEach(["delete","get","head","options"],function(r){ws.prototype[r]=function(o,l){return this.request(Fo(l||{},{method:r,url:o,data:l&&D.hasOwnProp(l,"data")?l.data:void 0}))}});D.forEach(["post","put","patch","query"],function(r){function o(l){return function(i,s,d){return this.request(Fo(d||{},{method:r,headers:l?{"Content-Type":"multipart/form-data"}:{},url:i,data:s}))}}ws.prototype[r]=o(),r!=="query"&&(ws.prototype[r+"Form"]=o(!0))});var ds=ws,k2=class Fv{constructor(o){if(typeof o!="function")throw new TypeError("executor must be a function.");let l;this.promise=new Promise(function(s){l=s});let i=this;this.promise.then(s=>{if(!i._listeners)return;let d=i._listeners.length;for(;d-- >0;)i._listeners[d](s);i._listeners=null}),this.promise.then=s=>{let d,f=new Promise(h=>{i.subscribe(h),d=h}).then(s);return f.cancel=function(){i.unsubscribe(d)},f},o(function(s,d,f){i.reason||(i.reason=new Ti(s,d,f),l(i.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(o){if(this.reason){o(this.reason);return}this._listeners?this._listeners.push(o):this._listeners=[o]}unsubscribe(o){if(!this._listeners)return;let l=this._listeners.indexOf(o);l!==-1&&this._listeners.splice(l,1)}toAbortSignal(){let o=new AbortController,l=i=>{o.abort(i)};return this.subscribe(l),o.signal.unsubscribe=()=>this.unsubscribe(l),o.signal}static source(){let o;return{token:new Fv(function(l){o=l}),cancel:o}}},w2=k2;function x2(r){return function(o){return r.apply(null,o)}}function E2(r){return D.isObject(r)&&r.isAxiosError===!0}var hf={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(hf).forEach(([r,o])=>{hf[o]=r});var C2=hf;function Sv(r){let o=new ds(r),l=Y0(ds.prototype.request,o);return D.extend(l,ds.prototype,o,{allOwnKeys:!0}),D.extend(l,o,null,{allOwnKeys:!0}),l.create=function(i){return Sv(Fo(r,i))},l}var Rt=Sv(jf);Rt.Axios=ds;Rt.CanceledError=Ti;Rt.CancelToken=w2;Rt.isCancel=bv;Rt.VERSION=Rf;Rt.toFormData=js;Rt.AxiosError=ge;Rt.Cancel=Rt.CanceledError;Rt.all=function(r){return Promise.all(r)};Rt.spread=x2;Rt.isAxiosError=E2;Rt.mergeConfig=Fo;Rt.AxiosHeaders=Tr;Rt.formToJSON=r=>vv(D.isHTMLForm(r)?new FormData(r):r);Rt.getAdapter=Cv.getAdapter;Rt.HttpStatusCode=C2;Rt.default=Rt;var Dv=Rt,{Axios:a7,AxiosError:o7,CanceledError:l7,isCancel:i7,CancelToken:u7,VERSION:s7,all:c7,Cancel:d7,isAxiosError:f7,spread:p7,toFormData:h7,AxiosHeaders:m7,HttpStatusCode:g7,formToJSON:v7,getAdapter:b7,mergeConfig:y7,create:k7}=Dv,Gr=Dv.create({baseURL:"/",withCredentials:!0,timeout:2e4});Gr.interceptors.request.use(r=>{let o=new URL(r.url??"",window.location.origin);if(o.origin!==window.location.origin||!o.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});Gr.interceptors.response.use(r=>r,r=>{var o,l,i,s;return(((o=r==null?void 0:r.response)==null?void 0:o.status)===401||((l=r==null?void 0:r.response)==null?void 0:l.status)===403&&((i=r==null?void 0:r.config)==null?void 0:i.method)==="get")&&(String((s=r==null?void 0:r.config)==null?void 0:s.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function wo(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let o=Array.from(r,l=>l.toString(16).padStart(2,"0")).join("");return[o.slice(0,8),o.slice(8,12),o.slice(12,16),o.slice(16,20),o.slice(20)].join("-")}function ra(r,o,l){return!r.effectiveAuthorization||r.stocktakeReadOnly&&o!=="read"&&o!=="export"?!1:l?zk(r,{module:"stocktake",action:o,building:l.building,specialty:l.specialty}).allowed:Lk(r,{module:"stocktake",action:o})}function ko(r,o,l){return ra(r,o)&&l.every(i=>ra(r,o,i.inventory))}function Av(r,o){if(!(o!=null&&o.latestBulk))return!1;let l=o.latestBulk.recordIds;if(!l)return ko(r,"delete",o.lines);if(l.length!==o.latestBulk.count||new Set(l).size!==l.length)return!1;let i=l.map(s=>o.lines.find(d=>d.inventory.recordId===s));return i.every(s=>!!s)&&ko(r,"delete",i)}var ie=de(_e(),1),Gg=de(_e()),F2=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),S2=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(o,l,i)=>i?i.toUpperCase():l.toLowerCase()),Yg=r=>{let o=S2(r);return o.charAt(0).toUpperCase()+o.slice(1)},Bv=(...r)=>r.filter((o,l,i)=>!!o&&o.trim()!==""&&i.indexOf(o)===l).join(" ").trim(),D2=r=>{for(let o in r)if(o.startsWith("aria-")||o==="role"||o==="title")return!0},Kd=de(_e()),A2={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},B2=(0,Kd.forwardRef)(({color:r="currentColor",size:o=24,strokeWidth:l=2,absoluteStrokeWidth:i,className:s="",children:d,iconNode:f,...h},b)=>(0,Kd.createElement)("svg",{ref:b,...A2,width:o,height:o,stroke:r,strokeWidth:i?Number(l)*24/Number(o):l,className:Bv("lucide",s),...!d&&!D2(h)&&{"aria-hidden":"true"},...h},[...f.map(([g,v])=>(0,Kd.createElement)(g,v)),...Array.isArray(d)?d:[d]])),fr=(r,o)=>{let l=(0,Gg.forwardRef)(({className:i,...s},d)=>(0,Gg.createElement)(B2,{ref:d,iconNode:o,className:Bv(`lucide-${F2(Yg(r))}`,`lucide-${r}`,i),...s}));return l.displayName=Yg(r),l},N2=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],_2=fr("arrow-left",N2),j2=[["path",{d:"M10.268 21a2 2 0 0 0 3.464 0",key:"vwvbt9"}],["path",{d:"M22 8c0-2.3-.8-4.3-2-6",key:"5bb3ad"}],["path",{d:"M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326",key:"11g9vi"}],["path",{d:"M4 2C2.8 3.7 2 5.7 2 8",key:"tap9e0"}]],R2=fr("bell-ring",j2),O2=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],z2=fr("camera",O2),P2=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Nv=fr("chevron-left",P2),T2=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],_v=fr("chevron-right",T2),L2=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],mf=fr("clipboard-check",L2),I2=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],M2=fr("download",I2),$2=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],U2=fr("image-off",$2),q2=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],W2=fr("images",q2),V2=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],H2=fr("list-restart",V2),Q2=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Ia=fr("loader-circle",Q2),K2=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],J2=fr("refresh-cw",K2),X2=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],G2=fr("rotate-cw",X2),Y2=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Z2=fr("search",Y2),e6=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],jv=fr("x",e6),jl=de(_e(),1),Rl=de(vt(),1),Rv=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...o}));Rv.displayName="Card";var Ov=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("flex flex-col space-y-1.5 p-6",r),...o}));Ov.displayName="CardHeader";var t6=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("text-2xl font-semibold leading-none tracking-tight",r),...o}));t6.displayName="CardTitle";var r6=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("text-sm text-muted-foreground",r),...o}));r6.displayName="CardDescription";var n6=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("p-6 pt-0",r),...o}));n6.displayName="CardContent";var a6=jl.forwardRef(({className:r,...o},l)=>(0,Rl.jsx)("div",{ref:l,className:cr("flex items-center p-6 pt-0",r),...o}));a6.displayName="CardFooter";var o6=de(vt(),1),l6=L0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function Ai({className:r,variant:o,color:l,asChild:i=!1,...s}){return(0,o6.jsx)(i?P0:"span",{"data-slot":"badge",className:cr(l6({variant:o,color:l}),r),...s})}var fs=de(_e(),1),i6=de(Ds(),1),St=de(_e(),1);function Ua(r,o,{checkForDefaultPrevented:l=!0}={}){return function(i){if(r==null||r(i),l===!1||!i.defaultPrevented)return o==null?void 0:o(i)}}var ta=de(_e(),1),zv=de(vt(),1);function u6(r,o){let l=ta.createContext(o),i=d=>{let{children:f,...h}=d,b=ta.useMemo(()=>h,Object.values(h));return(0,zv.jsx)(l.Provider,{value:b,children:f})};i.displayName=r+"Provider";function s(d){let f=ta.useContext(l);if(f)return f;if(o!==void 0)return o;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[i,s]}function s6(r,o=[]){let l=[];function i(d,f){let h=ta.createContext(f),b=l.length;l=[...l,f];let g=y=>{var A;let{scope:k,children:N,...O}=y,C=((A=k==null?void 0:k[r])==null?void 0:A[b])||h,M=ta.useMemo(()=>O,Object.values(O));return(0,zv.jsx)(C.Provider,{value:M,children:N})};g.displayName=d+"Provider";function v(y,k){var C;let N=((C=k==null?void 0:k[r])==null?void 0:C[b])||h,O=ta.useContext(N);if(O)return O;if(f!==void 0)return f;throw new Error(`\`${y}\` must be used within \`${d}\``)}return[g,v]}let s=()=>{let d=l.map(f=>ta.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return ta.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return s.scopeName=r,[i,c6(s,...o)]}function c6(...r){let o=r[0];if(r.length===1)return o;let l=()=>{let i=r.map(s=>({useScope:s(),scopeName:s.scopeName}));return function(s){let d=i.reduce((f,{useScope:h,scopeName:b})=>{let g=h(s)[`__scope${b}`];return{...f,...g}},{});return ta.useMemo(()=>({[`__scope${o.scopeName}`]:d}),[d])}};return l.scopeName=o.scopeName,l}var Pv=de(_e(),1),d6=de(_e(),1),ji=globalThis!=null&&globalThis.document?d6.useLayoutEffect:()=>{},f6=Pv[" useId ".trim().toString()]||(()=>{}),p6=0;function Jd(r){let[o,l]=Pv.useState(f6());return ji(()=>{l(i=>i??String(p6++))},[r]),r||(o?`radix-${o}`:"")}var $a=de(_e(),1);de(_e(),1);var h6=$a[" useInsertionEffect ".trim().toString()]||ji;function m6({prop:r,defaultProp:o,onChange:l=()=>{},caller:i}){let[s,d,f]=g6({defaultProp:o,onChange:l}),h=r!==void 0,b=h?r:s;{let v=$a.useRef(r!==void 0);$a.useEffect(()=>{let y=v.current;y!==h&&console.warn(`${i} is changing from ${y?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),v.current=h},[h,i])}let g=$a.useCallback(v=>{var y;if(h){let k=v6(v)?v(r):v;k!==r&&((y=f.current)==null||y.call(f,k))}else d(v)},[h,r,d,f]);return[b,g]}function g6({defaultProp:r,onChange:o}){let[l,i]=$a.useState(r),s=$a.useRef(l),d=$a.useRef(o);return h6(()=>{d.current=o},[o]),$a.useEffect(()=>{var f;s.current!==l&&((f=d.current)==null||f.call(d,l),s.current=l)},[l,s]),[l,i,d]}function v6(r){return typeof r=="function"}var Gt=de(_e(),1),b6=de(_e(),1),y6=de(Ds(),1),Er=de(_e(),1),Zg=de(vt(),1);function k6(r){let o=w6(r),l=Er.forwardRef((i,s)=>{let{children:d,...f}=i,h=Er.Children.toArray(d),b=h.find(E6);if(b){let g=b.props.children,v=h.map(y=>y===b?Er.Children.count(g)>1?Er.Children.only(null):Er.isValidElement(g)?g.props.children:null:y);return(0,Zg.jsx)(o,{...f,ref:s,children:Er.isValidElement(g)?Er.cloneElement(g,void 0,v):null})}return(0,Zg.jsx)(o,{...f,ref:s,children:d})});return l.displayName=`${r}.Slot`,l}function w6(r){let o=Er.forwardRef((l,i)=>{let{children:s,...d}=l;if(Er.isValidElement(s)){let f=F6(s),h=C6(d,s.props);return s.type!==Er.Fragment&&(h.ref=i?Bs(i,f):f),Er.cloneElement(s,h)}return Er.Children.count(s)>1?Er.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var x6=Symbol("radix.slottable");function E6(r){return Er.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===x6}function C6(r,o){let l={...o};for(let i in o){let s=r[i],d=o[i];/^on[A-Z]/.test(i)?s&&d?l[i]=(...f)=>{let h=d(...f);return s(...f),h}:s&&(l[i]=s):i==="style"?l[i]={...s,...d}:i==="className"&&(l[i]=[s,d].filter(Boolean).join(" "))}return{...r,...l}}function F6(r){var i,s;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(s=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:s.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var S6=de(vt(),1),D6=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],aa=D6.reduce((r,o)=>{let l=k6(`Primitive.${o}`),i=b6.forwardRef((s,d)=>{let{asChild:f,...h}=s,b=f?l:o;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,S6.jsx)(b,{...h,ref:d})});return i.displayName=`Primitive.${o}`,{...r,[o]:i}},{});function A6(r,o){r&&y6.flushSync(()=>r.dispatchEvent(o))}var Xd=de(_e(),1);function Ri(r){let o=Xd.useRef(r);return Xd.useEffect(()=>{o.current=r}),Xd.useMemo(()=>(...l)=>{var i;return(i=o.current)==null?void 0:i.call(o,...l)},[])}var B6=de(_e(),1);function N6(r,o=globalThis==null?void 0:globalThis.document){let l=Ri(r);B6.useEffect(()=>{let i=s=>{s.key==="Escape"&&l(s)};return o.addEventListener("keydown",i,{capture:!0}),()=>o.removeEventListener("keydown",i,{capture:!0})},[l,o])}var Tv=de(vt(),1),_6="DismissableLayer",gf="dismissableLayer.update",j6="dismissableLayer.pointerDownOutside",R6="dismissableLayer.focusOutside",e0,Lv=Gt.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Iv=Gt.forwardRef((r,o)=>{let{disableOutsidePointerEvents:l=!1,onEscapeKeyDown:i,onPointerDownOutside:s,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...b}=r,g=Gt.useContext(Lv),[v,y]=Gt.useState(null),k=(v==null?void 0:v.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,N]=Gt.useState({}),O=Do(o,re=>y(re)),C=Array.from(g.layers),[M]=[...g.layersWithOutsidePointerEventsDisabled].slice(-1),A=C.indexOf(M),R=v?C.indexOf(v):-1,H=g.layersWithOutsidePointerEventsDisabled.size>0,$=R>=A,F=P6(re=>{let J=re.target,Ce=[...g.branches].some(Oe=>Oe.contains(J));!$||Ce||(s==null||s(re),f==null||f(re),re.defaultPrevented||(h==null||h()))},k),ue=T6(re=>{let J=re.target;[...g.branches].some(Ce=>Ce.contains(J))||(d==null||d(re),f==null||f(re),re.defaultPrevented||(h==null||h()))},k);return N6(re=>{R===g.layers.size-1&&(i==null||i(re),!re.defaultPrevented&&h&&(re.preventDefault(),h()))},k),Gt.useEffect(()=>{if(v)return l&&(g.layersWithOutsidePointerEventsDisabled.size===0&&(e0=k.body.style.pointerEvents,k.body.style.pointerEvents="none"),g.layersWithOutsidePointerEventsDisabled.add(v)),g.layers.add(v),t0(),()=>{l&&g.layersWithOutsidePointerEventsDisabled.size===1&&(k.body.style.pointerEvents=e0)}},[v,k,l,g]),Gt.useEffect(()=>()=>{v&&(g.layers.delete(v),g.layersWithOutsidePointerEventsDisabled.delete(v),t0())},[v,g]),Gt.useEffect(()=>{let re=()=>N({});return document.addEventListener(gf,re),()=>document.removeEventListener(gf,re)},[]),(0,Tv.jsx)(aa.div,{...b,ref:O,style:{pointerEvents:H?$?"auto":"none":void 0,...r.style},onFocusCapture:Ua(r.onFocusCapture,ue.onFocusCapture),onBlurCapture:Ua(r.onBlurCapture,ue.onBlurCapture),onPointerDownCapture:Ua(r.onPointerDownCapture,F.onPointerDownCapture)})});Iv.displayName=_6;var O6="DismissableLayerBranch",z6=Gt.forwardRef((r,o)=>{let l=Gt.useContext(Lv),i=Gt.useRef(null),s=Do(o,i);return Gt.useEffect(()=>{let d=i.current;if(d)return l.branches.add(d),()=>{l.branches.delete(d)}},[l.branches]),(0,Tv.jsx)(aa.div,{...r,ref:s})});z6.displayName=O6;function P6(r,o=globalThis==null?void 0:globalThis.document){let l=Ri(r),i=Gt.useRef(!1),s=Gt.useRef(()=>{});return Gt.useEffect(()=>{let d=h=>{if(h.target&&!i.current){let b=function(){Mv(j6,l,g,{discrete:!0})},g={originalEvent:h};h.pointerType==="touch"?(o.removeEventListener("click",s.current),s.current=b,o.addEventListener("click",s.current,{once:!0})):b()}else o.removeEventListener("click",s.current);i.current=!1},f=window.setTimeout(()=>{o.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),o.removeEventListener("pointerdown",d),o.removeEventListener("click",s.current)}},[o,l]),{onPointerDownCapture:()=>i.current=!0}}function T6(r,o=globalThis==null?void 0:globalThis.document){let l=Ri(r),i=Gt.useRef(!1);return Gt.useEffect(()=>{let s=d=>{d.target&&!i.current&&Mv(R6,l,{originalEvent:d},{discrete:!1})};return o.addEventListener("focusin",s),()=>o.removeEventListener("focusin",s)},[o,l]),{onFocusCapture:()=>i.current=!0,onBlurCapture:()=>i.current=!1}}function t0(){let r=new CustomEvent(gf);document.dispatchEvent(r)}function Mv(r,o,l,{discrete:i}){let s=l.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:l});o&&s.addEventListener(r,o,{once:!0}),i?A6(s,d):s.dispatchEvent(d)}var bo=de(_e(),1),L6=de(vt(),1),Gd="focusScope.autoFocusOnMount",Yd="focusScope.autoFocusOnUnmount",r0={bubbles:!1,cancelable:!0},I6="FocusScope",$v=bo.forwardRef((r,o)=>{let{loop:l=!1,trapped:i=!1,onMountAutoFocus:s,onUnmountAutoFocus:d,...f}=r,[h,b]=bo.useState(null),g=Ri(s),v=Ri(d),y=bo.useRef(null),k=Do(o,C=>b(C)),N=bo.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;bo.useEffect(()=>{if(i){let C=function(H){if(N.paused||!h)return;let $=H.target;h.contains($)?y.current=$:La(y.current,{select:!0})},M=function(H){if(N.paused||!h)return;let $=H.relatedTarget;$!==null&&(h.contains($)||La(y.current,{select:!0}))},A=function(H){if(document.activeElement===document.body)for(let $ of H)$.removedNodes.length>0&&La(h)};document.addEventListener("focusin",C),document.addEventListener("focusout",M);let R=new MutationObserver(A);return h&&R.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",C),document.removeEventListener("focusout",M),R.disconnect()}}},[i,h,N.paused]),bo.useEffect(()=>{if(h){a0.add(N);let C=document.activeElement;if(!h.contains(C)){let M=new CustomEvent(Gd,r0);h.addEventListener(Gd,g),h.dispatchEvent(M),M.defaultPrevented||(M6(V6(Uv(h)),{select:!0}),document.activeElement===C&&La(h))}return()=>{h.removeEventListener(Gd,g),setTimeout(()=>{let M=new CustomEvent(Yd,r0);h.addEventListener(Yd,v),h.dispatchEvent(M),M.defaultPrevented||La(C??document.body,{select:!0}),h.removeEventListener(Yd,v),a0.remove(N)},0)}}},[h,g,v,N]);let O=bo.useCallback(C=>{if(!l&&!i||N.paused)return;let M=C.key==="Tab"&&!C.altKey&&!C.ctrlKey&&!C.metaKey,A=document.activeElement;if(M&&A){let R=C.currentTarget,[H,$]=$6(R);H&&$?!C.shiftKey&&A===$?(C.preventDefault(),l&&La(H,{select:!0})):C.shiftKey&&A===H&&(C.preventDefault(),l&&La($,{select:!0})):A===R&&C.preventDefault()}},[l,i,N.paused]);return(0,L6.jsx)(aa.div,{tabIndex:-1,...f,ref:k,onKeyDown:O})});$v.displayName=I6;function M6(r,{select:o=!1}={}){let l=document.activeElement;for(let i of r)if(La(i,{select:o}),document.activeElement!==l)return}function $6(r){let o=Uv(r),l=n0(o,r),i=n0(o.reverse(),r);return[l,i]}function Uv(r){let o=[],l=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:i=>{let s=i.tagName==="INPUT"&&i.type==="hidden";return i.disabled||i.hidden||s?NodeFilter.FILTER_SKIP:i.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;l.nextNode();)o.push(l.currentNode);return o}function n0(r,o){for(let l of r)if(!U6(l,{upTo:o}))return l}function U6(r,{upTo:o}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(o!==void 0&&r===o)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function q6(r){return r instanceof HTMLInputElement&&"select"in r}function La(r,{select:o=!1}={}){if(r&&r.focus){let l=document.activeElement;r.focus({preventScroll:!0}),r!==l&&q6(r)&&o&&r.select()}}var a0=W6();function W6(){let r=[];return{add(o){let l=r[0];o!==l&&(l==null||l.pause()),r=o0(r,o),r.unshift(o)},remove(o){var l;r=o0(r,o),(l=r[0])==null||l.resume()}}}function o0(r,o){let l=[...r],i=l.indexOf(o);return i!==-1&&l.splice(i,1),l}function V6(r){return r.filter(o=>o.tagName!=="A")}var l0=de(_e(),1),H6=de(Ds(),1),Q6=de(vt(),1),K6="Portal",qv=l0.forwardRef((r,o)=>{var h;let{container:l,...i}=r,[s,d]=l0.useState(!1);ji(()=>d(!0),[]);let f=l||s&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?H6.default.createPortal((0,Q6.jsx)(aa.div,{...i,ref:o}),f):null});qv.displayName=K6;var Ma=de(_e(),1),J6=de(_e(),1);function X6(r,o){return J6.useReducer((l,i)=>o[l][i]??l,r)}var Os=r=>{let{present:o,children:l}=r,i=G6(o),s=typeof l=="function"?l({present:i.isPresent}):Ma.Children.only(l),d=Do(i.ref,Y6(s));return typeof l=="function"||i.isPresent?Ma.cloneElement(s,{ref:d}):null};Os.displayName="Presence";function G6(r){let[o,l]=Ma.useState(),i=Ma.useRef(null),s=Ma.useRef(r),d=Ma.useRef("none"),f=r?"mounted":"unmounted",[h,b]=X6(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return Ma.useEffect(()=>{let g=rs(i.current);d.current=h==="mounted"?g:"none"},[h]),ji(()=>{let g=i.current,v=s.current;if(v!==r){let y=d.current,k=rs(g);r?b("MOUNT"):k==="none"||(g==null?void 0:g.display)==="none"?b("UNMOUNT"):b(v&&y!==k?"ANIMATION_OUT":"UNMOUNT"),s.current=r}},[r,b]),ji(()=>{if(o){let g,v=o.ownerDocument.defaultView??window,y=N=>{let O=rs(i.current).includes(CSS.escape(N.animationName));if(N.target===o&&O&&(b("ANIMATION_END"),!s.current)){let C=o.style.animationFillMode;o.style.animationFillMode="forwards",g=v.setTimeout(()=>{o.style.animationFillMode==="forwards"&&(o.style.animationFillMode=C)})}},k=N=>{N.target===o&&(d.current=rs(i.current))};return o.addEventListener("animationstart",k),o.addEventListener("animationcancel",y),o.addEventListener("animationend",y),()=>{v.clearTimeout(g),o.removeEventListener("animationstart",k),o.removeEventListener("animationcancel",y),o.removeEventListener("animationend",y)}}else b("ANIMATION_END")},[o,b]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:Ma.useCallback(g=>{i.current=g?getComputedStyle(g):null,l(g)},[])}}function rs(r){return(r==null?void 0:r.animationName)||"none"}function Y6(r){var i,s;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(s=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:s.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var Z6=de(_e(),1),Zd=0;function ex(){Z6.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??i0()),document.body.insertAdjacentElement("beforeend",r[1]??i0()),Zd++,()=>{Zd===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(o=>o.remove()),Zd--}},[])}function i0(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var xn=function(){return xn=Object.assign||function(r){for(var o,l=1,i=arguments.length;l<i;l++){o=arguments[l];for(var s in o)Object.prototype.hasOwnProperty.call(o,s)&&(r[s]=o[s])}return r},xn.apply(this,arguments)};function Wv(r,o){var l={};for(var i in r)Object.prototype.hasOwnProperty.call(r,i)&&o.indexOf(i)<0&&(l[i]=r[i]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var s=0,i=Object.getOwnPropertySymbols(r);s<i.length;s++)o.indexOf(i[s])<0&&Object.prototype.propertyIsEnumerable.call(r,i[s])&&(l[i[s]]=r[i[s]]);return l}function tx(r,o,l){for(var i=0,s=o.length,d;i<s;i++)(d||!(i in o))&&(d||(d=Array.prototype.slice.call(o,0,i)),d[i]=o[i]);return r.concat(d||Array.prototype.slice.call(o))}var u0=de(_e()),Gn=de(_e()),ps="right-scroll-bar-position",hs="width-before-scroll-bar",rx="with-scroll-bars-hidden",nx="--removed-body-scroll-bar-size";function ef(r,o){return typeof r=="function"?r(o):r&&(r.current=o),r}var ax=de(_e());function ox(r,o){var l=(0,ax.useState)(function(){return{value:r,callback:o,facade:{get current(){return l.value},set current(i){var s=l.value;s!==i&&(l.value=i,l.callback(i,s))}}}})[0];return l.callback=o,l.facade}var s0=de(_e()),lx=typeof window<"u"?s0.useLayoutEffect:s0.useEffect,c0=new WeakMap;function ix(r,o){var l=ox(null,function(i){return r.forEach(function(s){return ef(s,i)})});return lx(function(){var i=c0.get(l);if(i){var s=new Set(i),d=new Set(r),f=l.current;s.forEach(function(h){d.has(h)||ef(h,null)}),d.forEach(function(h){s.has(h)||ef(h,f)})}c0.set(l,r)},[r]),l}function ux(r){return r}function sx(r,o){o===void 0&&(o=ux);var l=[],i=!1,s={read:function(){if(i)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return l.length?l[l.length-1]:r},useMedium:function(d){var f=o(d,i);return l.push(f),function(){l=l.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(i=!0;l.length;){var f=l;l=[],f.forEach(d)}l={push:function(h){return d(h)},filter:function(){return l}}},assignMedium:function(d){i=!0;var f=[];if(l.length){var h=l;l=[],h.forEach(d),f=l}var b=function(){var v=f;f=[],v.forEach(d)},g=function(){return Promise.resolve().then(b)};g(),l={push:function(v){f.push(v),g()},filter:function(v){return f=f.filter(v),l}}}};return s}function cx(r){r===void 0&&(r={});var o=sx(null);return o.options=xn({async:!0,ssr:!1},r),o}var dx=de(_e()),Vv=function(r){var o=r.sideCar,l=Wv(r,["sideCar"]);if(!o)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var i=o.read();if(!i)throw new Error("Sidecar medium not found");return dx.createElement(i,xn({},l))};Vv.isSideCarExport=!0;function fx(r,o){return r.useMedium(o),Vv}var Hv=cx(),tf=function(){},zs=Gn.forwardRef(function(r,o){var l=Gn.useRef(null),i=Gn.useState({onScrollCapture:tf,onWheelCapture:tf,onTouchMoveCapture:tf}),s=i[0],d=i[1],f=r.forwardProps,h=r.children,b=r.className,g=r.removeScrollBar,v=r.enabled,y=r.shards,k=r.sideCar,N=r.noRelative,O=r.noIsolation,C=r.inert,M=r.allowPinchZoom,A=r.as,R=A===void 0?"div":A,H=r.gapMode,$=Wv(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),F=k,ue=ix([l,o]),re=xn(xn({},$),s);return Gn.createElement(Gn.Fragment,null,v&&Gn.createElement(F,{sideCar:Hv,removeScrollBar:g,shards:y,noRelative:N,noIsolation:O,inert:C,setCallbacks:d,allowPinchZoom:!!M,lockRef:l,gapMode:H}),f?Gn.cloneElement(Gn.Children.only(h),xn(xn({},re),{ref:ue})):Gn.createElement(R,xn({},re,{className:b,ref:ue}),h))});zs.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};zs.classNames={fullWidth:hs,zeroRight:ps};var It=de(_e()),vf=de(_e()),px=de(_e()),hx=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function mx(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var o=hx();return o&&r.setAttribute("nonce",o),r}function gx(r,o){r.styleSheet?r.styleSheet.cssText=o:r.appendChild(document.createTextNode(o))}function vx(r){var o=document.head||document.getElementsByTagName("head")[0];o.appendChild(r)}var bx=function(){var r=0,o=null;return{add:function(l){r==0&&(o=mx())&&(gx(o,l),vx(o)),r++},remove:function(){r--,!r&&o&&(o.parentNode&&o.parentNode.removeChild(o),o=null)}}},yx=function(){var r=bx();return function(o,l){px.useEffect(function(){return r.add(o),function(){r.remove()}},[o&&l])}},Qv=function(){var r=yx(),o=function(l){var i=l.styles,s=l.dynamic;return r(i,s),null};return o},kx={left:0,top:0,right:0,gap:0},rf=function(r){return parseInt(r||"",10)||0},wx=function(r){var o=window.getComputedStyle(document.body),l=o[r==="padding"?"paddingLeft":"marginLeft"],i=o[r==="padding"?"paddingTop":"marginTop"],s=o[r==="padding"?"paddingRight":"marginRight"];return[rf(l),rf(i),rf(s)]},xx=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return kx;var o=wx(r),l=document.documentElement.clientWidth,i=window.innerWidth;return{left:o[0],top:o[1],right:o[2],gap:Math.max(0,i-l+o[2]-o[0])}},Ex=Qv(),Fl="data-scroll-locked",Cx=function(r,o,l,i){var s=r.left,d=r.top,f=r.right,h=r.gap;return l===void 0&&(l="margin"),`
  .`.concat(rx,` {
   overflow: hidden `).concat(i,`;
   padding-right: `).concat(h,"px ").concat(i,`;
  }
  body[`).concat(Fl,`] {
    overflow: hidden `).concat(i,`;
    overscroll-behavior: contain;
    `).concat([o&&"position: relative ".concat(i,";"),l==="margin"&&`
    padding-left: `.concat(s,`px;
    padding-top: `).concat(d,`px;
    padding-right: `).concat(f,`px;
    margin-left:0;
    margin-top:0;
    margin-right: `).concat(h,"px ").concat(i,`;
    `),l==="padding"&&"padding-right: ".concat(h,"px ").concat(i,";")].filter(Boolean).join(""),`
  }
  
  .`).concat(ps,` {
    right: `).concat(h,"px ").concat(i,`;
  }
  
  .`).concat(hs,` {
    margin-right: `).concat(h,"px ").concat(i,`;
  }
  
  .`).concat(ps," .").concat(ps,` {
    right: 0 `).concat(i,`;
  }
  
  .`).concat(hs," .").concat(hs,` {
    margin-right: 0 `).concat(i,`;
  }
  
  body[`).concat(Fl,`] {
    `).concat(nx,": ").concat(h,`px;
  }
`)},d0=function(){var r=parseInt(document.body.getAttribute(Fl)||"0",10);return isFinite(r)?r:0},Fx=function(){vf.useEffect(function(){return document.body.setAttribute(Fl,(d0()+1).toString()),function(){var r=d0()-1;r<=0?document.body.removeAttribute(Fl):document.body.setAttribute(Fl,r.toString())}},[])},Sx=function(r){var o=r.noRelative,l=r.noImportant,i=r.gapMode,s=i===void 0?"margin":i;Fx();var d=vf.useMemo(function(){return xx(s)},[s]);return vf.createElement(Ex,{styles:Cx(d,!o,s,l?"":"!important")})},bf=!1;if(typeof window<"u")try{Si=Object.defineProperty({},"passive",{get:function(){return bf=!0,!0}}),window.addEventListener("test",Si,Si),window.removeEventListener("test",Si,Si)}catch{bf=!1}var Si,yl=bf?{passive:!1}:!1,Dx=function(r){return r.tagName==="TEXTAREA"},Kv=function(r,o){if(!(r instanceof Element))return!1;var l=window.getComputedStyle(r);return l[o]!=="hidden"&&!(l.overflowY===l.overflowX&&!Dx(r)&&l[o]==="visible")},Ax=function(r){return Kv(r,"overflowY")},Bx=function(r){return Kv(r,"overflowX")},f0=function(r,o){var l=o.ownerDocument,i=o;do{typeof ShadowRoot<"u"&&i instanceof ShadowRoot&&(i=i.host);var s=Jv(r,i);if(s){var d=Xv(r,i),f=d[1],h=d[2];if(f>h)return!0}i=i.parentNode}while(i&&i!==l.body);return!1},Nx=function(r){var o=r.scrollTop,l=r.scrollHeight,i=r.clientHeight;return[o,l,i]},_x=function(r){var o=r.scrollLeft,l=r.scrollWidth,i=r.clientWidth;return[o,l,i]},Jv=function(r,o){return r==="v"?Ax(o):Bx(o)},Xv=function(r,o){return r==="v"?Nx(o):_x(o)},jx=function(r,o){return r==="h"&&o==="rtl"?-1:1},Rx=function(r,o,l,i,s){var d=jx(r,window.getComputedStyle(o).direction),f=d*i,h=l.target,b=o.contains(h),g=!1,v=f>0,y=0,k=0;do{if(!h)break;var N=Xv(r,h),O=N[0],C=N[1],M=N[2],A=C-M-d*O;(O||A)&&Jv(r,h)&&(y+=A,k+=O);var R=h.parentNode;h=R&&R.nodeType===Node.DOCUMENT_FRAGMENT_NODE?R.host:R}while(!b&&h!==document.body||b&&(o.contains(h)||o===h));return(v&&Math.abs(y)<1||!v&&Math.abs(k)<1)&&(g=!0),g},ns=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},p0=function(r){return[r.deltaX,r.deltaY]},h0=function(r){return r&&"current"in r?r.current:r},Ox=function(r,o){return r[0]===o[0]&&r[1]===o[1]},zx=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},Px=0,kl=[];function Tx(r){var o=It.useRef([]),l=It.useRef([0,0]),i=It.useRef(),s=It.useState(Px++)[0],d=It.useState(Qv)[0],f=It.useRef(r);It.useEffect(function(){f.current=r},[r]),It.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(s));var C=tx([r.lockRef.current],(r.shards||[]).map(h0)).filter(Boolean);return C.forEach(function(M){return M.classList.add("allow-interactivity-".concat(s))}),function(){document.body.classList.remove("block-interactivity-".concat(s)),C.forEach(function(M){return M.classList.remove("allow-interactivity-".concat(s))})}}},[r.inert,r.lockRef.current,r.shards]);var h=It.useCallback(function(C,M){if("touches"in C&&C.touches.length===2||C.type==="wheel"&&C.ctrlKey)return!f.current.allowPinchZoom;var A=ns(C),R=l.current,H="deltaX"in C?C.deltaX:R[0]-A[0],$="deltaY"in C?C.deltaY:R[1]-A[1],F,ue=C.target,re=Math.abs(H)>Math.abs($)?"h":"v";if("touches"in C&&re==="h"&&ue.type==="range")return!1;var J=window.getSelection(),Ce=J&&J.anchorNode,Oe=Ce?Ce===ue||Ce.contains(ue):!1;if(Oe)return!1;var ke=f0(re,ue);if(!ke)return!0;if(ke?F=re:(F=re==="v"?"h":"v",ke=f0(re,ue)),!ke)return!1;if(!i.current&&"changedTouches"in C&&(H||$)&&(i.current=F),!F)return!0;var Ee=i.current||F;return Rx(Ee,M,C,Ee==="h"?H:$)},[]),b=It.useCallback(function(C){var M=C;if(!(!kl.length||kl[kl.length-1]!==d)){var A="deltaY"in M?p0(M):ns(M),R=o.current.filter(function(F){return F.name===M.type&&(F.target===M.target||M.target===F.shadowParent)&&Ox(F.delta,A)})[0];if(R&&R.should){M.cancelable&&M.preventDefault();return}if(!R){var H=(f.current.shards||[]).map(h0).filter(Boolean).filter(function(F){return F.contains(M.target)}),$=H.length>0?h(M,H[0]):!f.current.noIsolation;$&&M.cancelable&&M.preventDefault()}}},[]),g=It.useCallback(function(C,M,A,R){var H={name:C,delta:M,target:A,should:R,shadowParent:Lx(A)};o.current.push(H),setTimeout(function(){o.current=o.current.filter(function($){return $!==H})},1)},[]),v=It.useCallback(function(C){l.current=ns(C),i.current=void 0},[]),y=It.useCallback(function(C){g(C.type,p0(C),C.target,h(C,r.lockRef.current))},[]),k=It.useCallback(function(C){g(C.type,ns(C),C.target,h(C,r.lockRef.current))},[]);It.useEffect(function(){return kl.push(d),r.setCallbacks({onScrollCapture:y,onWheelCapture:y,onTouchMoveCapture:k}),document.addEventListener("wheel",b,yl),document.addEventListener("touchmove",b,yl),document.addEventListener("touchstart",v,yl),function(){kl=kl.filter(function(C){return C!==d}),document.removeEventListener("wheel",b,yl),document.removeEventListener("touchmove",b,yl),document.removeEventListener("touchstart",v,yl)}},[]);var N=r.removeScrollBar,O=r.inert;return It.createElement(It.Fragment,null,O?It.createElement(d,{styles:zx(s)}):null,N?It.createElement(Sx,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function Lx(r){for(var o=null;r!==null;)r instanceof ShadowRoot&&(o=r.host,r=r.host),r=r.parentNode;return o}var Ix=fx(Hv,Tx),Gv=u0.forwardRef(function(r,o){return u0.createElement(zs,xn({},r,{ref:o,sideCar:Ix}))});Gv.classNames=zs.classNames;var Mx=Gv,$x=function(r){if(typeof document>"u")return null;var o=Array.isArray(r)?r[0]:r;return o.ownerDocument.body},wl=new WeakMap,as=new WeakMap,os={},nf=0,Yv=function(r){return r&&(r.host||Yv(r.parentNode))},Ux=function(r,o){return o.map(function(l){if(r.contains(l))return l;var i=Yv(l);return i&&r.contains(i)?i:(console.error("aria-hidden",l,"in not contained inside",r,". Doing nothing"),null)}).filter(function(l){return!!l})},qx=function(r,o,l,i){var s=Ux(o,Array.isArray(r)?r:[r]);os[l]||(os[l]=new WeakMap);var d=os[l],f=[],h=new Set,b=new Set(s),g=function(y){!y||h.has(y)||(h.add(y),g(y.parentNode))};s.forEach(g);var v=function(y){!y||b.has(y)||Array.prototype.forEach.call(y.children,function(k){if(h.has(k))v(k);else try{var N=k.getAttribute(i),O=N!==null&&N!=="false",C=(wl.get(k)||0)+1,M=(d.get(k)||0)+1;wl.set(k,C),d.set(k,M),f.push(k),C===1&&O&&as.set(k,!0),M===1&&k.setAttribute(l,"true"),O||k.setAttribute(i,"true")}catch(A){console.error("aria-hidden: cannot operate on ",k,A)}})};return v(o),h.clear(),nf++,function(){f.forEach(function(y){var k=wl.get(y)-1,N=d.get(y)-1;wl.set(y,k),d.set(y,N),k||(as.has(y)||y.removeAttribute(i),as.delete(y)),N||y.removeAttribute(l)}),nf--,nf||(wl=new WeakMap,wl=new WeakMap,as=new WeakMap,os={})}},Wx=function(r,o,l){l===void 0&&(l="data-aria-hidden");var i=Array.from(Array.isArray(r)?r:[r]),s=o||$x(r);return s?(i.push.apply(i,Array.from(s.querySelectorAll("[aria-live], script"))),qx(i,s,l,"aria-hidden")):function(){return null}},Cr=de(_e(),1),m0=de(vt(),1);function Vx(r){let o=Hx(r),l=Cr.forwardRef((i,s)=>{let{children:d,...f}=i,h=Cr.Children.toArray(d),b=h.find(Kx);if(b){let g=b.props.children,v=h.map(y=>y===b?Cr.Children.count(g)>1?Cr.Children.only(null):Cr.isValidElement(g)?g.props.children:null:y);return(0,m0.jsx)(o,{...f,ref:s,children:Cr.isValidElement(g)?Cr.cloneElement(g,void 0,v):null})}return(0,m0.jsx)(o,{...f,ref:s,children:d})});return l.displayName=`${r}.Slot`,l}function Hx(r){let o=Cr.forwardRef((l,i)=>{let{children:s,...d}=l;if(Cr.isValidElement(s)){let f=Xx(s),h=Jx(d,s.props);return s.type!==Cr.Fragment&&(h.ref=i?Bs(i,f):f),Cr.cloneElement(s,h)}return Cr.Children.count(s)>1?Cr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var Qx=Symbol("radix.slottable");function Kx(r){return Cr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===Qx}function Jx(r,o){let l={...o};for(let i in o){let s=r[i],d=o[i];/^on[A-Z]/.test(i)?s&&d?l[i]=(...f)=>{let h=d(...f);return s(...f),h}:s&&(l[i]=s):i==="style"?l[i]={...s,...d}:i==="className"&&(l[i]=[s,d].filter(Boolean).join(" "))}return{...r,...l}}function Xx(r){var i,s;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(s=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:s.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var dt=de(vt(),1),Ps="Dialog",[Zv]=s6(Ps),[Gx,cn]=Zv(Ps),eb=r=>{let{__scopeDialog:o,children:l,open:i,defaultOpen:s,onOpenChange:d,modal:f=!0}=r,h=St.useRef(null),b=St.useRef(null),[g,v]=m6({prop:i,defaultProp:s??!1,onChange:d,caller:Ps});return(0,dt.jsx)(Gx,{scope:o,triggerRef:h,contentRef:b,contentId:Jd(),titleId:Jd(),descriptionId:Jd(),open:g,onOpenChange:v,onOpenToggle:St.useCallback(()=>v(y=>!y),[v]),modal:f,children:l})};eb.displayName=Ps;var tb="DialogTrigger",Yx=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,s=cn(tb,l),d=Do(o,s.triggerRef);return(0,dt.jsx)(aa.button,{type:"button","aria-haspopup":"dialog","aria-expanded":s.open,"aria-controls":s.contentId,"data-state":Tf(s.open),...i,ref:d,onClick:Ua(r.onClick,s.onOpenToggle)})});Yx.displayName=tb;var zf="DialogPortal",[Zx,rb]=Zv(zf,{forceMount:void 0}),nb=r=>{let{__scopeDialog:o,forceMount:l,children:i,container:s}=r,d=cn(zf,o);return(0,dt.jsx)(Zx,{scope:o,forceMount:l,children:St.Children.map(i,f=>(0,dt.jsx)(Os,{present:l||d.open,children:(0,dt.jsx)(qv,{asChild:!0,container:s,children:f})}))})};nb.displayName=zf;var xs="DialogOverlay",ab=St.forwardRef((r,o)=>{let l=rb(xs,r.__scopeDialog),{forceMount:i=l.forceMount,...s}=r,d=cn(xs,r.__scopeDialog);return d.modal?(0,dt.jsx)(Os,{present:i||d.open,children:(0,dt.jsx)(tE,{...s,ref:o})}):null});ab.displayName=xs;var eE=Vx("DialogOverlay.RemoveScroll"),tE=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,s=cn(xs,l);return(0,dt.jsx)(Mx,{as:eE,allowPinchZoom:!0,shards:[s.contentRef],children:(0,dt.jsx)(aa.div,{"data-state":Tf(s.open),...i,ref:o,style:{pointerEvents:"auto",...i.style}})})}),So="DialogContent",ob=St.forwardRef((r,o)=>{let l=rb(So,r.__scopeDialog),{forceMount:i=l.forceMount,...s}=r,d=cn(So,r.__scopeDialog);return(0,dt.jsx)(Os,{present:i||d.open,children:d.modal?(0,dt.jsx)(rE,{...s,ref:o}):(0,dt.jsx)(nE,{...s,ref:o})})});ob.displayName=So;var rE=St.forwardRef((r,o)=>{let l=cn(So,r.__scopeDialog),i=St.useRef(null),s=Do(o,l.contentRef,i);return St.useEffect(()=>{let d=i.current;if(d)return Wx(d)},[]),(0,dt.jsx)(lb,{...r,ref:s,trapFocus:l.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:Ua(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=l.triggerRef.current)==null||f.focus()}),onPointerDownOutside:Ua(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:Ua(r.onFocusOutside,d=>d.preventDefault())})}),nE=St.forwardRef((r,o)=>{let l=cn(So,r.__scopeDialog),i=St.useRef(!1),s=St.useRef(!1);return(0,dt.jsx)(lb,{...r,ref:o,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(i.current||((h=l.triggerRef.current)==null||h.focus()),d.preventDefault()),i.current=!1,s.current=!1},onInteractOutside:d=>{var h,b;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(i.current=!0,d.detail.originalEvent.type==="pointerdown"&&(s.current=!0));let f=d.target;(b=l.triggerRef.current)!=null&&b.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&s.current&&d.preventDefault()}})}),lb=St.forwardRef((r,o)=>{let{__scopeDialog:l,trapFocus:i,onOpenAutoFocus:s,onCloseAutoFocus:d,...f}=r,h=cn(So,l),b=St.useRef(null),g=Do(o,b);return ex(),(0,dt.jsxs)(dt.Fragment,{children:[(0,dt.jsx)($v,{asChild:!0,loop:!0,trapped:i,onMountAutoFocus:s,onUnmountAutoFocus:d,children:(0,dt.jsx)(Iv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":Tf(h.open),...f,ref:g,onDismiss:()=>h.onOpenChange(!1)})}),(0,dt.jsxs)(dt.Fragment,{children:[(0,dt.jsx)(aE,{titleId:h.titleId}),(0,dt.jsx)(lE,{contentRef:b,descriptionId:h.descriptionId})]})]})}),Pf="DialogTitle",ib=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,s=cn(Pf,l);return(0,dt.jsx)(aa.h2,{id:s.titleId,...i,ref:o})});ib.displayName=Pf;var ub="DialogDescription",sb=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,s=cn(ub,l);return(0,dt.jsx)(aa.p,{id:s.descriptionId,...i,ref:o})});sb.displayName=ub;var cb="DialogClose",db=St.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,s=cn(cb,l);return(0,dt.jsx)(aa.button,{type:"button",...i,ref:o,onClick:Ua(r.onClick,()=>s.onOpenChange(!1))})});db.displayName=cb;function Tf(r){return r?"open":"closed"}var fb="DialogTitleWarning",[w7,pb]=u6(fb,{contentName:So,titleName:Pf,docsSlug:"dialog"}),aE=({titleId:r})=>{let o=pb(fb),l=`\`${o.contentName}\` requires a \`${o.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${o.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${o.docsSlug}`;return St.useEffect(()=>{r&&(document.getElementById(r)||console.error(l))},[l,r]),null},oE="DialogDescriptionWarning",lE=({contentRef:r,descriptionId:o})=>{let l=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${pb(oE).contentName}}.`;return St.useEffect(()=>{var s;let i=(s=r.current)==null?void 0:s.getAttribute("aria-describedby");o&&i&&(document.getElementById(o)||console.warn(l))},[l,r,o]),null},iE=eb,uE=nb,sE=ab,cE=ob,dE=ib,fE=sb,pE=db,Pr=de(vt(),1);function Ts({...r}){return(0,Pr.jsx)(iE,{"data-slot":"dialog",...r})}function hE({...r}){let o=fs.useContext(Ff);return o?(0,Pr.jsx)(uE,{"data-slot":"dialog-portal",container:o,...r}):null}function mE({children:r}){let o=fs.useContext(Ff),[l,i]=fs.useState(!1);return fs.useEffect(()=>i(!0),[]),l&&o?(0,i6.createPortal)(r,o):null}function gE({className:r,...o}){return(0,Pr.jsx)(sE,{"data-slot":"dialog-overlay",className:cr("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...o})}function Ls({className:r,children:o,showCloseButton:l=!0,singleContainer:i=!1,...s}){return(0,Pr.jsxs)(i?mE:hE,{"data-slot":"dialog-portal",children:[(0,Pr.jsx)(gE,{}),(0,Pr.jsxs)(cE,{"data-slot":"dialog-content",className:cr("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...s,children:[o,l&&(0,Pr.jsxs)(pE,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Pr.jsx)(jv,{}),(0,Pr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function vE({className:r,...o}){return(0,Pr.jsx)("div",{"data-slot":"dialog-header",className:cr("flex flex-col gap-2 text-center sm:text-left",r),...o})}function Lf({className:r,...o}){return(0,Pr.jsx)("div",{"data-slot":"dialog-footer",className:cr("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...o})}function Is({className:r,...o}){return(0,Pr.jsx)(dE,{"data-slot":"dialog-title",className:cr("text-lg leading-none font-semibold",r),...o})}function Ms({className:r,...o}){return(0,Pr.jsx)(fE,{"data-slot":"dialog-description",className:cr("text-muted-foreground text-sm",r),...o})}var xl=de(vt(),1);function bE({title:r,updatedAt:o,actions:l}){return(0,xl.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,xl.jsxs)("div",{className:"flex items-center gap-3",children:[(0,xl.jsx)(mf,{"aria-hidden":"true",className:"size-7"}),(0,xl.jsxs)("div",{children:[(0,xl.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,xl.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",o]})]})]}),l]})}var Ol="/api/inventory-management/stocktake";function g0(r,o,l){let i=new URLSearchParams({...r,id:o,variant:l,browse:"1"});return`${Ol}/photo?${i}`}async function yE(r,o,l,i,s){let d=new FormData;for(let[h,b]of Object.entries({...r,source:l,clientMutationId:i}))d.append(h,b);d.append("file",o);let{data:f}=await Gr({url:`${Ol}/photo`,method:"POST",data:d,timeout:9e4,signal:s});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==l||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function Li(r,o){return(await Gr({url:`${Ol}/${r}`,method:"GET",params:o,timeout:2e4})).data}async function Ao(r,o,l=2e4){return(await Gr({url:`${Ol}/${r}`,method:"POST",data:o,timeout:l})).data}async function kE(r){let o=await Gr({url:`${Ol}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(o.data))throw new Error("盘点人员搜索返回格式无效");return o.data}var ls=r=>Li("overview",{month:r,browse:"1"});async function wE(r,o,l,i,s=!1){let{data:d}=await Gr.get(`${Ol}/pending-quantities`,{params:{month:r,building:o,scope:l,browse:"1",...s&&{refresh:"1"}},signal:i,timeout:3e4});if(!Array.isArray(d==null?void 0:d.rows)||!Number.isSafeInteger(d.unavailable))throw new Error("台账数据暂未读到");return d}var xE=(r,o,l)=>Li("export",{month:r,building:o,scope:l});async function Es(r,o,l="sample"){let i=await Li("sheet",{browse:"1",month:r,building:o,scope:l});if(i===""||i===null)return null;if(!i||typeof i!="object"||!Array.isArray(i.lines))throw new Error("盘点清单返回格式异常，请重试");if(i.month!==r||i.building!==o||(i.scope??"sample")!==l)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return i.scope?i:{...i,scope:l}}var EE=r=>Ao("generate",r);function CE(r){let o=r;return["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||(o==null?void 0:o.name)==="TimeoutError"}async function FE(r){let o=await Ao("notify",r),l=["sent","completed","missing","pending","review","unavailable"];if(!Array.isArray(o==null?void 0:o.results)||o.results.some(i=>!i||typeof i.building!="string"||!l.includes(i.status)||!Number.isSafeInteger(i.sent)||i.sent<0))throw new Error("通知结果返回格式异常，请重试");return o}var If=r=>Li("bulk-status",{id:r.id,month:r.month,building:r.building});async function hb(r,o){let l=Date.now()+12e4;for(;;){if(o==null||o(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let i=await Es(r.month,r.building,r.scope||"review");if(!i)throw new Error("批量确认结果读取失败，请重新查询");return i}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=l)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(i=>setTimeout(i,2e3));try{r=await If(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function SE(r,o){let l;try{l=await Ao("bulk-confirm",r)}catch(i){try{l=await If({...r,id:r.clientMutationId})}catch{throw i}}return"lines"in l&&Array.isArray(l.lines)?l:hb(l,o)}var DE=r=>Ao("bulk-undo",r),AE=(r,o,l)=>Li("sync-status",{month:r,building:o,scope:l}),BE=r=>Ao("retry-sync",r);async function NE(r,o){var l,i;try{return await Ao(r,o,35e3)}catch(s){let d=s;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((l=d==null?void 0:d.response)==null?void 0:l.status)||0))throw s;let f=await Es(o.month,o.building,o.scope).catch(()=>null),h=f==null?void 0:f.lines.find(b=>b.inventory.recordId===o.recordId);if(f&&(h==null?void 0:h.version)===o.expectedVersion+1&&((i=h.sync)==null?void 0:i.clientMutationId)===o.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw s}}var _E=r=>Ao("complete",r);function jE(r){var o;return JSON.stringify([r.accountId||r.principalFingerprint||"",((o=r.impersonation)==null?void 0:o.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var RE="inventory-stocktake-drafts:v1:";function OE(r){let o=2166136261;for(let l=0;l<r.length;l++)o=Math.imul(o^r.charCodeAt(l),16777619);return(o>>>0).toString(16)}function na(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function af(r){return!na(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!na(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||na(r.retry)&&typeof r.retry.signature=="string"&&na(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function v0(r,o){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!o.retry)return!0;try{let[l,i]=JSON.parse(o.retry.signature),{clientMutationId:s,...d}=o.retry.request;return["draft","confirm","refresh-line"].includes(l)&&JSON.stringify(i)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function b0(r,o){if(!/^bulk:(review|sample):\d{4}-\d{2}:[^:]+$/.test(r)||!na(o))return!1;if(o.retry!==null){if(!na(o.retry)||!na(o.retry.request)||typeof o.retry.signature!="string")return!1;let{clientMutationId:l,...i}=o.retry.request;if(typeof l!="string"||!l||!Number.isSafeInteger(i.expectedVersion)||!Array.isArray(i.lines)||!i.lines.length||i.scope!=="review"&&!(i.scope==="sample"&&i.balance===!0)||r!==`bulk:${i.scope}:${i.month}:${i.building}`||JSON.stringify(i)!==o.retry.signature)return!1}return o.accepted!==null&&(!na(o.accepted)||typeof o.accepted.id!="string"||!o.accepted.id||r!==`bulk:${o.accepted.scope||"review"}:${o.accepted.month}:${o.accepted.building}`||!["queued","running","success","error"].includes(o.accepted.status))?!1:!!(o.retry||o.accepted)}var ar=class extends Map{constructor(r,o){var i;super(),Pa(this,"errors",new Map),Pa(this,"blocked",new Map),Pa(this,"tasks",new Map),Pa(this,"owner"),Pa(this,"permission"),Pa(this,"prefix"),Pa(this,"storage"),Pa(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((i=r.impersonation)==null?void 0:i.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let l=RE+encodeURIComponent(this.owner)+":";this.prefix=l+OE(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let s=0;s<this.storage.length;s++){let d=this.storage.key(s);if(d!=null&&d.startsWith(l))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!na(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&b0(f.key,f.value))this.tasks.set(f.key,f.value);else if(af(f.value)&&v0(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,o){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let l=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:o});if(l.length>2e6)throw new Error("too large");let i=this.prefix+encodeURIComponent(r);if(this.storage.setItem(i,l),this.storage.getItem(i)!==l)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,o){return!af(o)||!v0(r,o)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,o),super.set(r,o),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let o=this.blocked.get(r);if(!(o!=null&&o.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return o.every(l=>{let i=JSON.parse(this.storage.getItem(l)||"null");return(i==null?void 0:i.owner)===this.owner&&i.key===r&&af(i.value)&&i.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let o of this.blocked.get(r)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var o;try{for(let l of this.blocked.get(r)||[])(o=this.storage)==null||o.removeItem(l);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,o){if(!b0(r,o)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,o),this.tasks.set(r,o)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let o=this.issue(r);if(o)throw new Error(o);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function zE(r,o,l,i){return l||{signature:JSON.stringify([r,o]),request:{...o,clientMutationId:i()}}}function PE(r,o,l,i){if(l.status==="confirmed"){r instanceof ar?r.clearConfirmed(o):r.delete(o);return}let s=N0(l,i);s?r.set(o,{...i,baseVersion:l.version,quantityUnit:l.inventory.unit,dirty:s,retry:null}):r.delete(o)}function TE(r,o,l){var i;return!l||(i=r.get(o))!=null&&i.retry||r instanceof ar&&r.recoveryBlocked(o)?!1:(r.delete(o),!r.has(o)&&!(r instanceof ar&&r.issue(o)))}var ur=de(_e(),1);function LE(r){return(r==null?void 0:r.status)==="error"&&r.error==="历史回执待核对，未加入灯塔同步队列"}function IE(r){var o;return LE(r.sync)?"historical":((o=r.sync)==null?void 0:o.version)===r.version?r.sync.status:"pending"}var Yn=de(_e(),1),Zn=de(vt(),1);function mb({value:r,onChange:o,search:l,disabled:i,label:s}){let[d,f]=(0,Yn.useState)(""),[h,b]=(0,Yn.useState)([]),[g,v]=(0,Yn.useState)("idle"),[y,k]=(0,Yn.useState)(!1),[N,O]=(0,Yn.useState)(0),C=(0,Yn.useRef)(0),M=(0,Yn.useId)();return(0,Yn.useEffect)(()=>{r&&(f(""),k(!1))},[r]),(0,Yn.useEffect)(()=>{let A=++C.current;if(!y||r||!d.trim()){v("idle");return}v("loading"),b([]);let R=window.setTimeout(()=>{l(d.trim()).then(H=>{C.current===A&&(b(H),v("ready"))}).catch(()=>{C.current===A&&v("error")})},180);return()=>{window.clearTimeout(R),C.current===A&&C.current++}},[d,y,r,l,N]),(0,Zn.jsxs)("div",{className:"stocktake-person",onBlur:A=>{A.currentTarget.contains(A.relatedTarget)||k(!1)},children:[(0,Zn.jsx)(Sl,{"aria-label":s,role:"combobox","aria-expanded":y&&!r&&!!d.trim(),"aria-controls":M,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:i,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>k(!0),onKeyDown:A=>{A.key==="Escape"&&k(!1)},onChange:A=>{C.current++,f(A.target.value),k(!0),o(null)}}),y&&!r&&d.trim()&&(0,Zn.jsxs)("div",{id:M,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[g==="loading"&&(0,Zn.jsx)("p",{role:"status",children:"查找中…"}),g==="error"&&(0,Zn.jsx)("button",{type:"button",onClick:()=>O(A=>A+1),children:"搜索失败，重试"}),g==="ready"&&(h.length?h.map(A=>(0,Zn.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{C.current++,o(A),f(""),k(!1)},children:[(0,Zn.jsx)("span",{children:A.name}),(0,Zn.jsx)("small",{children:[A.employeeNo,A.building,A.position].filter(Boolean).join(" · ")})]},`${A.recordId}:${A.openId}`)):(0,Zn.jsx)("p",{children:"无匹配在职员工"}))]})]})}var xr=de(_e(),1),Ke=de(vt(),1),of="image/jpeg,image/png,image/webp",ME={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function $E(r){var l,i,s;let o=r;return((l=o==null?void 0:o.response)==null?void 0:l.status)===400&&((i=o.response.data)==null?void 0:i.detail)==="Bad Request"?"照片请求格式未被接收，请重新选择 JPEG、PNG 或 WebP 图片":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||[502,504].includes(((s=o==null?void 0:o.response)==null?void 0:s.status)||0)?"暂未收到照片保存回执，可点击重试上传。":nr(r)}function UE({target:r,name:o,photos:l=[],canUpload:i,onBusy:s,onPhotoSaved:d,children:f}){let h=(0,xr.useRef)(null),b=(0,xr.useRef)(null),g=(0,xr.useRef)(null),[v,y]=(0,xr.useState)(!1),[k,N]=(0,xr.useState)(!1),[O,C]=(0,xr.useState)([]),[M,A]=(0,xr.useState)(""),[R,H]=(0,xr.useState)(""),[$,F]=(0,xr.useState)(null),ue=l.length>=6,re=ue?"已达到每条 6 张照片上限":void 0,J=!i||v||ue||O.length>0;(0,xr.useEffect)(()=>()=>{var Y;return(Y=g.current)==null?void 0:Y.abort()},[]);async function Ce(Y){if(!i||g.current||!Y.length)return;let ae=new AbortController;g.current=ae,y(!0),A(""),H(""),C([]),s(!0);let we=0;try{for(;we<Y.length;we++){let Q=Y[we],q=await yE(r,Q.file,Q.source,Q.id,ae.signal);d(r,q)}H(`已保存 ${Y.length} 张`)}catch(Q){ae.signal.aborted||(C(Y.slice(we)),A(`${Y[we].file.name}：${$E(Q)}`))}finally{g.current=null,y(!1),s(!1)}}function Oe(Y,ae){if(!Y.length||J||g.current)return;if(H(""),Y.length+l.length>6){A(`每条记录最多 6 张，还可添加 ${6-l.length} 张。`);return}let we=Y.find(Q=>!of.split(",").includes(Q.type)||!Q.size||Q.size>10485760);if(we){A(`${we.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}Ce(Y.map(Q=>({file:Q,source:ae,id:wo()})))}function ke(Y){if(!Y.currentTarget.contains(Y.target))return;let ae=Array.from(Y.clipboardData.files),we=ae.length?ae:Array.from(Y.clipboardData.items).filter(Q=>Q.kind==="file").map(Q=>Q.getAsFile()).filter(Q=>Q!==null);we.length&&!J&&(Y.preventDefault(),Oe(we,"paste"))}function Ee(Y){Y.dataTransfer.types.includes("Files")&&(Y.preventDefault(),N(!1),Y.currentTarget.contains(Y.target)&&Oe(Array.from(Y.dataTransfer.files),"drop"))}return(0,Ke.jsxs)("article",{className:`stocktake-row stocktake-photo-row${k?" is-dragging":""}`,"aria-label":`${o}盘点`,tabIndex:i?0:void 0,onPaste:ke,onDrop:Ee,onDragOver:Y=>{!Y.dataTransfer.types.includes("Files")||!Y.currentTarget.contains(Y.target)||(Y.preventDefault(),Y.dataTransfer.dropEffect=J?"none":"copy",J||N(!0))},onDragLeave:Y=>{(!(Y.relatedTarget instanceof Node)||!Y.currentTarget.contains(Y.relatedTarget))&&N(!1)},children:[f(i&&(0,Ke.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${o}核验照片上传`,title:re,children:[(0,Ke.jsx)("input",{ref:h,type:"file",hidden:!0,accept:of,capture:"environment",disabled:J,"aria-label":`拍摄${o}核验照片`,onChange:Y=>{let ae=Array.from(Y.target.files||[]);Y.target.value="",Oe(ae,"camera")}}),(0,Ke.jsx)("input",{ref:b,type:"file",hidden:!0,accept:of,multiple:!0,disabled:J,"aria-label":`选择${o}核验照片`,onChange:Y=>{let ae=Array.from(Y.target.files||[]);Y.target.value="",Oe(ae,"album")}}),O.length>0?(0,Ke.jsxs)(Ke.Fragment,{children:[(0,Ke.jsx)(Re,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void Ce(O),children:(0,Ke.jsx)(G2,{})}),(0,Ke.jsx)(Re,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{C([]),A("")},children:(0,Ke.jsx)(jv,{})})]}):(0,Ke.jsxs)(Ke.Fragment,{children:[(0,Ke.jsx)(Re,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":re,title:re||"拍摄核验照片",disabled:J,onClick:()=>{var Y;return(Y=h.current)==null?void 0:Y.click()},children:v?(0,Ke.jsx)(Ia,{className:"animate-spin","aria-hidden":"true"}):(0,Ke.jsx)(z2,{"aria-hidden":"true"})}),(0,Ke.jsx)(Re,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选择相册","aria-description":re,title:re||"从相册或文件选择照片",disabled:J,onClick:()=>{var Y;return(Y=b.current)==null?void 0:Y.click()},children:(0,Ke.jsx)(W2,{"aria-hidden":"true"})})]}),(0,Ke.jsx)("span",{role:"status",className:"sr-only",children:v?"保存照片中":R})]}),l.length>0&&(0,Ke.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${o}核验照片`,children:l.map((Y,ae)=>(0,Ke.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${o}第 ${ae+1} 张核验照片`,onClick:()=>F(Y),children:[(0,Ke.jsx)(y0,{url:g0(r,Y.id,"thumbnail"),thumbnail:!0}),ae===0&&l.length>1&&(0,Ke.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:l.length})]},Y.id))})),M&&(0,Ke.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:M}),$&&(0,Ke.jsx)(Ts,{open:!0,onOpenChange:Y=>{Y||F(null)},children:(0,Ke.jsxs)(Ls,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,Ke.jsxs)(vE,{children:[(0,Ke.jsxs)(Is,{children:[o," · 核验照片"]}),(0,Ke.jsxs)(Ms,{children:[ME[$.source]," · ",$.uploadedBy," · 登记于 ",new Date($.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,Ke.jsx)(y0,{url:g0(r,$.id,"original")})]})})]})}function y0({url:r,thumbnail:o=!1}){var b;let l=(b=(0,xr.useContext)(Cf))==null?void 0:b.stocktakeImpersonating,[i,s]=(0,xr.useState)(!1),[d,f]=(0,xr.useState)();if((0,xr.useEffect)(()=>{if(!l||i)return;let g=new AbortController,v="";return Gr.get(r,{responseType:"blob",signal:g.signal}).then(({data:y})=>{g.signal.aborted||(v=URL.createObjectURL(y),f({url:r,src:v}))}).catch(()=>{g.signal.aborted||s(!0)}),()=>{g.abort(),v&&URL.revokeObjectURL(v)}},[i,l,r]),i)return o?(0,Ke.jsx)(U2,{"aria-hidden":"true"}):(0,Ke.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,Ke.jsx)(Re,{variant:"outline",onClick:()=>{f(void 0),s(!1)},children:"重新加载"})]});let h=l?(d==null?void 0:d.url)===r?d.src:"":r;return h?(0,Ke.jsx)("img",{src:h,alt:o?"":"带水印的盘点核验照片",loading:o?"lazy":void 0,decoding:"async",onError:()=>s(!0),className:o?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,Ke.jsx)(Ia,{className:"animate-spin","aria-label":"正在读取照片"})}var Fe=de(vt(),1),qE=(0,ur.memo)(function({line:r,inventoryIssue:o,month:l,scope:i="sample",readOnly:s,syncState:d,syncWorkerEnabled:f,searchPeople:h,onSaved:b,onPhotoSaved:g,onBusy:v,drafts:y}){let k=d??IE(r),N=As(),O=ra(N,"update",r.inventory),C=ra(N,"confirm",r.inventory),M=`${i}:${l}:${r.inventory.building}:${r.inventory.recordId}`,A=(0,ur.useId)(),R=r.status==="confirmed"||s||!O&&!C?void 0:y.get(M),H=r.inventory.unit,$=R&&!R.retry&&cf(r,R)?{...R,baseVersion:r.version,quantityUnit:H,quantity:""}:R,[F,ue]=(0,ur.useState)(($==null?void 0:$.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[re,J]=(0,ur.useState)($?$.person:r.confirmer),[Ce,Oe]=(0,ur.useState)(!1),[ke,Ee]=(0,ur.useState)(($==null?void 0:$.note)??r.note),[,Y]=(0,ur.useState)(0),[ae,we]=(0,ur.useState)($!=null&&$.retry?"error":"ready"),[Q,q]=(0,ur.useState)(null),[I,ve]=(0,ur.useState)($!=null&&$.retry?"上次保存结果待核对，请使用原请求重试。":""),be=N0(r,{quantity:F,person:re,note:ke}),oe=(0,ur.useRef)(!1),w=(0,ur.useRef)(($==null?void 0:$.retry)??null),[T,X]=(0,ur.useState)(r.version);T!==r.version&&(X(r.version),!$&&!w.current&&(ue(r.actualQuantity===null?"":String(r.actualQuantity)),J(r.confirmer),Ee(r.note))),(0,ur.useEffect)(()=>{if(s||!O&&!C)return;if(!be&&!w.current){y.delete(M);return}y.set(M,{baseVersion:($==null?void 0:$.baseVersion)??r.version,quantityUnit:w.current?$==null?void 0:$.quantityUnit:H,quantity:F,person:re,note:ke,dirty:be,retry:w.current});let Ae=y instanceof ar?y.issue(M):"";Ae&&(ve(Ae),we("error"))},[y,M,F,re,ke,be,H,s,O,C]),(0,ur.useEffect)(()=>{r.status==="confirmed"&&(ue(String(r.actualQuantity)),J(r.confirmer),Ee(r.note),y instanceof ar?y.clearConfirmed(M):y.delete(M))},[r.status,r.actualQuantity,r.confirmer,r.note,y,M]);let Z=!!w.current,te;try{te=w.current?JSON.parse(w.current.signature)[0]:void 0}catch{}let ne=y instanceof ar?y.issue(M):"",xe=y instanceof ar&&!!y.readTask(`bulk:${i}:${l}:${r.inventory.building}`),Je=($==null?void 0:$.baseVersion)!==void 0&&$.baseVersion!==r.version&&!Z,Te=Ce||!!xe||s||!O&&!C||r.status==="confirmed"||ae==="submitting"||y instanceof ar&&y.recoveryBlocked(M)||Je,ft=!s&&(O||C)&&!xe&&!Z&&ae!=="submitting"&&!(y instanceof ar&&y.recoveryBlocked(M)),He=!!xe||Z||Je||!!ne||s||!O&&!C||r.status==="confirmed"||ae==="submitting",mt=F.trim()&&Number.isFinite(Number(F))?Math.round((Number(F)-r.inventory.quantity)*1e3)/1e3:null,Mt=()=>{we("ready"),ve("")};async function ot(Ae){var Be;if(oe.current||Te||w.current&&te!==Ae)return;let pt=!!w.current;if(Ae==="confirm"?!C:!O)return;let Xe;try{if(Xe=w.current?w.current.request.actualQuantity:_0(F),Ae==="confirm"&&!w.current){if(Xe===null)throw new Error("请填写实际数量");if(!re)throw new Error("请从在职员工中选择确认人");if(mt!==0&&!ke.trim())throw new Error("请填写差异说明")}}catch($e){we("error"),ve(nr($e));return}let Le={scope:i,month:l,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,...Ae==="confirm"?{expectedBookQuantity:r.inventory.quantity}:{},actualQuantity:Xe,confirmer:re,note:ke};w.current=zE(Ae,Le,w.current,()=>wo()),y.set(M,{quantityUnit:pt?$==null?void 0:$.quantityUnit:H,quantity:F,person:re,note:ke,dirty:be,retry:w.current});try{y instanceof ar&&y.assertSaved(M)}catch($e){pt||(w.current=null,y.set(M,{baseVersion:r.version,quantityUnit:H,quantity:F,person:re,note:ke,dirty:be,retry:null})),we("error"),ve(nr($e));return}oe.current=!0,we("submitting"),q(Ae),ve(""),v(r.inventory.recordId,!0);try{let $e=await NE(Ae,w.current.request);w.current=null,PE(y,M,$e.line,{quantity:$e.line.inventory.unit===H?F:"",person:re,note:ke}),b($e.line,$e.sheetVersion);let kt=y instanceof ar?y.issue(M):"";ve(kt),we(kt?"error":"success")}catch($e){let kt=(Be=$e==null?void 0:$e.response)==null?void 0:Be.status;!pt&&kt&&[400,403,404,409,422].includes(kt)&&(w.current=null,y.set(M,{baseVersion:r.version,quantityUnit:H,quantity:F,person:re,note:ke,dirty:be,retry:null})),we("error"),ve(nr($e))}finally{oe.current=!1,q(null),v(r.inventory.recordId,!1)}}let le=(Ae,pt)=>{var Xe;return(0,Fe.jsxs)(Fe.Fragment,{children:[(0,Fe.jsxs)("div",{className:"stocktake-item",children:[(0,Fe.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),(0,Fe.jsx)("small",{children:[r.inventory.sku,r.inventory.specification,r.inventory.specialty||"未填专业"].filter(Boolean).join(" · ")}),(0,Fe.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location}),pt]}),(0,Fe.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,Fe.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(Le=>(0,Fe.jsx)(Ai,{variant:"outline",className:Le==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Le==="random"?"抽查":"变动"},Le))}),(0,Fe.jsxs)("div",{className:"stocktake-number",children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),o?(0,Fe.jsx)("small",{title:"请核对库存台账",children:o}):r.inventory.quantity,(0,Fe.jsx)("small",{children:r.inventory.unit})]}),(0,Fe.jsxs)("div",{className:"stocktake-actual",children:[(0,Fe.jsxs)("label",{children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,Fe.jsxs)("small",{children:[r.previousCount&&(0,Fe.jsxs)(Fe.Fragment,{children:["原实盘 ",r.previousCount.quantity,r.previousCount.unit,"，"]}),"请按",H||"当前单位","填写实盘数量"]}),(0,Fe.jsx)(Sl,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:F,placeholder:"数量",disabled:He,onChange:Le=>{ue(Le.target.value),Mt()}})]}),Ae]}),(0,Fe.jsxs)("div",{className:`stocktake-number ${mt?"stocktake-difference":""}`,children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),mt===null?"—":mt>0?`+${mt}`:mt]}),(0,Fe.jsxs)("div",{className:"stocktake-confirmer",children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,Fe.jsxs)("span",{children:[(Xe=r.confirmer)==null?void 0:Xe.name,(0,Fe.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,Fe.jsx)(mb,{label:`${r.inventory.name}确认人`,value:re,disabled:He,search:h,onChange:Le=>{J(Le),Mt()}})]}),(0,Fe.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?f&&k==="error"?(0,Fe.jsx)(Ai,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):f&&(k==="pending"||k==="syncing")?(0,Fe.jsx)(Ai,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,Fe.jsx)(Ai,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,Fe.jsxs)(Fe.Fragment,{children:[O&&(0,Fe.jsx)(Re,{size:"sm",variant:"ghost",disabled:Te||!O||Z&&te!=="draft",onClick:()=>void ot("draft"),children:ae==="submitting"&&Q==="draft"?"暂存中":Z&&te==="draft"?"核对原暂存":"暂存"}),C&&(0,Fe.jsx)(Re,{size:"sm",disabled:Te||!C||Z&&te!=="confirm",onClick:()=>void ot("confirm"),children:ae==="submitting"&&Q==="confirm"?"确认中":Z&&te==="confirm"?"核对原确认":"确认"})]})}),(ke.length>0||mt!==null&&mt!==0)&&(0,Fe.jsxs)("label",{className:"stocktake-line-note",children:[(0,Fe.jsx)("span",{children:"差异说明"}),(0,Fe.jsx)(Sl,{"aria-label":`${r.inventory.name}差异说明`,value:ke,disabled:He,maxLength:1e3,onChange:Le=>{Ee(Le.target.value),Mt()}})]}),!O&&!C&&r.status==="draft"&&(0,Fe.jsx)("div",{className:"stocktake-line-feedback",children:N.stocktakeReadOnly?"当前会话只读":ra(N,"update")||ra(N,"confirm")?"此条目不在可办理的专业范围内，仅供查看":"当前账号仅有查看权限"}),xe&&(0,Fe.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),Z&&te==="refresh-line"&&(0,Fe.jsx)(Re,{size:"sm",variant:"outline",disabled:Te||!O,onClick:()=>void ot("refresh-line"),children:"核对原台账刷新"}),ne&&(0,Fe.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[ne,y instanceof ar&&y.canDiscardObsoleteDraft(M)&&(0,Fe.jsx)(Re,{size:"sm",variant:"outline",disabled:s||!O&&!C||!!xe||Z||ae==="submitting",onClick:()=>{if(!(s||!O&&!C||xe||Z||ae==="submitting")){if(!y.discardObsoleteDraft(M)){ve("旧草稿未能清理，原记录已保留"),we("error");return}ue(r.actualQuantity===null?"":String(r.actualQuantity)),J(r.confirmer),Ee(r.note),ve(""),we("ready"),Y(Le=>Le+1)}},children:"放弃旧草稿，重新核对"})]}),Je&&(0,Fe.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,Fe.jsx)(Re,{variant:"outline",size:"sm",disabled:!ft,onClick:()=>{if(!TE(y,M,ft)){ve("原草稿未能清理，内容已保留，请重试"),we("error");return}ue(r.actualQuantity===null?"":String(r.actualQuantity)),J(r.confirmer),Ee(r.note),ve(""),we("ready")},children:"使用服务器最新数据"})]}),(be||ae==="error"||ae==="success")&&r.status!=="confirmed"&&(0,Fe.jsx)("div",{className:"stocktake-line-feedback",role:ae==="error"?"alert":"status",children:ae==="error"?(0,Fe.jsxs)(Fe.Fragment,{children:[(0,Fe.jsx)("span",{children:I}),O&&!Z&&I.includes("库存已变化")&&(0,Fe.jsx)(Re,{size:"sm",variant:"outline",onClick:()=>void ot("refresh-line"),children:"更新台账数量"})]}):ae==="success"&&!be?"草稿已保存":be?"未保存":null})]})};return(0,Fe.jsx)(UE,{target:{month:l,building:r.inventory.building,recordId:r.inventory.recordId,scope:i},name:r.inventory.name,photos:r.photos,canUpload:!He&&O,onBusy:Ae=>{Oe(Ae),v(`photo:${M}:${A}`,Ae)},onPhotoSaved:g,children:le})}),El=de(vt(),1);function WE({month:r,onChange:o,label:l,disabled:i=!1}){let s=Ef();return(0,El.jsxs)("div",{role:"group","aria-label":`${l}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,El.jsx)(Re,{variant:"ghost",size:"icon-sm","aria-label":`${l}上个月`,disabled:i||r<="2000-01",onClick:()=>o(Eg(r,-1)),children:(0,El.jsx)(Nv,{})}),(0,El.jsx)(Sl,{"aria-label":l,type:"month",value:r,min:"2000-01",max:s,disabled:i,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&B0(f,s)===f&&o(f)}}),(0,El.jsx)(Re,{variant:"ghost",size:"icon-sm","aria-label":`${l}下个月`,disabled:i||r>=s,onClick:()=>o(Eg(r,1)),children:(0,El.jsx)(_v,{})})]})}var ea=de(_e(),1),Qe=de(vt(),1);function VE({open:r,onOpenChange:o,sheet:l,pending:i,currentMatches:s,balance:d=!1,profession:f,search:h,drafts:b,searchPeople:g,onSubmitting:v,onSaved:y,onAccepted:k,onSelectionExpired:N}){var Je,Te,ft,He,mt,Mt,ot;let O=b instanceof ar?b:null,C=l.scope||"review",M=`bulk:${C}:${l.month}:${l.building}`,A=O==null?void 0:O.readTask(M),R=(Je=A==null?void 0:A.retry)==null?void 0:Je.request,H=!A||!!(R&&R.month===l.month&&R.building===l.building&&R.scope===C&&typeof R.clientMutationId=="string"&&Array.isArray(R.lines)||!R&&((Te=A.accepted)==null?void 0:Te.month)===l.month&&((ft=A.accepted)==null?void 0:ft.building)===l.building&&typeof((He=A.accepted)==null?void 0:He.id)=="string"),[$,F]=(0,ea.useState)(H&&(R==null?void 0:R.confirmer)||null),[ue,re]=(0,ea.useState)("ready"),[J,Ce]=(0,ea.useState)(""),[Oe,ke]=(0,ea.useState)([]),Ee=(0,ea.useRef)(!1),Y=(0,ea.useRef)(H&&(A==null?void 0:A.accepted)||null),ae=(0,ea.useRef)(H&&(A==null?void 0:A.retry)||null),[we,Q]=(0,ea.useState)(0),q=(mt=ae.current)==null?void 0:mt.request,I=!!(q||Y.current),ve=(q==null?void 0:q.lines.length)??((Mt=Y.current)==null?void 0:Mt.count)??i.length,be=As(),oe=be.specialties||[],w=ko(be,"confirm",i),T=(ot=be.effectiveAuthorization)==null?void 0:ot.baseline.rules.some(le=>le.id==="lighthouse-stocktake-manage"),X=f==="unassigned"?"未填专业":f==="all"||f==="own"?oe.length?oe.join("、")+(T?"及未填专业":""):"全部专业":f;(0,ea.useEffect)(()=>{var le;r&&(re("ready"),Ce(""),l.bulkTask&&["queued","running"].includes(l.bulkTask.status)?(Y.current=l.bulkTask,F(l.bulkTask.confirmer||null),ne()):(le=l.bulkTask)!=null&&le.confirmer&&F(l.bulkTask.confirmer))},[r]);let Z=le=>`${C}:${l.month}:${l.building}:${le}`,te=le=>{var Xe,Le,Be,$e,kt;let Ae=((Xe=Y.current)==null?void 0:Xe.status)==="success"?Y.current.failures??[]:((Le=le.latestBulk)==null?void 0:Le.failures)??[],pt=((Be=ae.current)==null?void 0:Be.request.lines.map(Lr=>Lr.recordId))??(($e=le.latestBulk)==null?void 0:$e.recordIds)??[];Q(((kt=Y.current)==null?void 0:kt.confirmedCount)??pt.length-Ae.length);for(let Lr of $k(le.lines,pt,Ae))b.delete(Z(Lr));ae.current=null,Y.current=null,O==null||O.deleteTask(M),y(le),ke(Ae),re("success")};async function ne(){var Ae,pt,Xe;if(Ee.current)return;if(!H||O!=null&&O.recoveryBlocked(M)){Ce((O==null?void 0:O.issue(M))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),re("error");return}let le=!!(ae.current||Y.current);Ce("");try{let Le=We=>{Y.current=We.status==="error"?null:We,O==null||O.saveTask(M,{retry:ae.current,accepted:Y.current}),re("accepted"),k==null||k(We)},Be=(Ae=ae.current)==null?void 0:Ae.request,$e=(Be==null?void 0:Be.lines)??i.map(We=>({recordId:We.inventory.recordId,expectedVersion:We.version})),kt=new Map(s.map(We=>[We.inventory.recordId,We.version])),Lr=$e.length===kt.size&&$e.every(We=>kt.get(We.recordId)===We.expectedVersion);if(Be&&!Y.current&&(!Lr||Be.expectedVersion!==l.version)){Ee.current=!0,re("accepted"),v(!0);let We=await If({...Be,id:Be.clientMutationId});if(We.id!==Be.clientMutationId||We.month!==l.month||We.building!==l.building||(We.scope||"review")!==C)throw new Error("原批次信息不匹配，已保留请求，请稍后核对。");if(We.status==="error"){if(Be.expectedVersion!==l.version&&!We.confirmedCount){ae.current=null,O==null||O.deleteTask(M),o(!1),N==null||N();return}throw new Error("原批次未完成，请恢复原筛选范围后重试。")}Y.current=We}if(Y.current){Ee.current=!0,re("accepted"),v(!0);let We=await hb(Y.current,Le);te(We);return}if(!Lr||!i.length)throw new Error("筛选结果已变化，请关闭后重新核对。");if(!ae.current&&i.some(We=>{var Bo;return(Bo=b.get(Z(We.inventory.recordId)))==null?void 0:Bo.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!w)throw new Error("当前权限不能确认所选盘点条目");if(!$)throw new Error("请从在职员工中选择确认人");let $t=((pt=ae.current)==null?void 0:pt.request.lines)||Qk({...l,lines:i},b),Cn={scope:C,...d?{balance:!0}:{},month:l.month,building:l.building,expectedVersion:l.version,confirmer:$,lines:$t},Va=JSON.stringify(Cn);ae.current||(ae.current={signature:Va,request:{...Cn,clientMutationId:wo()}}),O==null||O.saveTask(M,{retry:ae.current,accepted:Y.current}),O==null||O.assertSaved(M),Ee.current=!0,re("submitting"),v(!0);let Ha=await SE(ae.current.request,Le);te(Ha)}catch(Le){let Be=(Xe=Le==null?void 0:Le.response)==null?void 0:Xe.status;ae.current&&!le&&!Y.current&&(!Ee.current||Be&&[400,403,404,409,422].includes(Be))&&(ae.current=null,O==null||O.deleteTask(M)),Ce(nr(Le)),re("error")}finally{Ee.current=!1,v(!1)}}let xe=le=>{ue==="submitting"||ue==="accepted"||(le&&(re("ready"),Ce("")),o(le))};return(0,Qe.jsx)(Ts,{open:r,onOpenChange:xe,children:(0,Qe.jsxs)(Ls,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Qe.jsx)(Is,{children:ue==="success"?Oe.length?"部分条目已确认":"批量确认成功":d?"一键盘平 · "+(C==="sample"?"重点抽盘":"库存核盘"):I?"核对批量确认结果":"一键确认库存核盘"}),(0,Qe.jsx)(Ms,{className:"sr-only",children:I?"核对上次批量确认的结果":"确认当前筛选范围内所有分页的待盘条目"}),ue==="success"?Oe.length?(0,Qe.jsxs)("div",{className:"space-y-2",children:[(0,Qe.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[l.building,"本次已确认 ",we," 项，",Oe.length," 项未确认，已保留草稿供重试。"]}),(0,Qe.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:Oe.map(le=>(0,Qe.jsxs)("li",{children:[le.name,"：",le.reason]},le.recordId))})]}):(0,Qe.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[l.building,C==="sample"?"重点抽盘":"库存核盘","已确认 ",we," 项，飞书同步中"]}):(0,Qe.jsxs)(Qe.Fragment,{children:[(0,Qe.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Qe.jsxs)("span",{children:[l.month," · ",l.building]}),(0,Qe.jsx)("strong",{children:I?`原批次 ${ve} 项`:`${ve} 项待确认`})]}),I?(0,Qe.jsx)("p",{className:"text-sm text-slate-600",children:"正在核对原批次。筛选范围变化后只查询原结果，不提交新记录。"}):(0,Qe.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,Qe.jsxs)("p",{className:"break-all",children:[X,h&&` · 搜索“${h}”`]}),d?(0,Qe.jsxs)(Qe.Fragment,{children:[(0,Qe.jsx)("p",{children:"仅将本清单当前筛选下各页的空白待盘项按台账数量确认。请先核实实物与台账一致。"}),(0,Qe.jsx)("p",{children:"跳过已填写、已有草稿和需核查的条目，不修改库存，也不自动结单。"}),!ve&&(0,Qe.jsx)("p",{role:"status",children:"当前范围内没有可盘平的空白条目。"})]}):(0,Qe.jsxs)(Qe.Fragment,{children:[(0,Qe.jsx)("p",{children:"仅确认当前筛选命中的可办理待盘项，包含其他分页。已盘和筛选外的记录保持不变。"}),(0,Qe.jsx)("p",{children:"保留手填数量，空白数量按台账补齐。"})]})]}),(0,Qe.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,Qe.jsx)("span",{children:"批量确认人"}),(0,Qe.jsx)(mb,{label:"批量确认人",value:$,onChange:F,search:g,disabled:ue==="submitting"||ue==="accepted"||!!ae.current})]}),ue==="accepted"&&(0,Qe.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),J&&(0,Qe.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:J})]}),(0,Qe.jsxs)(Lf,{children:[(0,Qe.jsx)(Re,{variant:"outline",disabled:ue==="submitting"||ue==="accepted",onClick:()=>xe(!1),children:ue==="success"?"关闭":"取消"}),ue!=="success"&&(0,Qe.jsx)(Re,{disabled:ue==="submitting"||ue==="accepted"||!I&&!w||!i.length&&!Y.current&&!ae.current,onClick:()=>void ne(),children:ue==="accepted"?"处理中…":ue==="submitting"?"正在提交…":Y.current?"查询处理结果":ae.current?"核对原批量请求":`确认这 ${ve} 项`})]})]})})}var Di=de(_e(),1),rr=de(vt(),1);function HE({open:r,onOpenChange:o,sheet:l,onSubmitting:i,onSaved:s}){let d=Av(As(),l),[f,h]=(0,Di.useState)("ready"),[b,g]=(0,Di.useState)(""),v=(0,Di.useRef)(!1),y=(0,Di.useRef)(null);(0,Di.useEffect)(()=>{r&&(h("ready"),g(""))},[r]);let k=l.latestBulk;async function N(){if(!(!d||v.current||!k||k.status!=="confirmed")){v.current=!0,h("submitting"),g(""),i(!0);try{(!y.current||y.current.batchId!==k.id||y.current.expectedVersion!==l.version)&&(y.current={month:l.month,building:l.building,scope:l.scope||"review",expectedVersion:l.version,batchId:k.id,clientMutationId:wo()}),s(await DE(y.current)),y.current=null,h("success")}catch(O){g(nr(O)),h("error")}finally{v.current=!1,i(!1)}}}return(0,rr.jsx)(Ts,{open:r,onOpenChange:O=>{v.current||o(O)},children:(0,rr.jsxs)(Ls,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,rr.jsx)(Is,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,rr.jsx)(Ms,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,rr.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,rr.jsxs)(rr.Fragment,{children:[(0,rr.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,rr.jsxs)("span",{children:[l.month," · ",l.building]}),(0,rr.jsxs)("strong",{children:[(k==null?void 0:k.count)||0," 项"]})]}),(0,rr.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",k==null?void 0:k.confirmer.name," ·"," ",k!=null&&k.confirmedAt?new Date(k.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,rr.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),b&&(0,rr.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:b})]}),(0,rr.jsxs)(Lf,{children:[(0,rr.jsx)(Re,{variant:"outline",disabled:f==="submitting",onClick:()=>o(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,rr.jsx)(Re,{disabled:!d||f==="submitting"||(k==null?void 0:k.status)!=="confirmed",onClick:()=>void N(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var P=de(vt(),1),k0=50,QE={sent:"已发送通知",completed:"已完成，未发送",missing:"未生成，未发送",pending:"发送结果待确认，请勿重复发送",review:"回执待核对，请勿重复发送",unavailable:"未能发送，请核对责任人和通知配置"},KE=r=>`${QE[r.status]}${r.sent>0?` · 已通知库房责任人 ${r.sent} 人`:""}`,is=Ef;function JE({onBack:r,allowedBuildings:o=R0,month:l,onMonthChange:i,scope:s,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:b,drafts:g,readOnlyReason:v}){var an,Io,Za,Il,eo;let y=As(),k=y.specialties||[],[N,O]=(0,ie.useState)(()=>k.length?"own":"all"),C=(0,ie.useCallback)(E=>Mk(E,N,y.specialties||[]),[N,y.specialties]),M=y.stocktakeReadOnly===!0,A=ra(y,"create"),R=f&&o.includes(f)?f:o[0],[H,$]=(0,ie.useState)(null),[F,ue]=(0,ie.useState)(null),re=!!F&&(F.lines.length>0?F.lines.every(E=>C(E.inventory.specialty)):!k.length&&N==="all"),J=ko(y,"confirm",(F==null?void 0:F.lines)||[]),Ce=ko(y,"update",(F==null?void 0:F.lines)||[]),Oe=Av(y,F),[ke,Ee]=(0,ie.useState)("loading"),[Y,ae]=(0,ie.useState)(""),[we,Q]=(0,ie.useState)(!1),[q,I]=(0,ie.useState)(null),ve=(0,ie.useRef)(!1),be=(0,ie.useRef)(!0);(0,ie.useEffect)(()=>(be.current=!0,()=>{be.current=!1}),[]);let[oe,w]=(0,ie.useState)(null),[T,X]=(0,ie.useState)("idle"),[Z,te]=(0,ie.useState)(""),[ne,xe]=(0,ie.useState)(!1),[Je,Te]=(0,ie.useState)(0),[ft,He]=(0,ie.useState)(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),[mt,Mt]=(0,ie.useState)(""),[ot,le]=(0,ie.useState)(1),[Ae,pt]=(0,ie.useState)(new Set),Xe=(0,ie.useRef)(0),Le=(0,ie.useRef)(!1),Be=(0,ie.useRef)(new Map),$e=(0,ie.useRef)(new Map),kt=(0,ie.useRef)(new Map),Lr=(0,ie.useRef)(new Map),[$t,Cn]=(0,ie.useState)(null),[Va,Ha]=(0,ie.useState)(!1),We=y.lighthouseStocktakeBalance===!0&&J&&Ce,[Bo,No]=(0,ie.useState)(!1),[Qa,Ii]=(0,ie.useState)(null),[dn,Ot]=(0,ie.useState)(""),[Zr,Zt]=(0,ie.useState)(!1),[$s,_o]=(0,ie.useState)(0),[Us,oa]=(0,ie.useState)(0),la=(0,ie.useRef)(""),[Fn,fn]=(0,ie.useState)(),Sn=(0,ie.useRef)(0),Dn=(0,ie.useRef)(!1),jo=(0,ie.useRef)(null),zt=(0,ie.useRef)(""),ze=`${s}:${l}:${R}`,[en,zl]=(0,ie.useState)(!1),[Sr,Pl]=(0,ie.useState)(l),[An,Bn]=(0,ie.useState)([]),[Dt,pn]=(0,ie.useState)("ready"),[Ka,Ut]=(0,ie.useState)(""),[At,wt]=(0,ie.useState)(null),pr=(0,ie.useRef)(!1),hn=(0,ie.useRef)(!0),tn=(0,ie.useRef)(null),ia=(E,W)=>JSON.stringify([E,[...W].sort()]),[Mi,mn]=(0,ie.useState)("");(0,ie.useEffect)(()=>(hn.current=!0,()=>{hn.current=!1}),[]);let gn=en&&(H==null?void 0:H.month)===Sr&&Mi===Sr,Nn=(0,ie.useMemo)(()=>o.map(E=>{let W=gn?H==null?void 0:H.buildings.find(se=>se.building===E):void 0,G=W==null?void 0:W.review,ee=gn?!W||W.status==="not_started"||!G||G.status==="not_started"?"missing":G.status==="completed"&&W.status==="completed"?"completed":"open":void 0;return{building:E,status:ee,disabled:ee!=="open",progress:W&&G&&ee==="open"?`抽盘 ${W.confirmed}/${W.total} · 核盘 ${G.confirmed}/${G.total}`:void 0}}),[o,gn,H,Sr]),Dr=Nn.filter(E=>!E.disabled);(0,ie.useEffect)(()=>{if(en&&Dt==="done"||!en||pr.current)return;let E=!1;return Pl(l),mn(""),pn("ready"),Ut(""),wt(null),Bn([]),ls(l).then(W=>{E||($e.current.set(l,W),$(W),mn(l))}).catch(W=>{E||Ut(`盘点范围读取失败，请重试：${nr(W)}`)}),()=>{E=!0}},[en,l]);let De=(Qa==null?void 0:Qa.key)===ze&&Qa.version===(F==null?void 0:F.version)?Qa.status:null,ua=(0,ie.useMemo)(()=>{var E;return new Map((E=De==null?void 0:De.lineStates)==null?void 0:E.map(W=>[W[0],W]))},[De]),xt=De?De.pending+De.syncing+De.success+De.error:0,sa=Bi(F),vn=JSON.stringify([y.accountId,sa,ze]),Ir=!M&&!!F&&(F.browseStatus||F.status)==="open"&&F.month===l&&F.building===R&&F.scope===s&&l===is()&&(s==="review"||F.lines.some(E=>E.status==="draft")||!!((an=F.browseLines)!=null&&an.some(E=>E.status==="draft"))),gt=Ir&&(Fn==null?void 0:Fn.key)===vn?Fn:void 0,Ar=(0,ie.useMemo)(()=>{var G,ee;if(!F||!((G=gt==null?void 0:gt.value)!=null&&G.rows.length))return F;let E=new Map(gt.value.rows.map(se=>[se.recordId,se])),W=se=>{let ce=E.get(se.inventory.recordId);return se.status==="draft"&&ce&&ce.stockFingerprint===se.stockFingerprint&&Number.isFinite(ce.quantity)&&ce.quantity>=0&&ce.quantity!==se.inventory.quantity?{...se,inventory:{...se.inventory,quantity:ce.quantity}}:se};return{...F,lines:F.lines.map(W),browseLines:(ee=F.browseLines)==null?void 0:ee.map(W)}},[F,gt==null?void 0:gt.value]);zt.current=ze,(0,ie.useEffect)(()=>I(null),[ze]),(0,ie.useEffect)(()=>{if(!Ir)return;let E=new AbortController,W=!1;async function G(){if(W||E.signal.aborted||document.visibilityState==="hidden")return;W=!0;let se=la.current===vn;la.current="";try{let ce=await wE(l,R,s,E.signal,se);if(!E.signal.aborted&&ce.sheetVersion&&ce.sheetVersion!==(F==null?void 0:F.version)){await Mr(!0,!1);return}E.signal.aborted||fn({key:vn,value:ce,unavailable:!1})}catch{E.signal.aborted||fn(ce=>({key:vn,value:(ce==null?void 0:ce.key)===vn?ce.value:null,unavailable:!0}))}finally{W=!1}}G();let ee=setInterval(()=>void G(),1e4);return window.addEventListener("focus",G),document.addEventListener("visibilitychange",G),()=>{E.abort(),clearInterval(ee),window.removeEventListener("focus",G),document.removeEventListener("visibilitychange",G)}},[Ir,vn,Us,l,R,s,F==null?void 0:F.version]),(0,ie.useEffect)(()=>{let E=!1,W,G=Date.now();if(Ot(""),M||!F||F.month!==l||F.building!==R||F.scope!==s||l<"2026-10")return;let ee=F.version;async function se(){try{let ce=await AE(l,R,s);if(E)return;Ii({key:ze,version:ee,status:ce}),Ot("");let it=Date.now()-G,Pt=ce.pending+ce.syncing>0;if(ce.workerEnabled!==!1&&(Pt||it<12e4&&ce.error>0)){let Vt=Pt&&Date.now()<Sn.current?250:Pt&&it<12e3?1200:it<12e4?5e3:3e4;W=setTimeout(()=>void se(),Vt)}}catch(ce){if(E)return;Ot(nr(ce)),Date.now()-G<12e4&&(W=setTimeout(()=>void se(),5e3))}}return se(),()=>{E=!0,W&&clearTimeout(W)}},[l,R,s,F==null?void 0:F.month,F==null?void 0:F.building,F==null?void 0:F.scope,F==null?void 0:F.version,$s,M]);async function $i(){var W;if(M||!Ce||!F||!(De!=null&&De.error)||De.workerEnabled===!1||Dn.current)return;Dn.current=!0;let E=ze;((W=jo.current)==null?void 0:W.key)!==E&&(jo.current={key:E,id:wo()}),Zt(!0),Ot("");try{let G=await BE({month:l,building:R,scope:s,clientMutationId:jo.current.id});jo.current=null,zt.current===E&&(Sn.current=Date.now()+3e3,Ii({key:E,version:F.version,status:G}),_o(ee=>ee+1))}catch(G){zt.current===E&&Ot(nr(G))}finally{Zt(!1),Dn.current=!1}}let Ja=s==="review"?"库存核盘":"重点抽盘",er=l===is(),Mr=(0,ie.useCallback)(async(E=!1,W=!0)=>{var se;let G=++Xe.current;E&&(Te(ce=>ce+1),_o(ce=>ce+1),W&&oa(ce=>ce+1)),ae("");let ee=`${s}:${l}:${R}`;if(!E&&Be.current.get(ee)){ue(Be.current.get(ee)),$($e.current.get(l)||null),w(((se=$e.current.get(l))==null?void 0:se.generation)||null),Ee("ready");return}Be.current.get(ee)||(ue(null),Ee("loading"));try{let[ce,it]=await Promise.all([Es(l,R,s),ls(l)]);if(G!==Xe.current)return;let Pt=Be.current.get(ee),Vt=xg(ce,Pt);Be.current.set(ee,Vt),$e.current.set(l,it),ue(Vt),$(it),w(it.generation||null),xe(!1),Ee("ready")}catch(ce){G===Xe.current&&(ae(nr(ce)),Ee("error"))}},[l,R,s]);(0,ie.useEffect)(()=>(Mr(),()=>{Xe.current++}),[Mr]),(0,ie.useEffect)(()=>{le(1),Mt(""),He(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),Cn(null),No(!1)},[s,l,R,b]),(0,ie.useEffect)(()=>{te(""),X("idle"),xe(!1)},[l]),(0,ie.useEffect)(()=>{if(!oe||oe.month!==l||ne||!(oe.status==="queued"||oe.status==="running"||oe.status==="error"&&oe.retryAt))return;let E=!1,W,G=Xe.current,ee=Date.now()+12e4,se=async()=>{try{let ce=await ls(l);if(E||G!==Xe.current)return;if($e.current.set(l,ce),$(ce),te(""),!Be.current.get(ze)&&ce.buildings.some(Pt=>{var Vt;return Pt.building===R&&(s==="review"?(Vt=Pt.review)==null?void 0:Vt.status:Pt.status)!=="not_started"})){let Pt=await Es(l,R,s);if(E||G!==Xe.current)return;let Vt=xg(Pt,Be.current.get(ze));Be.current.set(ze,Vt),ue(Vt),Ee("ready")}w(ce.generation||null);let it=ce.generation;if(!it||!(it.status==="queued"||it.status==="running"||it.status==="error"&&it.retryAt))return;if(Date.now()>=ee){xe(!0);return}W=setTimeout(()=>void se(),2e3)}catch(ce){!E&&G===Xe.current&&(te(`生成状态读取失败：${nr(ce)}`),xe(!0))}};return W=setTimeout(()=>void se(),500),()=>{E=!0,clearTimeout(W)}},[oe==null?void 0:oe.id,oe==null?void 0:oe.status,oe==null?void 0:oe.retryAt,l,R,ze,s,ne,Je]);let Xa=(0,ie.useCallback)(E=>{let W=E.toLocaleLowerCase(),G=kt.current.get(W);if(!G){G=kE(E),kt.current.set(W,G);let ee=G;ee.finally(()=>{kt.current.get(W)===ee&&kt.current.delete(W)}).catch(()=>{}),kt.current.size>100&&kt.current.delete(kt.current.keys().next().value)}return G},[]),rn=(0,ie.useCallback)((E,W)=>{let G=Be.current.get(ze);if(!G||Bi(G)!==sa)return;ae(se=>se==="仍有未确认条目"?"":se);let ee={...G,version:Math.max(G.version,W),lines:G.lines.map(se=>se.inventory.recordId!==E.inventory.recordId||se.inventory.building!==E.inventory.building||se.inventory.specialty!==E.inventory.specialty?se:se.version>E.version?gs(se,E):gs(E,se))};Be.current.set(ze,ee),zt.current===ze&&(E.status==="confirmed"&&(Sn.current=Date.now()+3e3),E.status==="draft"&&G.lines.some(se=>se.inventory.recordId===E.inventory.recordId&&se.stockFingerprint!==E.stockFingerprint)&&oa(se=>se+1),ue(ee))},[ze,sa]),hr=(0,ie.useCallback)((E,W)=>{let G=`${E.scope}:${E.month}:${E.building}`,ee=Be.current.get(G);if(G!==ze||!ee||Bi(ee)!==sa)return;let se={...ee,lines:ee.lines.map(ce=>{var it;return ce.inventory.recordId===E.recordId&&!((it=ce.photos)!=null&&it.some(Pt=>Pt.id===W.id))?{...ce,photos:[...ce.photos||[],W]}:ce})};Be.current.set(G,se),zt.current===G&&ue(se)},[ze,sa]),Ui=(0,ie.useCallback)((E,W)=>pt(G=>{let ee=new Set(G);return W?ee.add(E):ee.delete(E),ee}),[]),qi=(0,ie.useMemo)(()=>({filter:ft,search:mt}),[ft,mt]),_n=(0,ie.useDeferredValue)(qi),ca=_n!==qi,qt=(0,ie.useMemo)(()=>[...(Ar==null?void 0:Ar.lines)||[],...(Ar==null?void 0:Ar.browseLines)||[]].filter(E=>C(E.inventory.specialty)),[Ar,C]),Tl=(0,ie.useMemo)(()=>qt.filter(E=>E.status==="confirmed").length,[qt]),mr=(0,ie.useMemo)(()=>qt.filter(j0).length,[qt]),$r=(0,ie.useMemo)(()=>Kk(qt,_n.filter,_n.search),[qt,_n]),jn=(0,ie.useMemo)(()=>{if(!Ar)return[];let E=new Set($r);return Ar.lines.filter(W=>W.status==="draft"&&E.has(W))},[s,Ar,$r]),Ro=()=>jn.filter(E=>{var G,ee;let W=`${ze}:${E.inventory.recordId}`;return E.actualQuantity===null&&!E.confirmer&&!E.note&&!E.quantityReviewRequired&&!g.has(W)&&!(g instanceof ar&&g.issue(W))&&!((ee=(G=gt==null?void 0:gt.value)==null?void 0:G.issues)!=null&&ee[E.inventory.recordId])}),Ur=((Io=F==null?void 0:F.bulkTask)==null?void 0:Io.status)==="queued"||((Za=F==null?void 0:F.bulkTask)==null?void 0:Za.status)==="running"||g instanceof ar&&!!g.readTask(`bulk:${ze}`),Wi=(0,ie.useMemo)(()=>{var G;let E=(G=F==null?void 0:F.latestBulk)==null?void 0:G.recordIds;if(re||!(E!=null&&E.length))return re;let W=new Set(qt.map(ee=>ee.inventory.recordId));return E.every(ee=>W.has(ee))},[re,F==null?void 0:F.latestBulk,qt]),Oo=Math.max(1,Math.ceil($r.length/k0)),gr=Math.min(ot,Oo),Vi=(0,ie.useMemo)(()=>Vk($r),[$r]),Hi=(0,ie.useMemo)(()=>Hk(Vi,gr,k0),[Vi,gr]),Qi=(F==null?void 0:F.lines.filter(E=>E.status==="confirmed").length)||0,zo=E=>{let W=Lr.current.get(E);return W||(W=wo(),Lr.current.set(E,W)),W};async function qs(){if(!(!A||Le.current||!er)){Le.current=!0,X("submitting"),te("");try{let E=await EE({month:l,clientMutationId:zo(`generate:${l}`)});if(Lr.current.delete(`generate:${l}`),X("idle"),zt.current!==ze)return;w(E),xe(!1),(E.status==="success"||E.status==="error"&&!E.retryAt)&&await Mr(!0)}catch(E){if(zt.current!==ze){X("idle");return}te(`生成请求未确认，请刷新状态或重试：${nr(E)}`),X("error")}finally{Le.current=!1}}}function Ws(E,W){if(pr.current||Sr!==l||!er||!A||Dt==="done")return;let G=W?[...new Set([...An,E])].filter(se=>Dr.some(ce=>ce.building===se)):An.filter(se=>se!==E),ee=o.filter(se=>G.includes(se));Bn(ee),tn.current&&ia(Sr,tn.current.buildings)!==ia(l,ee)&&(pn("ready"),Ut(""),wt(null))}async function Po(){if(!er||!A||l!==is()||pr.current||Dt==="submitting"||Dt==="done"||!gn||!H||H.month!==l)return;let E=o.filter(se=>An.includes(se)&&Dr.some(ce=>ce.building===se));if(!E.length)return;let W=ia(l,E),G=tn.current,ee=G&&ia(G.month,G.buildings)===W?G:{month:l,buildings:E,clientMutationId:wo()};tn.current=ee,pr.current=!0,pn("submitting"),Ut(""),wt(null);try{let se=await FE(ee),ce=new Map(se.results.map(it=>[it.building,it]));if(ce.size!==se.results.length||E.some(it=>!ce.has(it)))throw new Error("返回的楼栋与本次选择不一致");if(!hn.current)return;tn.current=null,wt(se.results),Bn([]),pn("done")}catch(se){if(!hn.current)return;let ce=CE(se);Ut(ce?"请求超时，发送结果未确认。对相同楼栋重试会沿用本次请求编号。":`发送结果未确认或请求失败：${nr(se)}`),pn("error")}finally{pr.current=!1}}let nn=!!Dr.length&&Dr.every(E=>An.includes(E.building)),Ga=o.filter(E=>An.includes(E)),To=!!tn.current&&ia(tn.current.month,tn.current.buildings)!==ia(l,Ga),da=er&&A&&l===is()&&gn&&(H==null?void 0:H.month)===l&&Ga.length>0;async function fa(){if(!(!J||!F||Le.current||Ae.size)){if(Qi!==F.lines.length){He("pending"),Mt(""),le(1),ae("仍有未确认条目");return}Le.current=!0,Ee("submitting"),ae("");try{let E=await _E({scope:s,month:l,building:R,expectedVersion:F.version,clientMutationId:zo(`finish:${ze}:${F.version}`)}),W={...F,...E};Be.current.set(ze,W),zt.current===ze&&(ue(W),Ee("ready"))}catch(E){zt.current===ze&&(ae(nr(E)),Ee("error"))}finally{Le.current=!1}}}let Et=Ae.size>0||ke==="submitting"||T==="submitting",Lo=ko(y,"export",(F==null?void 0:F.lines)||[]),Ll=!!(F&&F.month===l&&F.building===R&&F.scope===s&&F.lines.length&&o.includes(R)&&ko(y,"read",F.lines)&&Lo);async function Ya(){if(!Ll||!F||ve.current||Et||ke==="loading")return;ve.current=!0,Q(!0),I(null);let E=ze;try{let[W,{downloadStocktakeExport:G}]=await Promise.all([xE(l,R,s),mk(()=>import("./part-v2-CmqIEFga.js"),__vite__mapDeps([0,1,2]))]);if(!be.current||zt.current!==E)return;if(!W||W.month!==l||W.building!==R||W.scope!==s)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let ee=G(W);I({error:!1,text:`已生成 ${R}${Ja}表格，共 ${ee} 条记录`})}catch(W){be.current&&zt.current===E&&I({error:!0,text:`导出失败：${nr(W)}`})}finally{ve.current=!1,be.current&&Q(!1)}}let lr=(oe==null?void 0:oe.month)===l&&(oe.status==="queued"||oe.status==="running"),Rn=(oe==null?void 0:oe.month)===l?oe.buildings.filter(E=>E.status==="error")||[]:[],On=(0,ie.useMemo)(()=>{if(!F)return null;let E=F.createdAt;F.completedAt&&F.completedAt>E&&(E=F.completedAt);for(let W of[F.lines,F.browseLines??[]])for(let G of W)G.updatedAt>E&&(E=G.updatedAt);return E},[F]);return(0,P.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,P.jsx)(bE,{title:Ja,updatedAt:On?new Date(On).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,P.jsxs)(Re,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:Et,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,P.jsx)(_2,{className:"h-4 w-4"}),"返回工作台"]})}),(0,P.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[y.stocktakeImpersonating&&(0,P.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"代登录 · 只读"}),v==="unverified-ledger"&&(0,P.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,P.jsxs)(Rv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,P.jsxs)(Ov,{className:"stocktake-command border-b border-blue-100",children:[(0,P.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map(E=>(0,P.jsx)(Re,{variant:s===E?"secondary":"ghost","aria-current":s===E?"page":void 0,disabled:Et,onClick:()=>{E!==s&&(ue(null),Ee("loading"),d(E))},children:E==="sample"?"重点抽盘":"库存核盘"},E))}),(0,P.jsxs)("div",{className:"stocktake-title",children:[(0,P.jsxs)("div",{className:"stocktake-title-left",children:[(0,P.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,P.jsx)(mf,{className:"h-5 w-5 text-blue-600"}),Ja,"清单"]}),!!qt.length&&Tl===qt.length&&(0,P.jsx)(Ai,{variant:"secondary",children:"已完成"})]}),(0,P.jsxs)("div",{className:"stocktake-command-actions",children:[(0,P.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["专业",(0,P.jsxs)("select",{"aria-label":"盘点专业",value:N,disabled:Et,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:E=>{O(E.target.value),le(1)},children:[!!k.length&&(0,P.jsxs)("option",{value:"own",children:["本专业（",k.join("、"),"）及未填专业"]}),(0,P.jsx)("option",{value:"all",children:"全部专业"}),Oi.map(E=>(0,P.jsx)("option",{value:E,children:E},E)),(0,P.jsx)("option",{value:"unassigned",children:"未填专业"})]})]}),Lo&&(0,P.jsxs)(Re,{variant:"outline",size:"sm",disabled:!Ll||we||Et||ke==="loading",onClick:()=>void Ya(),title:"导出当前楼栋有导出权限的全部记录",children:[we?(0,P.jsx)(Ia,{className:"h-4 w-4 animate-spin"}):(0,P.jsx)(M2,{className:"h-4 w-4"}),we?"导出中…":`导出${R}${k.length?"本专业":"全部"}记录`]}),(0,P.jsx)(WE,{label:"盘点月份",month:l,disabled:Et,onChange:E=>{i(E),le(1),He("all")}}),(0,P.jsxs)(Re,{variant:"outline",size:"sm",disabled:Et||ke==="loading",onClick:()=>{_o(E=>E+1),Ir&&(la.current=vn,oa(E=>E+1)),Mr(!0)},"aria-label":"刷新盘点状态",children:[(0,P.jsx)(J2,{className:"h-4 w-4"}),"刷新"]}),er&&A&&(0,P.jsxs)(Re,{size:"sm",disabled:Et||lr||ke==="loading",onClick:()=>void qs(),children:[(0,P.jsx)(H2,{className:"h-4 w-4"}),T==="submitting"?"提交中…":lr?"生成中":"生成本月清单"]}),er&&A&&(0,P.jsxs)(Re,{size:"sm",variant:"outline",disabled:Et||ke==="loading",onClick:()=>{Pl(l),Bn([]),pn("ready"),Ut(""),wt(null),zl(!0)},children:[(0,P.jsx)(R2,{className:"h-4 w-4"}),"发送盘点通知"]})]})]}),(0,P.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:o.map(E=>{var Vt;let W=Be.current.get(`${s}:${l}:${E}`),G=(H==null?void 0:H.month)===l?H.buildings.find(Ht=>Ht.building===E):null,ee=s==="review"?G==null?void 0:G.review:G,se=W&&[...W.lines,...W.browseLines||[]].filter(Ht=>C(Ht.inventory.specialty)),ce=(Vt=ee==null?void 0:ee.professionCounts)==null?void 0:Vt.filter(Ht=>C(Ht.specialty)),it=(se==null?void 0:se.length)??(ce==null?void 0:ce.reduce((Ht,pa)=>Ht+pa.total,0))??(N==="all"?ee==null?void 0:ee.total:void 0),Pt=(se==null?void 0:se.filter(Ht=>Ht.status==="confirmed").length)??(ce==null?void 0:ce.reduce((Ht,pa)=>Ht+pa.confirmed,0))??(ee==null?void 0:ee.confirmed)??0;return(0,P.jsxs)(Re,{disabled:Et,"aria-pressed":E===R,variant:"ghost",onClick:()=>{h(E),le(1),He("all")},children:[E,(0,P.jsx)("span",{children:(ee==null?void 0:ee.status)==="not_started"&&!W?"未生成":it===void 0?"—":`${Pt}/${it}`})]},E)})})]}),(T==="submitting"||lr||Rn.length>0||Z||(oe==null?void 0:oe.month)===l&&oe.status==="success")&&(0,P.jsxs)("div",{className:`stocktake-generation ${Rn.length||Z?"stocktake-generation-error":""}`,role:Rn.length||Z?"alert":"status",children:[T==="submitting"?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ia,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):Z?(0,P.jsx)("span",{children:Z}):lr?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ia,{className:`h-4 w-4 ${ne?"":"animate-spin"}`}),(0,P.jsx)("span",{children:ne?"后台仍在生成，可离开页面":`正在生成 · ${(oe==null?void 0:oe.buildings.filter(E=>E.status==="done").length)||0}/${(oe==null?void 0:oe.buildings.length)||0} 栋`})]}):Rn.length?(0,P.jsxs)("span",{children:[Uk(Rn),oe!=null&&oe.retryAt?" · 将自动重试":""]}):(0,P.jsx)("span",{children:"本月清单已生成"}),ne&&(0,P.jsx)(Re,{size:"sm",variant:"outline",onClick:()=>void Mr(!0),children:"查看进度"})]}),q&&(0,P.jsx)("div",{className:q.error?"stocktake-error":"stocktake-generation",role:q.error?"alert":"status",children:q.text}),Y&&(0,P.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,P.jsx)("span",{children:Y}),(0,P.jsx)(Re,{size:"sm",variant:"outline",disabled:Et,onClick:()=>void Mr(!0),children:"重新加载"})]}),ke==="loading"&&(0,P.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,P.jsx)(Ia,{className:"animate-spin"}),"加载中"]}),ke!=="loading"&&!F&&ke!=="error"&&(0,P.jsxs)("div",{className:"stocktake-empty",children:[(0,P.jsx)(mf,{className:"h-7 w-7 text-slate-300"}),(0,P.jsxs)("span",{children:[R," ·"," ",lr?"清单生成中":er?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),F&&F.scope===s&&F.month===l&&F.building===R&&(0,P.jsxs)("section",{"aria-busy":ca,className:"stocktake-list",children:[F.bulkTask&&(0,P.jsx)("div",{className:"stocktake-generation",role:F.bulkTask.status==="error"?"alert":"status",children:F.bulkTask.status==="error"?F.bulkTask.error:"批量确认处理中，草稿已保留"}),!M&&(dn||xt>0)&&(0,P.jsxs)("div",{className:"stocktake-generation",role:dn||De!=null&&De.error?"alert":"status",children:[(0,P.jsx)("span",{children:(De==null?void 0:De.workerEnabled)===!1?"飞书结果同步未启用":dn||(De!=null&&De.error?`飞书同步失败 ${De.error} 项 · ${De.message}`:De&&De.pending+De.syncing>0?`飞书同步中 · 已同步 ${De.success}/${xt}`:"飞书已同步")}),Ce&&(De==null?void 0:De.workerEnabled)!==!1&&!!(De!=null&&De.error)&&(0,P.jsx)(Re,{size:"sm",variant:"outline",disabled:Zr||!Ce,onClick:()=>void $i(),children:Zr?"提交中…":"重试同步"}),dn&&!(De!=null&&De.error)&&(0,P.jsx)(Re,{size:"sm",variant:"outline",onClick:()=>_o(E=>E+1),children:"重新查询同步状态"})]}),(0,P.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,P.jsxs)("div",{className:"stocktake-list-title",children:[R,Ja,"清单",(0,P.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,P.jsx)("b",{children:Tl})," / ",qt.length]}),(0,P.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,P.jsx)("b",{children:qt.length-Tl})]}),(0,P.jsxs)("span",{className:`stocktake-progress ${mr?"stocktake-difference":""}`,children:["差异 ",(0,P.jsx)("b",{children:mr})]}),ca&&(0,P.jsx)(Ia,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,P.jsxs)("div",{className:"stocktake-toolbar",children:[(0,P.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([E,W])=>(0,P.jsx)(Re,{size:"sm",variant:ft===E?"secondary":"ghost","aria-pressed":ft===E,onClick:()=>{He(E),le(1)},children:W},E))}),We&&er&&!Ur&&F.status==="open"&&(0,P.jsx)(Re,{size:"sm",disabled:Et||ke==="loading"||ca||!jn.length,onClick:()=>{Ha(!0),Cn(Ro())},children:"一键盘平"}),(s==="review"||We&&Ur)&&J&&er&&(Ur||F.status==="open"&&(re||jn.length>0))&&(0,P.jsx)(Re,{size:"sm",disabled:Et||ke==="loading"||ca||!Ur&&!jn.length,onClick:()=>{Ha(!1),Cn(jn)},children:Ur?"查看处理结果":k.length?"一键确认本专业":"一键确认"}),(s==="review"||We)&&Oe&&Wi&&er&&((Il=F.latestBulk)==null?void 0:Il.status)==="confirmed"&&(0,P.jsx)(Re,{size:"sm",variant:"outline",disabled:Et,onClick:()=>No(!0),children:"一键撤销"}),(0,P.jsxs)("div",{className:"stocktake-search",children:[(0,P.jsx)(Z2,{"aria-hidden":"true"}),(0,P.jsx)(Sl,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位等",title:"可按名称、类别号、规格、品牌、库位、专业、确认人或工号组合搜索，关键词用空格分隔",value:mt,onChange:E=>{Mt(E.target.value),le(1)}})]})]}),(ft!=="all"||mt.trim())&&(0,P.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,P.jsx)("span",{role:"status",children:ca?"筛选中…":`筛选结果 ${$r.length} / ${qt.length} 项`}),(0,P.jsx)(Re,{size:"sm",variant:"ghost",onClick:()=>{Mt(""),He("all"),le(1)},children:"清除搜索和状态筛选"})]})]}),F.shortfall>0&&(0,P.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",F.shortfall," 项，近期已盘条目未重复抽取。"]}),er&&F.status!=="completed"&&ra(y,"update")&&(0,P.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(gt==null?void 0:gt.unavailable)&&(0,P.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"台账暂未更新，显示最近可用的数量。"}),(0,P.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,P.jsx)("span",{children:"物品 / 类别号"}),(0,P.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,P.jsx)("span",{children:"来源"}),(0,P.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,P.jsx)("span",{children:"实盘数量"}),(0,P.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,P.jsx)("span",{children:"确认人"}),(0,P.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),Hi.map(E=>(0,P.jsxs)("section",{"aria-label":`${E.name}盘点分组`,children:[(0,P.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,P.jsx)("span",{children:E.name}),(0,P.jsxs)("small",{children:["已盘 ",E.confirmed," / ",E.total]})]}),E.lines.map(W=>{var ee,se;let G=ua.get(W.inventory.recordId);return(0,P.jsx)(qE,{line:W,inventoryIssue:W.status==="draft"?(se=(ee=gt==null?void 0:gt.value)==null?void 0:ee.issues)==null?void 0:se[W.inventory.recordId]:void 0,scope:s,month:l,syncState:(G==null?void 0:G[1])===W.version?G[2]:void 0,syncWorkerEnabled:(De==null?void 0:De.workerEnabled)!==!1&&!M,readOnly:!er||F.status==="completed"||!!(F.bulkTask&&["queued","running"].includes(F.bulkTask.status))||ke==="submitting",searchPeople:Xa,onSaved:rn,onPhotoSaved:hr,onBusy:Ui,drafts:g},`${s}:${F.month}:${F.building}:${W.inventory.recordId}:${W.inventory.unit}:${W.lastUndoneAt||""}`)})]},E.name)),!$r.length&&(0,P.jsx)("div",{className:"stocktake-empty",children:F.lines.length||(eo=F.browseLines)!=null&&eo.length?"当前筛选下没有匹配条目":"本楼本月无盘点条目"}),(0,P.jsxs)("div",{className:"stocktake-footer",children:[(0,P.jsxs)("span",{children:["第 ",gr," / ",Oo," 页 · 共 ",$r.length," 项"]}),(0,P.jsxs)("div",{children:[(0,P.jsx)(Re,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:gr<=1||Et,onClick:()=>le(gr-1),children:(0,P.jsx)(Nv,{})}),(0,P.jsx)(Re,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:gr>=Oo||Et,onClick:()=>le(gr+1),children:(0,P.jsx)(_v,{})}),J&&re&&(0,P.jsx)(Re,{disabled:!er||Et||F.status==="completed",onClick:()=>void fa(),children:F.status==="completed"?"已完成":ke==="submitting"?"保存中…":k.length?"完成本专业盘点":"完成本楼盘点"})]})]})]})]})]}),(s==="review"||We)&&(F==null?void 0:F.scope)===s&&F.month===l&&F.building===R&&(0,P.jsx)(VE,{open:$t!==null,onOpenChange:E=>{E||Cn(null)},sheet:Ar||F,pending:$t??[],balance:Va,currentMatches:Va?Ro():jn,onSelectionExpired:()=>ae("原批次未写入，库存清单已更新。请按当前清单重新选择确认人并办理。"),profession:N,search:_n.search.trim(),drafts:g,searchPeople:Xa,onSubmitting:E=>{zt.current===ze&&Ee(E?"submitting":"ready")},onAccepted:E=>{let W={...F,bulkTask:E};Be.current.set(ze,W),zt.current===ze&&ue(W)},onSaved:E=>{let W={...E,browseLines:E.browseLines??F.browseLines,browseStatus:E.browseStatus??F.browseStatus};Be.current.set(ze,W),zt.current===ze&&(Sn.current=Date.now()+3e3,ue(W),ae(""))}},ze),en&&er&&A&&(0,P.jsx)(Ts,{open:!0,onOpenChange:E=>{!E&&!pr.current&&zl(!1)},children:(0,P.jsxs)(Ls,{className:"max-h-[90dvh] max-w-[min(32rem,calc(100vw-2rem))] overflow-y-auto border-blue-100 bg-white",children:[(0,P.jsx)(Is,{className:"break-words",children:"发送盘点通知"}),(0,P.jsxs)(Ms,{className:"text-sm text-slate-600",children:["选择 ",Sr," 的已授权楼栋，向所选楼栋的",(0,P.jsx)("strong",{children:"库房责任人"}),"发送盘点通知。"]}),gn?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsxs)("div",{className:"flex flex-wrap items-center justify-between gap-2 text-sm",children:[(0,P.jsxs)("label",{className:"flex items-center gap-2",children:[(0,P.jsx)("input",{type:"checkbox",checked:nn,disabled:!Dr.length||Dt==="submitting"||Dt==="done",onChange:E=>{if(pr.current||Dt==="done")return;let W=E.target.checked?Dr.map(ee=>ee.building):[],G=o.filter(ee=>W.includes(ee));Bn(G),To&&(pn("ready"),Ut(""),wt(null))}}),"全选可通知楼栋"]}),(0,P.jsxs)("span",{role:"status",children:["已选 ",Ga.length," 栋"]})]}),(0,P.jsx)("div",{className:"max-h-[min(18rem,40vh)] overflow-y-auto rounded-lg border border-blue-100",children:Nn.map(E=>{let W=E.status==="open"?"未完成":E.status==="completed"?"两项均已完成":E.status==="missing"?"尚未生成完整清单":"正在读取盘点状态";return(0,P.jsxs)("div",{className:"flex min-h-11 items-center gap-3 border-b border-blue-50 px-3 py-2 last:border-0",children:[(0,P.jsx)("input",{type:"checkbox","aria-label":`选择${E.building}`,checked:An.includes(E.building),disabled:E.disabled||Dt==="submitting"||Dt==="done",onChange:G=>Ws(E.building,G.target.checked)}),(0,P.jsxs)("span",{className:"min-w-0 flex-1 break-words text-sm",children:[(0,P.jsx)("strong",{className:"mr-2",children:E.building}),(0,P.jsxs)("span",{className:"text-slate-600",children:[W,E.progress?` · ${E.progress}`:""]})]})]},E.building)})}),Dt==="done"&&At&&(0,P.jsxs)("div",{role:"status",className:"rounded-lg border border-blue-100 bg-blue-50/50 p-3 text-sm",children:[(0,P.jsx)("p",{className:"mb-2 font-medium",children:"本次实际发送结果（按楼栋）"}),(0,P.jsx)("ul",{className:"space-y-1",children:At.map(E=>(0,P.jsxs)("li",{className:"break-words",children:[(0,P.jsx)("strong",{children:E.building}),"：",KE(E)]},E.building))})]}),Ka&&(0,P.jsx)("p",{role:"alert",className:"break-words text-sm text-red-600",children:Ka})]}):(0,P.jsx)("div",{role:"status",className:"flex flex-wrap items-center gap-2 rounded-lg bg-slate-50 p-3 text-sm",children:Ka?(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)("span",{role:"alert",className:"break-words",children:Ka}),(0,P.jsx)(Re,{size:"sm",variant:"outline",onClick:()=>{if((H==null?void 0:H.month)!==Sr)return;Ut(""),mn("");let E=Sr;ls(E).then(W=>{!hn.current||Sr!==E||($e.current.set(E,W),$(W),mn(E))}).catch(W=>{hn.current&&Sr===E&&Ut(`盘点范围读取失败，请重试：${nr(W)}`)})},children:"重试读取"})]}):(0,P.jsxs)(P.Fragment,{children:[(0,P.jsx)(Ia,{className:"h-4 w-4 animate-spin"}),"正在读取楼栋盘点范围…"]})}),(0,P.jsxs)(Lf,{className:"flex flex-wrap gap-2",children:[(0,P.jsx)(Re,{variant:"outline",disabled:Dt==="submitting",onClick:()=>zl(!1),children:Dt==="done"?"关闭":"取消"}),Dt!=="done"&&(0,P.jsx)(Re,{disabled:!da||Dt==="submitting"||Et,onClick:()=>void Po(),children:Dt==="submitting"?"发送中…":Dt==="error"&&tn.current&&!To?"使用相同楼栋重试":"发送通知"})]})]})}),(s==="review"||We)&&(F==null?void 0:F.scope)===s&&F.month===l&&F.building===R&&(0,P.jsx)(HE,{open:Bo,onOpenChange:No,sheet:F,onSubmitting:E=>{zt.current===ze&&Ee(E?"submitting":"ready")},onSaved:E=>{let W={...E,browseLines:E.browseLines??F.browseLines,browseStatus:E.browseStatus??F.browseStatus},G=new Set(F.lines.filter(ee=>ee.status==="confirmed").map(ee=>ee.inventory.recordId));W.lines.filter(ee=>ee.status==="draft"&&G.has(ee.inventory.recordId)).forEach(ee=>g.delete(`${s}:${l}:${R}:${ee.inventory.recordId}`)),Be.current.set(ze,W),zt.current===ze&&(ue(W),ae(""))}},`undo:${ze}`)]})}var XE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`,ct=de(vt(),1);function GE(r,o){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(f=>!R0.includes(f)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let i=[...new Set(r.allowedBuildings)];if(!ra(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!i.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:s,readOnlyReason:d}=r;return{principal:{...l,stocktakeReadOnly:o||s!=="active"&&s!=="fixture"||d==="unverified-ledger",stocktakeImpersonating:o},allowedBuildings:i,mode:s,readOnlyReason:d,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:s==="readonly"&&r.canImportHistory===!0}}function YE({canImport:r,reload:o}){let[l,i]=(0,or.useState)(null),[s,d]=(0,or.useState)(""),[f,h]=(0,or.useState)(!1),b=(0,or.useRef)(null);(0,or.useEffect)(()=>()=>{var v;return(v=b.current)==null?void 0:v.abort()},[]);async function g(){var y;if(!r||!l||b.current)return;let v=new AbortController;b.current=v,h(!0),d("");try{await Gr.post("/api/inventory-management/stocktake/history-snapshot",l,{headers:{"Content-Type":"application/octet-stream"},signal:v.signal,timeout:9e4}),v.signal.aborted||await o(!0)}catch(k){if(v.signal.aborted)return;let N=k==null?void 0:k.response,O=(y=N==null?void 0:N.data)==null?void 0:y.message;d(typeof O=="string"&&O?O:"未能确认上传结果，请刷新状态后重试"),(N==null?void 0:N.status)===403&&await o()}finally{b.current=null,v.signal.aborted||h(!1)}}return(0,ct.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,ct.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,ct.jsxs)(ct.Fragment,{children:[(0,ct.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,ct.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,ct.jsx)(Sl,{type:"file",accept:".json,application/json",disabled:f,onChange:v=>{var y;i(((y=v.currentTarget.files)==null?void 0:y[0])??null),d("")}})]}),(0,ct.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,ct.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),s&&(0,ct.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:s}),(0,ct.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,ct.jsx)(Re,{type:"button",size:"sm",disabled:!l||f,onClick:g,children:f?"正在上传…":"上传历史快照"}),(0,ct.jsx)(Re,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void o(),children:"刷新状态"})]})]})}function ZE({options:r,session:o}){let[l,i]=(0,or.useState)(r.readUrl);(0,or.useEffect)(()=>{let C=()=>i(r.readUrl());return window.addEventListener("popstate",C),()=>window.removeEventListener("popstate",C)},[r]);let s=(0,or.useMemo)(()=>new URL(l,window.location.origin),[l]),d=s.searchParams.get("scope"),f=d==="review"?"review":"sample",h=s.searchParams.get("month"),b=B0(h),g=s.searchParams.get("building"),v=g&&o.allowedBuildings.includes(g)?g:o.allowedBuildings[0],y=s.searchParams.get("filter"),[k]=(0,or.useState)(()=>new ar(o.principal,o.principal.stocktakeReadOnly?null:void 0));(0,or.useEffect)(()=>{function C(M){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...k.values()].some(A=>A.dirty)&&(M.preventDefault(),M.returnValue="")}return window.addEventListener("beforeunload",C),()=>window.removeEventListener("beforeunload",C)},[k]);function N(C,M=!1){let A=new URL(r.readUrl(),window.location.origin);A.searchParams.set("scope",f==="sample"?"focus":"review"),A.searchParams.set("month",b),A.searchParams.set("building",v),A.searchParams.delete("filter");for(let[R,H]of Object.entries(C))A.searchParams.set(R,H);r.navigate("/stocktake?"+A.searchParams.toString(),M),i(r.readUrl())}let O=g!==null&&!o.allowedBuildings.includes(g)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==b?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return O?(0,ct.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,ct.jsx)("p",{role:"alert",children:O}),(0,ct.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>N({},!0),children:["打开",b," · ",v,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,ct.jsx)(Cf.Provider,{value:o.principal,children:(0,ct.jsx)(JE,{month:b,scope:f,initialBuilding:v,initialFilter:y,allowedBuildings:o.allowedBuildings,drafts:k,onBack:r.onBack,readOnlyReason:o.readOnlyReason,onBuildingChange:C=>N({building:C}),onMonthChange:C=>N({month:C}),onScopeChange:C=>N({scope:C==="sample"?"focus":"review"})})})}function e7({options:r}){let o=!!r.impersonationId,[l,i]=(0,or.useState)(null),[s,d]=(0,or.useState)(""),f=(0,or.useRef)(null),h=(0,or.useCallback)(async(g=!1)=>{var y,k;(y=f.current)==null||y.abort();let v=new AbortController;f.current=v,g&&i(null);try{let{data:N}=await Gr.get("/api/inventory-management/stocktake/session",{signal:v.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(v.signal.aborted)return;let O=GE(N,o);i(O),d("")}catch(N){if(v.signal.aborted)return;i(null);let O=(k=N==null?void 0:N.response)==null?void 0:k.status;d(O===401?"请先登录灯塔":O===403?"当前账号没有库存盘点权限":O===409?"页面登录身份已变化，请刷新后重试":N instanceof Error&&!O&&!("isAxiosError"in N)?N.message:"盘点身份读取失败，请重试")}},[o]);if((0,or.useEffect)(()=>{h(!0);let g=()=>{document.visibilityState!=="hidden"&&h()},v=y=>{var k;(k=f.current)==null||k.abort(),i(null),d(y.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",g),window.addEventListener("pageshow",g),document.addEventListener("visibilitychange",g),window.addEventListener("lighthouse-stocktake-access",v),()=>{var y;(y=f.current)==null||y.abort(),window.removeEventListener("focus",g),window.removeEventListener("pageshow",g),document.removeEventListener("visibilitychange",g),window.removeEventListener("lighthouse-stocktake-access",v)}},[h]),(0,or.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let g=window.setTimeout(()=>void h(),1200);return()=>window.clearTimeout(g)},[l,h]),!l)return(0,ct.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:s?"alert":"status",children:[s||"正在核对盘点权限…"," ",s&&(0,ct.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void h(!0),children:"重新读取"})]});let b=jE(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,ct.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,ct.jsx)(YE,{canImport:l.canImportHistory===!0,reload:h},b+l.canImportHistory):(0,ct.jsx)(ZE,{options:r,session:l},b)}function t7(r,o){let l=document.createElement("style");l.textContent=XE;let i=document.createElement("div");i.className="lh-stocktake";let s=document.createElement("div");s.className="lh-stocktake",r.append(l,i),document.body.append(s);let d=Gr.interceptors.request.use(h=>(h.headers.set("X-Clipflow-Impersonation",o.impersonationId||""),h)),f=(0,rw.createRoot)(i);return f.render((0,ct.jsx)(Ff.Provider,{value:s,children:(0,ct.jsx)(e7,{options:o})})),()=>{f.unmount(),Gr.interceptors.request.eject(d),s.remove(),l.remove(),i.remove()}}/*! Bundled license information:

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
*/const x7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:t7},Symbol.toStringTag,{value:"Module"}));export{de as I,n7 as O,Vk as d,x7 as s,En as x};
