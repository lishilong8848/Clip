const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["part-v2-BLwuWUeU.js","part-v2-ClE01UWJ.js","res-v2-D_QP2gfY.css"])))=>i.map(i=>d[i]);
import{br as my}from"./part-v2-ClE01UWJ.js";var gy=Object.create,pu=Object.defineProperty,vy=Object.getOwnPropertyDescriptor,by=Object.getOwnPropertyNames,ky=Object.getPrototypeOf,yy=Object.prototype.hasOwnProperty,wy=(r,o,l)=>o in r?pu(r,o,{enumerable:!0,configurable:!0,writable:!0,value:l}):r[o]=l,YE=(r=>typeof require<"u"?require:typeof Proxy<"u"?new Proxy(r,{get:(o,l)=>(typeof require<"u"?require:o)[l]}):r)(function(r){if(typeof require<"u")return require.apply(this,arguments);throw Error('Dynamic require of "'+r+'" is not supported')}),sn=(r,o)=>()=>(o||r((o={exports:{}}).exports,o),o.exports),xy=(r,o)=>{for(var l in o)pu(r,l,{get:o[l],enumerable:!0})},Ey=(r,o,l,i)=>{if(o&&typeof o=="object"||typeof o=="function")for(let u of by(o))!yy.call(r,u)&&u!==l&&pu(r,u,{get:()=>o[u],enumerable:!(i=vy(o,u))||i.enumerable});return r},le=(r,o,l)=>(l=r!=null?gy(ky(r)):{},Ey(o||!r||!r.__esModule?pu(l,"default",{value:r,enumerable:!0}):l,r)),ga=(r,o,l)=>wy(r,typeof o!="symbol"?o+"":o,l);function Sy(r){var u;let o=r.trim().replace(/\s+/g," ");if(!o)return"未配置库房";let l=o.split(/\s*[·|｜]\s*/)[0];if(l!==o)return l;let i=o.match(/^(.+?(?:储藏间|储存间|储藏室|值班室|强电间|弱电间|空调间|冷冻站|配电间|仓库|总库|库房))[-\s]*\d+(?:F|层)?[-\s]\d+(?:F|层)?$/i);return i?i[1]:((u=o.match(/^([A-Z]-\d+)-\d+-\d+$/i))==null?void 0:u[1])||o}var Cy=["A楼","B楼","C楼","D楼","E楼","H楼"],hu=["A楼","B楼","C楼","D楼","E楼","H楼","110站"];function b0(r){return r==="building_admin"||r==="professional_engineer"?hu:r==="inventory_admin"||r==="purchase_applicant"?Cy:null}function Fy(r,o,l){let i=b0(r);return i?i.includes(o)?l===void 0?!0:Array.isArray(l)&&l.length>0&&l.length<=i.length&&l[0]===o&&new Set(l).size===l.length&&l.every(u=>i.includes(u)):!1:l===void 0&&o===null}var Dy=["guest","site_member","editor","admin","inventory_admin","building_admin","purchase_admin","purchase_applicant","duty_editor","supply_chain_admin","professional_admin","professional_engineer","construction_admin"],k0="/risk-inspection-dashboard/cross",Ay=[{path:"/nantong-base",label:"基地门户",group:"platform"},{path:"/operations-architecture",label:"业务架构",group:"platform"},{path:"/today-focus-checklist",label:"今日重点",group:"operations"},{path:"/today-operations-panorama",label:"今日航图",group:"operations"},{path:"/monthly-operations",label:"智舱月览",group:"operations"},{path:"/campus-operations-dashboard",label:"主变运行",group:"operations"},{path:"/monthly-schedule",label:"排班中心",group:"people"},{path:"/organization",label:"组织架构",group:"people"},{path:"/training-certification-management",label:"培训持证",group:"people"},{path:"/construction-management",label:"施工管理",group:"safety"},{path:"/risk-inspection-dashboard",label:"风险排查",group:"safety"},{path:k0,label:"交叉互查互纠",group:"safety"},{path:"/quality-assessment",label:"质量评估",group:"safety"},{path:"/monthly-alarm-overview",label:"月度告警总览",group:"safety"},{path:"https://www.sm.sjhl.online:8787/",label:"孪生图谱",group:"equipment"},{path:"/equipment-lifecycle-dashboard",label:"设备生命周期",group:"equipment"},{path:"/equipment-ledger-management",label:"设备台账管理",group:"equipment"},{path:"/threshold-management",label:"阈值管理",group:"equipment"},{path:"/equipment-patrol-dashboard",label:"设备轮巡",group:"equipment"},{path:"/purchase-inventory-management",label:"采购管理",group:"supply"},{path:"/inventory-management",label:"库存管理",group:"supply"},{path:"/operations-tools-management",label:"运维工具管理",group:"supply"},{path:"/contract-management",label:"合同管理",group:"supply"},{path:"/operations-kb",label:"运维知识库",group:"knowledge"},{path:"/file-publication",label:"文件发布",group:"knowledge"},{path:"/meeting-management",label:"议事航迹",group:"knowledge"},{path:"/system-monthly-report",label:"体系月报",group:"knowledge"},{path:"/ali-monthly-report",label:"月度报告",group:"knowledge"},{path:"/mbti-assessment",label:"性格测评",group:"people"}],au="/exhaust-valve-map",Kd=Ay.map(r=>r.path),cg=new Set([...Kd,au]);function Jd(r){return Array.isArray(r)&&r.length<=cg.size&&r.every(o=>typeof o=="string"&&cg.has(o))&&new Set(r).size===r.length}function By(r){return String(r||"/").split(/[?#]/,1)[0].toLowerCase().replace(/\/+$/,"")||"/"}var Ny="/purchase-inventory-management";function _y(r){return r==="/purchase-inventory-management/apply/new"}var Ry=new Set(["/operations-kb","/file-publication","/meeting-management","/system-monthly-report","/ali-monthly-report","/risk-inspection-dashboard","/quality-assessment","/monthly-alarm-overview","/equipment-lifecycle-dashboard","/equipment-ledger-management","/threshold-management","/equipment-patrol-dashboard","/exhaust-valve-map","/purchase-inventory-management","/inventory-management","/operations-tools-management","/contract-management"]),dg=new Set(["/monthly-schedule","/mbti-assessment","/monthly-schedule/apply/leave","/monthly-schedule/apply/overtime","/today-operations-panorama","/monthly-operations","/nantong-base","/system-monthly-report"]),jy="/monthly-schedule",y0=[jy,"/today-operations-panorama",k0],Oy="/construction-management",Qo="/contract-management",fg="/inventory-management",pg="/operations-tools-management";function w0(r,o){let l=By(o);if(l===au||l.startsWith(au+"/"))return!1;if(r==="site_member")return y0.some(d=>l===d||l.startsWith(`${d}/`))||w0("guest",o);if(r==="admin")return!0;if(r==="guest"&&l.startsWith("/monthly-schedule/")||r==="guest"&&["/today-operations-panorama","/monthly-operations","/operations-kb","/meeting-management","/system-monthly-report","/ali-monthly-report"].some(d=>l===d||l.startsWith(`${d}/`))||l==="/system-configuration"||l.startsWith("/system-configuration/"))return!1;if(r==="professional_admin"||r==="professional_engineer")return dg.has(l)||[...Ry].some(d=>l===d||l.startsWith(`${d}/`));if(l===Oy)return r!=="guest";let i=dg.has(l),u=l===Ny||_y(l);return r==="editor"?!(l===Qo||l.startsWith(`${Qo}/`)):r==="inventory_admin"?i||l===fg||l===pg:r==="building_admin"?i||l===fg||l===pg||l==="/equipment-ledger-management"||l==="/equipment-lifecycle-dashboard"||u||l==="/training-certification-management"||l==="/risk-inspection-dashboard"||l==="/quality-assessment"||l==="/monthly-alarm-overview":r==="purchase_admin"?i||u||l===Qo||l.startsWith(`${Qo}/`):r==="purchase_applicant"?i||u:r==="duty_editor"?i:r==="supply_chain_admin"?i||u||l===Qo||l.startsWith(`${Qo}/`):i}function x0(r,o){return r==="site_member"&&(o==null?void 0:o.site_member)===void 0?[...new Set([...x0("guest",o),...y0])]:r==="admin"?[...Kd]:((o==null?void 0:o[r])??Kd.filter(l=>w0(r,l))).filter(l=>l!==au)}var Ko=["read","export","refresh"],Mr=["read","create","update","delete","export","refresh"],lf=[{id:"knowledge",label:"运维知识库",page:"/operations-kb",scoped:!1,actions:Mr},{id:"file_publication",label:"文件发布",page:"/file-publication",scoped:!1,actions:["read","create","approve","export"]},{id:"file_publication_table",label:"文件发布 · 多维表记录",page:"/file-publication",scoped:!1,actions:["read","create","update","delete"]},{id:"meetings",label:"议事航迹",page:"/meeting-management",scoped:!1,actions:[...Mr,"notify"]},{id:"system_reports",label:"体系月报",page:"/system-monthly-report",scoped:!1,actions:[...Mr,"approve"]},{id:"monthly_reports",label:"月度报告",page:"/ali-monthly-report",scoped:!1,actions:[...Mr,"notify"]},{id:"risk",label:"风险排查",page:"/risk-inspection-dashboard",scoped:!0,actions:["read","update","export","refresh"]},{id:"quality",label:"质量评估",page:"/quality-assessment",scoped:!0,actions:["read","update","export","refresh"]},{id:"alarms",label:"月度告警",page:"/monthly-alarm-overview",scoped:!0,actions:Ko},{id:"equipment_ledger",label:"设备台账",page:"/equipment-ledger-management",scoped:!0,actions:[...Ko,"update"]},{id:"equipment_lifecycle",label:"设备全生命周期",page:"/equipment-lifecycle-dashboard",scoped:!0,actions:Ko},{id:"thresholds",label:"阈值管理",page:"/threshold-management",scoped:!0,actions:["read","create","update","export","refresh"]},{id:"patrol",label:"巡检管理",page:"/equipment-patrol-dashboard",scoped:!0,actions:Ko},{id:"exhaust_valves",label:"排气阀定位",page:"/exhaust-valve-map",scoped:!0,actions:Ko},{id:"purchase",label:"采购管理",page:"/purchase-inventory-management",scoped:!0,actions:[...Mr,"approve","order","receive","notify"]},{id:"inventory",label:"库存与出入库",page:"/inventory-management",scoped:!0,actions:[...Mr,"borrow","confirm","notify"]},{id:"stocktake",label:"库存盘点",page:"/inventory-management",scoped:!0,actions:[...Mr,"confirm"]},{id:"tools",label:"运维工具",page:"/operations-tools-management",scoped:!0,actions:Ko},{id:"contracts",label:"合同管理",page:"/contract-management",scoped:!0,actions:[...Mr,"confirm","notify"]},{id:"base_portal",label:"基地门户",page:"/nantong-base",scoped:!1,actions:["read"]},{id:"architecture",label:"业务架构",page:"/operations-architecture",scoped:!1,actions:["read"]},{id:"today_focus",label:"重点事项与日历",page:"/today-focus-checklist",scoped:!1,actions:Mr},{id:"today_operations",label:"今日航图",page:"/today-operations-panorama",scoped:!1,actions:["read","refresh","update"]},{id:"alarm_review",label:"告警人工核对",page:"/today-operations-panorama",scoped:!1,actions:["read","update","confirm"]},{id:"monthly_operations",label:"智舱月览",page:"/monthly-operations",scoped:!1,actions:["read","refresh","export"]},{id:"campus_operations",label:"主变运行",page:"/campus-operations-dashboard",scoped:!1,actions:["read","refresh"]},{id:"monthly_schedule",label:"排班总览",page:"/monthly-schedule",scoped:!1,actions:["read","refresh","notify"]},{id:"schedule_assignments",label:"排班与人员调整",page:"/monthly-schedule",scoped:!1,actions:["read","create","update","delete","refresh"]},{id:"personnel_schedule",label:"人员排班明细",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"non_duty_schedule",label:"非值班人员排班",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"schedule_diagnostics",label:"排班核查与修复",page:"/monthly-schedule",scoped:!1,actions:["read","update","refresh"]},{id:"leave_requests",label:"请休假申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"overtime_requests",label:"加班申请",page:"/monthly-schedule",scoped:!1,actions:["read","create"]},{id:"attendance",label:"考勤与工时",page:"/monthly-schedule",scoped:!1,actions:["read","export","refresh"]},{id:"personnel_time_insights",label:"人员工时与休假分析",page:"/monthly-schedule",scoped:!1,actions:["read"]},{id:"change_management",label:"变更与演练记录",page:"/monthly-schedule",scoped:!1,actions:Mr},{id:"change_requests",label:"变更申请",page:"/monthly-schedule",scoped:!1,actions:["create"]},{id:"change_documents",label:"变更记录附件",page:"/monthly-schedule",scoped:!1,actions:["read","export"]},{id:"exception_followup",label:"异常事项跟进",page:"/monthly-schedule",scoped:!1,actions:Mr},{id:"organization",label:"组织与人员资料",page:"/organization",scoped:!1,actions:["read","refresh"]},{id:"organization_profile",label:"组织人员详细档案",page:"/organization",scoped:!1,actions:["read"]},{id:"personnel_profile",label:"排班人员详细资料",page:"/monthly-schedule",scoped:!1,actions:["read","refresh"]},{id:"training",label:"培训管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh"]},{id:"certification",label:"持证管理",page:"/training-certification-management",scoped:!1,actions:["read","refresh","notify"]},{id:"construction",label:"施工项目与跟进",page:"/construction-management",scoped:!1,actions:[...Mr,"confirm"]},{id:"personality",label:"性格测评",page:"/mbti-assessment",scoped:!1,actions:["read","create"]},{id:"external_twin",label:"孪生图谱入口",page:"https://www.sm.sjhl.online:8787/",scoped:!1,actions:["read"]}];function xa(r){return lf.find(o=>o.id===r)}function Xd(r,o){return r===null||Array.isArray(r)&&r.length>0&&r.length<=o.length&&r.every(l=>typeof l=="string"&&o.includes(l))&&new Set(r).size===r.length}function mu(r){if(!Array.isArray(r)||r.length>100)return!1;let o=new Set;return r.every(l=>{if(!l||typeof l!="object"||Array.isArray(l)||Object.keys(l).sort().join(",")!=="actions,buildings,effect,id,module,specialties"||typeof l.id!="string"||!/^[A-Za-z0-9_-]{1,80}$/.test(l.id)||o.has(l.id)||!["allow","deny"].includes(l.effect))return!1;o.add(l.id);let i=lf.find(u=>u.id===l.module);return!!i&&Array.isArray(l.actions)&&l.actions.length>0&&l.actions.length<=i.actions.length&&l.actions.every(u=>typeof u=="string"&&i.actions.includes(u))&&new Set(l.actions).size===l.actions.length&&Xd(l.buildings,hu)&&Xd(l.specialties,ki)&&(i.scoped||l.buildings===null&&l.specialties===null)})}function Ea(r){let o=(Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[]).map(l=>typeof l=="string"?l.trim().replace(/^([abcdeh])楼$/i,(i,u)=>`${u.toUpperCase()}楼`).replace(/^(?:110kV变电站|110KV站|110站|110kV站)$/i,"110站"):"");return o.length&&o.every(l=>hu.includes(l))?[...new Set(o)]:[]}function Za(r){let o=C0(r),l=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[];return o.length&&o.length===l.length?o:[]}function rl(r,o){if(r.module!==o.module||!r.actions.includes(o.action))return!1;let l=Ea(o.building),i=Za(o.specialty);return(r.buildings===null||l.length>0&&l.every(u=>r.buildings.includes(u)))&&(r.specialties===null||i.length>0&&i.every(u=>r.specialties.includes(u)))}function sf(r,o){if(r.effect!=="deny"||r.module!==o.module||!r.actions.includes(o.action))return!1;let l=Ea(o.building),i=Za(o.specialty);return(r.buildings===null||!l.length||l.some(u=>r.buildings.includes(u)))&&(r.specialties===null||!i.length||i.some(u=>r.specialties.includes(u)))}function mi(r,o){if(r.role==="admin")return!0;if(o.module==="file_publication_table")return!1;if(o.module==="file_publication")return o.action!=="approve"&&["editor","professional_admin","professional_engineer"].includes(r.role);if(o.module==="organization_profile")return r.role==="editor";if(o.module==="personnel_time_insights")return!1;if(o.module==="personnel_profile")return["editor","duty_editor"].includes(r.role);if(o.module==="change_requests")return o.action==="create"&&r.role!=="site_member";if(o.module==="personality"&&o.action==="create")return r.role!=="site_member";if(o.module==="change_documents")return["editor","duty_editor"].includes(r.role);if(o.module==="change_management"&&o.action==="delete")return["editor","duty_editor"].includes(r.role);if(o.module==="personnel_schedule")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="non_duty_schedule")return r.role==="editor"||o.action==="read"&&r.role==="site_member";if(o.module==="schedule_diagnostics")return r.role==="editor";if(o.module==="attendance")return o.action==="read"?r.role!=="guest":!["guest","site_member","professional_admin","professional_engineer"].includes(r.role);if(o.module==="schedule_assignments"&&o.action==="read")return["editor","duty_editor","site_member"].includes(r.role);let l=xa(o.module);if(!l)return!1;if(["base_portal","architecture","today_focus","today_operations","alarm_review","monthly_operations","campus_operations","monthly_schedule","schedule_assignments","leave_requests","overtime_requests","attendance","change_management","exception_followup","organization","training","certification","construction","personality","external_twin"].includes(o.module))return o.action==="read"?x0(r.role).includes(l.page):o.action==="create"&&["leave_requests","overtime_requests"].includes(o.module)?!0:o.module==="construction"?r.role==="construction_admin"||r.role==="editor"&&o.action!=="delete":["editor","duty_editor"].includes(r.role)&&!["delete","approve"].includes(o.action);if(r.role==="professional_admin"||r.role==="professional_engineer"){if(!l.scoped)return!0;let u=Za(o.specialty);if(!u.length||!u.every(f=>{var h;return(h=r.specialties)==null?void 0:h.includes(f)}))return!1;if(r.role==="professional_admin")return!0;let d=Ea(o.building);return!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}let i=["purchase","inventory","stocktake","contracts","tools"].includes(o.module);if(r.role==="editor")return o.module!=="contracts"&&(o.module==="purchase"&&o.action==="delete"||!["delete","approve","order"].includes(o.action));if(["purchase_admin","supply_chain_admin"].includes(r.role))return i;if(["building_admin","inventory_admin","purchase_applicant"].includes(r.role)){if(r.role==="purchase_applicant"&&["approve","notify","refresh"].includes(o.action))return!1;let u=r.role==="building_admin"?["purchase","inventory","stocktake","tools","equipment_ledger","risk","quality","alarms"]:r.role==="inventory_admin"?["inventory","stocktake","tools"]:["purchase"],d=Ea(o.building);return u.includes(o.module)&&!!d.length&&d.every(f=>(r.buildings||[r.purchaseBuilding]).includes(f))}return!1}function zy(r,o){return uf(r,o,!1)}function Py(r){let o=structuredClone({role:r.role,purchaseBuilding:r.purchaseBuilding,buildings:r.buildings,specialties:r.specialties,personalRules:r.personalRules,effectiveAuthorization:r.effectiveAuthorization,permissionContext:r.permissionContext}),l=(o.personalRules===void 0||mu(o.personalRules))&&(!o.effectiveAuthorization||cf(o.effectiveAuthorization,o.role==="admin"));return i=>l?uf(o,i,!0):{allowed:!1,source:"none"}}function uf(r,o,l){let i=lf.find(v=>v.id===o.module);if(!i||!i.actions.includes(o.action)||!l&&r.personalRules!==void 0&&!mu(r.personalRules))return{allowed:!1,source:"none"};if(o.module==="inventory"&&o.action==="borrow"){let v=r.effectiveAuthorization;if(v&&!l&&!cf(v,r.role==="admin"))return{allowed:!1,source:"none"};let m=(v?[...v.overrides.rules,...v.baseline.rules,...(v.baseline.grantSnapshots||[]).flatMap(B=>[...B.baseline.rules,...B.overrides.rules,...(B.overrideLayers||[]).flatMap(I=>I.rules)])]:r.personalRules||[]).filter(B=>B.module==="inventory"&&B.actions.includes("borrow")),y=Ea(o.building),k=Za(o.specialty);if(m.length&&y.length&&k.length&&y.length*k.length>1){let B=y.flatMap(I=>k.map(x=>uf(r,{...o,building:I,specialty:x},!0)));return B.find(I=>!I.allowed)||B[0]}m.some(B=>rl(B,o)||sf(B,o))||(o={...o,action:"create"})}if(r.effectiveAuthorization)return Ty(r,o,l);let u=r.personalRules||[],d=u.filter(v=>rl(v,o)),f=Ea(o.building),h=Za(o.specialty);if(i.scoped&&u.some(v=>v.module===o.module&&v.actions.includes(o.action)&&(v.buildings!==null&&!f.length||v.specialties!==null&&!h.length)))return{allowed:!1,source:"none"};let b=i.scoped&&f.length&&h.length?f.flatMap(v=>h.map(m=>({...o,building:v,specialty:m}))):[o];return b.some(v=>u.some(m=>m.effect==="deny"&&rl(m,v)))?{allowed:!1,source:"deny"}:b.every(v=>mi(r,v)||u.some(m=>m.effect==="allow"&&rl(m,v)))?{allowed:!0,source:d.some(v=>v.effect==="allow")||!mi(r,o)?"allow":"role"}:{allowed:!1,source:"none"}}function Ty(r,o,l=!1){let i=r.effectiveAuthorization,u=xa(o.module);if(!l&&!cf(i,r.role==="admin"))return{allowed:!1,source:"none"};if(r.role==="admin")return{allowed:!0,source:"role"};let d=Ea(o.building),f=Za(o.specialty),h=i.baseline.grantSnapshots||[],b=(u.scoped&&d.length&&f.length?d.flatMap(v=>f.map(m=>({...o,building:v,specialty:m}))):[o]).map(v=>{let m=mg(i.overrides,v,r,i.baseline);if(m)return m;let y=[gg(i.baseline,r,v),...h.map(k=>{let B={...r,purchaseBuilding:k.scope.building,buildings:k.scope.buildings,specialties:k.scope.specialties};for(let I of[...k.overrideLayers||[]].reverse().concat([k.overrides])){let x=mg(I,v,B,k.baseline);if(x)return x}return gg(k.baseline,B,v)})];return y.find(k=>k.allowed)||y.find(k=>k.source==="deny")||{allowed:!1,source:"none"}});return b.some(v=>!v.allowed)?{allowed:!1,source:b.some(v=>v.source==="deny")?"deny":"none"}:{allowed:!0,source:b.some(v=>v.source==="allow")?"allow":"role"}}function hg(r,o){return!!r&&mu(r.rules)&&Jd(r.pages)&&(r.nativeRole===null||Dy.includes(r.nativeRole))&&(o||r.nativeRole!=="admin")}function Dd(r){return!!r&&mu(r.rules)&&Jd(r.allowPages)&&Jd(r.denyPages)}function cf(r,o=!1){if(!r||!["follow","independent"].includes(r.mode)||!hg(r.baseline,o)||!Dd(r.overrides))return!1;let l=r.baseline.grantSnapshots;return l===void 0||Array.isArray(l)&&l.length<=8&&l.every(i=>{var u;return!!i&&hg(i.baseline,o)&&!("grantSnapshots"in i.baseline)&&Dd(i.overrides)&&(i.overrideLayers===void 0||Array.isArray(i.overrideLayers)&&i.overrideLayers.length<=8&&i.overrideLayers.every(Dd))&&!!i.scope&&Fy(i.baseline.nativeRole||"guest",i.scope.building,i.scope.buildings)&&(i.scope.specialties===void 0||Xd(i.scope.specialties,ki))&&(!["professional_admin","professional_engineer"].includes(i.baseline.nativeRole||"")||!!((u=i.scope.specialties)!=null&&u.length))})}function E0(r,o,l){let i=xa(l.module);return l.module==="file_publication_table"?!1:["organization_profile","personnel_profile","personnel_time_insights","attendance","schedule_assignments","personnel_schedule","non_duty_schedule","schedule_diagnostics","change_documents"].includes(l.module)?r.nativeRole!==null&&mi({...o,role:r.nativeRole},l):!i.scoped||l.module==="exhaust_valves"?!0:r.nativeRole===null?!1:S0(r,o,l)}function S0(r,o,l){if(r.nativeRole===null||!xa(l.module).scoped)return!0;let i=o.buildings||(o.purchaseBuilding?[o.purchaseBuilding]:[]),u=Ea(l.building),d=Za(l.specialty);return(!b0(r.nativeRole)||u.length>0&&u.every(f=>i.includes(f)))&&(!["professional_admin","professional_engineer"].includes(r.nativeRole)||d.length>0&&d.every(f=>{var h;return(h=o.specialties)==null?void 0:h.includes(f)}))}function mg(r,o,l,i){let u=xa(o.module).page,d=r.rules.filter(f=>rl(f,o));if(r.denyPages.includes(u)||r.rules.some(f=>sf(f,o)))return{allowed:!1,source:"deny"};if(d.some(f=>f.effect==="allow"))return{allowed:!0,source:"allow"};if(o.action==="read"&&r.allowPages.includes(u)&&E0(i,l,o))return{allowed:!0,source:"allow"}}function gg(r,o,l){let i=r.rules.filter(d=>rl(d,l));if(r.rules.some(d=>sf(d,l)))return{allowed:!1,source:"deny"};if(i.some(d=>d.effect==="allow")&&S0(r,o,l))return{allowed:!0,source:"role"};if(["organization_profile","personnel_profile","personnel_time_insights"].includes(l.module)){let d=r.nativeRole!==null&&mi({...o,role:r.nativeRole},l);return{allowed:d,source:d?"role":"none"}}let u=l.action==="read"?r.pages.includes(xa(l.module).page)&&E0(r,o,l):r.nativeRole!==null&&mi({...o,role:r.nativeRole},l);return{allowed:u,source:u?"role":"none"}}function Ly(r,o){return Iy(Py(r),o)}function Iy(r,o){return xa(o.module)?xa(o.module).scoped?hu.some(l=>ki.some(i=>r({...o,building:l,specialty:i}).allowed)):r(o).allowed:!1}var ki=["电气","暖通","弱电","消防","EHS","土建"];function C0(r){let o=Array.isArray(r)?r:typeof r=="string"?r.split(/[、,，;；/]/u):[],l=i=>({安全:"EHS",安全与环境:"EHS",供配电:"电气"})[i]||i;return ki.filter(i=>o.some(u=>typeof u=="string"&&l(u.trim().toUpperCase())===i))}function My(r,o,l){if(o==="all")return!0;let i=!(r!=null&&r.trim());if(o==="unassigned")return i;let u=C0(r);return o==="own"?i||u.some(d=>l.includes(d)):u.some(d=>d===o)}function hi(r){return r&&JSON.stringify([r.scope||"sample",r.month,r.building,r.seed,r.createdAt])}function ou(r,o){var u,d;if(!((u=o==null?void 0:o.photos)!=null&&u.length)||o.inventory.recordId!==r.inventory.recordId||o.inventory.building!==r.inventory.building||o.inventory.specialty!==r.inventory.specialty)return r;let l=new Set((d=r.photos)==null?void 0:d.map(f=>f.id)),i=o.photos.filter(f=>!l.has(f.id));return i.length?{...r,photos:[...r.photos||[],...i]}:r}function vg(r,o){if(!r||!o||hi(r)!==hi(o))return r;let l=new Map(o.lines.map(d=>[d.inventory.recordId,d])),i=o.version>r.version&&o.lines.length===r.lines.length&&r.lines.every(d=>{let f=l.get(d.inventory.recordId);return f&&f.inventory.building===d.inventory.building&&f.inventory.specialty===d.inventory.specialty}),u=r.lines.map(d=>{let f=l.get(d.inventory.recordId);return f&&i&&f.version>=d.version?ou(f,d):ou(d,f)});return{...i?o:r,browseLines:r.browseLines,browseStatus:r.browseStatus,lines:u}}function $y(r,o,l){let i=new Set(l.map(d=>d.recordId)),u=new Set(r.filter(d=>d.status==="confirmed").map(d=>d.inventory.recordId));return o.filter(d=>u.has(d)&&!i.has(d))}var df=()=>new Date(Date.now()+8*36e5).toISOString().slice(0,7);function Uy(r){let o=new Map;for(let l of r){let i=o.get(l.error)||[];i.push(l.building),o.set(l.error,i)}return[...o].map(([l,i])=>`${i.join("、")}：${l}`).join("；")}function bg(r,o){let[l,i]=r.split("-").map(Number);return new Date(Date.UTC(l,i-1+o,1)).toISOString().slice(0,7)}function F0(r,o=df()){return r&&/^20\d{2}-(0[1-9]|1[0-2])$/.test(r)&&r<=o?r:o}function qy(r){return Sy(r)}var Hy=new Intl.Collator("zh-CN",{numeric:!0});function Vy(r){let o=new Map;for(let i of r){let u=qy(i.inventory.location),d=o.get(u)||[];d.push(i),o.set(u,d)}let l=Hy.compare;return[...o].sort(([i],[u])=>l(i,u)).map(([i,u])=>({name:i,total:u.length,confirmed:u.filter(d=>d.status==="confirmed").length,lines:u.sort((d,f)=>l(d.inventory.location,f.inventory.location)||l(d.inventory.sku,f.inventory.sku)||l(d.inventory.recordId,f.inventory.recordId))}))}function Wy(r,o,l){let i=0,u=(o-1)*l,d=u+l;return r.flatMap(f=>{let h=Math.max(0,u-i),b=Math.min(f.lines.length,d-i);return i+=f.lines.length,b>h?[{...f,lines:f.lines.slice(h,b)}]:[]})}function D0(r,o){var l,i,u,d;return o.quantity.trim()!==(r.actualQuantity===null?"":String(r.actualQuantity))||((l=o.person)==null?void 0:l.recordId)!==((i=r.confirmer)==null?void 0:i.recordId)||((u=o.person)==null?void 0:u.openId)!==((d=r.confirmer)==null?void 0:d.openId)||o.note!==r.note}function Yd(r,o){return o.quantityUnit===void 0?!!r.quantityReviewRequired:o.quantityUnit!==r.inventory.unit}function Qy(r,o){return r.lines.filter(l=>l.status==="draft").map(l=>{let i=o.get(`review:${r.month}:${r.building}:${l.inventory.recordId}`);if(i&&!Yd(l,i)&&i.baseVersion!==void 0&&i.baseVersion!==l.version)throw new Error(`${l.inventory.name}：草稿版本已变化，请先核对该条记录`);let u=i&&!Yd(l,i)?A0(i.quantity)??l.actualQuantity:l.actualQuantity,d=(i==null?void 0:i.note)??l.note;if(u!==null&&Math.abs(u-l.inventory.quantity)>1e-6&&!d.trim())throw new Error(`${l.inventory.name}：请填写差异说明`);return{recordId:l.inventory.recordId,expectedVersion:l.version,expectedBookQuantity:l.inventory.quantity,actualQuantity:u,confirmer:i?i.person:l.confirmer,note:d}})}function A0(r){if(!r.trim())return null;if(!/^\d+(\.\d{1,3})?$/.test(r.trim())||Number(r)>1e12)throw new Error("实际数量须为非负数，最多三位小数");return Number(r)}function B0(r){return r.actualQuantity!==null&&Math.abs(r.actualQuantity-r.inventory.quantity)>1e-6}function Ky(r,o,l){let i=l.normalize("NFKC").toLowerCase().trim().split(/\s+/).filter(Boolean);return r.filter(u=>{var h,b;if(o==="pending"&&u.status!=="draft"||o==="confirmed"&&u.status!=="confirmed")return!1;if(["surplus","shortage","matched"].includes(o)){if(u.status!=="confirmed"||u.actualQuantity===null)return!1;let v=u.actualQuantity-u.inventory.quantity;if(o==="surplus"&&v<=1e-6||o==="shortage"&&v>=-1e-6||o==="matched"&&Math.abs(v)>1e-6)return!1}if(o==="difference"&&!B0(u))return!1;if(!i.length)return!0;let d=u.inventory,f=[d.name,d.sku,d.location,d.specification,d.brand,d.specialty,(h=u.confirmer)==null?void 0:h.name,(b=u.confirmer)==null?void 0:b.employeeNo].join(" ").normalize("NFKC").toLowerCase();return i.every(v=>f.includes(v))})}function Br(r){var u,d,f,h,b;let o=r||{},l=(d=(u=o.response)==null?void 0:u.data)==null?void 0:d.message;if(typeof l=="string")return l;if(Array.isArray(l))return l.join("；");let i=(h=(f=o.response)==null?void 0:f.data)==null?void 0:h.detail;return typeof i=="string"&&i!=="Bad Request"?i:((b=o.response)==null?void 0:b.status)===400?"盘点请求格式未被接收，请刷新清单后重试":["ECONNABORTED","ETIMEDOUT"].includes(o.code||"")||o.name==="TimeoutError"?"请求超时，保存结果待确认，请保留草稿并重试":o.message||"未能确认保存结果，请保留草稿并重试"}var Jy=sn(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.portal"),i=Symbol.for("react.fragment"),u=Symbol.for("react.strict_mode"),d=Symbol.for("react.profiler"),f=Symbol.for("react.consumer"),h=Symbol.for("react.context"),b=Symbol.for("react.forward_ref"),v=Symbol.for("react.suspense"),m=Symbol.for("react.memo"),y=Symbol.for("react.lazy"),k=Symbol.for("react.activity"),B=Symbol.iterator;function I(E){return E===null||typeof E!="object"?null:(E=B&&E[B]||E["@@iterator"],typeof E=="function"?E:null)}var x={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},Q=Object.assign,D={};function j(E,P,H){this.props=E,this.context=P,this.refs=D,this.updater=H||x}j.prototype.isReactComponent={},j.prototype.setState=function(E,P){if(typeof E!="object"&&typeof E!="function"&&E!=null)throw Error("takes an object of state variables to update or a function which returns an object of state variables.");this.updater.enqueueSetState(this,E,P,"setState")},j.prototype.forceUpdate=function(E){this.updater.enqueueForceUpdate(this,E,"forceUpdate")};function L(){}L.prototype=j.prototype;function V(E,P,H){this.props=E,this.context=P,this.refs=D,this.updater=H||x}var F=V.prototype=new L;F.constructor=V,Q(F,j.prototype),F.isPureReactComponent=!0;var oe=Array.isArray;function ne(){}var J={H:null,A:null,T:null,S:null},we=Object.prototype.hasOwnProperty;function se(E,P,H){var ee=H.ref;return{$$typeof:o,type:E,key:P,ref:ee!==void 0?ee:null,props:H}}function pe(E,P){return se(E.type,P,E.props)}function De(E){return typeof E=="object"&&E!==null&&E.$$typeof===o}function Y(E){var P={"=":"=0",":":"=2"};return"$"+E.replace(/[=:]/g,function(H){return P[H]})}var ue=/\/+/g;function Ce(E,P){return typeof E=="object"&&E!==null&&E.key!=null?Y(""+E.key):P.toString(36)}function U(E){switch(E.status){case"fulfilled":return E.value;case"rejected":throw E.reason;default:switch(typeof E.status=="string"?E.then(ne,ne):(E.status="pending",E.then(function(P){E.status==="pending"&&(E.status="fulfilled",E.value=P)},function(P){E.status==="pending"&&(E.status="rejected",E.reason=P)})),E.status){case"fulfilled":return E.value;case"rejected":throw E.reason}}throw E}function q(E,P,H,ee,re){var Z=typeof E;(Z==="undefined"||Z==="boolean")&&(E=null);var xe=!1;if(E===null)xe=!0;else switch(Z){case"bigint":case"string":case"number":xe=!0;break;case"object":switch(E.$$typeof){case o:case l:xe=!0;break;case y:return xe=E._init,q(xe(E._payload),P,H,ee,re)}}if(xe)return re=re(E),xe=ee===""?"."+Ce(E,0):ee,oe(re)?(H="",xe!=null&&(H=xe.replace(ue,"$&/")+"/"),q(re,P,H,"",function(Ae){return Ae})):re!=null&&(De(re)&&(re=pe(re,H+(re.key==null||E&&E.key===re.key?"":(""+re.key).replace(ue,"$&/")+"/")+xe)),P.push(re)),1;xe=0;var We=ee===""?".":ee+":";if(oe(E))for(var Me=0;Me<E.length;Me++)ee=E[Me],Z=We+Ce(ee,Me),xe+=q(ee,P,H,Z,re);else if(Me=I(E),typeof Me=="function")for(E=Me.call(E),Me=0;!(ee=E.next()).done;)ee=ee.value,Z=We+Ce(ee,Me++),xe+=q(ee,P,H,Z,re);else if(Z==="object"){if(typeof E.then=="function")return q(U(E),P,H,ee,re);throw P=String(E),Error("Objects are not valid as a React child (found: "+(P==="[object Object]"?"object with keys {"+Object.keys(E).join(", ")+"}":P)+"). If you meant to render a collection of children, use an array instead.")}return xe}function z(E,P,H){if(E==null)return E;var ee=[],re=0;return q(E,ee,"","",function(Z){return P.call(H,Z,re++)}),ee}function ke(E){if(E._status===-1){var P=E._result;P=P(),P.then(function(H){(E._status===0||E._status===-1)&&(E._status=1,E._result=H)},function(H){(E._status===0||E._status===-1)&&(E._status=2,E._result=H)}),E._status===-1&&(E._status=0,E._result=P)}if(E._status===1)return E._result.default;throw E._result}var Se=typeof reportError=="function"?reportError:function(E){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var P=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof E=="object"&&E!==null&&typeof E.message=="string"?String(E.message):String(E),error:E});if(!window.dispatchEvent(P))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",E);return}console.error(E)},X={map:z,forEach:function(E,P,H){z(E,function(){P.apply(this,arguments)},H)},count:function(E){var P=0;return z(E,function(){P++}),P},toArray:function(E){return z(E,function(P){return P})||[]},only:function(E){if(!De(E))throw Error("React.Children.only expected to receive a single React element child.");return E}};r.Activity=k,r.Children=X,r.Component=j,r.Fragment=i,r.Profiler=d,r.PureComponent=V,r.StrictMode=u,r.Suspense=v,r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=J,r.__COMPILER_RUNTIME={__proto__:null,c:function(E){return J.H.useMemoCache(E)}},r.cache=function(E){return function(){return E.apply(null,arguments)}},r.cacheSignal=function(){return null},r.cloneElement=function(E,P,H){if(E==null)throw Error("The argument must be a React element, but you passed "+E+".");var ee=Q({},E.props),re=E.key;if(P!=null)for(Z in P.key!==void 0&&(re=""+P.key),P)!we.call(P,Z)||Z==="key"||Z==="__self"||Z==="__source"||Z==="ref"&&P.ref===void 0||(ee[Z]=P[Z]);var Z=arguments.length-2;if(Z===1)ee.children=H;else if(1<Z){for(var xe=Array(Z),We=0;We<Z;We++)xe[We]=arguments[We+2];ee.children=xe}return se(E.type,re,ee)},r.createContext=function(E){return E={$$typeof:h,_currentValue:E,_currentValue2:E,_threadCount:0,Provider:null,Consumer:null},E.Provider=E,E.Consumer={$$typeof:f,_context:E},E},r.createElement=function(E,P,H){var ee,re={},Z=null;if(P!=null)for(ee in P.key!==void 0&&(Z=""+P.key),P)we.call(P,ee)&&ee!=="key"&&ee!=="__self"&&ee!=="__source"&&(re[ee]=P[ee]);var xe=arguments.length-2;if(xe===1)re.children=H;else if(1<xe){for(var We=Array(xe),Me=0;Me<xe;Me++)We[Me]=arguments[Me+2];re.children=We}if(E&&E.defaultProps)for(ee in xe=E.defaultProps,xe)re[ee]===void 0&&(re[ee]=xe[ee]);return se(E,Z,re)},r.createRef=function(){return{current:null}},r.forwardRef=function(E){return{$$typeof:b,render:E}},r.isValidElement=De,r.lazy=function(E){return{$$typeof:y,_payload:{_status:-1,_result:E},_init:ke}},r.memo=function(E,P){return{$$typeof:m,type:E,compare:P===void 0?null:P}},r.startTransition=function(E){var P=J.T,H={};J.T=H;try{var ee=E(),re=J.S;re!==null&&re(H,ee),typeof ee=="object"&&ee!==null&&typeof ee.then=="function"&&ee.then(ne,Se)}catch(Z){Se(Z)}finally{P!==null&&H.types!==null&&(P.types=H.types),J.T=P}},r.unstable_useCacheRefresh=function(){return J.H.useCacheRefresh()},r.use=function(E){return J.H.use(E)},r.useActionState=function(E,P,H){return J.H.useActionState(E,P,H)},r.useCallback=function(E,P){return J.H.useCallback(E,P)},r.useContext=function(E){return J.H.useContext(E)},r.useDebugValue=function(){},r.useDeferredValue=function(E,P){return J.H.useDeferredValue(E,P)},r.useEffect=function(E,P){return J.H.useEffect(E,P)},r.useEffectEvent=function(E){return J.H.useEffectEvent(E)},r.useId=function(){return J.H.useId()},r.useImperativeHandle=function(E,P,H){return J.H.useImperativeHandle(E,P,H)},r.useInsertionEffect=function(E,P){return J.H.useInsertionEffect(E,P)},r.useLayoutEffect=function(E,P){return J.H.useLayoutEffect(E,P)},r.useMemo=function(E,P){return J.H.useMemo(E,P)},r.useOptimistic=function(E,P){return J.H.useOptimistic(E,P)},r.useReducer=function(E,P,H){return J.H.useReducer(E,P,H)},r.useRef=function(E){return J.H.useRef(E)},r.useState=function(E){return J.H.useState(E)},r.useSyncExternalStore=function(E,P,H){return J.H.useSyncExternalStore(E,P,H)},r.useTransition=function(){return J.H.useTransition()},r.version="19.2.4"}),Re=sn((r,o)=>{o.exports=Jy()}),Xy=sn(r=>{function o(U,q){var z=U.length;U.push(q);e:for(;0<z;){var ke=z-1>>>1,Se=U[ke];if(0<u(Se,q))U[ke]=q,U[z]=Se,z=ke;else break e}}function l(U){return U.length===0?null:U[0]}function i(U){if(U.length===0)return null;var q=U[0],z=U.pop();if(z!==q){U[0]=z;e:for(var ke=0,Se=U.length,X=Se>>>1;ke<X;){var E=2*(ke+1)-1,P=U[E],H=E+1,ee=U[H];if(0>u(P,z))H<Se&&0>u(ee,P)?(U[ke]=ee,U[H]=z,ke=H):(U[ke]=P,U[E]=z,ke=E);else if(H<Se&&0>u(ee,z))U[ke]=ee,U[H]=z,ke=H;else break e}}return q}function u(U,q){var z=U.sortIndex-q.sortIndex;return z!==0?z:U.id-q.id}r.unstable_now=void 0,typeof performance=="object"&&typeof performance.now=="function"?(d=performance,r.unstable_now=function(){return d.now()}):(f=Date,h=f.now(),r.unstable_now=function(){return f.now()-h});var d,f,h,b=[],v=[],m=1,y=null,k=3,B=!1,I=!1,x=!1,Q=!1,D=typeof setTimeout=="function"?setTimeout:null,j=typeof clearTimeout=="function"?clearTimeout:null,L=typeof setImmediate<"u"?setImmediate:null;function V(U){for(var q=l(v);q!==null;){if(q.callback===null)i(v);else if(q.startTime<=U)i(v),q.sortIndex=q.expirationTime,o(b,q);else break;q=l(v)}}function F(U){if(x=!1,V(U),!I)if(l(b)!==null)I=!0,oe||(oe=!0,De());else{var q=l(v);q!==null&&Ce(F,q.startTime-U)}}var oe=!1,ne=-1,J=5,we=-1;function se(){return Q?!0:!(r.unstable_now()-we<J)}function pe(){if(Q=!1,oe){var U=r.unstable_now();we=U;var q=!0;try{e:{I=!1,x&&(x=!1,j(ne),ne=-1),B=!0;var z=k;try{t:{for(V(U),y=l(b);y!==null&&!(y.expirationTime>U&&se());){var ke=y.callback;if(typeof ke=="function"){y.callback=null,k=y.priorityLevel;var Se=ke(y.expirationTime<=U);if(U=r.unstable_now(),typeof Se=="function"){y.callback=Se,V(U),q=!0;break t}y===l(b)&&i(b),V(U)}else i(b);y=l(b)}if(y!==null)q=!0;else{var X=l(v);X!==null&&Ce(F,X.startTime-U),q=!1}}break e}finally{y=null,k=z,B=!1}q=void 0}}finally{q?De():oe=!1}}}var De;typeof L=="function"?De=function(){L(pe)}:typeof MessageChannel<"u"?(Y=new MessageChannel,ue=Y.port2,Y.port1.onmessage=pe,De=function(){ue.postMessage(null)}):De=function(){D(pe,0)};var Y,ue;function Ce(U,q){ne=D(function(){U(r.unstable_now())},q)}r.unstable_IdlePriority=5,r.unstable_ImmediatePriority=1,r.unstable_LowPriority=4,r.unstable_NormalPriority=3,r.unstable_Profiling=null,r.unstable_UserBlockingPriority=2,r.unstable_cancelCallback=function(U){U.callback=null},r.unstable_forceFrameRate=function(U){0>U||125<U?console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported"):J=0<U?Math.floor(1e3/U):5},r.unstable_getCurrentPriorityLevel=function(){return k},r.unstable_next=function(U){switch(k){case 1:case 2:case 3:var q=3;break;default:q=k}var z=k;k=q;try{return U()}finally{k=z}},r.unstable_requestPaint=function(){Q=!0},r.unstable_runWithPriority=function(U,q){switch(U){case 1:case 2:case 3:case 4:case 5:break;default:U=3}var z=k;k=U;try{return q()}finally{k=z}},r.unstable_scheduleCallback=function(U,q,z){var ke=r.unstable_now();switch(typeof z=="object"&&z!==null?(z=z.delay,z=typeof z=="number"&&0<z?ke+z:ke):z=ke,U){case 1:var Se=-1;break;case 2:Se=250;break;case 5:Se=1073741823;break;case 4:Se=1e4;break;default:Se=5e3}return Se=z+Se,U={id:m++,callback:q,priorityLevel:U,startTime:z,expirationTime:Se,sortIndex:-1},z>ke?(U.sortIndex=z,o(v,U),l(b)===null&&U===l(v)&&(x?(j(ne),ne=-1):x=!0,Ce(F,z-ke))):(U.sortIndex=Se,o(b,U),I||B||(I=!0,oe||(oe=!0,De()))),U},r.unstable_shouldYield=se,r.unstable_wrapCallback=function(U){var q=k;return function(){var z=k;k=q;try{return U.apply(this,arguments)}finally{k=z}}}}),Yy=sn((r,o)=>{o.exports=Xy()}),Gy=sn(r=>{var o=Re();function l(v){var m="https://react.dev/errors/"+v;if(1<arguments.length){m+="?args[]="+encodeURIComponent(arguments[1]);for(var y=2;y<arguments.length;y++)m+="&args[]="+encodeURIComponent(arguments[y])}return"Minified React error #"+v+"; visit "+m+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function i(){}var u={d:{f:i,r:function(){throw Error(l(522))},D:i,C:i,L:i,m:i,X:i,S:i,M:i},p:0,findDOMNode:null},d=Symbol.for("react.portal");function f(v,m,y){var k=3<arguments.length&&arguments[3]!==void 0?arguments[3]:null;return{$$typeof:d,key:k==null?null:""+k,children:v,containerInfo:m,implementation:y}}var h=o.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;function b(v,m){if(v==="font")return"";if(typeof m=="string")return m==="use-credentials"?m:""}r.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=u,r.createPortal=function(v,m){var y=2<arguments.length&&arguments[2]!==void 0?arguments[2]:null;if(!m||m.nodeType!==1&&m.nodeType!==9&&m.nodeType!==11)throw Error(l(299));return f(v,m,null,y)},r.flushSync=function(v){var m=h.T,y=u.p;try{if(h.T=null,u.p=2,v)return v()}finally{h.T=m,u.p=y,u.d.f()}},r.preconnect=function(v,m){typeof v=="string"&&(m?(m=m.crossOrigin,m=typeof m=="string"?m==="use-credentials"?m:"":void 0):m=null,u.d.C(v,m))},r.prefetchDNS=function(v){typeof v=="string"&&u.d.D(v)},r.preinit=function(v,m){if(typeof v=="string"&&m&&typeof m.as=="string"){var y=m.as,k=b(y,m.crossOrigin),B=typeof m.integrity=="string"?m.integrity:void 0,I=typeof m.fetchPriority=="string"?m.fetchPriority:void 0;y==="style"?u.d.S(v,typeof m.precedence=="string"?m.precedence:void 0,{crossOrigin:k,integrity:B,fetchPriority:I}):y==="script"&&u.d.X(v,{crossOrigin:k,integrity:B,fetchPriority:I,nonce:typeof m.nonce=="string"?m.nonce:void 0})}},r.preinitModule=function(v,m){if(typeof v=="string")if(typeof m=="object"&&m!==null){if(m.as==null||m.as==="script"){var y=b(m.as,m.crossOrigin);u.d.M(v,{crossOrigin:y,integrity:typeof m.integrity=="string"?m.integrity:void 0,nonce:typeof m.nonce=="string"?m.nonce:void 0})}}else m==null&&u.d.M(v)},r.preload=function(v,m){if(typeof v=="string"&&typeof m=="object"&&m!==null&&typeof m.as=="string"){var y=m.as,k=b(y,m.crossOrigin);u.d.L(v,y,{crossOrigin:k,integrity:typeof m.integrity=="string"?m.integrity:void 0,nonce:typeof m.nonce=="string"?m.nonce:void 0,type:typeof m.type=="string"?m.type:void 0,fetchPriority:typeof m.fetchPriority=="string"?m.fetchPriority:void 0,referrerPolicy:typeof m.referrerPolicy=="string"?m.referrerPolicy:void 0,imageSrcSet:typeof m.imageSrcSet=="string"?m.imageSrcSet:void 0,imageSizes:typeof m.imageSizes=="string"?m.imageSizes:void 0,media:typeof m.media=="string"?m.media:void 0})}},r.preloadModule=function(v,m){if(typeof v=="string")if(m){var y=b(m.as,m.crossOrigin);u.d.m(v,{as:typeof m.as=="string"&&m.as!=="script"?m.as:void 0,crossOrigin:y,integrity:typeof m.integrity=="string"?m.integrity:void 0})}else u.d.m(v)},r.requestFormReset=function(v){u.d.r(v)},r.unstable_batchedUpdates=function(v,m){return v(m)},r.useFormState=function(v,m,y){return h.H.useFormState(v,m,y)},r.useFormStatus=function(){return h.H.useHostTransitionStatus()},r.version="19.2.4"}),gu=sn((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Gy()}),Zy=sn(r=>{var o=Yy(),l=Re(),i=gu();function u(e){var t="https://react.dev/errors/"+e;if(1<arguments.length){t+="?args[]="+encodeURIComponent(arguments[1]);for(var n=2;n<arguments.length;n++)t+="&args[]="+encodeURIComponent(arguments[n])}return"Minified React error #"+e+"; visit "+t+" for the full message or use the non-minified dev environment for full errors and additional helpful warnings."}function d(e){return!(!e||e.nodeType!==1&&e.nodeType!==9&&e.nodeType!==11)}function f(e){var t=e,n=e;if(e.alternate)for(;t.return;)t=t.return;else{e=t;do t=e,(t.flags&4098)!==0&&(n=t.return),e=t.return;while(e)}return t.tag===3?n:null}function h(e){if(e.tag===13){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function b(e){if(e.tag===31){var t=e.memoizedState;if(t===null&&(e=e.alternate,e!==null&&(t=e.memoizedState)),t!==null)return t.dehydrated}return null}function v(e){if(f(e)!==e)throw Error(u(188))}function m(e){var t=e.alternate;if(!t){if(t=f(e),t===null)throw Error(u(188));return t!==e?null:e}for(var n=e,a=t;;){var s=n.return;if(s===null)break;var c=s.alternate;if(c===null){if(a=s.return,a!==null){n=a;continue}break}if(s.child===c.child){for(c=s.child;c;){if(c===n)return v(s),e;if(c===a)return v(s),t;c=c.sibling}throw Error(u(188))}if(n.return!==a.return)n=s,a=c;else{for(var p=!1,g=s.child;g;){if(g===n){p=!0,n=s,a=c;break}if(g===a){p=!0,a=s,n=c;break}g=g.sibling}if(!p){for(g=c.child;g;){if(g===n){p=!0,n=c,a=s;break}if(g===a){p=!0,a=c,n=s;break}g=g.sibling}if(!p)throw Error(u(189))}}if(n.alternate!==a)throw Error(u(190))}if(n.tag!==3)throw Error(u(188));return n.stateNode.current===n?e:t}function y(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e;for(e=e.child;e!==null;){if(t=y(e),t!==null)return t;e=e.sibling}return null}var k=Object.assign,B=Symbol.for("react.element"),I=Symbol.for("react.transitional.element"),x=Symbol.for("react.portal"),Q=Symbol.for("react.fragment"),D=Symbol.for("react.strict_mode"),j=Symbol.for("react.profiler"),L=Symbol.for("react.consumer"),V=Symbol.for("react.context"),F=Symbol.for("react.forward_ref"),oe=Symbol.for("react.suspense"),ne=Symbol.for("react.suspense_list"),J=Symbol.for("react.memo"),we=Symbol.for("react.lazy"),se=Symbol.for("react.activity"),pe=Symbol.for("react.memo_cache_sentinel"),De=Symbol.iterator;function Y(e){return e===null||typeof e!="object"?null:(e=De&&e[De]||e["@@iterator"],typeof e=="function"?e:null)}var ue=Symbol.for("react.client.reference");function Ce(e){if(e==null)return null;if(typeof e=="function")return e.$$typeof===ue?null:e.displayName||e.name||null;if(typeof e=="string")return e;switch(e){case Q:return"Fragment";case j:return"Profiler";case D:return"StrictMode";case oe:return"Suspense";case ne:return"SuspenseList";case se:return"Activity"}if(typeof e=="object")switch(e.$$typeof){case x:return"Portal";case V:return e.displayName||"Context";case L:return(e._context.displayName||"Context")+".Consumer";case F:var t=e.render;return e=e.displayName,e||(e=t.displayName||t.name||"",e=e!==""?"ForwardRef("+e+")":"ForwardRef"),e;case J:return t=e.displayName||null,t!==null?t:Ce(e.type)||"Memo";case we:t=e._payload,e=e._init;try{return Ce(e(t))}catch{}}return null}var U=Array.isArray,q=l.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,z=i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE,ke={pending:!1,data:null,method:null,action:null},Se=[],X=-1;function E(e){return{current:e}}function P(e){0>X||(e.current=Se[X],Se[X]=null,X--)}function H(e,t){X++,Se[X]=e.current,e.current=t}var ee=E(null),re=E(null),Z=E(null),xe=E(null);function We(e,t){switch(H(Z,t),H(re,e),H(ee,null),t.nodeType){case 9:case 11:e=(e=t.documentElement)&&(e=e.namespaceURI)?jm(e):0;break;default:if(e=t.tagName,t=t.namespaceURI)t=jm(t),e=Om(t,e);else switch(e){case"svg":e=1;break;case"math":e=2;break;default:e=0}}P(ee),H(ee,e)}function Me(){P(ee),P(re),P(Z)}function Ae(e){e.memoizedState!==null&&H(xe,e);var t=ee.current,n=Om(t,e.type);t!==n&&(H(re,e),H(ee,n))}function Be(e){re.current===e&&(P(ee),P(re)),xe.current===e&&(P(xe),ai._currentValue=ke)}var bt,pt;function Qe(e){if(bt===void 0)try{throw Error()}catch(n){var t=n.stack.trim().match(/\n( *(at )?)/);bt=t&&t[1]||"",pt=-1<n.stack.indexOf(`
    at`)?" (<anonymous>)":-1<n.stack.indexOf("@")?"@unknown:0:0":""}return`
`+bt+e+pt}var te=!1;function Ke(e,t){if(!e||te)return"";te=!0;var n=Error.prepareStackTrace;Error.prepareStackTrace=void 0;try{var a={DetermineComponentFrameRoot:function(){try{if(t){var W=function(){throw Error()};if(Object.defineProperty(W.prototype,"props",{set:function(){throw Error()}}),typeof Reflect=="object"&&Reflect.construct){try{Reflect.construct(W,[])}catch(T){var O=T}Reflect.construct(e,[],W)}else{try{W.call()}catch(T){O=T}e.call(W.prototype)}}else{try{throw Error()}catch(T){O=T}(W=e())&&typeof W.catch=="function"&&W.catch(function(){})}}catch(T){if(T&&O&&typeof T.stack=="string")return[T.stack,O.stack]}return[null,null]}};a.DetermineComponentFrameRoot.displayName="DetermineComponentFrameRoot";var s=Object.getOwnPropertyDescriptor(a.DetermineComponentFrameRoot,"name");s&&s.configurable&&Object.defineProperty(a.DetermineComponentFrameRoot,"name",{value:"DetermineComponentFrameRoot"});var c=a.DetermineComponentFrameRoot(),p=c[0],g=c[1];if(p&&g){var w=p.split(`
`),R=g.split(`
`);for(s=a=0;a<w.length&&!w[a].includes("DetermineComponentFrameRoot");)a++;for(;s<R.length&&!R[s].includes("DetermineComponentFrameRoot");)s++;if(a===w.length||s===R.length)for(a=w.length-1,s=R.length-1;1<=a&&0<=s&&w[a]!==R[s];)s--;for(;1<=a&&0<=s;a--,s--)if(w[a]!==R[s]){if(a!==1||s!==1)do if(a--,s--,0>s||w[a]!==R[s]){var M=`
`+w[a].replace(" at new "," at ");return e.displayName&&M.includes("<anonymous>")&&(M=M.replace("<anonymous>",e.displayName)),M}while(1<=a&&0<=s);break}}}finally{te=!1,Error.prepareStackTrace=n}return(n=e?e.displayName||e.name:"")?Qe(n):""}function ot(e,t){switch(e.tag){case 26:case 27:case 5:return Qe(e.type);case 16:return Qe("Lazy");case 13:return e.child!==t&&t!==null?Qe("Suspense Fallback"):Qe("Suspense");case 19:return Qe("SuspenseList");case 0:case 15:return Ke(e.type,!1);case 11:return Ke(e.type.render,!1);case 1:return Ke(e.type,!0);case 31:return Qe("Activity");default:return""}}function Oe(e){try{var t="",n=null;do t+=ot(e,n),n=e,e=e.return;while(e);return t}catch(a){return`
Error generating stack: `+a.message+`
`+a.stack}}var Pt=Object.prototype.hasOwnProperty,ze=o.unstable_scheduleCallback,ht=o.unstable_cancelCallback,qr=o.unstable_shouldYield,lt=o.unstable_requestPaint,Bt=o.unstable_now,ml=o.unstable_getCurrentPriorityLevel,Si=o.unstable_ImmediatePriority,lo=o.unstable_UserBlockingPriority,en=o.unstable_NormalPriority,Ci=o.unstable_LowPriority,Sa=o.unstable_IdlePriority,Ca=o.log,Fi=o.unstable_setDisableYieldValue,Mn=null,Yt=null;function yr(e){if(typeof Ca=="function"&&Fi(e),Yt&&typeof Yt.setStrictMode=="function")try{Yt.setStrictMode(Mn,e)}catch{}}var Gt=Math.clz32?Math.clz32:io,gl=Math.log,vl=Math.LN2;function io(e){return e>>>=0,e===0?32:31-(gl(e)/vl|0)|0}var Fa=256,un=262144,$n=4194304;function Rr(e){var t=e&42;if(t!==0)return t;switch(e&-e){case 1:return 1;case 2:return 2;case 4:return 4;case 8:return 8;case 16:return 16;case 32:return 32;case 64:return 64;case 128:return 128;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:return e&261888;case 262144:case 524288:case 1048576:case 2097152:return e&3932160;case 4194304:case 8388608:case 16777216:case 33554432:return e&62914560;case 67108864:return 67108864;case 134217728:return 134217728;case 268435456:return 268435456;case 536870912:return 536870912;case 1073741824:return 0;default:return e}}function kt(e,t,n){var a=e.pendingLanes;if(a===0)return 0;var s=0,c=e.suspendedLanes,p=e.pingedLanes;e=e.warmLanes;var g=a&134217727;return g!==0?(a=g&~c,a!==0?s=Rr(a):(p&=g,p!==0?s=Rr(p):n||(n=g&~e,n!==0&&(s=Rr(n))))):(g=a&~c,g!==0?s=Rr(g):p!==0?s=Rr(p):n||(n=a&~e,n!==0&&(s=Rr(n)))),s===0?0:t!==0&&t!==s&&(t&c)===0&&(c=s&-s,n=t&-t,c>=n||c===32&&(n&4194048)!==0)?t:s}function Pe(e,t){return(e.pendingLanes&~(e.suspendedLanes&~e.pingedLanes)&t)===0}function Ne(e,t){switch(e){case 1:case 2:case 4:case 8:case 64:return t+250;case 16:case 32:case 128:case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:return t+5e3;case 4194304:case 8388608:case 16777216:case 33554432:return-1;case 67108864:case 134217728:case 268435456:case 536870912:case 1073741824:return-1;default:return-1}}function Di(){var e=$n;return $n<<=1,($n&62914560)===0&&($n=4194304),e}function so(e){for(var t=[],n=0;31>n;n++)t.push(e);return t}function Hr(e,t){e.pendingLanes|=t,t!==268435456&&(e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0)}function cn(e,t,n,a,s,c){var p=e.pendingLanes;e.pendingLanes=n,e.suspendedLanes=0,e.pingedLanes=0,e.warmLanes=0,e.expiredLanes&=n,e.entangledLanes&=n,e.errorRecoveryDisabledLanes&=n,e.shellSuspendCounter=0;var g=e.entanglements,w=e.expirationTimes,R=e.hiddenUpdates;for(n=p&~n;0<n;){var M=31-Gt(n),W=1<<M;g[M]=0,w[M]=-1;var O=R[M];if(O!==null)for(R[M]=null,M=0;M<O.length;M++){var T=O[M];T!==null&&(T.lane&=-536870913)}n&=~W}a!==0&&Da(e,a,0),c!==0&&s===0&&e.tag!==0&&(e.suspendedLanes|=c&~(p&~t))}function Da(e,t,n){e.pendingLanes|=t,e.suspendedLanes&=~t;var a=31-Gt(t);e.entangledLanes|=t,e.entanglements[a]=e.entanglements[a]|1073741824|n&261930}function Et(e,t){var n=e.entangledLanes|=t;for(e=e.entanglements;n;){var a=31-Gt(n),s=1<<a;s&t|e[a]&t&&(e[a]|=t),n&=~s}}function ir(e,t){var n=t&-t;return n=(n&42)!==0?1:bl(n),(n&(e.suspendedLanes|t))!==0?0:n}function bl(e){switch(e){case 2:e=1;break;case 8:e=4;break;case 32:e=16;break;case 256:case 512:case 1024:case 2048:case 4096:case 8192:case 16384:case 32768:case 65536:case 131072:case 262144:case 524288:case 1048576:case 2097152:case 4194304:case 8388608:case 16777216:case 33554432:e=128;break;case 268435456:e=134217728;break;default:e=0}return e}function Un(e){return e&=-e,2<e?8<e?(e&134217727)!==0?32:268435456:8:2}function Vr(){var e=z.p;return e!==0?e:(e=window.event,e===void 0?32:ng(e.type))}function dn(e,t){var n=z.p;try{return z.p=e,t()}finally{z.p=n}}var Wr=Math.random().toString(36).slice(2),Nt="__reactFiber$"+Wr,Wt="__reactProps$"+Wr,qn="__reactContainer$"+Wr,uo="__reactEvents$"+Wr,Aa="__reactListeners$"+Wr,co="__reactHandles$"+Wr,Qt="__reactResources$"+Wr,fn="__reactMarker$"+Wr;function fo(e){delete e[Nt],delete e[Wt],delete e[uo],delete e[Aa],delete e[co]}function Zt(e){var t=e[Nt];if(t)return t;for(var n=e.parentNode;n;){if(t=n[qn]||n[Nt]){if(n=t.alternate,t.child!==null||n!==null&&n.child!==null)for(e=$m(e);e!==null;){if(n=e[Nt])return n;e=$m(e)}return t}e=n,n=e.parentNode}return null}function Qr(e){if(e=e[Nt]||e[qn]){var t=e.tag;if(t===5||t===6||t===13||t===31||t===26||t===27||t===3)return e}return null}function pn(e){var t=e.tag;if(t===5||t===26||t===27||t===6)return e.stateNode;throw Error(u(33))}function Hn(e){var t=e[Qt];return t||(t=e[Qt]={hoistableStyles:new Map,hoistableScripts:new Map}),t}function mt(e){e[fn]=!0}var tn=new Set,kl={};function hn(e,t){Vn(e,t),Vn(e+"Capture",t)}function Vn(e,t){for(kl[e]=t,e=0;e<t.length;e++)tn.add(t[e])}var Ai=RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"),Bi={},Ni={};function It(e){return Pt.call(Ni,e)?!0:Pt.call(Bi,e)?!1:Ai.test(e)?Ni[e]=!0:(Bi[e]=!0,!1)}function Ba(e,t,n){if(It(t))if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":e.removeAttribute(t);return;case"boolean":var a=t.toLowerCase().slice(0,5);if(a!=="data-"&&a!=="aria-"){e.removeAttribute(t);return}}e.setAttribute(t,""+n)}}function Na(e,t,n){if(n===null)e.removeAttribute(t);else{switch(typeof n){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(t);return}e.setAttribute(t,""+n)}}function Kr(e,t,n,a){if(a===null)e.removeAttribute(n);else{switch(typeof a){case"undefined":case"function":case"symbol":case"boolean":e.removeAttribute(n);return}e.setAttributeNS(t,n,""+a)}}function Tt(e){switch(typeof e){case"bigint":case"boolean":case"number":case"string":case"undefined":return e;case"object":return e;default:return""}}function Wn(e){var t=e.type;return(e=e.nodeName)&&e.toLowerCase()==="input"&&(t==="checkbox"||t==="radio")}function _i(e,t,n){var a=Object.getOwnPropertyDescriptor(e.constructor.prototype,t);if(!e.hasOwnProperty(t)&&typeof a<"u"&&typeof a.get=="function"&&typeof a.set=="function"){var s=a.get,c=a.set;return Object.defineProperty(e,t,{configurable:!0,get:function(){return s.call(this)},set:function(p){n=""+p,c.call(this,p)}}),Object.defineProperty(e,t,{enumerable:a.enumerable}),{getValue:function(){return n},setValue:function(p){n=""+p},stopTracking:function(){e._valueTracker=null,delete e[t]}}}}function po(e){if(!e._valueTracker){var t=Wn(e)?"checked":"value";e._valueTracker=_i(e,t,""+e[t])}}function yl(e){if(!e)return!1;var t=e._valueTracker;if(!t)return!0;var n=t.getValue(),a="";return e&&(a=Wn(e)?e.checked?"true":"false":e.value),e=a,e!==n?(t.setValue(e),!0):!1}function _a(e){if(e=e||(typeof document<"u"?document:void 0),typeof e>"u")return null;try{return e.activeElement||e.body}catch{return e.body}}var Ri=/[\n"\\]/g;function sr(e){return e.replace(Ri,function(t){return"\\"+t.charCodeAt(0).toString(16)+" "})}function ho(e,t,n,a,s,c,p,g){e.name="",p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"?e.type=p:e.removeAttribute("type"),t!=null?p==="number"?(t===0&&e.value===""||e.value!=t)&&(e.value=""+Tt(t)):e.value!==""+Tt(t)&&(e.value=""+Tt(t)):p!=="submit"&&p!=="reset"||e.removeAttribute("value"),t!=null?G(e,p,Tt(t)):n!=null?G(e,p,Tt(n)):a!=null&&e.removeAttribute("value"),s==null&&c!=null&&(e.defaultChecked=!!c),s!=null&&(e.checked=s&&typeof s!="function"&&typeof s!="symbol"),g!=null&&typeof g!="function"&&typeof g!="symbol"&&typeof g!="boolean"?e.name=""+Tt(g):e.removeAttribute("name")}function N(e,t,n,a,s,c,p,g){if(c!=null&&typeof c!="function"&&typeof c!="symbol"&&typeof c!="boolean"&&(e.type=c),t!=null||n!=null){if(!(c!=="submit"&&c!=="reset"||t!=null)){po(e);return}n=n!=null?""+Tt(n):"",t=t!=null?""+Tt(t):n,g||t===e.value||(e.value=t),e.defaultValue=t}a=a??s,a=typeof a!="function"&&typeof a!="symbol"&&!!a,e.checked=g?e.checked:!!a,e.defaultChecked=!!a,p!=null&&typeof p!="function"&&typeof p!="symbol"&&typeof p!="boolean"&&(e.name=p),po(e)}function G(e,t,n){t==="number"&&_a(e.ownerDocument)===e||e.defaultValue===""+n||(e.defaultValue=""+n)}function ae(e,t,n,a){if(e=e.options,t){t={};for(var s=0;s<n.length;s++)t["$"+n[s]]=!0;for(n=0;n<e.length;n++)s=t.hasOwnProperty("$"+e[n].value),e[n].selected!==s&&(e[n].selected=s),s&&a&&(e[n].defaultSelected=!0)}else{for(n=""+Tt(n),t=null,s=0;s<e.length;s++){if(e[s].value===n){e[s].selected=!0,a&&(e[s].defaultSelected=!0);return}t!==null||e[s].disabled||(t=e[s])}t!==null&&(t.selected=!0)}}function ge(e,t,n){if(t!=null&&(t=""+Tt(t),t!==e.value&&(e.value=t),n==null)){e.defaultValue!==t&&(e.defaultValue=t);return}e.defaultValue=n!=null?""+Tt(n):""}function ve(e,t,n,a){if(t==null){if(a!=null){if(n!=null)throw Error(u(92));if(U(a)){if(1<a.length)throw Error(u(93));a=a[0]}n=a}n==null&&(n=""),t=n}n=Tt(t),e.defaultValue=n,a=e.textContent,a===n&&a!==""&&a!==null&&(e.value=a),po(e)}function ye(e,t){if(t){var n=e.firstChild;if(n&&n===e.lastChild&&n.nodeType===3){n.nodeValue=t;return}}e.textContent=t}var _t=new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));function Rt(e,t,n){var a=t.indexOf("--")===0;n==null||typeof n=="boolean"||n===""?a?e.setProperty(t,""):t==="float"?e.cssFloat="":e[t]="":a?e.setProperty(t,n):typeof n!="number"||n===0||_t.has(t)?t==="float"?e.cssFloat=n:e[t]=(""+n).trim():e[t]=n+"px"}function wr(e,t,n){if(t!=null&&typeof t!="object")throw Error(u(62));if(e=e.style,n!=null){for(var a in n)!n.hasOwnProperty(a)||t!=null&&t.hasOwnProperty(a)||(a.indexOf("--")===0?e.setProperty(a,""):a==="float"?e.cssFloat="":e[a]="");for(var s in t)a=t[s],t.hasOwnProperty(s)&&n[s]!==a&&Rt(e,s,a)}else for(var c in t)t.hasOwnProperty(c)&&Rt(e,c,t[c])}function er(e){if(e.indexOf("-")===-1)return!1;switch(e){case"annotation-xml":case"color-profile":case"font-face":case"font-face-src":case"font-face-uri":case"font-face-format":case"font-face-name":case"missing-glyph":return!1;default:return!0}}var wl=new Map([["acceptCharset","accept-charset"],["htmlFor","for"],["httpEquiv","http-equiv"],["crossOrigin","crossorigin"],["accentHeight","accent-height"],["alignmentBaseline","alignment-baseline"],["arabicForm","arabic-form"],["baselineShift","baseline-shift"],["capHeight","cap-height"],["clipPath","clip-path"],["clipRule","clip-rule"],["colorInterpolation","color-interpolation"],["colorInterpolationFilters","color-interpolation-filters"],["colorProfile","color-profile"],["colorRendering","color-rendering"],["dominantBaseline","dominant-baseline"],["enableBackground","enable-background"],["fillOpacity","fill-opacity"],["fillRule","fill-rule"],["floodColor","flood-color"],["floodOpacity","flood-opacity"],["fontFamily","font-family"],["fontSize","font-size"],["fontSizeAdjust","font-size-adjust"],["fontStretch","font-stretch"],["fontStyle","font-style"],["fontVariant","font-variant"],["fontWeight","font-weight"],["glyphName","glyph-name"],["glyphOrientationHorizontal","glyph-orientation-horizontal"],["glyphOrientationVertical","glyph-orientation-vertical"],["horizAdvX","horiz-adv-x"],["horizOriginX","horiz-origin-x"],["imageRendering","image-rendering"],["letterSpacing","letter-spacing"],["lightingColor","lighting-color"],["markerEnd","marker-end"],["markerMid","marker-mid"],["markerStart","marker-start"],["overlinePosition","overline-position"],["overlineThickness","overline-thickness"],["paintOrder","paint-order"],["panose-1","panose-1"],["pointerEvents","pointer-events"],["renderingIntent","rendering-intent"],["shapeRendering","shape-rendering"],["stopColor","stop-color"],["stopOpacity","stop-opacity"],["strikethroughPosition","strikethrough-position"],["strikethroughThickness","strikethrough-thickness"],["strokeDasharray","stroke-dasharray"],["strokeDashoffset","stroke-dashoffset"],["strokeLinecap","stroke-linecap"],["strokeLinejoin","stroke-linejoin"],["strokeMiterlimit","stroke-miterlimit"],["strokeOpacity","stroke-opacity"],["strokeWidth","stroke-width"],["textAnchor","text-anchor"],["textDecoration","text-decoration"],["textRendering","text-rendering"],["transformOrigin","transform-origin"],["underlinePosition","underline-position"],["underlineThickness","underline-thickness"],["unicodeBidi","unicode-bidi"],["unicodeRange","unicode-range"],["unitsPerEm","units-per-em"],["vAlphabetic","v-alphabetic"],["vHanging","v-hanging"],["vIdeographic","v-ideographic"],["vMathematical","v-mathematical"],["vectorEffect","vector-effect"],["vertAdvY","vert-adv-y"],["vertOriginX","vert-origin-x"],["vertOriginY","vert-origin-y"],["wordSpacing","word-spacing"],["writingMode","writing-mode"],["xmlnsXlink","xmlns:xlink"],["xHeight","x-height"]]),hb=/^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;function ji(e){return hb.test(""+e)?"javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')":e}function mn(){}var Fu=null;function Du(e){return e=e.target||e.srcElement||window,e.correspondingUseElement&&(e=e.correspondingUseElement),e.nodeType===3?e.parentNode:e}var mo=null,go=null;function _f(e){var t=Qr(e);if(t&&(e=t.stateNode)){var n=e[Wt]||null;e:switch(e=t.stateNode,t.type){case"input":if(ho(e,n.value,n.defaultValue,n.defaultValue,n.checked,n.defaultChecked,n.type,n.name),t=n.name,n.type==="radio"&&t!=null){for(n=e;n.parentNode;)n=n.parentNode;for(n=n.querySelectorAll('input[name="'+sr(""+t)+'"][type="radio"]'),t=0;t<n.length;t++){var a=n[t];if(a!==e&&a.form===e.form){var s=a[Wt]||null;if(!s)throw Error(u(90));ho(a,s.value,s.defaultValue,s.defaultValue,s.checked,s.defaultChecked,s.type,s.name)}}for(t=0;t<n.length;t++)a=n[t],a.form===e.form&&yl(a)}break e;case"textarea":ge(e,n.value,n.defaultValue);break e;case"select":t=n.value,t!=null&&ae(e,!!n.multiple,t,!1)}}}var Au=!1;function Rf(e,t,n){if(Au)return e(t,n);Au=!0;try{var a=e(t);return a}finally{if(Au=!1,(mo!==null||go!==null)&&(ws(),mo&&(t=mo,e=go,go=mo=null,_f(t),e)))for(t=0;t<e.length;t++)_f(e[t])}}function xl(e,t){var n=e.stateNode;if(n===null)return null;var a=n[Wt]||null;if(a===null)return null;n=a[t];e:switch(t){case"onClick":case"onClickCapture":case"onDoubleClick":case"onDoubleClickCapture":case"onMouseDown":case"onMouseDownCapture":case"onMouseMove":case"onMouseMoveCapture":case"onMouseUp":case"onMouseUpCapture":case"onMouseEnter":(a=!a.disabled)||(e=e.type,a=!(e==="button"||e==="input"||e==="select"||e==="textarea")),e=!a;break e;default:e=!1}if(e)return null;if(n&&typeof n!="function")throw Error(u(231,t,typeof n));return n}var gn=!(typeof window>"u"||typeof window.document>"u"||typeof window.document.createElement>"u"),Bu=!1;if(gn)try{vo={},Object.defineProperty(vo,"passive",{get:function(){Bu=!0}}),window.addEventListener("test",vo,vo),window.removeEventListener("test",vo,vo)}catch{Bu=!1}var vo,Qn=null,Nu=null,Oi=null;function jf(){if(Oi)return Oi;var e,t=Nu,n=t.length,a,s="value"in Qn?Qn.value:Qn.textContent,c=s.length;for(e=0;e<n&&t[e]===s[e];e++);var p=n-e;for(a=1;a<=p&&t[n-a]===s[c-a];a++);return Oi=s.slice(e,1<a?1-a:void 0)}function zi(e){var t=e.keyCode;return"charCode"in e?(e=e.charCode,e===0&&t===13&&(e=13)):e=t,e===10&&(e=13),32<=e||e===13?e:0}function Pi(){return!0}function Of(){return!1}function ur(e){function t(n,a,s,c,p){this._reactName=n,this._targetInst=s,this.type=a,this.nativeEvent=c,this.target=p,this.currentTarget=null;for(var g in e)e.hasOwnProperty(g)&&(n=e[g],this[g]=n?n(c):c[g]);return this.isDefaultPrevented=(c.defaultPrevented!=null?c.defaultPrevented:c.returnValue===!1)?Pi:Of,this.isPropagationStopped=Of,this}return k(t.prototype,{preventDefault:function(){this.defaultPrevented=!0;var n=this.nativeEvent;n&&(n.preventDefault?n.preventDefault():typeof n.returnValue!="unknown"&&(n.returnValue=!1),this.isDefaultPrevented=Pi)},stopPropagation:function(){var n=this.nativeEvent;n&&(n.stopPropagation?n.stopPropagation():typeof n.cancelBubble!="unknown"&&(n.cancelBubble=!0),this.isPropagationStopped=Pi)},persist:function(){},isPersistent:Pi}),t}var Ra={eventPhase:0,bubbles:0,cancelable:0,timeStamp:function(e){return e.timeStamp||Date.now()},defaultPrevented:0,isTrusted:0},Ti=ur(Ra),El=k({},Ra,{view:0,detail:0}),mb=ur(El),_u,Ru,Sl,Li=k({},El,{screenX:0,screenY:0,clientX:0,clientY:0,pageX:0,pageY:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,getModifierState:Ou,button:0,buttons:0,relatedTarget:function(e){return e.relatedTarget===void 0?e.fromElement===e.srcElement?e.toElement:e.fromElement:e.relatedTarget},movementX:function(e){return"movementX"in e?e.movementX:(e!==Sl&&(Sl&&e.type==="mousemove"?(_u=e.screenX-Sl.screenX,Ru=e.screenY-Sl.screenY):Ru=_u=0,Sl=e),_u)},movementY:function(e){return"movementY"in e?e.movementY:Ru}}),zf=ur(Li),gb=k({},Li,{dataTransfer:0}),vb=ur(gb),bb=k({},El,{relatedTarget:0}),ju=ur(bb),kb=k({},Ra,{animationName:0,elapsedTime:0,pseudoElement:0}),yb=ur(kb),wb=k({},Ra,{clipboardData:function(e){return"clipboardData"in e?e.clipboardData:window.clipboardData}}),xb=ur(wb),Eb=k({},Ra,{data:0}),Pf=ur(Eb),Sb={Esc:"Escape",Spacebar:" ",Left:"ArrowLeft",Up:"ArrowUp",Right:"ArrowRight",Down:"ArrowDown",Del:"Delete",Win:"OS",Menu:"ContextMenu",Apps:"ContextMenu",Scroll:"ScrollLock",MozPrintableKey:"Unidentified"},Cb={8:"Backspace",9:"Tab",12:"Clear",13:"Enter",16:"Shift",17:"Control",18:"Alt",19:"Pause",20:"CapsLock",27:"Escape",32:" ",33:"PageUp",34:"PageDown",35:"End",36:"Home",37:"ArrowLeft",38:"ArrowUp",39:"ArrowRight",40:"ArrowDown",45:"Insert",46:"Delete",112:"F1",113:"F2",114:"F3",115:"F4",116:"F5",117:"F6",118:"F7",119:"F8",120:"F9",121:"F10",122:"F11",123:"F12",144:"NumLock",145:"ScrollLock",224:"Meta"},Fb={Alt:"altKey",Control:"ctrlKey",Meta:"metaKey",Shift:"shiftKey"};function Db(e){var t=this.nativeEvent;return t.getModifierState?t.getModifierState(e):(e=Fb[e])?!!t[e]:!1}function Ou(){return Db}var Ab=k({},El,{key:function(e){if(e.key){var t=Sb[e.key]||e.key;if(t!=="Unidentified")return t}return e.type==="keypress"?(e=zi(e),e===13?"Enter":String.fromCharCode(e)):e.type==="keydown"||e.type==="keyup"?Cb[e.keyCode]||"Unidentified":""},code:0,location:0,ctrlKey:0,shiftKey:0,altKey:0,metaKey:0,repeat:0,locale:0,getModifierState:Ou,charCode:function(e){return e.type==="keypress"?zi(e):0},keyCode:function(e){return e.type==="keydown"||e.type==="keyup"?e.keyCode:0},which:function(e){return e.type==="keypress"?zi(e):e.type==="keydown"||e.type==="keyup"?e.keyCode:0}}),Bb=ur(Ab),Nb=k({},Li,{pointerId:0,width:0,height:0,pressure:0,tangentialPressure:0,tiltX:0,tiltY:0,twist:0,pointerType:0,isPrimary:0}),Tf=ur(Nb),_b=k({},El,{touches:0,targetTouches:0,changedTouches:0,altKey:0,metaKey:0,ctrlKey:0,shiftKey:0,getModifierState:Ou}),Rb=ur(_b),jb=k({},Ra,{propertyName:0,elapsedTime:0,pseudoElement:0}),Ob=ur(jb),zb=k({},Li,{deltaX:function(e){return"deltaX"in e?e.deltaX:"wheelDeltaX"in e?-e.wheelDeltaX:0},deltaY:function(e){return"deltaY"in e?e.deltaY:"wheelDeltaY"in e?-e.wheelDeltaY:"wheelDelta"in e?-e.wheelDelta:0},deltaZ:0,deltaMode:0}),Pb=ur(zb),Tb=k({},Ra,{newState:0,oldState:0}),Lb=ur(Tb),Ib=[9,13,27,32],zu=gn&&"CompositionEvent"in window,Cl=null;gn&&"documentMode"in document&&(Cl=document.documentMode);var Mb=gn&&"TextEvent"in window&&!Cl,Lf=gn&&(!zu||Cl&&8<Cl&&11>=Cl),If=" ",Mf=!1;function $f(e,t){switch(e){case"keyup":return Ib.indexOf(t.keyCode)!==-1;case"keydown":return t.keyCode!==229;case"keypress":case"mousedown":case"focusout":return!0;default:return!1}}function Uf(e){return e=e.detail,typeof e=="object"&&"data"in e?e.data:null}var bo=!1;function $b(e,t){switch(e){case"compositionend":return Uf(t);case"keypress":return t.which!==32?null:(Mf=!0,If);case"textInput":return e=t.data,e===If&&Mf?null:e;default:return null}}function Ub(e,t){if(bo)return e==="compositionend"||!zu&&$f(e,t)?(e=jf(),Oi=Nu=Qn=null,bo=!1,e):null;switch(e){case"paste":return null;case"keypress":if(!(t.ctrlKey||t.altKey||t.metaKey)||t.ctrlKey&&t.altKey){if(t.char&&1<t.char.length)return t.char;if(t.which)return String.fromCharCode(t.which)}return null;case"compositionend":return Lf&&t.locale!=="ko"?null:t.data;default:return null}}var qb={color:!0,date:!0,datetime:!0,"datetime-local":!0,email:!0,month:!0,number:!0,password:!0,range:!0,search:!0,tel:!0,text:!0,time:!0,url:!0,week:!0};function qf(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t==="input"?!!qb[e.type]:t==="textarea"}function Hf(e,t,n,a){mo?go?go.push(a):go=[a]:mo=a,t=Ns(t,"onChange"),0<t.length&&(n=new Ti("onChange","change",null,n,a),e.push({event:n,listeners:t}))}var Fl=null,Dl=null;function Hb(e){Dm(e,0)}function Ii(e){var t=pn(e);if(yl(t))return e}function Vf(e,t){if(e==="change")return t}var Wf=!1;gn&&(gn?(Mi="oninput"in document,Mi||(Tu=document.createElement("div"),Tu.setAttribute("oninput","return;"),Mi=typeof Tu.oninput=="function"),Pu=Mi):Pu=!1,Wf=Pu&&(!document.documentMode||9<document.documentMode));var Pu,Mi,Tu;function Qf(){Fl&&(Fl.detachEvent("onpropertychange",Kf),Dl=Fl=null)}function Kf(e){if(e.propertyName==="value"&&Ii(Dl)){var t=[];Hf(t,Dl,e,Du(e)),Rf(Hb,t)}}function Vb(e,t,n){e==="focusin"?(Qf(),Fl=t,Dl=n,Fl.attachEvent("onpropertychange",Kf)):e==="focusout"&&Qf()}function Wb(e){if(e==="selectionchange"||e==="keyup"||e==="keydown")return Ii(Dl)}function Qb(e,t){if(e==="click")return Ii(t)}function Kb(e,t){if(e==="input"||e==="change")return Ii(t)}function Jb(e,t){return e===t&&(e!==0||1/e===1/t)||e!==e&&t!==t}var xr=typeof Object.is=="function"?Object.is:Jb;function Al(e,t){if(xr(e,t))return!0;if(typeof e!="object"||e===null||typeof t!="object"||t===null)return!1;var n=Object.keys(e),a=Object.keys(t);if(n.length!==a.length)return!1;for(a=0;a<n.length;a++){var s=n[a];if(!Pt.call(t,s)||!xr(e[s],t[s]))return!1}return!0}function Jf(e){for(;e&&e.firstChild;)e=e.firstChild;return e}function Xf(e,t){var n=Jf(e);e=0;for(var a;n;){if(n.nodeType===3){if(a=e+n.textContent.length,e<=t&&a>=t)return{node:n,offset:t-e};e=a}e:{for(;n;){if(n.nextSibling){n=n.nextSibling;break e}n=n.parentNode}n=void 0}n=Jf(n)}}function Yf(e,t){return e&&t?e===t?!0:e&&e.nodeType===3?!1:t&&t.nodeType===3?Yf(e,t.parentNode):"contains"in e?e.contains(t):e.compareDocumentPosition?!!(e.compareDocumentPosition(t)&16):!1:!1}function Gf(e){e=e!=null&&e.ownerDocument!=null&&e.ownerDocument.defaultView!=null?e.ownerDocument.defaultView:window;for(var t=_a(e.document);t instanceof e.HTMLIFrameElement;){try{var n=typeof t.contentWindow.location.href=="string"}catch{n=!1}if(n)e=t.contentWindow;else break;t=_a(e.document)}return t}function Lu(e){var t=e&&e.nodeName&&e.nodeName.toLowerCase();return t&&(t==="input"&&(e.type==="text"||e.type==="search"||e.type==="tel"||e.type==="url"||e.type==="password")||t==="textarea"||e.contentEditable==="true")}var Xb=gn&&"documentMode"in document&&11>=document.documentMode,ko=null,Iu=null,Bl=null,Mu=!1;function Zf(e,t,n){var a=n.window===n?n.document:n.nodeType===9?n:n.ownerDocument;Mu||ko==null||ko!==_a(a)||(a=ko,"selectionStart"in a&&Lu(a)?a={start:a.selectionStart,end:a.selectionEnd}:(a=(a.ownerDocument&&a.ownerDocument.defaultView||window).getSelection(),a={anchorNode:a.anchorNode,anchorOffset:a.anchorOffset,focusNode:a.focusNode,focusOffset:a.focusOffset}),Bl&&Al(Bl,a)||(Bl=a,a=Ns(Iu,"onSelect"),0<a.length&&(t=new Ti("onSelect","select",null,t,n),e.push({event:t,listeners:a}),t.target=ko)))}function ja(e,t){var n={};return n[e.toLowerCase()]=t.toLowerCase(),n["Webkit"+e]="webkit"+t,n["Moz"+e]="moz"+t,n}var yo={animationend:ja("Animation","AnimationEnd"),animationiteration:ja("Animation","AnimationIteration"),animationstart:ja("Animation","AnimationStart"),transitionrun:ja("Transition","TransitionRun"),transitionstart:ja("Transition","TransitionStart"),transitioncancel:ja("Transition","TransitionCancel"),transitionend:ja("Transition","TransitionEnd")},$u={},ep={};gn&&(ep=document.createElement("div").style,"AnimationEvent"in window||(delete yo.animationend.animation,delete yo.animationiteration.animation,delete yo.animationstart.animation),"TransitionEvent"in window||delete yo.transitionend.transition);function Oa(e){if($u[e])return $u[e];if(!yo[e])return e;var t=yo[e],n;for(n in t)if(t.hasOwnProperty(n)&&n in ep)return $u[e]=t[n];return e}var tp=Oa("animationend"),rp=Oa("animationiteration"),np=Oa("animationstart"),Yb=Oa("transitionrun"),Gb=Oa("transitionstart"),Zb=Oa("transitioncancel"),ap=Oa("transitionend"),op=new Map,Uu="abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");Uu.push("scrollEnd");function Jr(e,t){op.set(e,t),hn(t,[e])}var $i=typeof reportError=="function"?reportError:function(e){if(typeof window=="object"&&typeof window.ErrorEvent=="function"){var t=new window.ErrorEvent("error",{bubbles:!0,cancelable:!0,message:typeof e=="object"&&e!==null&&typeof e.message=="string"?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process=="object"&&typeof process.emit=="function"){process.emit("uncaughtException",e);return}console.error(e)},jr=[],wo=0,qu=0;function Ui(){for(var e=wo,t=qu=wo=0;t<e;){var n=jr[t];jr[t++]=null;var a=jr[t];jr[t++]=null;var s=jr[t];jr[t++]=null;var c=jr[t];if(jr[t++]=null,a!==null&&s!==null){var p=a.pending;p===null?s.next=s:(s.next=p.next,p.next=s),a.pending=s}c!==0&&lp(n,s,c)}}function qi(e,t,n,a){jr[wo++]=e,jr[wo++]=t,jr[wo++]=n,jr[wo++]=a,qu|=a,e.lanes|=a,e=e.alternate,e!==null&&(e.lanes|=a)}function Hu(e,t,n,a){return qi(e,t,n,a),Hi(e)}function za(e,t){return qi(e,null,null,t),Hi(e)}function lp(e,t,n){e.lanes|=n;var a=e.alternate;a!==null&&(a.lanes|=n);for(var s=!1,c=e.return;c!==null;)c.childLanes|=n,a=c.alternate,a!==null&&(a.childLanes|=n),c.tag===22&&(e=c.stateNode,e===null||e._visibility&1||(s=!0)),e=c,c=c.return;return e.tag===3?(c=e.stateNode,s&&t!==null&&(s=31-Gt(n),e=c.hiddenUpdates,a=e[s],a===null?e[s]=[t]:a.push(t),t.lane=n|536870912),c):null}function Hi(e){if(50<Yl)throw Yl=0,Zc=null,Error(u(185));for(var t=e.return;t!==null;)e=t,t=e.return;return e.tag===3?e.stateNode:null}var xo={};function ek(e,t,n,a){this.tag=e,this.key=n,this.sibling=this.child=this.return=this.stateNode=this.type=this.elementType=null,this.index=0,this.refCleanup=this.ref=null,this.pendingProps=t,this.dependencies=this.memoizedState=this.updateQueue=this.memoizedProps=null,this.mode=a,this.subtreeFlags=this.flags=0,this.deletions=null,this.childLanes=this.lanes=0,this.alternate=null}function Er(e,t,n,a){return new ek(e,t,n,a)}function Vu(e){return e=e.prototype,!(!e||!e.isReactComponent)}function vn(e,t){var n=e.alternate;return n===null?(n=Er(e.tag,t,e.key,e.mode),n.elementType=e.elementType,n.type=e.type,n.stateNode=e.stateNode,n.alternate=e,e.alternate=n):(n.pendingProps=t,n.type=e.type,n.flags=0,n.subtreeFlags=0,n.deletions=null),n.flags=e.flags&65011712,n.childLanes=e.childLanes,n.lanes=e.lanes,n.child=e.child,n.memoizedProps=e.memoizedProps,n.memoizedState=e.memoizedState,n.updateQueue=e.updateQueue,t=e.dependencies,n.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext},n.sibling=e.sibling,n.index=e.index,n.ref=e.ref,n.refCleanup=e.refCleanup,n}function ip(e,t){e.flags&=65011714;var n=e.alternate;return n===null?(e.childLanes=0,e.lanes=t,e.child=null,e.subtreeFlags=0,e.memoizedProps=null,e.memoizedState=null,e.updateQueue=null,e.dependencies=null,e.stateNode=null):(e.childLanes=n.childLanes,e.lanes=n.lanes,e.child=n.child,e.subtreeFlags=0,e.deletions=null,e.memoizedProps=n.memoizedProps,e.memoizedState=n.memoizedState,e.updateQueue=n.updateQueue,e.type=n.type,t=n.dependencies,e.dependencies=t===null?null:{lanes:t.lanes,firstContext:t.firstContext}),e}function Vi(e,t,n,a,s,c){var p=0;if(a=e,typeof e=="function")Vu(e)&&(p=1);else if(typeof e=="string")p=ny(e,n,ee.current)?26:e==="html"||e==="head"||e==="body"?27:5;else e:switch(e){case se:return e=Er(31,n,t,s),e.elementType=se,e.lanes=c,e;case Q:return Pa(n.children,s,c,t);case D:p=8,s|=24;break;case j:return e=Er(12,n,t,s|2),e.elementType=j,e.lanes=c,e;case oe:return e=Er(13,n,t,s),e.elementType=oe,e.lanes=c,e;case ne:return e=Er(19,n,t,s),e.elementType=ne,e.lanes=c,e;default:if(typeof e=="object"&&e!==null)switch(e.$$typeof){case V:p=10;break e;case L:p=9;break e;case F:p=11;break e;case J:p=14;break e;case we:p=16,a=null;break e}p=29,n=Error(u(130,e===null?"null":typeof e,"")),a=null}return t=Er(p,n,t,s),t.elementType=e,t.type=a,t.lanes=c,t}function Pa(e,t,n,a){return e=Er(7,e,a,t),e.lanes=n,e}function Wu(e,t,n){return e=Er(6,e,null,t),e.lanes=n,e}function sp(e){var t=Er(18,null,null,0);return t.stateNode=e,t}function Qu(e,t,n){return t=Er(4,e.children!==null?e.children:[],e.key,t),t.lanes=n,t.stateNode={containerInfo:e.containerInfo,pendingChildren:null,implementation:e.implementation},t}var up=new WeakMap;function Or(e,t){if(typeof e=="object"&&e!==null){var n=up.get(e);return n!==void 0?n:(t={value:e,source:t,stack:Oe(t)},up.set(e,t),t)}return{value:e,source:t,stack:Oe(t)}}var Eo=[],So=0,Wi=null,Nl=0,zr=[],Pr=0,Kn=null,rn=1,nn="";function bn(e,t){Eo[So++]=Nl,Eo[So++]=Wi,Wi=e,Nl=t}function cp(e,t,n){zr[Pr++]=rn,zr[Pr++]=nn,zr[Pr++]=Kn,Kn=e;var a=rn;e=nn;var s=32-Gt(a)-1;a&=~(1<<s),n+=1;var c=32-Gt(t)+s;if(30<c){var p=s-s%5;c=(a&(1<<p)-1).toString(32),a>>=p,s-=p,rn=1<<32-Gt(t)+s|n<<s|a,nn=c+e}else rn=1<<c|n<<s|a,nn=e}function Ku(e){e.return!==null&&(bn(e,1),cp(e,1,0))}function Ju(e){for(;e===Wi;)Wi=Eo[--So],Eo[So]=null,Nl=Eo[--So],Eo[So]=null;for(;e===Kn;)Kn=zr[--Pr],zr[Pr]=null,nn=zr[--Pr],zr[Pr]=null,rn=zr[--Pr],zr[Pr]=null}function dp(e,t){zr[Pr++]=rn,zr[Pr++]=nn,zr[Pr++]=Kn,rn=t.id,nn=t.overflow,Kn=e}var Mt=null,it=null,He=!1,Jn=null,Tr=!1,Xu=Error(u(519));function Xn(e){var t=Error(u(418,1<arguments.length&&arguments[1]!==void 0&&arguments[1]?"text":"HTML",""));throw _l(Or(t,e)),Xu}function fp(e){var t=e.stateNode,n=e.type,a=e.memoizedProps;switch(t[Nt]=e,t[Wt]=a,n){case"dialog":Ie("cancel",t),Ie("close",t);break;case"iframe":case"object":case"embed":Ie("load",t);break;case"video":case"audio":for(n=0;n<Zl.length;n++)Ie(Zl[n],t);break;case"source":Ie("error",t);break;case"img":case"image":case"link":Ie("error",t),Ie("load",t);break;case"details":Ie("toggle",t);break;case"input":Ie("invalid",t),N(t,a.value,a.defaultValue,a.checked,a.defaultChecked,a.type,a.name,!0);break;case"select":Ie("invalid",t);break;case"textarea":Ie("invalid",t),ve(t,a.value,a.defaultValue,a.children)}n=a.children,typeof n!="string"&&typeof n!="number"&&typeof n!="bigint"||t.textContent===""+n||a.suppressHydrationWarning===!0||_m(t.textContent,n)?(a.popover!=null&&(Ie("beforetoggle",t),Ie("toggle",t)),a.onScroll!=null&&Ie("scroll",t),a.onScrollEnd!=null&&Ie("scrollend",t),a.onClick!=null&&(t.onclick=mn),t=!0):t=!1,t||Xn(e,!0)}function pp(e){for(Mt=e.return;Mt;)switch(Mt.tag){case 5:case 31:case 13:Tr=!1;return;case 27:case 3:Tr=!0;return;default:Mt=Mt.return}}function Co(e){if(e!==Mt)return!1;if(!He)return pp(e),He=!0,!1;var t=e.tag,n;if((n=t!==3&&t!==27)&&((n=t===5)&&(n=e.type,n=!(n!=="form"&&n!=="button")||fd(e.type,e.memoizedProps)),n=!n),n&&it&&Xn(e),pp(e),t===13){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));it=Mm(e)}else if(t===31){if(e=e.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(317));it=Mm(e)}else t===27?(t=it,ca(e.type)?(e=vd,vd=null,it=e):it=t):it=Mt?Lr(e.stateNode.nextSibling):null;return!0}function Ta(){it=Mt=null,He=!1}function Yu(){var e=Jn;return e!==null&&(pr===null?pr=e:pr.push.apply(pr,e),Jn=null),e}function _l(e){Jn===null?Jn=[e]:Jn.push(e)}var Gu=E(null),La=null,kn=null;function Yn(e,t,n){H(Gu,t._currentValue),t._currentValue=n}function yn(e){e._currentValue=Gu.current,P(Gu)}function Zu(e,t,n){for(;e!==null;){var a=e.alternate;if((e.childLanes&t)!==t?(e.childLanes|=t,a!==null&&(a.childLanes|=t)):a!==null&&(a.childLanes&t)!==t&&(a.childLanes|=t),e===n)break;e=e.return}}function ec(e,t,n,a){var s=e.child;for(s!==null&&(s.return=e);s!==null;){var c=s.dependencies;if(c!==null){var p=s.child;c=c.firstContext;e:for(;c!==null;){var g=c;c=s;for(var w=0;w<t.length;w++)if(g.context===t[w]){c.lanes|=n,g=c.alternate,g!==null&&(g.lanes|=n),Zu(c.return,n,e),a||(p=null);break e}c=g.next}}else if(s.tag===18){if(p=s.return,p===null)throw Error(u(341));p.lanes|=n,c=p.alternate,c!==null&&(c.lanes|=n),Zu(p,n,e),p=null}else p=s.child;if(p!==null)p.return=s;else for(p=s;p!==null;){if(p===e){p=null;break}if(s=p.sibling,s!==null){s.return=p.return,p=s;break}p=p.return}s=p}}function Fo(e,t,n,a){e=null;for(var s=t,c=!1;s!==null;){if(!c){if((s.flags&524288)!==0)c=!0;else if((s.flags&262144)!==0)break}if(s.tag===10){var p=s.alternate;if(p===null)throw Error(u(387));if(p=p.memoizedProps,p!==null){var g=s.type;xr(s.pendingProps.value,p.value)||(e!==null?e.push(g):e=[g])}}else if(s===xe.current){if(p=s.alternate,p===null)throw Error(u(387));p.memoizedState.memoizedState!==s.memoizedState.memoizedState&&(e!==null?e.push(ai):e=[ai])}s=s.return}e!==null&&ec(t,e,n,a),t.flags|=262144}function Qi(e){for(e=e.firstContext;e!==null;){if(!xr(e.context._currentValue,e.memoizedValue))return!0;e=e.next}return!1}function Ia(e){La=e,kn=null,e=e.dependencies,e!==null&&(e.firstContext=null)}function $t(e){return hp(La,e)}function Ki(e,t){return La===null&&Ia(e),hp(e,t)}function hp(e,t){var n=t._currentValue;if(t={context:t,memoizedValue:n,next:null},kn===null){if(e===null)throw Error(u(308));kn=t,e.dependencies={lanes:0,firstContext:t},e.flags|=524288}else kn=kn.next=t;return n}var tk=typeof AbortController<"u"?AbortController:function(){var e=[],t=this.signal={aborted:!1,addEventListener:function(n,a){e.push(a)}};this.abort=function(){t.aborted=!0,e.forEach(function(n){return n()})}},rk=o.unstable_scheduleCallback,nk=o.unstable_NormalPriority,St={$$typeof:V,Consumer:null,Provider:null,_currentValue:null,_currentValue2:null,_threadCount:0};function tc(){return{controller:new tk,data:new Map,refCount:0}}function Rl(e){e.refCount--,e.refCount===0&&rk(nk,function(){e.controller.abort()})}var jl=null,rc=0,Do=0,Ao=null;function ak(e,t){if(jl===null){var n=jl=[];rc=0,Do=od(),Ao={status:"pending",value:void 0,then:function(a){n.push(a)}}}return rc++,t.then(mp,mp),t}function mp(){if(--rc===0&&jl!==null){Ao!==null&&(Ao.status="fulfilled");var e=jl;jl=null,Do=0,Ao=null;for(var t=0;t<e.length;t++)(0,e[t])()}}function ok(e,t){var n=[],a={status:"pending",value:null,reason:null,then:function(s){n.push(s)}};return e.then(function(){a.status="fulfilled",a.value=t;for(var s=0;s<n.length;s++)(0,n[s])(t)},function(s){for(a.status="rejected",a.reason=s,s=0;s<n.length;s++)(0,n[s])(void 0)}),a}var gp=q.S;q.S=function(e,t){Zh=Bt(),typeof t=="object"&&t!==null&&typeof t.then=="function"&&ak(e,t),gp!==null&&gp(e,t)};var Ma=E(null);function nc(){var e=Ma.current;return e!==null?e:nt.pooledCache}function Ji(e,t){t===null?H(Ma,Ma.current):H(Ma,t.pool)}function vp(){var e=nc();return e===null?null:{parent:St._currentValue,pool:e}}var Bo=Error(u(460)),ac=Error(u(474)),Xi=Error(u(542)),Yi={then:function(){}};function bp(e){return e=e.status,e==="fulfilled"||e==="rejected"}function kp(e,t,n){switch(n=e[n],n===void 0?e.push(t):n!==t&&(t.then(mn,mn),t=n),t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,wp(e),e;default:if(typeof t.status=="string")t.then(mn,mn);else{if(e=nt,e!==null&&100<e.shellSuspendCounter)throw Error(u(482));e=t,e.status="pending",e.then(function(a){if(t.status==="pending"){var s=t;s.status="fulfilled",s.value=a}},function(a){if(t.status==="pending"){var s=t;s.status="rejected",s.reason=a}})}switch(t.status){case"fulfilled":return t.value;case"rejected":throw e=t.reason,wp(e),e}throw Ua=t,Bo}}function $a(e){try{var t=e._init;return t(e._payload)}catch(n){throw n!==null&&typeof n=="object"&&typeof n.then=="function"?(Ua=n,Bo):n}}var Ua=null;function yp(){if(Ua===null)throw Error(u(459));var e=Ua;return Ua=null,e}function wp(e){if(e===Bo||e===Xi)throw Error(u(483))}var No=null,Ol=0;function Gi(e){var t=Ol;return Ol+=1,No===null&&(No=[]),kp(No,e,t)}function zl(e,t){t=t.props.ref,e.ref=t!==void 0?t:null}function Zi(e,t){throw t.$$typeof===B?Error(u(525)):(e=Object.prototype.toString.call(t),Error(u(31,e==="[object Object]"?"object with keys {"+Object.keys(t).join(", ")+"}":e)))}function xp(e){function t(A,S){if(e){var _=A.deletions;_===null?(A.deletions=[S],A.flags|=16):_.push(S)}}function n(A,S){if(!e)return null;for(;S!==null;)t(A,S),S=S.sibling;return null}function a(A){for(var S=new Map;A!==null;)A.key!==null?S.set(A.key,A):S.set(A.index,A),A=A.sibling;return S}function s(A,S){return A=vn(A,S),A.index=0,A.sibling=null,A}function c(A,S,_){return A.index=_,e?(_=A.alternate,_!==null?(_=_.index,_<S?(A.flags|=67108866,S):_):(A.flags|=67108866,S)):(A.flags|=1048576,S)}function p(A){return e&&A.alternate===null&&(A.flags|=67108866),A}function g(A,S,_,$){return S===null||S.tag!==6?(S=Wu(_,A.mode,$),S.return=A,S):(S=s(S,_),S.return=A,S)}function w(A,S,_,$){var be=_.type;return be===Q?M(A,S,_.props.children,$,_.key):S!==null&&(S.elementType===be||typeof be=="object"&&be!==null&&be.$$typeof===we&&$a(be)===S.type)?(S=s(S,_.props),zl(S,_),S.return=A,S):(S=Vi(_.type,_.key,_.props,null,A.mode,$),zl(S,_),S.return=A,S)}function R(A,S,_,$){return S===null||S.tag!==4||S.stateNode.containerInfo!==_.containerInfo||S.stateNode.implementation!==_.implementation?(S=Qu(_,A.mode,$),S.return=A,S):(S=s(S,_.children||[]),S.return=A,S)}function M(A,S,_,$,be){return S===null||S.tag!==7?(S=Pa(_,A.mode,$,be),S.return=A,S):(S=s(S,_),S.return=A,S)}function W(A,S,_){if(typeof S=="string"&&S!==""||typeof S=="number"||typeof S=="bigint")return S=Wu(""+S,A.mode,_),S.return=A,S;if(typeof S=="object"&&S!==null){switch(S.$$typeof){case I:return _=Vi(S.type,S.key,S.props,null,A.mode,_),zl(_,S),_.return=A,_;case x:return S=Qu(S,A.mode,_),S.return=A,S;case we:return S=$a(S),W(A,S,_)}if(U(S)||Y(S))return S=Pa(S,A.mode,_,null),S.return=A,S;if(typeof S.then=="function")return W(A,Gi(S),_);if(S.$$typeof===V)return W(A,Ki(A,S),_);Zi(A,S)}return null}function O(A,S,_,$){var be=S!==null?S.key:null;if(typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint")return be!==null?null:g(A,S,""+_,$);if(typeof _=="object"&&_!==null){switch(_.$$typeof){case I:return _.key===be?w(A,S,_,$):null;case x:return _.key===be?R(A,S,_,$):null;case we:return _=$a(_),O(A,S,_,$)}if(U(_)||Y(_))return be!==null?null:M(A,S,_,$,null);if(typeof _.then=="function")return O(A,S,Gi(_),$);if(_.$$typeof===V)return O(A,S,Ki(A,_),$);Zi(A,_)}return null}function T(A,S,_,$,be){if(typeof $=="string"&&$!==""||typeof $=="number"||typeof $=="bigint")return A=A.get(_)||null,g(S,A,""+$,be);if(typeof $=="object"&&$!==null){switch($.$$typeof){case I:return A=A.get($.key===null?_:$.key)||null,w(S,A,$,be);case x:return A=A.get($.key===null?_:$.key)||null,R(S,A,$,be);case we:return $=$a($),T(A,S,_,$,be)}if(U($)||Y($))return A=A.get(_)||null,M(S,A,$,be,null);if(typeof $.then=="function")return T(A,S,_,Gi($),be);if($.$$typeof===V)return T(A,S,_,Ki(S,$),be);Zi(S,$)}return null}function ie(A,S,_,$){for(var be=null,Je=null,he=S,je=S=0,Ue=null;he!==null&&je<_.length;je++){he.index>je?(Ue=he,he=null):Ue=he.sibling;var Xe=O(A,he,_[je],$);if(Xe===null){he===null&&(he=Ue);break}e&&he&&Xe.alternate===null&&t(A,he),S=c(Xe,S,je),Je===null?be=Xe:Je.sibling=Xe,Je=Xe,he=Ue}if(je===_.length)return n(A,he),He&&bn(A,je),be;if(he===null){for(;je<_.length;je++)he=W(A,_[je],$),he!==null&&(S=c(he,S,je),Je===null?be=he:Je.sibling=he,Je=he);return He&&bn(A,je),be}for(he=a(he);je<_.length;je++)Ue=T(he,A,je,_[je],$),Ue!==null&&(e&&Ue.alternate!==null&&he.delete(Ue.key===null?je:Ue.key),S=c(Ue,S,je),Je===null?be=Ue:Je.sibling=Ue,Je=Ue);return e&&he.forEach(function(ma){return t(A,ma)}),He&&bn(A,je),be}function Ee(A,S,_,$){if(_==null)throw Error(u(151));for(var be=null,Je=null,he=S,je=S=0,Ue=null,Xe=_.next();he!==null&&!Xe.done;je++,Xe=_.next()){he.index>je?(Ue=he,he=null):Ue=he.sibling;var ma=O(A,he,Xe.value,$);if(ma===null){he===null&&(he=Ue);break}e&&he&&ma.alternate===null&&t(A,he),S=c(ma,S,je),Je===null?be=ma:Je.sibling=ma,Je=ma,he=Ue}if(Xe.done)return n(A,he),He&&bn(A,je),be;if(he===null){for(;!Xe.done;je++,Xe=_.next())Xe=W(A,Xe.value,$),Xe!==null&&(S=c(Xe,S,je),Je===null?be=Xe:Je.sibling=Xe,Je=Xe);return He&&bn(A,je),be}for(he=a(he);!Xe.done;je++,Xe=_.next())Xe=T(he,A,je,Xe.value,$),Xe!==null&&(e&&Xe.alternate!==null&&he.delete(Xe.key===null?je:Xe.key),S=c(Xe,S,je),Je===null?be=Xe:Je.sibling=Xe,Je=Xe);return e&&he.forEach(function(hy){return t(A,hy)}),He&&bn(A,je),be}function rt(A,S,_,$){if(typeof _=="object"&&_!==null&&_.type===Q&&_.key===null&&(_=_.props.children),typeof _=="object"&&_!==null){switch(_.$$typeof){case I:e:{for(var be=_.key;S!==null;){if(S.key===be){if(be=_.type,be===Q){if(S.tag===7){n(A,S.sibling),$=s(S,_.props.children),$.return=A,A=$;break e}}else if(S.elementType===be||typeof be=="object"&&be!==null&&be.$$typeof===we&&$a(be)===S.type){n(A,S.sibling),$=s(S,_.props),zl($,_),$.return=A,A=$;break e}n(A,S);break}else t(A,S);S=S.sibling}_.type===Q?($=Pa(_.props.children,A.mode,$,_.key),$.return=A,A=$):($=Vi(_.type,_.key,_.props,null,A.mode,$),zl($,_),$.return=A,A=$)}return p(A);case x:e:{for(be=_.key;S!==null;){if(S.key===be)if(S.tag===4&&S.stateNode.containerInfo===_.containerInfo&&S.stateNode.implementation===_.implementation){n(A,S.sibling),$=s(S,_.children||[]),$.return=A,A=$;break e}else{n(A,S);break}else t(A,S);S=S.sibling}$=Qu(_,A.mode,$),$.return=A,A=$}return p(A);case we:return _=$a(_),rt(A,S,_,$)}if(U(_))return ie(A,S,_,$);if(Y(_)){if(be=Y(_),typeof be!="function")throw Error(u(150));return _=be.call(_),Ee(A,S,_,$)}if(typeof _.then=="function")return rt(A,S,Gi(_),$);if(_.$$typeof===V)return rt(A,S,Ki(A,_),$);Zi(A,_)}return typeof _=="string"&&_!==""||typeof _=="number"||typeof _=="bigint"?(_=""+_,S!==null&&S.tag===6?(n(A,S.sibling),$=s(S,_),$.return=A,A=$):(n(A,S),$=Wu(_,A.mode,$),$.return=A,A=$),p(A)):n(A,S)}return function(A,S,_,$){try{Ol=0;var be=rt(A,S,_,$);return No=null,be}catch(he){if(he===Bo||he===Xi)throw he;var Je=Er(29,he,null,A.mode);return Je.lanes=$,Je.return=A,Je}finally{}}}var qa=xp(!0),Ep=xp(!1),Gn=!1;function oc(e){e.updateQueue={baseState:e.memoizedState,firstBaseUpdate:null,lastBaseUpdate:null,shared:{pending:null,lanes:0,hiddenCallbacks:null},callbacks:null}}function lc(e,t){e=e.updateQueue,t.updateQueue===e&&(t.updateQueue={baseState:e.baseState,firstBaseUpdate:e.firstBaseUpdate,lastBaseUpdate:e.lastBaseUpdate,shared:e.shared,callbacks:null})}function Zn(e){return{lane:e,tag:0,payload:null,callback:null,next:null}}function ea(e,t,n){var a=e.updateQueue;if(a===null)return null;if(a=a.shared,(Ye&2)!==0){var s=a.pending;return s===null?t.next=t:(t.next=s.next,s.next=t),a.pending=t,t=Hi(e),lp(e,null,n),t}return qi(e,a,t,n),Hi(e)}function Pl(e,t,n){if(t=t.updateQueue,t!==null&&(t=t.shared,(n&4194048)!==0)){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,Et(e,n)}}function ic(e,t){var n=e.updateQueue,a=e.alternate;if(a!==null&&(a=a.updateQueue,n===a)){var s=null,c=null;if(n=n.firstBaseUpdate,n!==null){do{var p={lane:n.lane,tag:n.tag,payload:n.payload,callback:null,next:null};c===null?s=c=p:c=c.next=p,n=n.next}while(n!==null);c===null?s=c=t:c=c.next=t}else s=c=t;n={baseState:a.baseState,firstBaseUpdate:s,lastBaseUpdate:c,shared:a.shared,callbacks:a.callbacks},e.updateQueue=n;return}e=n.lastBaseUpdate,e===null?n.firstBaseUpdate=t:e.next=t,n.lastBaseUpdate=t}var sc=!1;function Tl(){if(sc){var e=Ao;if(e!==null)throw e}}function Ll(e,t,n,a){sc=!1;var s=e.updateQueue;Gn=!1;var c=s.firstBaseUpdate,p=s.lastBaseUpdate,g=s.shared.pending;if(g!==null){s.shared.pending=null;var w=g,R=w.next;w.next=null,p===null?c=R:p.next=R,p=w;var M=e.alternate;M!==null&&(M=M.updateQueue,g=M.lastBaseUpdate,g!==p&&(g===null?M.firstBaseUpdate=R:g.next=R,M.lastBaseUpdate=w))}if(c!==null){var W=s.baseState;p=0,M=R=w=null,g=c;do{var O=g.lane&-536870913,T=O!==g.lane;if(T?($e&O)===O:(a&O)===O){O!==0&&O===Do&&(sc=!0),M!==null&&(M=M.next={lane:0,tag:g.tag,payload:g.payload,callback:null,next:null});e:{var ie=e,Ee=g;O=t;var rt=n;switch(Ee.tag){case 1:if(ie=Ee.payload,typeof ie=="function"){W=ie.call(rt,W,O);break e}W=ie;break e;case 3:ie.flags=ie.flags&-65537|128;case 0:if(ie=Ee.payload,O=typeof ie=="function"?ie.call(rt,W,O):ie,O==null)break e;W=k({},W,O);break e;case 2:Gn=!0}}O=g.callback,O!==null&&(e.flags|=64,T&&(e.flags|=8192),T=s.callbacks,T===null?s.callbacks=[O]:T.push(O))}else T={lane:O,tag:g.tag,payload:g.payload,callback:g.callback,next:null},M===null?(R=M=T,w=W):M=M.next=T,p|=O;if(g=g.next,g===null){if(g=s.shared.pending,g===null)break;T=g,g=T.next,T.next=null,s.lastBaseUpdate=T,s.shared.pending=null}}while(!0);M===null&&(w=W),s.baseState=w,s.firstBaseUpdate=R,s.lastBaseUpdate=M,c===null&&(s.shared.lanes=0),oa|=p,e.lanes=p,e.memoizedState=W}}function Sp(e,t){if(typeof e!="function")throw Error(u(191,e));e.call(t)}function Cp(e,t){var n=e.callbacks;if(n!==null)for(e.callbacks=null,e=0;e<n.length;e++)Sp(n[e],t)}var _o=E(null),es=E(0);function Fp(e,t){e=Bn,H(es,e),H(_o,t),Bn=e|t.baseLanes}function uc(){H(es,Bn),H(_o,_o.current)}function cc(){Bn=es.current,P(_o),P(es)}var Sr=E(null),Xr=null;function ta(e){var t=e.alternate;H(yt,yt.current&1),H(Sr,e),Xr===null&&(t===null||_o.current!==null||t.memoizedState!==null)&&(Xr=e)}function dc(e){H(yt,yt.current),H(Sr,e),Xr===null&&(Xr=e)}function Dp(e){e.tag===22?(H(yt,yt.current),H(Sr,e),Xr===null&&(Xr=e)):ra()}function ra(){H(yt,yt.current),H(Sr,Sr.current)}function Cr(e){P(Sr),Xr===e&&(Xr=null),P(yt)}var yt=E(0);function ts(e){for(var t=e;t!==null;){if(t.tag===13){var n=t.memoizedState;if(n!==null&&(n=n.dehydrated,n===null||md(n)||gd(n)))return t}else if(t.tag===19&&(t.memoizedProps.revealOrder==="forwards"||t.memoizedProps.revealOrder==="backwards"||t.memoizedProps.revealOrder==="unstable_legacy-backwards"||t.memoizedProps.revealOrder==="together")){if((t.flags&128)!==0)return t}else if(t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return null;t=t.return}t.sibling.return=t.return,t=t.sibling}return null}var wn=0,_e=null,et=null,Ct=null,rs=!1,Ro=!1,Ha=!1,ns=0,Il=0,jo=null,lk=0;function gt(){throw Error(u(321))}function fc(e,t){if(t===null)return!1;for(var n=0;n<t.length&&n<e.length;n++)if(!xr(e[n],t[n]))return!1;return!0}function pc(e,t,n,a,s,c){return wn=c,_e=t,t.memoizedState=null,t.updateQueue=null,t.lanes=0,q.H=e===null||e.memoizedState===null?ch:Ac,Ha=!1,c=n(a,s),Ha=!1,Ro&&(c=Bp(t,n,a,s)),Ap(e),c}function Ap(e){q.H=Ul;var t=et!==null&&et.next!==null;if(wn=0,Ct=et=_e=null,rs=!1,Il=0,jo=null,t)throw Error(u(300));e===null||Ft||(e=e.dependencies,e!==null&&Qi(e)&&(Ft=!0))}function Bp(e,t,n,a){_e=e;var s=0;do{if(Ro&&(jo=null),Il=0,Ro=!1,25<=s)throw Error(u(301));if(s+=1,Ct=et=null,e.updateQueue!=null){var c=e.updateQueue;c.lastEffect=null,c.events=null,c.stores=null,c.memoCache!=null&&(c.memoCache.index=0)}q.H=dh,c=t(n,a)}while(Ro);return c}function ik(){var e=q.H,t=e.useState()[0];return t=typeof t.then=="function"?Ml(t):t,e=e.useState()[0],(et!==null?et.memoizedState:null)!==e&&(_e.flags|=1024),t}function hc(){var e=ns!==0;return ns=0,e}function mc(e,t,n){t.updateQueue=e.updateQueue,t.flags&=-2053,e.lanes&=~n}function gc(e){if(rs){for(e=e.memoizedState;e!==null;){var t=e.queue;t!==null&&(t.pending=null),e=e.next}rs=!1}wn=0,Ct=et=_e=null,Ro=!1,Il=ns=0,jo=null}function tr(){var e={memoizedState:null,baseState:null,baseQueue:null,queue:null,next:null};return Ct===null?_e.memoizedState=Ct=e:Ct=Ct.next=e,Ct}function wt(){if(et===null){var e=_e.alternate;e=e!==null?e.memoizedState:null}else e=et.next;var t=Ct===null?_e.memoizedState:Ct.next;if(t!==null)Ct=t,et=e;else{if(e===null)throw _e.alternate===null?Error(u(467)):Error(u(310));et=e,e={memoizedState:et.memoizedState,baseState:et.baseState,baseQueue:et.baseQueue,queue:et.queue,next:null},Ct===null?_e.memoizedState=Ct=e:Ct=Ct.next=e}return Ct}function as(){return{lastEffect:null,events:null,stores:null,memoCache:null}}function Ml(e){var t=Il;return Il+=1,jo===null&&(jo=[]),e=kp(jo,e,t),t=_e,(Ct===null?t.memoizedState:Ct.next)===null&&(t=t.alternate,q.H=t===null||t.memoizedState===null?ch:Ac),e}function os(e){if(e!==null&&typeof e=="object"){if(typeof e.then=="function")return Ml(e);if(e.$$typeof===V)return $t(e)}throw Error(u(438,String(e)))}function vc(e){var t=null,n=_e.updateQueue;if(n!==null&&(t=n.memoCache),t==null){var a=_e.alternate;a!==null&&(a=a.updateQueue,a!==null&&(a=a.memoCache,a!=null&&(t={data:a.data.map(function(s){return s.slice()}),index:0})))}if(t==null&&(t={data:[],index:0}),n===null&&(n=as(),_e.updateQueue=n),n.memoCache=t,n=t.data[t.index],n===void 0)for(n=t.data[t.index]=Array(e),a=0;a<e;a++)n[a]=pe;return t.index++,n}function xn(e,t){return typeof t=="function"?t(e):t}function ls(e){var t=wt();return bc(t,et,e)}function bc(e,t,n){var a=e.queue;if(a===null)throw Error(u(311));a.lastRenderedReducer=n;var s=e.baseQueue,c=a.pending;if(c!==null){if(s!==null){var p=s.next;s.next=c.next,c.next=p}t.baseQueue=s=c,a.pending=null}if(c=e.baseState,s===null)e.memoizedState=c;else{t=s.next;var g=p=null,w=null,R=t,M=!1;do{var W=R.lane&-536870913;if(W!==R.lane?($e&W)===W:(wn&W)===W){var O=R.revertLane;if(O===0)w!==null&&(w=w.next={lane:0,revertLane:0,gesture:null,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null}),W===Do&&(M=!0);else if((wn&O)===O){R=R.next,O===Do&&(M=!0);continue}else W={lane:0,revertLane:R.revertLane,gesture:null,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null},w===null?(g=w=W,p=c):w=w.next=W,_e.lanes|=O,oa|=O;W=R.action,Ha&&n(c,W),c=R.hasEagerState?R.eagerState:n(c,W)}else O={lane:W,revertLane:R.revertLane,gesture:R.gesture,action:R.action,hasEagerState:R.hasEagerState,eagerState:R.eagerState,next:null},w===null?(g=w=O,p=c):w=w.next=O,_e.lanes|=W,oa|=W;R=R.next}while(R!==null&&R!==t);if(w===null?p=c:w.next=g,!xr(c,e.memoizedState)&&(Ft=!0,M&&(n=Ao,n!==null)))throw n;e.memoizedState=c,e.baseState=p,e.baseQueue=w,a.lastRenderedState=c}return s===null&&(a.lanes=0),[e.memoizedState,a.dispatch]}function kc(e){var t=wt(),n=t.queue;if(n===null)throw Error(u(311));n.lastRenderedReducer=e;var a=n.dispatch,s=n.pending,c=t.memoizedState;if(s!==null){n.pending=null;var p=s=s.next;do c=e(c,p.action),p=p.next;while(p!==s);xr(c,t.memoizedState)||(Ft=!0),t.memoizedState=c,t.baseQueue===null&&(t.baseState=c),n.lastRenderedState=c}return[c,a]}function Np(e,t,n){var a=_e,s=wt(),c=He;if(c){if(n===void 0)throw Error(u(407));n=n()}else n=t();var p=!xr((et||s).memoizedState,n);if(p&&(s.memoizedState=n,Ft=!0),s=s.queue,xc(jp.bind(null,a,s,e),[e]),s.getSnapshot!==t||p||Ct!==null&&Ct.memoizedState.tag&1){if(a.flags|=2048,Oo(9,{destroy:void 0},Rp.bind(null,a,s,n,t),null),nt===null)throw Error(u(349));c||(wn&127)!==0||_p(a,t,n)}return n}function _p(e,t,n){e.flags|=16384,e={getSnapshot:t,value:n},t=_e.updateQueue,t===null?(t=as(),_e.updateQueue=t,t.stores=[e]):(n=t.stores,n===null?t.stores=[e]:n.push(e))}function Rp(e,t,n,a){t.value=n,t.getSnapshot=a,Op(t)&&zp(e)}function jp(e,t,n){return n(function(){Op(t)&&zp(e)})}function Op(e){var t=e.getSnapshot;e=e.value;try{var n=t();return!xr(e,n)}catch{return!0}}function zp(e){var t=za(e,2);t!==null&&hr(t,e,2)}function yc(e){var t=tr();if(typeof e=="function"){var n=e;if(e=n(),Ha){yr(!0);try{n()}finally{yr(!1)}}}return t.memoizedState=t.baseState=e,t.queue={pending:null,lanes:0,dispatch:null,lastRenderedReducer:xn,lastRenderedState:e},t}function Pp(e,t,n,a){return e.baseState=n,bc(e,et,typeof a=="function"?a:xn)}function sk(e,t,n,a,s){if(us(e))throw Error(u(485));if(e=t.action,e!==null){var c={payload:s,action:e,next:null,isTransition:!0,status:"pending",value:null,reason:null,listeners:[],then:function(p){c.listeners.push(p)}};q.T!==null?n(!0):c.isTransition=!1,a(c),n=t.pending,n===null?(c.next=t.pending=c,Tp(t,c)):(c.next=n.next,t.pending=n.next=c)}}function Tp(e,t){var n=t.action,a=t.payload,s=e.state;if(t.isTransition){var c=q.T,p={};q.T=p;try{var g=n(s,a),w=q.S;w!==null&&w(p,g),Lp(e,t,g)}catch(R){wc(e,t,R)}finally{c!==null&&p.types!==null&&(c.types=p.types),q.T=c}}else try{c=n(s,a),Lp(e,t,c)}catch(R){wc(e,t,R)}}function Lp(e,t,n){n!==null&&typeof n=="object"&&typeof n.then=="function"?n.then(function(a){Ip(e,t,a)},function(a){return wc(e,t,a)}):Ip(e,t,n)}function Ip(e,t,n){t.status="fulfilled",t.value=n,Mp(t),e.state=n,t=e.pending,t!==null&&(n=t.next,n===t?e.pending=null:(n=n.next,t.next=n,Tp(e,n)))}function wc(e,t,n){var a=e.pending;if(e.pending=null,a!==null){a=a.next;do t.status="rejected",t.reason=n,Mp(t),t=t.next;while(t!==a)}e.action=null}function Mp(e){e=e.listeners;for(var t=0;t<e.length;t++)(0,e[t])()}function $p(e,t){return t}function Up(e,t){if(He){var n=nt.formState;if(n!==null){e:{var a=_e;if(He){if(it){t:{for(var s=it,c=Tr;s.nodeType!==8;){if(!c){s=null;break t}if(s=Lr(s.nextSibling),s===null){s=null;break t}}c=s.data,s=c==="F!"||c==="F"?s:null}if(s){it=Lr(s.nextSibling),a=s.data==="F!";break e}}Xn(a)}a=!1}a&&(t=n[0])}}return n=tr(),n.memoizedState=n.baseState=t,a={pending:null,lanes:0,dispatch:null,lastRenderedReducer:$p,lastRenderedState:t},n.queue=a,n=ih.bind(null,_e,a),a.dispatch=n,a=yc(!1),c=Dc.bind(null,_e,!1,a.queue),a=tr(),s={state:t,dispatch:null,action:e,pending:null},a.queue=s,n=sk.bind(null,_e,s,c,n),s.dispatch=n,a.memoizedState=e,[t,n,!1]}function qp(e){var t=wt();return Hp(t,et,e)}function Hp(e,t,n){if(t=bc(e,t,$p)[0],e=ls(xn)[0],typeof t=="object"&&t!==null&&typeof t.then=="function")try{var a=Ml(t)}catch(p){throw p===Bo?Xi:p}else a=t;t=wt();var s=t.queue,c=s.dispatch;return n!==t.memoizedState&&(_e.flags|=2048,Oo(9,{destroy:void 0},uk.bind(null,s,n),null)),[a,c,e]}function uk(e,t){e.action=t}function Vp(e){var t=wt(),n=et;if(n!==null)return Hp(t,n,e);wt(),t=t.memoizedState,n=wt();var a=n.queue.dispatch;return n.memoizedState=e,[t,a,!1]}function Oo(e,t,n,a){return e={tag:e,create:n,deps:a,inst:t,next:null},t=_e.updateQueue,t===null&&(t=as(),_e.updateQueue=t),n=t.lastEffect,n===null?t.lastEffect=e.next=e:(a=n.next,n.next=e,e.next=a,t.lastEffect=e),e}function Wp(){return wt().memoizedState}function is(e,t,n,a){var s=tr();_e.flags|=e,s.memoizedState=Oo(1|t,{destroy:void 0},n,a===void 0?null:a)}function ss(e,t,n,a){var s=wt();a=a===void 0?null:a;var c=s.memoizedState.inst;et!==null&&a!==null&&fc(a,et.memoizedState.deps)?s.memoizedState=Oo(t,c,n,a):(_e.flags|=e,s.memoizedState=Oo(1|t,c,n,a))}function Qp(e,t){is(8390656,8,e,t)}function xc(e,t){ss(2048,8,e,t)}function ck(e){_e.flags|=4;var t=_e.updateQueue;if(t===null)t=as(),_e.updateQueue=t,t.events=[e];else{var n=t.events;n===null?t.events=[e]:n.push(e)}}function Kp(e){var t=wt().memoizedState;return ck({ref:t,nextImpl:e}),function(){if((Ye&2)!==0)throw Error(u(440));return t.impl.apply(void 0,arguments)}}function Jp(e,t){return ss(4,2,e,t)}function Xp(e,t){return ss(4,4,e,t)}function Yp(e,t){if(typeof t=="function"){e=e();var n=t(e);return function(){typeof n=="function"?n():t(null)}}if(t!=null)return e=e(),t.current=e,function(){t.current=null}}function Gp(e,t,n){n=n!=null?n.concat([e]):null,ss(4,4,Yp.bind(null,t,e),n)}function Ec(){}function Zp(e,t){var n=wt();t=t===void 0?null:t;var a=n.memoizedState;return t!==null&&fc(t,a[1])?a[0]:(n.memoizedState=[e,t],e)}function eh(e,t){var n=wt();t=t===void 0?null:t;var a=n.memoizedState;if(t!==null&&fc(t,a[1]))return a[0];if(a=e(),Ha){yr(!0);try{e()}finally{yr(!1)}}return n.memoizedState=[a,t],a}function Sc(e,t,n){return n===void 0||(wn&1073741824)!==0&&($e&261930)===0?e.memoizedState=t:(e.memoizedState=n,e=tm(),_e.lanes|=e,oa|=e,n)}function th(e,t,n,a){return xr(n,t)?n:_o.current!==null?(e=Sc(e,n,a),xr(e,t)||(Ft=!0),e):(wn&42)===0||(wn&1073741824)!==0&&($e&261930)===0?(Ft=!0,e.memoizedState=n):(e=tm(),_e.lanes|=e,oa|=e,t)}function rh(e,t,n,a,s){var c=z.p;z.p=c!==0&&8>c?c:8;var p=q.T,g={};q.T=g,Dc(e,!1,t,n);try{var w=s(),R=q.S;if(R!==null&&R(g,w),w!==null&&typeof w=="object"&&typeof w.then=="function"){var M=ok(w,a);$l(e,t,M,Ar(e))}else $l(e,t,a,Ar(e))}catch(W){$l(e,t,{then:function(){},status:"rejected",reason:W},Ar())}finally{z.p=c,p!==null&&g.types!==null&&(p.types=g.types),q.T=p}}function dk(){}function Cc(e,t,n,a){if(e.tag!==5)throw Error(u(476));var s=nh(e).queue;rh(e,s,t,ke,n===null?dk:function(){return ah(e),n(a)})}function nh(e){var t=e.memoizedState;if(t!==null)return t;t={memoizedState:ke,baseState:ke,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:xn,lastRenderedState:ke},next:null};var n={};return t.next={memoizedState:n,baseState:n,baseQueue:null,queue:{pending:null,lanes:0,dispatch:null,lastRenderedReducer:xn,lastRenderedState:n},next:null},e.memoizedState=t,e=e.alternate,e!==null&&(e.memoizedState=t),t}function ah(e){var t=nh(e);t.next===null&&(t=e.alternate.memoizedState),$l(e,t.next.queue,{},Ar())}function Fc(){return $t(ai)}function oh(){return wt().memoizedState}function lh(){return wt().memoizedState}function fk(e){for(var t=e.return;t!==null;){switch(t.tag){case 24:case 3:var n=Ar();e=Zn(n);var a=ea(t,e,n);a!==null&&(hr(a,t,n),Pl(a,t,n)),t={cache:tc()},e.payload=t;return}t=t.return}}function pk(e,t,n){var a=Ar();n={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null},us(e)?sh(t,n):(n=Hu(e,t,n,a),n!==null&&(hr(n,e,a),uh(n,t,a)))}function ih(e,t,n){var a=Ar();$l(e,t,n,a)}function $l(e,t,n,a){var s={lane:a,revertLane:0,gesture:null,action:n,hasEagerState:!1,eagerState:null,next:null};if(us(e))sh(t,s);else{var c=e.alternate;if(e.lanes===0&&(c===null||c.lanes===0)&&(c=t.lastRenderedReducer,c!==null))try{var p=t.lastRenderedState,g=c(p,n);if(s.hasEagerState=!0,s.eagerState=g,xr(g,p))return qi(e,t,s,0),nt===null&&Ui(),!1}catch{}finally{}if(n=Hu(e,t,s,a),n!==null)return hr(n,e,a),uh(n,t,a),!0}return!1}function Dc(e,t,n,a){if(a={lane:2,revertLane:od(),gesture:null,action:a,hasEagerState:!1,eagerState:null,next:null},us(e)){if(t)throw Error(u(479))}else t=Hu(e,n,a,2),t!==null&&hr(t,e,2)}function us(e){var t=e.alternate;return e===_e||t!==null&&t===_e}function sh(e,t){Ro=rs=!0;var n=e.pending;n===null?t.next=t:(t.next=n.next,n.next=t),e.pending=t}function uh(e,t,n){if((n&4194048)!==0){var a=t.lanes;a&=e.pendingLanes,n|=a,t.lanes=n,Et(e,n)}}var Ul={readContext:$t,use:os,useCallback:gt,useContext:gt,useEffect:gt,useImperativeHandle:gt,useLayoutEffect:gt,useInsertionEffect:gt,useMemo:gt,useReducer:gt,useRef:gt,useState:gt,useDebugValue:gt,useDeferredValue:gt,useTransition:gt,useSyncExternalStore:gt,useId:gt,useHostTransitionStatus:gt,useFormState:gt,useActionState:gt,useOptimistic:gt,useMemoCache:gt,useCacheRefresh:gt};Ul.useEffectEvent=gt;var ch={readContext:$t,use:os,useCallback:function(e,t){return tr().memoizedState=[e,t===void 0?null:t],e},useContext:$t,useEffect:Qp,useImperativeHandle:function(e,t,n){n=n!=null?n.concat([e]):null,is(4194308,4,Yp.bind(null,t,e),n)},useLayoutEffect:function(e,t){return is(4194308,4,e,t)},useInsertionEffect:function(e,t){is(4,2,e,t)},useMemo:function(e,t){var n=tr();t=t===void 0?null:t;var a=e();if(Ha){yr(!0);try{e()}finally{yr(!1)}}return n.memoizedState=[a,t],a},useReducer:function(e,t,n){var a=tr();if(n!==void 0){var s=n(t);if(Ha){yr(!0);try{n(t)}finally{yr(!1)}}}else s=t;return a.memoizedState=a.baseState=s,e={pending:null,lanes:0,dispatch:null,lastRenderedReducer:e,lastRenderedState:s},a.queue=e,e=e.dispatch=pk.bind(null,_e,e),[a.memoizedState,e]},useRef:function(e){var t=tr();return e={current:e},t.memoizedState=e},useState:function(e){e=yc(e);var t=e.queue,n=ih.bind(null,_e,t);return t.dispatch=n,[e.memoizedState,n]},useDebugValue:Ec,useDeferredValue:function(e,t){var n=tr();return Sc(n,e,t)},useTransition:function(){var e=yc(!1);return e=rh.bind(null,_e,e.queue,!0,!1),tr().memoizedState=e,[!1,e]},useSyncExternalStore:function(e,t,n){var a=_e,s=tr();if(He){if(n===void 0)throw Error(u(407));n=n()}else{if(n=t(),nt===null)throw Error(u(349));($e&127)!==0||_p(a,t,n)}s.memoizedState=n;var c={value:n,getSnapshot:t};return s.queue=c,Qp(jp.bind(null,a,c,e),[e]),a.flags|=2048,Oo(9,{destroy:void 0},Rp.bind(null,a,c,n,t),null),n},useId:function(){var e=tr(),t=nt.identifierPrefix;if(He){var n=nn,a=rn;n=(a&~(1<<32-Gt(a)-1)).toString(32)+n,t="_"+t+"R_"+n,n=ns++,0<n&&(t+="H"+n.toString(32)),t+="_"}else n=lk++,t="_"+t+"r_"+n.toString(32)+"_";return e.memoizedState=t},useHostTransitionStatus:Fc,useFormState:Up,useActionState:Up,useOptimistic:function(e){var t=tr();t.memoizedState=t.baseState=e;var n={pending:null,lanes:0,dispatch:null,lastRenderedReducer:null,lastRenderedState:null};return t.queue=n,t=Dc.bind(null,_e,!0,n),n.dispatch=t,[e,t]},useMemoCache:vc,useCacheRefresh:function(){return tr().memoizedState=fk.bind(null,_e)},useEffectEvent:function(e){var t=tr(),n={impl:e};return t.memoizedState=n,function(){if((Ye&2)!==0)throw Error(u(440));return n.impl.apply(void 0,arguments)}}},Ac={readContext:$t,use:os,useCallback:Zp,useContext:$t,useEffect:xc,useImperativeHandle:Gp,useInsertionEffect:Jp,useLayoutEffect:Xp,useMemo:eh,useReducer:ls,useRef:Wp,useState:function(){return ls(xn)},useDebugValue:Ec,useDeferredValue:function(e,t){var n=wt();return th(n,et.memoizedState,e,t)},useTransition:function(){var e=ls(xn)[0],t=wt().memoizedState;return[typeof e=="boolean"?e:Ml(e),t]},useSyncExternalStore:Np,useId:oh,useHostTransitionStatus:Fc,useFormState:qp,useActionState:qp,useOptimistic:function(e,t){var n=wt();return Pp(n,et,e,t)},useMemoCache:vc,useCacheRefresh:lh};Ac.useEffectEvent=Kp;var dh={readContext:$t,use:os,useCallback:Zp,useContext:$t,useEffect:xc,useImperativeHandle:Gp,useInsertionEffect:Jp,useLayoutEffect:Xp,useMemo:eh,useReducer:kc,useRef:Wp,useState:function(){return kc(xn)},useDebugValue:Ec,useDeferredValue:function(e,t){var n=wt();return et===null?Sc(n,e,t):th(n,et.memoizedState,e,t)},useTransition:function(){var e=kc(xn)[0],t=wt().memoizedState;return[typeof e=="boolean"?e:Ml(e),t]},useSyncExternalStore:Np,useId:oh,useHostTransitionStatus:Fc,useFormState:Vp,useActionState:Vp,useOptimistic:function(e,t){var n=wt();return et!==null?Pp(n,et,e,t):(n.baseState=e,[e,n.queue.dispatch])},useMemoCache:vc,useCacheRefresh:lh};dh.useEffectEvent=Kp;function Bc(e,t,n,a){t=e.memoizedState,n=n(a,t),n=n==null?t:k({},t,n),e.memoizedState=n,e.lanes===0&&(e.updateQueue.baseState=n)}var Nc={enqueueSetState:function(e,t,n){e=e._reactInternals;var a=Ar(),s=Zn(a);s.payload=t,n!=null&&(s.callback=n),t=ea(e,s,a),t!==null&&(hr(t,e,a),Pl(t,e,a))},enqueueReplaceState:function(e,t,n){e=e._reactInternals;var a=Ar(),s=Zn(a);s.tag=1,s.payload=t,n!=null&&(s.callback=n),t=ea(e,s,a),t!==null&&(hr(t,e,a),Pl(t,e,a))},enqueueForceUpdate:function(e,t){e=e._reactInternals;var n=Ar(),a=Zn(n);a.tag=2,t!=null&&(a.callback=t),t=ea(e,a,n),t!==null&&(hr(t,e,n),Pl(t,e,n))}};function fh(e,t,n,a,s,c,p){return e=e.stateNode,typeof e.shouldComponentUpdate=="function"?e.shouldComponentUpdate(a,c,p):t.prototype&&t.prototype.isPureReactComponent?!Al(n,a)||!Al(s,c):!0}function ph(e,t,n,a){e=t.state,typeof t.componentWillReceiveProps=="function"&&t.componentWillReceiveProps(n,a),typeof t.UNSAFE_componentWillReceiveProps=="function"&&t.UNSAFE_componentWillReceiveProps(n,a),t.state!==e&&Nc.enqueueReplaceState(t,t.state,null)}function Va(e,t){var n=t;if("ref"in t){n={};for(var a in t)a!=="ref"&&(n[a]=t[a])}if(e=e.defaultProps){n===t&&(n=k({},n));for(var s in e)n[s]===void 0&&(n[s]=e[s])}return n}function hh(e){$i(e)}function mh(e){console.error(e)}function gh(e){$i(e)}function cs(e,t){try{var n=e.onUncaughtError;n(t.value,{componentStack:t.stack})}catch(a){setTimeout(function(){throw a})}}function vh(e,t,n){try{var a=e.onCaughtError;a(n.value,{componentStack:n.stack,errorBoundary:t.tag===1?t.stateNode:null})}catch(s){setTimeout(function(){throw s})}}function _c(e,t,n){return n=Zn(n),n.tag=3,n.payload={element:null},n.callback=function(){cs(e,t)},n}function bh(e){return e=Zn(e),e.tag=3,e}function kh(e,t,n,a){var s=n.type.getDerivedStateFromError;if(typeof s=="function"){var c=a.value;e.payload=function(){return s(c)},e.callback=function(){vh(t,n,a)}}var p=n.stateNode;p!==null&&typeof p.componentDidCatch=="function"&&(e.callback=function(){vh(t,n,a),typeof s!="function"&&(la===null?la=new Set([this]):la.add(this));var g=a.stack;this.componentDidCatch(a.value,{componentStack:g!==null?g:""})})}function hk(e,t,n,a,s){if(n.flags|=32768,a!==null&&typeof a=="object"&&typeof a.then=="function"){if(t=n.alternate,t!==null&&Fo(t,n,s,!0),n=Sr.current,n!==null){switch(n.tag){case 31:case 13:return Xr===null?xs():n.alternate===null&&vt===0&&(vt=3),n.flags&=-257,n.flags|=65536,n.lanes=s,a===Yi?n.flags|=16384:(t=n.updateQueue,t===null?n.updateQueue=new Set([a]):t.add(a),rd(e,a,s)),!1;case 22:return n.flags|=65536,a===Yi?n.flags|=16384:(t=n.updateQueue,t===null?(t={transitions:null,markerInstances:null,retryQueue:new Set([a])},n.updateQueue=t):(n=t.retryQueue,n===null?t.retryQueue=new Set([a]):n.add(a)),rd(e,a,s)),!1}throw Error(u(435,n.tag))}return rd(e,a,s),xs(),!1}if(He)return t=Sr.current,t!==null?((t.flags&65536)===0&&(t.flags|=256),t.flags|=65536,t.lanes=s,a!==Xu&&(e=Error(u(422),{cause:a}),_l(Or(e,n)))):(a!==Xu&&(t=Error(u(423),{cause:a}),_l(Or(t,n))),e=e.current.alternate,e.flags|=65536,s&=-s,e.lanes|=s,a=Or(a,n),s=_c(e.stateNode,a,s),ic(e,s),vt!==4&&(vt=2)),!1;var c=Error(u(520),{cause:a});if(c=Or(c,n),Xl===null?Xl=[c]:Xl.push(c),vt!==4&&(vt=2),t===null)return!0;a=Or(a,n),n=t;do{switch(n.tag){case 3:return n.flags|=65536,e=s&-s,n.lanes|=e,e=_c(n.stateNode,a,e),ic(n,e),!1;case 1:if(t=n.type,c=n.stateNode,(n.flags&128)===0&&(typeof t.getDerivedStateFromError=="function"||c!==null&&typeof c.componentDidCatch=="function"&&(la===null||!la.has(c))))return n.flags|=65536,s&=-s,n.lanes|=s,s=bh(s),kh(s,e,n,a),ic(n,s),!1}n=n.return}while(n!==null);return!1}var Rc=Error(u(461)),Ft=!1;function Ut(e,t,n,a){t.child=e===null?Ep(t,null,n,a):qa(t,e.child,n,a)}function yh(e,t,n,a,s){n=n.render;var c=t.ref;if("ref"in a){var p={};for(var g in a)g!=="ref"&&(p[g]=a[g])}else p=a;return Ia(t),a=pc(e,t,n,p,c,s),g=hc(),e!==null&&!Ft?(mc(e,t,s),En(e,t,s)):(He&&g&&Ku(t),t.flags|=1,Ut(e,t,a,s),t.child)}function wh(e,t,n,a,s){if(e===null){var c=n.type;return typeof c=="function"&&!Vu(c)&&c.defaultProps===void 0&&n.compare===null?(t.tag=15,t.type=c,xh(e,t,c,a,s)):(e=Vi(n.type,null,a,t,t.mode,s),e.ref=t.ref,e.return=t,t.child=e)}if(c=e.child,!Mc(e,s)){var p=c.memoizedProps;if(n=n.compare,n=n!==null?n:Al,n(p,a)&&e.ref===t.ref)return En(e,t,s)}return t.flags|=1,e=vn(c,a),e.ref=t.ref,e.return=t,t.child=e}function xh(e,t,n,a,s){if(e!==null){var c=e.memoizedProps;if(Al(c,a)&&e.ref===t.ref)if(Ft=!1,t.pendingProps=a=c,Mc(e,s))(e.flags&131072)!==0&&(Ft=!0);else return t.lanes=e.lanes,En(e,t,s)}return jc(e,t,n,a,s)}function Eh(e,t,n,a){var s=a.children,c=e!==null?e.memoizedState:null;if(e===null&&t.stateNode===null&&(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),a.mode==="hidden"){if((t.flags&128)!==0){if(c=c!==null?c.baseLanes|n:n,e!==null){for(a=t.child=e.child,s=0;a!==null;)s=s|a.lanes|a.childLanes,a=a.sibling;a=s&~c}else a=0,t.child=null;return Sh(e,t,c,n,a)}if((n&536870912)!==0)t.memoizedState={baseLanes:0,cachePool:null},e!==null&&Ji(t,c!==null?c.cachePool:null),c!==null?Fp(t,c):uc(),Dp(t);else return a=t.lanes=536870912,Sh(e,t,c!==null?c.baseLanes|n:n,n,a)}else c!==null?(Ji(t,c.cachePool),Fp(t,c),ra(),t.memoizedState=null):(e!==null&&Ji(t,null),uc(),ra());return Ut(e,t,s,n),t.child}function ql(e,t){return e!==null&&e.tag===22||t.stateNode!==null||(t.stateNode={_visibility:1,_pendingMarkers:null,_retryCache:null,_transitions:null}),t.sibling}function Sh(e,t,n,a,s){var c=nc();return c=c===null?null:{parent:St._currentValue,pool:c},t.memoizedState={baseLanes:n,cachePool:c},e!==null&&Ji(t,null),uc(),Dp(t),e!==null&&Fo(e,t,a,!0),t.childLanes=s,null}function ds(e,t){return t=ps({mode:t.mode,children:t.children},e.mode),t.ref=e.ref,e.child=t,t.return=e,t}function Ch(e,t,n){return qa(t,e.child,null,n),e=ds(t,t.pendingProps),e.flags|=2,Cr(t),t.memoizedState=null,e}function mk(e,t,n){var a=t.pendingProps,s=(t.flags&128)!==0;if(t.flags&=-129,e===null){if(He){if(a.mode==="hidden")return e=ds(t,a),t.lanes=536870912,ql(null,e);if(dc(t),(e=it)?(e=Im(e,Tr),e=e!==null&&e.data==="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Kn!==null?{id:rn,overflow:nn}:null,retryLane:536870912,hydrationErrors:null},n=sp(e),n.return=t,t.child=n,Mt=t,it=null)):e=null,e===null)throw Xn(t);return t.lanes=536870912,null}return ds(t,a)}var c=e.memoizedState;if(c!==null){var p=c.dehydrated;if(dc(t),s)if(t.flags&256)t.flags&=-257,t=Ch(e,t,n);else if(t.memoizedState!==null)t.child=e.child,t.flags|=128,t=null;else throw Error(u(558));else if(Ft||Fo(e,t,n,!1),s=(n&e.childLanes)!==0,Ft||s){if(a=nt,a!==null&&(p=ir(a,n),p!==0&&p!==c.retryLane))throw c.retryLane=p,za(e,p),hr(a,e,p),Rc;xs(),t=Ch(e,t,n)}else e=c.treeContext,it=Lr(p.nextSibling),Mt=t,He=!0,Jn=null,Tr=!1,e!==null&&dp(t,e),t=ds(t,a),t.flags|=4096;return t}return e=vn(e.child,{mode:a.mode,children:a.children}),e.ref=t.ref,t.child=e,e.return=t,e}function fs(e,t){var n=t.ref;if(n===null)e!==null&&e.ref!==null&&(t.flags|=4194816);else{if(typeof n!="function"&&typeof n!="object")throw Error(u(284));(e===null||e.ref!==n)&&(t.flags|=4194816)}}function jc(e,t,n,a,s){return Ia(t),n=pc(e,t,n,a,void 0,s),a=hc(),e!==null&&!Ft?(mc(e,t,s),En(e,t,s)):(He&&a&&Ku(t),t.flags|=1,Ut(e,t,n,s),t.child)}function Fh(e,t,n,a,s,c){return Ia(t),t.updateQueue=null,n=Bp(t,a,n,s),Ap(e),a=hc(),e!==null&&!Ft?(mc(e,t,c),En(e,t,c)):(He&&a&&Ku(t),t.flags|=1,Ut(e,t,n,c),t.child)}function Dh(e,t,n,a,s){if(Ia(t),t.stateNode===null){var c=xo,p=n.contextType;typeof p=="object"&&p!==null&&(c=$t(p)),c=new n(a,c),t.memoizedState=c.state!==null&&c.state!==void 0?c.state:null,c.updater=Nc,t.stateNode=c,c._reactInternals=t,c=t.stateNode,c.props=a,c.state=t.memoizedState,c.refs={},oc(t),p=n.contextType,c.context=typeof p=="object"&&p!==null?$t(p):xo,c.state=t.memoizedState,p=n.getDerivedStateFromProps,typeof p=="function"&&(Bc(t,n,p,a),c.state=t.memoizedState),typeof n.getDerivedStateFromProps=="function"||typeof c.getSnapshotBeforeUpdate=="function"||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(p=c.state,typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount(),p!==c.state&&Nc.enqueueReplaceState(c,c.state,null),Ll(t,a,c,s),Tl(),c.state=t.memoizedState),typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!0}else if(e===null){c=t.stateNode;var g=t.memoizedProps,w=Va(n,g);c.props=w;var R=c.context,M=n.contextType;p=xo,typeof M=="object"&&M!==null&&(p=$t(M));var W=n.getDerivedStateFromProps;M=typeof W=="function"||typeof c.getSnapshotBeforeUpdate=="function",g=t.pendingProps!==g,M||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(g||R!==p)&&ph(t,c,a,p),Gn=!1;var O=t.memoizedState;c.state=O,Ll(t,a,c,s),Tl(),R=t.memoizedState,g||O!==R||Gn?(typeof W=="function"&&(Bc(t,n,W,a),R=t.memoizedState),(w=Gn||fh(t,n,w,a,O,R,p))?(M||typeof c.UNSAFE_componentWillMount!="function"&&typeof c.componentWillMount!="function"||(typeof c.componentWillMount=="function"&&c.componentWillMount(),typeof c.UNSAFE_componentWillMount=="function"&&c.UNSAFE_componentWillMount()),typeof c.componentDidMount=="function"&&(t.flags|=4194308)):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),t.memoizedProps=a,t.memoizedState=R),c.props=a,c.state=R,c.context=p,a=w):(typeof c.componentDidMount=="function"&&(t.flags|=4194308),a=!1)}else{c=t.stateNode,lc(e,t),p=t.memoizedProps,M=Va(n,p),c.props=M,W=t.pendingProps,O=c.context,R=n.contextType,w=xo,typeof R=="object"&&R!==null&&(w=$t(R)),g=n.getDerivedStateFromProps,(R=typeof g=="function"||typeof c.getSnapshotBeforeUpdate=="function")||typeof c.UNSAFE_componentWillReceiveProps!="function"&&typeof c.componentWillReceiveProps!="function"||(p!==W||O!==w)&&ph(t,c,a,w),Gn=!1,O=t.memoizedState,c.state=O,Ll(t,a,c,s),Tl();var T=t.memoizedState;p!==W||O!==T||Gn||e!==null&&e.dependencies!==null&&Qi(e.dependencies)?(typeof g=="function"&&(Bc(t,n,g,a),T=t.memoizedState),(M=Gn||fh(t,n,M,a,O,T,w)||e!==null&&e.dependencies!==null&&Qi(e.dependencies))?(R||typeof c.UNSAFE_componentWillUpdate!="function"&&typeof c.componentWillUpdate!="function"||(typeof c.componentWillUpdate=="function"&&c.componentWillUpdate(a,T,w),typeof c.UNSAFE_componentWillUpdate=="function"&&c.UNSAFE_componentWillUpdate(a,T,w)),typeof c.componentDidUpdate=="function"&&(t.flags|=4),typeof c.getSnapshotBeforeUpdate=="function"&&(t.flags|=1024)):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&O===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&O===e.memoizedState||(t.flags|=1024),t.memoizedProps=a,t.memoizedState=T),c.props=a,c.state=T,c.context=w,a=M):(typeof c.componentDidUpdate!="function"||p===e.memoizedProps&&O===e.memoizedState||(t.flags|=4),typeof c.getSnapshotBeforeUpdate!="function"||p===e.memoizedProps&&O===e.memoizedState||(t.flags|=1024),a=!1)}return c=a,fs(e,t),a=(t.flags&128)!==0,c||a?(c=t.stateNode,n=a&&typeof n.getDerivedStateFromError!="function"?null:c.render(),t.flags|=1,e!==null&&a?(t.child=qa(t,e.child,null,s),t.child=qa(t,null,n,s)):Ut(e,t,n,s),t.memoizedState=c.state,e=t.child):e=En(e,t,s),e}function Ah(e,t,n,a){return Ta(),t.flags|=256,Ut(e,t,n,a),t.child}var Oc={dehydrated:null,treeContext:null,retryLane:0,hydrationErrors:null};function zc(e){return{baseLanes:e,cachePool:vp()}}function Pc(e,t,n){return e=e!==null?e.childLanes&~n:0,t&&(e|=Dr),e}function Bh(e,t,n){var a=t.pendingProps,s=!1,c=(t.flags&128)!==0,p;if((p=c)||(p=e!==null&&e.memoizedState===null?!1:(yt.current&2)!==0),p&&(s=!0,t.flags&=-129),p=(t.flags&32)!==0,t.flags&=-33,e===null){if(He){if(s?ta(t):ra(),(e=it)?(e=Im(e,Tr),e=e!==null&&e.data!=="&"?e:null,e!==null&&(t.memoizedState={dehydrated:e,treeContext:Kn!==null?{id:rn,overflow:nn}:null,retryLane:536870912,hydrationErrors:null},n=sp(e),n.return=t,t.child=n,Mt=t,it=null)):e=null,e===null)throw Xn(t);return gd(e)?t.lanes=32:t.lanes=536870912,null}var g=a.children;return a=a.fallback,s?(ra(),s=t.mode,g=ps({mode:"hidden",children:g},s),a=Pa(a,s,n,null),g.return=t,a.return=t,g.sibling=a,t.child=g,a=t.child,a.memoizedState=zc(n),a.childLanes=Pc(e,p,n),t.memoizedState=Oc,ql(null,a)):(ta(t),Tc(t,g))}var w=e.memoizedState;if(w!==null&&(g=w.dehydrated,g!==null)){if(c)t.flags&256?(ta(t),t.flags&=-257,t=Lc(e,t,n)):t.memoizedState!==null?(ra(),t.child=e.child,t.flags|=128,t=null):(ra(),g=a.fallback,s=t.mode,a=ps({mode:"visible",children:a.children},s),g=Pa(g,s,n,null),g.flags|=2,a.return=t,g.return=t,a.sibling=g,t.child=a,qa(t,e.child,null,n),a=t.child,a.memoizedState=zc(n),a.childLanes=Pc(e,p,n),t.memoizedState=Oc,t=ql(null,a));else if(ta(t),gd(g)){if(p=g.nextSibling&&g.nextSibling.dataset,p)var R=p.dgst;p=R,a=Error(u(419)),a.stack="",a.digest=p,_l({value:a,source:null,stack:null}),t=Lc(e,t,n)}else if(Ft||Fo(e,t,n,!1),p=(n&e.childLanes)!==0,Ft||p){if(p=nt,p!==null&&(a=ir(p,n),a!==0&&a!==w.retryLane))throw w.retryLane=a,za(e,a),hr(p,e,a),Rc;md(g)||xs(),t=Lc(e,t,n)}else md(g)?(t.flags|=192,t.child=e.child,t=null):(e=w.treeContext,it=Lr(g.nextSibling),Mt=t,He=!0,Jn=null,Tr=!1,e!==null&&dp(t,e),t=Tc(t,a.children),t.flags|=4096);return t}return s?(ra(),g=a.fallback,s=t.mode,w=e.child,R=w.sibling,a=vn(w,{mode:"hidden",children:a.children}),a.subtreeFlags=w.subtreeFlags&65011712,R!==null?g=vn(R,g):(g=Pa(g,s,n,null),g.flags|=2),g.return=t,a.return=t,a.sibling=g,t.child=a,ql(null,a),a=t.child,g=e.child.memoizedState,g===null?g=zc(n):(s=g.cachePool,s!==null?(w=St._currentValue,s=s.parent!==w?{parent:w,pool:w}:s):s=vp(),g={baseLanes:g.baseLanes|n,cachePool:s}),a.memoizedState=g,a.childLanes=Pc(e,p,n),t.memoizedState=Oc,ql(e.child,a)):(ta(t),n=e.child,e=n.sibling,n=vn(n,{mode:"visible",children:a.children}),n.return=t,n.sibling=null,e!==null&&(p=t.deletions,p===null?(t.deletions=[e],t.flags|=16):p.push(e)),t.child=n,t.memoizedState=null,n)}function Tc(e,t){return t=ps({mode:"visible",children:t},e.mode),t.return=e,e.child=t}function ps(e,t){return e=Er(22,e,null,t),e.lanes=0,e}function Lc(e,t,n){return qa(t,e.child,null,n),e=Tc(t,t.pendingProps.children),e.flags|=2,t.memoizedState=null,e}function Nh(e,t,n){e.lanes|=t;var a=e.alternate;a!==null&&(a.lanes|=t),Zu(e.return,t,n)}function Ic(e,t,n,a,s,c){var p=e.memoizedState;p===null?e.memoizedState={isBackwards:t,rendering:null,renderingStartTime:0,last:a,tail:n,tailMode:s,treeForkCount:c}:(p.isBackwards=t,p.rendering=null,p.renderingStartTime=0,p.last=a,p.tail=n,p.tailMode=s,p.treeForkCount=c)}function _h(e,t,n){var a=t.pendingProps,s=a.revealOrder,c=a.tail;a=a.children;var p=yt.current,g=(p&2)!==0;if(g?(p=p&1|2,t.flags|=128):p&=1,H(yt,p),Ut(e,t,a,n),a=He?Nl:0,!g&&e!==null&&(e.flags&128)!==0)e:for(e=t.child;e!==null;){if(e.tag===13)e.memoizedState!==null&&Nh(e,n,t);else if(e.tag===19)Nh(e,n,t);else if(e.child!==null){e.child.return=e,e=e.child;continue}if(e===t)break e;for(;e.sibling===null;){if(e.return===null||e.return===t)break e;e=e.return}e.sibling.return=e.return,e=e.sibling}switch(s){case"forwards":for(n=t.child,s=null;n!==null;)e=n.alternate,e!==null&&ts(e)===null&&(s=n),n=n.sibling;n=s,n===null?(s=t.child,t.child=null):(s=n.sibling,n.sibling=null),Ic(t,!1,s,n,c,a);break;case"backwards":case"unstable_legacy-backwards":for(n=null,s=t.child,t.child=null;s!==null;){if(e=s.alternate,e!==null&&ts(e)===null){t.child=s;break}e=s.sibling,s.sibling=n,n=s,s=e}Ic(t,!0,n,null,c,a);break;case"together":Ic(t,!1,null,null,void 0,a);break;default:t.memoizedState=null}return t.child}function En(e,t,n){if(e!==null&&(t.dependencies=e.dependencies),oa|=t.lanes,(n&t.childLanes)===0)if(e!==null){if(Fo(e,t,n,!1),(n&t.childLanes)===0)return null}else return null;if(e!==null&&t.child!==e.child)throw Error(u(153));if(t.child!==null){for(e=t.child,n=vn(e,e.pendingProps),t.child=n,n.return=t;e.sibling!==null;)e=e.sibling,n=n.sibling=vn(e,e.pendingProps),n.return=t;n.sibling=null}return t.child}function Mc(e,t){return(e.lanes&t)!==0?!0:(e=e.dependencies,!!(e!==null&&Qi(e)))}function gk(e,t,n){switch(t.tag){case 3:We(t,t.stateNode.containerInfo),Yn(t,St,e.memoizedState.cache),Ta();break;case 27:case 5:Ae(t);break;case 4:We(t,t.stateNode.containerInfo);break;case 10:Yn(t,t.type,t.memoizedProps.value);break;case 31:if(t.memoizedState!==null)return t.flags|=128,dc(t),null;break;case 13:var a=t.memoizedState;if(a!==null)return a.dehydrated!==null?(ta(t),t.flags|=128,null):(n&t.child.childLanes)!==0?Bh(e,t,n):(ta(t),e=En(e,t,n),e!==null?e.sibling:null);ta(t);break;case 19:var s=(e.flags&128)!==0;if(a=(n&t.childLanes)!==0,a||(Fo(e,t,n,!1),a=(n&t.childLanes)!==0),s){if(a)return _h(e,t,n);t.flags|=128}if(s=t.memoizedState,s!==null&&(s.rendering=null,s.tail=null,s.lastEffect=null),H(yt,yt.current),a)break;return null;case 22:return t.lanes=0,Eh(e,t,n,t.pendingProps);case 24:Yn(t,St,e.memoizedState.cache)}return En(e,t,n)}function Rh(e,t,n){if(e!==null)if(e.memoizedProps!==t.pendingProps)Ft=!0;else{if(!Mc(e,n)&&(t.flags&128)===0)return Ft=!1,gk(e,t,n);Ft=(e.flags&131072)!==0}else Ft=!1,He&&(t.flags&1048576)!==0&&cp(t,Nl,t.index);switch(t.lanes=0,t.tag){case 16:e:{var a=t.pendingProps;if(e=$a(t.elementType),t.type=e,typeof e=="function")Vu(e)?(a=Va(e,a),t.tag=1,t=Dh(null,t,e,a,n)):(t.tag=0,t=jc(null,t,e,a,n));else{if(e!=null){var s=e.$$typeof;if(s===F){t.tag=11,t=yh(null,t,e,a,n);break e}else if(s===J){t.tag=14,t=wh(null,t,e,a,n);break e}}throw t=Ce(e)||e,Error(u(306,t,""))}}return t;case 0:return jc(e,t,t.type,t.pendingProps,n);case 1:return a=t.type,s=Va(a,t.pendingProps),Dh(e,t,a,s,n);case 3:e:{if(We(t,t.stateNode.containerInfo),e===null)throw Error(u(387));a=t.pendingProps;var c=t.memoizedState;s=c.element,lc(e,t),Ll(t,a,null,n);var p=t.memoizedState;if(a=p.cache,Yn(t,St,a),a!==c.cache&&ec(t,[St],n,!0),Tl(),a=p.element,c.isDehydrated)if(c={element:a,isDehydrated:!1,cache:p.cache},t.updateQueue.baseState=c,t.memoizedState=c,t.flags&256){t=Ah(e,t,a,n);break e}else if(a!==s){s=Or(Error(u(424)),t),_l(s),t=Ah(e,t,a,n);break e}else{switch(e=t.stateNode.containerInfo,e.nodeType){case 9:e=e.body;break;default:e=e.nodeName==="HTML"?e.ownerDocument.body:e}for(it=Lr(e.firstChild),Mt=t,He=!0,Jn=null,Tr=!0,n=Ep(t,null,a,n),t.child=n;n;)n.flags=n.flags&-3|4096,n=n.sibling}else{if(Ta(),a===s){t=En(e,t,n);break e}Ut(e,t,a,n)}t=t.child}return t;case 26:return fs(e,t),e===null?(n=Vm(t.type,null,t.pendingProps,null))?t.memoizedState=n:He||(n=t.type,e=t.pendingProps,a=_s(Z.current).createElement(n),a[Nt]=t,a[Wt]=e,qt(a,n,e),mt(a),t.stateNode=a):t.memoizedState=Vm(t.type,e.memoizedProps,t.pendingProps,e.memoizedState),null;case 27:return Ae(t),e===null&&He&&(a=t.stateNode=Um(t.type,t.pendingProps,Z.current),Mt=t,Tr=!0,s=it,ca(t.type)?(vd=s,it=Lr(a.firstChild)):it=s),Ut(e,t,t.pendingProps.children,n),fs(e,t),e===null&&(t.flags|=4194304),t.child;case 5:return e===null&&He&&((s=a=it)&&(a=Hk(a,t.type,t.pendingProps,Tr),a!==null?(t.stateNode=a,Mt=t,it=Lr(a.firstChild),Tr=!1,s=!0):s=!1),s||Xn(t)),Ae(t),s=t.type,c=t.pendingProps,p=e!==null?e.memoizedProps:null,a=c.children,fd(s,c)?a=null:p!==null&&fd(s,p)&&(t.flags|=32),t.memoizedState!==null&&(s=pc(e,t,ik,null,null,n),ai._currentValue=s),fs(e,t),Ut(e,t,a,n),t.child;case 6:return e===null&&He&&((e=n=it)&&(n=Vk(n,t.pendingProps,Tr),n!==null?(t.stateNode=n,Mt=t,it=null,e=!0):e=!1),e||Xn(t)),null;case 13:return Bh(e,t,n);case 4:return We(t,t.stateNode.containerInfo),a=t.pendingProps,e===null?t.child=qa(t,null,a,n):Ut(e,t,a,n),t.child;case 11:return yh(e,t,t.type,t.pendingProps,n);case 7:return Ut(e,t,t.pendingProps,n),t.child;case 8:return Ut(e,t,t.pendingProps.children,n),t.child;case 12:return Ut(e,t,t.pendingProps.children,n),t.child;case 10:return a=t.pendingProps,Yn(t,t.type,a.value),Ut(e,t,a.children,n),t.child;case 9:return s=t.type._context,a=t.pendingProps.children,Ia(t),s=$t(s),a=a(s),t.flags|=1,Ut(e,t,a,n),t.child;case 14:return wh(e,t,t.type,t.pendingProps,n);case 15:return xh(e,t,t.type,t.pendingProps,n);case 19:return _h(e,t,n);case 31:return mk(e,t,n);case 22:return Eh(e,t,n,t.pendingProps);case 24:return Ia(t),a=$t(St),e===null?(s=nc(),s===null&&(s=nt,c=tc(),s.pooledCache=c,c.refCount++,c!==null&&(s.pooledCacheLanes|=n),s=c),t.memoizedState={parent:a,cache:s},oc(t),Yn(t,St,s)):((e.lanes&n)!==0&&(lc(e,t),Ll(t,null,null,n),Tl()),s=e.memoizedState,c=t.memoizedState,s.parent!==a?(s={parent:a,cache:a},t.memoizedState=s,t.lanes===0&&(t.memoizedState=t.updateQueue.baseState=s),Yn(t,St,a)):(a=c.cache,Yn(t,St,a),a!==s.cache&&ec(t,[St],n,!0))),Ut(e,t,t.pendingProps.children,n),t.child;case 29:throw t.pendingProps}throw Error(u(156,t.tag))}function Sn(e){e.flags|=4}function $c(e,t,n,a,s){if((t=(e.mode&32)!==0)&&(t=!1),t){if(e.flags|=16777216,(s&335544128)===s)if(e.stateNode.complete)e.flags|=8192;else if(om())e.flags|=8192;else throw Ua=Yi,ac}else e.flags&=-16777217}function jh(e,t){if(t.type!=="stylesheet"||(t.state.loading&4)!==0)e.flags&=-16777217;else if(e.flags|=16777216,!Xm(t))if(om())e.flags|=8192;else throw Ua=Yi,ac}function hs(e,t){t!==null&&(e.flags|=4),e.flags&16384&&(t=e.tag!==22?Di():536870912,e.lanes|=t,Lo|=t)}function Hl(e,t){if(!He)switch(e.tailMode){case"hidden":t=e.tail;for(var n=null;t!==null;)t.alternate!==null&&(n=t),t=t.sibling;n===null?e.tail=null:n.sibling=null;break;case"collapsed":n=e.tail;for(var a=null;n!==null;)n.alternate!==null&&(a=n),n=n.sibling;a===null?t||e.tail===null?e.tail=null:e.tail.sibling=null:a.sibling=null}}function st(e){var t=e.alternate!==null&&e.alternate.child===e.child,n=0,a=0;if(t)for(var s=e.child;s!==null;)n|=s.lanes|s.childLanes,a|=s.subtreeFlags&65011712,a|=s.flags&65011712,s.return=e,s=s.sibling;else for(s=e.child;s!==null;)n|=s.lanes|s.childLanes,a|=s.subtreeFlags,a|=s.flags,s.return=e,s=s.sibling;return e.subtreeFlags|=a,e.childLanes=n,t}function vk(e,t,n){var a=t.pendingProps;switch(Ju(t),t.tag){case 16:case 15:case 0:case 11:case 7:case 8:case 12:case 9:case 14:return st(t),null;case 1:return st(t),null;case 3:return n=t.stateNode,a=null,e!==null&&(a=e.memoizedState.cache),t.memoizedState.cache!==a&&(t.flags|=2048),yn(St),Me(),n.pendingContext&&(n.context=n.pendingContext,n.pendingContext=null),(e===null||e.child===null)&&(Co(t)?Sn(t):e===null||e.memoizedState.isDehydrated&&(t.flags&256)===0||(t.flags|=1024,Yu())),st(t),null;case 26:var s=t.type,c=t.memoizedState;return e===null?(Sn(t),c!==null?(st(t),jh(t,c)):(st(t),$c(t,s,null,a,n))):c?c!==e.memoizedState?(Sn(t),st(t),jh(t,c)):(st(t),t.flags&=-16777217):(e=e.memoizedProps,e!==a&&Sn(t),st(t),$c(t,s,e,a,n)),null;case 27:if(Be(t),n=Z.current,s=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&Sn(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return st(t),null}e=ee.current,Co(t)?fp(t):(e=Um(s,a,n),t.stateNode=e,Sn(t))}return st(t),null;case 5:if(Be(t),s=t.type,e!==null&&t.stateNode!=null)e.memoizedProps!==a&&Sn(t);else{if(!a){if(t.stateNode===null)throw Error(u(166));return st(t),null}if(c=ee.current,Co(t))fp(t);else{var p=_s(Z.current);switch(c){case 1:c=p.createElementNS("http://www.w3.org/2000/svg",s);break;case 2:c=p.createElementNS("http://www.w3.org/1998/Math/MathML",s);break;default:switch(s){case"svg":c=p.createElementNS("http://www.w3.org/2000/svg",s);break;case"math":c=p.createElementNS("http://www.w3.org/1998/Math/MathML",s);break;case"script":c=p.createElement("div"),c.innerHTML="<script><\/script>",c=c.removeChild(c.firstChild);break;case"select":c=typeof a.is=="string"?p.createElement("select",{is:a.is}):p.createElement("select"),a.multiple?c.multiple=!0:a.size&&(c.size=a.size);break;default:c=typeof a.is=="string"?p.createElement(s,{is:a.is}):p.createElement(s)}}c[Nt]=t,c[Wt]=a;e:for(p=t.child;p!==null;){if(p.tag===5||p.tag===6)c.appendChild(p.stateNode);else if(p.tag!==4&&p.tag!==27&&p.child!==null){p.child.return=p,p=p.child;continue}if(p===t)break e;for(;p.sibling===null;){if(p.return===null||p.return===t)break e;p=p.return}p.sibling.return=p.return,p=p.sibling}t.stateNode=c;e:switch(qt(c,s,a),s){case"button":case"input":case"select":case"textarea":a=!!a.autoFocus;break e;case"img":a=!0;break e;default:a=!1}a&&Sn(t)}}return st(t),$c(t,t.type,e===null?null:e.memoizedProps,t.pendingProps,n),null;case 6:if(e&&t.stateNode!=null)e.memoizedProps!==a&&Sn(t);else{if(typeof a!="string"&&t.stateNode===null)throw Error(u(166));if(e=Z.current,Co(t)){if(e=t.stateNode,n=t.memoizedProps,a=null,s=Mt,s!==null)switch(s.tag){case 27:case 5:a=s.memoizedProps}e[Nt]=t,e=!!(e.nodeValue===n||a!==null&&a.suppressHydrationWarning===!0||_m(e.nodeValue,n)),e||Xn(t,!0)}else e=_s(e).createTextNode(a),e[Nt]=t,t.stateNode=e}return st(t),null;case 31:if(n=t.memoizedState,e===null||e.memoizedState!==null){if(a=Co(t),n!==null){if(e===null){if(!a)throw Error(u(318));if(e=t.memoizedState,e=e!==null?e.dehydrated:null,!e)throw Error(u(557));e[Nt]=t}else Ta(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;st(t),e=!1}else n=Yu(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=n),e=!0;if(!e)return t.flags&256?(Cr(t),t):(Cr(t),null);if((t.flags&128)!==0)throw Error(u(558))}return st(t),null;case 13:if(a=t.memoizedState,e===null||e.memoizedState!==null&&e.memoizedState.dehydrated!==null){if(s=Co(t),a!==null&&a.dehydrated!==null){if(e===null){if(!s)throw Error(u(318));if(s=t.memoizedState,s=s!==null?s.dehydrated:null,!s)throw Error(u(317));s[Nt]=t}else Ta(),(t.flags&128)===0&&(t.memoizedState=null),t.flags|=4;st(t),s=!1}else s=Yu(),e!==null&&e.memoizedState!==null&&(e.memoizedState.hydrationErrors=s),s=!0;if(!s)return t.flags&256?(Cr(t),t):(Cr(t),null)}return Cr(t),(t.flags&128)!==0?(t.lanes=n,t):(n=a!==null,e=e!==null&&e.memoizedState!==null,n&&(a=t.child,s=null,a.alternate!==null&&a.alternate.memoizedState!==null&&a.alternate.memoizedState.cachePool!==null&&(s=a.alternate.memoizedState.cachePool.pool),c=null,a.memoizedState!==null&&a.memoizedState.cachePool!==null&&(c=a.memoizedState.cachePool.pool),c!==s&&(a.flags|=2048)),n!==e&&n&&(t.child.flags|=8192),hs(t,t.updateQueue),st(t),null);case 4:return Me(),e===null&&id(t.stateNode.containerInfo),st(t),null;case 10:return yn(t.type),st(t),null;case 19:if(P(yt),a=t.memoizedState,a===null)return st(t),null;if(s=(t.flags&128)!==0,c=a.rendering,c===null)if(s)Hl(a,!1);else{if(vt!==0||e!==null&&(e.flags&128)!==0)for(e=t.child;e!==null;){if(c=ts(e),c!==null){for(t.flags|=128,Hl(a,!1),e=c.updateQueue,t.updateQueue=e,hs(t,e),t.subtreeFlags=0,e=n,n=t.child;n!==null;)ip(n,e),n=n.sibling;return H(yt,yt.current&1|2),He&&bn(t,a.treeForkCount),t.child}e=e.sibling}a.tail!==null&&Bt()>ks&&(t.flags|=128,s=!0,Hl(a,!1),t.lanes=4194304)}else{if(!s)if(e=ts(c),e!==null){if(t.flags|=128,s=!0,e=e.updateQueue,t.updateQueue=e,hs(t,e),Hl(a,!0),a.tail===null&&a.tailMode==="hidden"&&!c.alternate&&!He)return st(t),null}else 2*Bt()-a.renderingStartTime>ks&&n!==536870912&&(t.flags|=128,s=!0,Hl(a,!1),t.lanes=4194304);a.isBackwards?(c.sibling=t.child,t.child=c):(e=a.last,e!==null?e.sibling=c:t.child=c,a.last=c)}return a.tail!==null?(e=a.tail,a.rendering=e,a.tail=e.sibling,a.renderingStartTime=Bt(),e.sibling=null,n=yt.current,H(yt,s?n&1|2:n&1),He&&bn(t,a.treeForkCount),e):(st(t),null);case 22:case 23:return Cr(t),cc(),a=t.memoizedState!==null,e!==null?e.memoizedState!==null!==a&&(t.flags|=8192):a&&(t.flags|=8192),a?(n&536870912)!==0&&(t.flags&128)===0&&(st(t),t.subtreeFlags&6&&(t.flags|=8192)):st(t),n=t.updateQueue,n!==null&&hs(t,n.retryQueue),n=null,e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),a=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(a=t.memoizedState.cachePool.pool),a!==n&&(t.flags|=2048),e!==null&&P(Ma),null;case 24:return n=null,e!==null&&(n=e.memoizedState.cache),t.memoizedState.cache!==n&&(t.flags|=2048),yn(St),st(t),null;case 25:return null;case 30:return null}throw Error(u(156,t.tag))}function bk(e,t){switch(Ju(t),t.tag){case 1:return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 3:return yn(St),Me(),e=t.flags,(e&65536)!==0&&(e&128)===0?(t.flags=e&-65537|128,t):null;case 26:case 27:case 5:return Be(t),null;case 31:if(t.memoizedState!==null){if(Cr(t),t.alternate===null)throw Error(u(340));Ta()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 13:if(Cr(t),e=t.memoizedState,e!==null&&e.dehydrated!==null){if(t.alternate===null)throw Error(u(340));Ta()}return e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 19:return P(yt),null;case 4:return Me(),null;case 10:return yn(t.type),null;case 22:case 23:return Cr(t),cc(),e!==null&&P(Ma),e=t.flags,e&65536?(t.flags=e&-65537|128,t):null;case 24:return yn(St),null;case 25:return null;default:return null}}function Oh(e,t){switch(Ju(t),t.tag){case 3:yn(St),Me();break;case 26:case 27:case 5:Be(t);break;case 4:Me();break;case 31:t.memoizedState!==null&&Cr(t);break;case 13:Cr(t);break;case 19:P(yt);break;case 10:yn(t.type);break;case 22:case 23:Cr(t),cc(),e!==null&&P(Ma);break;case 24:yn(St)}}function Vl(e,t){try{var n=t.updateQueue,a=n!==null?n.lastEffect:null;if(a!==null){var s=a.next;n=s;do{if((n.tag&e)===e){a=void 0;var c=n.create,p=n.inst;a=c(),p.destroy=a}n=n.next}while(n!==s)}}catch(g){Ze(t,t.return,g)}}function na(e,t,n){try{var a=t.updateQueue,s=a!==null?a.lastEffect:null;if(s!==null){var c=s.next;a=c;do{if((a.tag&e)===e){var p=a.inst,g=p.destroy;if(g!==void 0){p.destroy=void 0,s=t;var w=n,R=g;try{R()}catch(M){Ze(s,w,M)}}}a=a.next}while(a!==c)}}catch(M){Ze(t,t.return,M)}}function zh(e){var t=e.updateQueue;if(t!==null){var n=e.stateNode;try{Cp(t,n)}catch(a){Ze(e,e.return,a)}}}function Ph(e,t,n){n.props=Va(e.type,e.memoizedProps),n.state=e.memoizedState;try{n.componentWillUnmount()}catch(a){Ze(e,t,a)}}function Wl(e,t){try{var n=e.ref;if(n!==null){switch(e.tag){case 26:case 27:case 5:var a=e.stateNode;break;case 30:a=e.stateNode;break;default:a=e.stateNode}typeof n=="function"?e.refCleanup=n(a):n.current=a}}catch(s){Ze(e,t,s)}}function an(e,t){var n=e.ref,a=e.refCleanup;if(n!==null)if(typeof a=="function")try{a()}catch(s){Ze(e,t,s)}finally{e.refCleanup=null,e=e.alternate,e!=null&&(e.refCleanup=null)}else if(typeof n=="function")try{n(null)}catch(s){Ze(e,t,s)}else n.current=null}function Th(e){var t=e.type,n=e.memoizedProps,a=e.stateNode;try{e:switch(t){case"button":case"input":case"select":case"textarea":n.autoFocus&&a.focus();break e;case"img":n.src?a.src=n.src:n.srcSet&&(a.srcset=n.srcSet)}}catch(s){Ze(e,e.return,s)}}function Uc(e,t,n){try{var a=e.stateNode;Lk(a,e.type,n,t),a[Wt]=t}catch(s){Ze(e,e.return,s)}}function Lh(e){return e.tag===5||e.tag===3||e.tag===26||e.tag===27&&ca(e.type)||e.tag===4}function qc(e){e:for(;;){for(;e.sibling===null;){if(e.return===null||Lh(e.return))return null;e=e.return}for(e.sibling.return=e.return,e=e.sibling;e.tag!==5&&e.tag!==6&&e.tag!==18;){if(e.tag===27&&ca(e.type)||e.flags&2||e.child===null||e.tag===4)continue e;e.child.return=e,e=e.child}if(!(e.flags&2))return e.stateNode}}function Hc(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?(n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n).insertBefore(e,t):(t=n.nodeType===9?n.body:n.nodeName==="HTML"?n.ownerDocument.body:n,t.appendChild(e),n=n._reactRootContainer,n!=null||t.onclick!==null||(t.onclick=mn));else if(a!==4&&(a===27&&ca(e.type)&&(n=e.stateNode,t=null),e=e.child,e!==null))for(Hc(e,t,n),e=e.sibling;e!==null;)Hc(e,t,n),e=e.sibling}function ms(e,t,n){var a=e.tag;if(a===5||a===6)e=e.stateNode,t?n.insertBefore(e,t):n.appendChild(e);else if(a!==4&&(a===27&&ca(e.type)&&(n=e.stateNode),e=e.child,e!==null))for(ms(e,t,n),e=e.sibling;e!==null;)ms(e,t,n),e=e.sibling}function Ih(e){var t=e.stateNode,n=e.memoizedProps;try{for(var a=e.type,s=t.attributes;s.length;)t.removeAttributeNode(s[0]);qt(t,a,n),t[Nt]=e,t[Wt]=n}catch(c){Ze(e,e.return,c)}}var Cn=!1,Dt=!1,Vc=!1,Mh=typeof WeakSet=="function"?WeakSet:Set,Lt=null;function kk(e,t){if(e=e.containerInfo,cd=Ls,e=Gf(e),Lu(e)){if("selectionStart"in e)var n={start:e.selectionStart,end:e.selectionEnd};else e:{n=(n=e.ownerDocument)&&n.defaultView||window;var a=n.getSelection&&n.getSelection();if(a&&a.rangeCount!==0){n=a.anchorNode;var s=a.anchorOffset,c=a.focusNode;a=a.focusOffset;try{n.nodeType,c.nodeType}catch{n=null;break e}var p=0,g=-1,w=-1,R=0,M=0,W=e,O=null;t:for(;;){for(var T;W!==n||s!==0&&W.nodeType!==3||(g=p+s),W!==c||a!==0&&W.nodeType!==3||(w=p+a),W.nodeType===3&&(p+=W.nodeValue.length),(T=W.firstChild)!==null;)O=W,W=T;for(;;){if(W===e)break t;if(O===n&&++R===s&&(g=p),O===c&&++M===a&&(w=p),(T=W.nextSibling)!==null)break;W=O,O=W.parentNode}W=T}n=g===-1||w===-1?null:{start:g,end:w}}else n=null}n=n||{start:0,end:0}}else n=null;for(dd={focusedElem:e,selectionRange:n},Ls=!1,Lt=t;Lt!==null;)if(t=Lt,e=t.child,(t.subtreeFlags&1028)!==0&&e!==null)e.return=t,Lt=e;else for(;Lt!==null;){switch(t=Lt,c=t.alternate,e=t.flags,t.tag){case 0:if((e&4)!==0&&(e=t.updateQueue,e=e!==null?e.events:null,e!==null))for(n=0;n<e.length;n++)s=e[n],s.ref.impl=s.nextImpl;break;case 11:case 15:break;case 1:if((e&1024)!==0&&c!==null){e=void 0,n=t,s=c.memoizedProps,c=c.memoizedState,a=n.stateNode;try{var ie=Va(n.type,s);e=a.getSnapshotBeforeUpdate(ie,c),a.__reactInternalSnapshotBeforeUpdate=e}catch(Ee){Ze(n,n.return,Ee)}}break;case 3:if((e&1024)!==0){if(e=t.stateNode.containerInfo,n=e.nodeType,n===9)hd(e);else if(n===1)switch(e.nodeName){case"HEAD":case"HTML":case"BODY":hd(e);break;default:e.textContent=""}}break;case 5:case 26:case 27:case 6:case 4:case 17:break;default:if((e&1024)!==0)throw Error(u(163))}if(e=t.sibling,e!==null){e.return=t.return,Lt=e;break}Lt=t.return}}function $h(e,t,n){var a=n.flags;switch(n.tag){case 0:case 11:case 15:Dn(e,n),a&4&&Vl(5,n);break;case 1:if(Dn(e,n),a&4)if(e=n.stateNode,t===null)try{e.componentDidMount()}catch(p){Ze(n,n.return,p)}else{var s=Va(n.type,t.memoizedProps);t=t.memoizedState;try{e.componentDidUpdate(s,t,e.__reactInternalSnapshotBeforeUpdate)}catch(p){Ze(n,n.return,p)}}a&64&&zh(n),a&512&&Wl(n,n.return);break;case 3:if(Dn(e,n),a&64&&(e=n.updateQueue,e!==null)){if(t=null,n.child!==null)switch(n.child.tag){case 27:case 5:t=n.child.stateNode;break;case 1:t=n.child.stateNode}try{Cp(e,t)}catch(p){Ze(n,n.return,p)}}break;case 27:t===null&&a&4&&Ih(n);case 26:case 5:Dn(e,n),t===null&&a&4&&Th(n),a&512&&Wl(n,n.return);break;case 12:Dn(e,n);break;case 31:Dn(e,n),a&4&&Hh(e,n);break;case 13:Dn(e,n),a&4&&Vh(e,n),a&64&&(e=n.memoizedState,e!==null&&(e=e.dehydrated,e!==null&&(n=Ak.bind(null,n),Wk(e,n))));break;case 22:if(a=n.memoizedState!==null||Cn,!a){t=t!==null&&t.memoizedState!==null||Dt,s=Cn;var c=Dt;Cn=a,(Dt=t)&&!c?An(e,n,(n.subtreeFlags&8772)!==0):Dn(e,n),Cn=s,Dt=c}break;case 30:break;default:Dn(e,n)}}function Uh(e){var t=e.alternate;t!==null&&(e.alternate=null,Uh(t)),e.child=null,e.deletions=null,e.sibling=null,e.tag===5&&(t=e.stateNode,t!==null&&fo(t)),e.stateNode=null,e.return=null,e.dependencies=null,e.memoizedProps=null,e.memoizedState=null,e.pendingProps=null,e.stateNode=null,e.updateQueue=null}var dt=null,cr=!1;function Fn(e,t,n){for(n=n.child;n!==null;)qh(e,t,n),n=n.sibling}function qh(e,t,n){if(Yt&&typeof Yt.onCommitFiberUnmount=="function")try{Yt.onCommitFiberUnmount(Mn,n)}catch{}switch(n.tag){case 26:Dt||an(n,t),Fn(e,t,n),n.memoizedState?n.memoizedState.count--:n.stateNode&&(n=n.stateNode,n.parentNode.removeChild(n));break;case 27:Dt||an(n,t);var a=dt,s=cr;ca(n.type)&&(dt=n.stateNode,cr=!1),Fn(e,t,n),ti(n.stateNode),dt=a,cr=s;break;case 5:Dt||an(n,t);case 6:if(a=dt,s=cr,dt=null,Fn(e,t,n),dt=a,cr=s,dt!==null)if(cr)try{(dt.nodeType===9?dt.body:dt.nodeName==="HTML"?dt.ownerDocument.body:dt).removeChild(n.stateNode)}catch(c){Ze(n,t,c)}else try{dt.removeChild(n.stateNode)}catch(c){Ze(n,t,c)}break;case 18:dt!==null&&(cr?(e=dt,Tm(e.nodeType===9?e.body:e.nodeName==="HTML"?e.ownerDocument.body:e,n.stateNode),Wo(e)):Tm(dt,n.stateNode));break;case 4:a=dt,s=cr,dt=n.stateNode.containerInfo,cr=!0,Fn(e,t,n),dt=a,cr=s;break;case 0:case 11:case 14:case 15:na(2,n,t),Dt||na(4,n,t),Fn(e,t,n);break;case 1:Dt||(an(n,t),a=n.stateNode,typeof a.componentWillUnmount=="function"&&Ph(n,t,a)),Fn(e,t,n);break;case 21:Fn(e,t,n);break;case 22:Dt=(a=Dt)||n.memoizedState!==null,Fn(e,t,n),Dt=a;break;default:Fn(e,t,n)}}function Hh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null))){e=e.dehydrated;try{Wo(e)}catch(n){Ze(t,t.return,n)}}}function Vh(e,t){if(t.memoizedState===null&&(e=t.alternate,e!==null&&(e=e.memoizedState,e!==null&&(e=e.dehydrated,e!==null))))try{Wo(e)}catch(n){Ze(t,t.return,n)}}function yk(e){switch(e.tag){case 31:case 13:case 19:var t=e.stateNode;return t===null&&(t=e.stateNode=new Mh),t;case 22:return e=e.stateNode,t=e._retryCache,t===null&&(t=e._retryCache=new Mh),t;default:throw Error(u(435,e.tag))}}function gs(e,t){var n=yk(e);t.forEach(function(a){if(!n.has(a)){n.add(a);var s=Bk.bind(null,e,a);a.then(s,s)}})}function dr(e,t){var n=t.deletions;if(n!==null)for(var a=0;a<n.length;a++){var s=n[a],c=e,p=t,g=p;e:for(;g!==null;){switch(g.tag){case 27:if(ca(g.type)){dt=g.stateNode,cr=!1;break e}break;case 5:dt=g.stateNode,cr=!1;break e;case 3:case 4:dt=g.stateNode.containerInfo,cr=!0;break e}g=g.return}if(dt===null)throw Error(u(160));qh(c,p,s),dt=null,cr=!1,c=s.alternate,c!==null&&(c.return=null),s.return=null}if(t.subtreeFlags&13886)for(t=t.child;t!==null;)Wh(t,e),t=t.sibling}var Yr=null;function Wh(e,t){var n=e.alternate,a=e.flags;switch(e.tag){case 0:case 11:case 14:case 15:dr(t,e),fr(e),a&4&&(na(3,e,e.return),Vl(3,e),na(5,e,e.return));break;case 1:dr(t,e),fr(e),a&512&&(Dt||n===null||an(n,n.return)),a&64&&Cn&&(e=e.updateQueue,e!==null&&(a=e.callbacks,a!==null&&(n=e.shared.hiddenCallbacks,e.shared.hiddenCallbacks=n===null?a:n.concat(a))));break;case 26:var s=Yr;if(dr(t,e),fr(e),a&512&&(Dt||n===null||an(n,n.return)),a&4){var c=n!==null?n.memoizedState:null;if(a=e.memoizedState,n===null)if(a===null)if(e.stateNode===null){e:{a=e.type,n=e.memoizedProps,s=s.ownerDocument||s;t:switch(a){case"title":c=s.getElementsByTagName("title")[0],(!c||c[fn]||c[Nt]||c.namespaceURI==="http://www.w3.org/2000/svg"||c.hasAttribute("itemprop"))&&(c=s.createElement(a),s.head.insertBefore(c,s.querySelector("head > title"))),qt(c,a,n),c[Nt]=e,mt(c),a=c;break e;case"link":var p=Km("link","href",s).get(a+(n.href||""));if(p){for(var g=0;g<p.length;g++)if(c=p[g],c.getAttribute("href")===(n.href==null||n.href===""?null:n.href)&&c.getAttribute("rel")===(n.rel==null?null:n.rel)&&c.getAttribute("title")===(n.title==null?null:n.title)&&c.getAttribute("crossorigin")===(n.crossOrigin==null?null:n.crossOrigin)){p.splice(g,1);break t}}c=s.createElement(a),qt(c,a,n),s.head.appendChild(c);break;case"meta":if(p=Km("meta","content",s).get(a+(n.content||""))){for(g=0;g<p.length;g++)if(c=p[g],c.getAttribute("content")===(n.content==null?null:""+n.content)&&c.getAttribute("name")===(n.name==null?null:n.name)&&c.getAttribute("property")===(n.property==null?null:n.property)&&c.getAttribute("http-equiv")===(n.httpEquiv==null?null:n.httpEquiv)&&c.getAttribute("charset")===(n.charSet==null?null:n.charSet)){p.splice(g,1);break t}}c=s.createElement(a),qt(c,a,n),s.head.appendChild(c);break;default:throw Error(u(468,a))}c[Nt]=e,mt(c),a=c}e.stateNode=a}else Jm(s,e.type,e.stateNode);else e.stateNode=Qm(s,a,e.memoizedProps);else c!==a?(c===null?n.stateNode!==null&&(n=n.stateNode,n.parentNode.removeChild(n)):c.count--,a===null?Jm(s,e.type,e.stateNode):Qm(s,a,e.memoizedProps)):a===null&&e.stateNode!==null&&Uc(e,e.memoizedProps,n.memoizedProps)}break;case 27:dr(t,e),fr(e),a&512&&(Dt||n===null||an(n,n.return)),n!==null&&a&4&&Uc(e,e.memoizedProps,n.memoizedProps);break;case 5:if(dr(t,e),fr(e),a&512&&(Dt||n===null||an(n,n.return)),e.flags&32){s=e.stateNode;try{ye(s,"")}catch(ie){Ze(e,e.return,ie)}}a&4&&e.stateNode!=null&&(s=e.memoizedProps,Uc(e,s,n!==null?n.memoizedProps:s)),a&1024&&(Vc=!0);break;case 6:if(dr(t,e),fr(e),a&4){if(e.stateNode===null)throw Error(u(162));a=e.memoizedProps,n=e.stateNode;try{n.nodeValue=a}catch(ie){Ze(e,e.return,ie)}}break;case 3:if(Os=null,s=Yr,Yr=Rs(t.containerInfo),dr(t,e),Yr=s,fr(e),a&4&&n!==null&&n.memoizedState.isDehydrated)try{Wo(t.containerInfo)}catch(ie){Ze(e,e.return,ie)}Vc&&(Vc=!1,Qh(e));break;case 4:a=Yr,Yr=Rs(e.stateNode.containerInfo),dr(t,e),fr(e),Yr=a;break;case 12:dr(t,e),fr(e);break;case 31:dr(t,e),fr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,gs(e,a)));break;case 13:dr(t,e),fr(e),e.child.flags&8192&&e.memoizedState!==null!=(n!==null&&n.memoizedState!==null)&&(bs=Bt()),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,gs(e,a)));break;case 22:s=e.memoizedState!==null;var w=n!==null&&n.memoizedState!==null,R=Cn,M=Dt;if(Cn=R||s,Dt=M||w,dr(t,e),Dt=M,Cn=R,fr(e),a&8192)e:for(t=e.stateNode,t._visibility=s?t._visibility&-2:t._visibility|1,s&&(n===null||w||Cn||Dt||Wa(e)),n=null,t=e;;){if(t.tag===5||t.tag===26){if(n===null){w=n=t;try{if(c=w.stateNode,s)p=c.style,typeof p.setProperty=="function"?p.setProperty("display","none","important"):p.display="none";else{g=w.stateNode;var W=w.memoizedProps.style,O=W!=null&&W.hasOwnProperty("display")?W.display:null;g.style.display=O==null||typeof O=="boolean"?"":(""+O).trim()}}catch(ie){Ze(w,w.return,ie)}}}else if(t.tag===6){if(n===null){w=t;try{w.stateNode.nodeValue=s?"":w.memoizedProps}catch(ie){Ze(w,w.return,ie)}}}else if(t.tag===18){if(n===null){w=t;try{var T=w.stateNode;s?Lm(T,!0):Lm(w.stateNode,!1)}catch(ie){Ze(w,w.return,ie)}}}else if((t.tag!==22&&t.tag!==23||t.memoizedState===null||t===e)&&t.child!==null){t.child.return=t,t=t.child;continue}if(t===e)break e;for(;t.sibling===null;){if(t.return===null||t.return===e)break e;n===t&&(n=null),t=t.return}n===t&&(n=null),t.sibling.return=t.return,t=t.sibling}a&4&&(a=e.updateQueue,a!==null&&(n=a.retryQueue,n!==null&&(a.retryQueue=null,gs(e,n))));break;case 19:dr(t,e),fr(e),a&4&&(a=e.updateQueue,a!==null&&(e.updateQueue=null,gs(e,a)));break;case 30:break;case 21:break;default:dr(t,e),fr(e)}}function fr(e){var t=e.flags;if(t&2){try{for(var n,a=e.return;a!==null;){if(Lh(a)){n=a;break}a=a.return}if(n==null)throw Error(u(160));switch(n.tag){case 27:var s=n.stateNode,c=qc(e);ms(e,c,s);break;case 5:var p=n.stateNode;n.flags&32&&(ye(p,""),n.flags&=-33);var g=qc(e);ms(e,g,p);break;case 3:case 4:var w=n.stateNode.containerInfo,R=qc(e);Hc(e,R,w);break;default:throw Error(u(161))}}catch(M){Ze(e,e.return,M)}e.flags&=-3}t&4096&&(e.flags&=-4097)}function Qh(e){if(e.subtreeFlags&1024)for(e=e.child;e!==null;){var t=e;Qh(t),t.tag===5&&t.flags&1024&&t.stateNode.reset(),e=e.sibling}}function Dn(e,t){if(t.subtreeFlags&8772)for(t=t.child;t!==null;)$h(e,t.alternate,t),t=t.sibling}function Wa(e){for(e=e.child;e!==null;){var t=e;switch(t.tag){case 0:case 11:case 14:case 15:na(4,t,t.return),Wa(t);break;case 1:an(t,t.return);var n=t.stateNode;typeof n.componentWillUnmount=="function"&&Ph(t,t.return,n),Wa(t);break;case 27:ti(t.stateNode);case 26:case 5:an(t,t.return),Wa(t);break;case 22:t.memoizedState===null&&Wa(t);break;case 30:Wa(t);break;default:Wa(t)}e=e.sibling}}function An(e,t,n){for(n=n&&(t.subtreeFlags&8772)!==0,t=t.child;t!==null;){var a=t.alternate,s=e,c=t,p=c.flags;switch(c.tag){case 0:case 11:case 15:An(s,c,n),Vl(4,c);break;case 1:if(An(s,c,n),a=c,s=a.stateNode,typeof s.componentDidMount=="function")try{s.componentDidMount()}catch(R){Ze(a,a.return,R)}if(a=c,s=a.updateQueue,s!==null){var g=a.stateNode;try{var w=s.shared.hiddenCallbacks;if(w!==null)for(s.shared.hiddenCallbacks=null,s=0;s<w.length;s++)Sp(w[s],g)}catch(R){Ze(a,a.return,R)}}n&&p&64&&zh(c),Wl(c,c.return);break;case 27:Ih(c);case 26:case 5:An(s,c,n),n&&a===null&&p&4&&Th(c),Wl(c,c.return);break;case 12:An(s,c,n);break;case 31:An(s,c,n),n&&p&4&&Hh(s,c);break;case 13:An(s,c,n),n&&p&4&&Vh(s,c);break;case 22:c.memoizedState===null&&An(s,c,n),Wl(c,c.return);break;case 30:break;default:An(s,c,n)}t=t.sibling}}function Wc(e,t){var n=null;e!==null&&e.memoizedState!==null&&e.memoizedState.cachePool!==null&&(n=e.memoizedState.cachePool.pool),e=null,t.memoizedState!==null&&t.memoizedState.cachePool!==null&&(e=t.memoizedState.cachePool.pool),e!==n&&(e!=null&&e.refCount++,n!=null&&Rl(n))}function Qc(e,t){e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Rl(e))}function Gr(e,t,n,a){if(t.subtreeFlags&10256)for(t=t.child;t!==null;)Kh(e,t,n,a),t=t.sibling}function Kh(e,t,n,a){var s=t.flags;switch(t.tag){case 0:case 11:case 15:Gr(e,t,n,a),s&2048&&Vl(9,t);break;case 1:Gr(e,t,n,a);break;case 3:Gr(e,t,n,a),s&2048&&(e=null,t.alternate!==null&&(e=t.alternate.memoizedState.cache),t=t.memoizedState.cache,t!==e&&(t.refCount++,e!=null&&Rl(e)));break;case 12:if(s&2048){Gr(e,t,n,a),e=t.stateNode;try{var c=t.memoizedProps,p=c.id,g=c.onPostCommit;typeof g=="function"&&g(p,t.alternate===null?"mount":"update",e.passiveEffectDuration,-0)}catch(w){Ze(t,t.return,w)}}else Gr(e,t,n,a);break;case 31:Gr(e,t,n,a);break;case 13:Gr(e,t,n,a);break;case 23:break;case 22:c=t.stateNode,p=t.alternate,t.memoizedState!==null?c._visibility&2?Gr(e,t,n,a):Ql(e,t):c._visibility&2?Gr(e,t,n,a):(c._visibility|=2,zo(e,t,n,a,(t.subtreeFlags&10256)!==0||!1)),s&2048&&Wc(p,t);break;case 24:Gr(e,t,n,a),s&2048&&Qc(t.alternate,t);break;default:Gr(e,t,n,a)}}function zo(e,t,n,a,s){for(s=s&&((t.subtreeFlags&10256)!==0||!1),t=t.child;t!==null;){var c=e,p=t,g=n,w=a,R=p.flags;switch(p.tag){case 0:case 11:case 15:zo(c,p,g,w,s),Vl(8,p);break;case 23:break;case 22:var M=p.stateNode;p.memoizedState!==null?M._visibility&2?zo(c,p,g,w,s):Ql(c,p):(M._visibility|=2,zo(c,p,g,w,s)),s&&R&2048&&Wc(p.alternate,p);break;case 24:zo(c,p,g,w,s),s&&R&2048&&Qc(p.alternate,p);break;default:zo(c,p,g,w,s)}t=t.sibling}}function Ql(e,t){if(t.subtreeFlags&10256)for(t=t.child;t!==null;){var n=e,a=t,s=a.flags;switch(a.tag){case 22:Ql(n,a),s&2048&&Wc(a.alternate,a);break;case 24:Ql(n,a),s&2048&&Qc(a.alternate,a);break;default:Ql(n,a)}t=t.sibling}}var Kl=8192;function Po(e,t,n){if(e.subtreeFlags&Kl)for(e=e.child;e!==null;)Jh(e,t,n),e=e.sibling}function Jh(e,t,n){switch(e.tag){case 26:Po(e,t,n),e.flags&Kl&&e.memoizedState!==null&&ay(n,Yr,e.memoizedState,e.memoizedProps);break;case 5:Po(e,t,n);break;case 3:case 4:var a=Yr;Yr=Rs(e.stateNode.containerInfo),Po(e,t,n),Yr=a;break;case 22:e.memoizedState===null&&(a=e.alternate,a!==null&&a.memoizedState!==null?(a=Kl,Kl=16777216,Po(e,t,n),Kl=a):Po(e,t,n));break;default:Po(e,t,n)}}function Xh(e){var t=e.alternate;if(t!==null&&(e=t.child,e!==null)){t.child=null;do t=e.sibling,e.sibling=null,e=t;while(e!==null)}}function Jl(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Lt=a,Gh(a,e)}Xh(e)}if(e.subtreeFlags&10256)for(e=e.child;e!==null;)Yh(e),e=e.sibling}function Yh(e){switch(e.tag){case 0:case 11:case 15:Jl(e),e.flags&2048&&na(9,e,e.return);break;case 3:Jl(e);break;case 12:Jl(e);break;case 22:var t=e.stateNode;e.memoizedState!==null&&t._visibility&2&&(e.return===null||e.return.tag!==13)?(t._visibility&=-3,vs(e)):Jl(e);break;default:Jl(e)}}function vs(e){var t=e.deletions;if((e.flags&16)!==0){if(t!==null)for(var n=0;n<t.length;n++){var a=t[n];Lt=a,Gh(a,e)}Xh(e)}for(e=e.child;e!==null;){switch(t=e,t.tag){case 0:case 11:case 15:na(8,t,t.return),vs(t);break;case 22:n=t.stateNode,n._visibility&2&&(n._visibility&=-3,vs(t));break;default:vs(t)}e=e.sibling}}function Gh(e,t){for(;Lt!==null;){var n=Lt;switch(n.tag){case 0:case 11:case 15:na(8,n,t);break;case 23:case 22:if(n.memoizedState!==null&&n.memoizedState.cachePool!==null){var a=n.memoizedState.cachePool.pool;a!=null&&a.refCount++}break;case 24:Rl(n.memoizedState.cache)}if(a=n.child,a!==null)a.return=n,Lt=a;else e:for(n=e;Lt!==null;){a=Lt;var s=a.sibling,c=a.return;if(Uh(a),a===n){Lt=null;break e}if(s!==null){s.return=c,Lt=s;break e}Lt=c}}}var wk={getCacheForType:function(e){var t=$t(St),n=t.data.get(e);return n===void 0&&(n=e(),t.data.set(e,n)),n},cacheSignal:function(){return $t(St).controller.signal}},xk=typeof WeakMap=="function"?WeakMap:Map,Ye=0,nt=null,Le=null,$e=0,Ge=0,Fr=null,aa=!1,To=!1,Kc=!1,Bn=0,vt=0,oa=0,Qa=0,Jc=0,Dr=0,Lo=0,Xl=null,pr=null,Xc=!1,bs=0,Zh=0,ks=1/0,ys=null,la=null,jt=0,ia=null,Io=null,Nn=0,Yc=0,Gc=null,em=null,Yl=0,Zc=null;function Ar(){return(Ye&2)!==0&&$e!==0?$e&-$e:q.T!==null?od():Vr()}function tm(){if(Dr===0)if(($e&536870912)===0||He){var e=un;un<<=1,(un&3932160)===0&&(un=262144),Dr=e}else Dr=536870912;return e=Sr.current,e!==null&&(e.flags|=32),Dr}function hr(e,t,n){(e===nt&&(Ge===2||Ge===9)||e.cancelPendingCommit!==null)&&(Mo(e,0),sa(e,$e,Dr,!1)),Hr(e,n),((Ye&2)===0||e!==nt)&&(e===nt&&((Ye&2)===0&&(Qa|=n),vt===4&&sa(e,$e,Dr,!1)),on(e))}function rm(e,t,n){if((Ye&6)!==0)throw Error(u(327));var a=!n&&(t&127)===0&&(t&e.expiredLanes)===0||Pe(e,t),s=a?Ck(e,t):td(e,t,!0),c=a;do{if(s===0){To&&!a&&sa(e,t,0,!1);break}else{if(n=e.current.alternate,c&&!Ek(n)){s=td(e,t,!1),c=!1;continue}if(s===2){if(c=t,e.errorRecoveryDisabledLanes&c)var p=0;else p=e.pendingLanes&-536870913,p=p!==0?p:p&536870912?536870912:0;if(p!==0){t=p;e:{var g=e;s=Xl;var w=g.current.memoizedState.isDehydrated;if(w&&(Mo(g,p).flags|=256),p=td(g,p,!1),p!==2){if(Kc&&!w){g.errorRecoveryDisabledLanes|=c,Qa|=c,s=4;break e}c=pr,pr=s,c!==null&&(pr===null?pr=c:pr.push.apply(pr,c))}s=p}if(c=!1,s!==2)continue}}if(s===1){Mo(e,0),sa(e,t,0,!0);break}e:{switch(a=e,c=s,c){case 0:case 1:throw Error(u(345));case 4:if((t&4194048)!==t)break;case 6:sa(a,t,Dr,!aa);break e;case 2:pr=null;break;case 3:case 5:break;default:throw Error(u(329))}if((t&62914560)===t&&(s=bs+300-Bt(),10<s)){if(sa(a,t,Dr,!aa),kt(a,0,!0)!==0)break e;Nn=t,a.timeoutHandle=zm(nm.bind(null,a,n,pr,ys,Xc,t,Dr,Qa,Lo,aa,c,"Throttled",-0,0),s);break e}nm(a,n,pr,ys,Xc,t,Dr,Qa,Lo,aa,c,null,-0,0)}}break}while(!0);on(e)}function nm(e,t,n,a,s,c,p,g,w,R,M,W,O,T){if(e.timeoutHandle=-1,W=t.subtreeFlags,W&8192||(W&16785408)===16785408){W={stylesheets:null,count:0,imgCount:0,imgBytes:0,suspenseyImages:[],waitingForImages:!0,waitingForViewTransition:!1,unsuspend:mn},Jh(t,c,W);var ie=(c&62914560)===c?bs-Bt():(c&4194048)===c?Zh-Bt():0;if(ie=oy(W,ie),ie!==null){Nn=c,e.cancelPendingCommit=ie(dm.bind(null,e,t,c,n,a,s,p,g,w,M,W,null,O,T)),sa(e,c,p,!R);return}}dm(e,t,c,n,a,s,p,g,w)}function Ek(e){for(var t=e;;){var n=t.tag;if((n===0||n===11||n===15)&&t.flags&16384&&(n=t.updateQueue,n!==null&&(n=n.stores,n!==null)))for(var a=0;a<n.length;a++){var s=n[a],c=s.getSnapshot;s=s.value;try{if(!xr(c(),s))return!1}catch{return!1}}if(n=t.child,t.subtreeFlags&16384&&n!==null)n.return=t,t=n;else{if(t===e)break;for(;t.sibling===null;){if(t.return===null||t.return===e)return!0;t=t.return}t.sibling.return=t.return,t=t.sibling}}return!0}function sa(e,t,n,a){t&=~Jc,t&=~Qa,e.suspendedLanes|=t,e.pingedLanes&=~t,a&&(e.warmLanes|=t),a=e.expirationTimes;for(var s=t;0<s;){var c=31-Gt(s),p=1<<c;a[c]=-1,s&=~p}n!==0&&Da(e,n,t)}function ws(){return(Ye&6)===0?(Gl(0),!1):!0}function ed(){if(Le!==null){if(Ge===0)var e=Le.return;else e=Le,kn=La=null,gc(e),No=null,Ol=0,e=Le;for(;e!==null;)Oh(e.alternate,e),e=e.return;Le=null}}function Mo(e,t){var n=e.timeoutHandle;n!==-1&&(e.timeoutHandle=-1,$k(n)),n=e.cancelPendingCommit,n!==null&&(e.cancelPendingCommit=null,n()),Nn=0,ed(),nt=e,Le=n=vn(e.current,null),$e=t,Ge=0,Fr=null,aa=!1,To=Pe(e,t),Kc=!1,Lo=Dr=Jc=Qa=oa=vt=0,pr=Xl=null,Xc=!1,(t&8)!==0&&(t|=t&32);var a=e.entangledLanes;if(a!==0)for(e=e.entanglements,a&=t;0<a;){var s=31-Gt(a),c=1<<s;t|=e[s],a&=~c}return Bn=t,Ui(),n}function am(e,t){_e=null,q.H=Ul,t===Bo||t===Xi?(t=yp(),Ge=3):t===ac?(t=yp(),Ge=4):Ge=t===Rc?8:t!==null&&typeof t=="object"&&typeof t.then=="function"?6:1,Fr=t,Le===null&&(vt=1,cs(e,Or(t,e.current)))}function om(){var e=Sr.current;return e===null?!0:($e&4194048)===$e?Xr===null:($e&62914560)===$e||($e&536870912)!==0?e===Xr:!1}function lm(){var e=q.H;return q.H=Ul,e===null?Ul:e}function im(){var e=q.A;return q.A=wk,e}function xs(){vt=4,aa||($e&4194048)!==$e&&Sr.current!==null||(To=!0),(oa&134217727)===0&&(Qa&134217727)===0||nt===null||sa(nt,$e,Dr,!1)}function td(e,t,n){var a=Ye;Ye|=2;var s=lm(),c=im();(nt!==e||$e!==t)&&(ys=null,Mo(e,t)),t=!1;var p=vt;e:do try{if(Ge!==0&&Le!==null){var g=Le,w=Fr;switch(Ge){case 8:ed(),p=6;break e;case 3:case 2:case 9:case 6:Sr.current===null&&(t=!0);var R=Ge;if(Ge=0,Fr=null,$o(e,g,w,R),n&&To){p=0;break e}break;default:R=Ge,Ge=0,Fr=null,$o(e,g,w,R)}}Sk(),p=vt;break}catch(M){am(e,M)}while(!0);return t&&e.shellSuspendCounter++,kn=La=null,Ye=a,q.H=s,q.A=c,Le===null&&(nt=null,$e=0,Ui()),p}function Sk(){for(;Le!==null;)sm(Le)}function Ck(e,t){var n=Ye;Ye|=2;var a=lm(),s=im();nt!==e||$e!==t?(ys=null,ks=Bt()+500,Mo(e,t)):To=Pe(e,t);e:do try{if(Ge!==0&&Le!==null){t=Le;var c=Fr;t:switch(Ge){case 1:Ge=0,Fr=null,$o(e,t,c,1);break;case 2:case 9:if(bp(c)){Ge=0,Fr=null,um(t);break}t=function(){Ge!==2&&Ge!==9||nt!==e||(Ge=7),on(e)},c.then(t,t);break e;case 3:Ge=7;break e;case 4:Ge=5;break e;case 7:bp(c)?(Ge=0,Fr=null,um(t)):(Ge=0,Fr=null,$o(e,t,c,7));break;case 5:var p=null;switch(Le.tag){case 26:p=Le.memoizedState;case 5:case 27:var g=Le;if(p?Xm(p):g.stateNode.complete){Ge=0,Fr=null;var w=g.sibling;if(w!==null)Le=w;else{var R=g.return;R!==null?(Le=R,Es(R)):Le=null}break t}}Ge=0,Fr=null,$o(e,t,c,5);break;case 6:Ge=0,Fr=null,$o(e,t,c,6);break;case 8:ed(),vt=6;break e;default:throw Error(u(462))}}Fk();break}catch(M){am(e,M)}while(!0);return kn=La=null,q.H=a,q.A=s,Ye=n,Le!==null?0:(nt=null,$e=0,Ui(),vt)}function Fk(){for(;Le!==null&&!qr();)sm(Le)}function sm(e){var t=Rh(e.alternate,e,Bn);e.memoizedProps=e.pendingProps,t===null?Es(e):Le=t}function um(e){var t=e,n=t.alternate;switch(t.tag){case 15:case 0:t=Fh(n,t,t.pendingProps,t.type,void 0,$e);break;case 11:t=Fh(n,t,t.pendingProps,t.type.render,t.ref,$e);break;case 5:gc(t);default:Oh(n,t),t=Le=ip(t,Bn),t=Rh(n,t,Bn)}e.memoizedProps=e.pendingProps,t===null?Es(e):Le=t}function $o(e,t,n,a){kn=La=null,gc(t),No=null,Ol=0;var s=t.return;try{if(hk(e,s,t,n,$e)){vt=1,cs(e,Or(n,e.current)),Le=null;return}}catch(c){if(s!==null)throw Le=s,c;vt=1,cs(e,Or(n,e.current)),Le=null;return}t.flags&32768?(He||a===1?e=!0:To||($e&536870912)!==0?e=!1:(aa=e=!0,(a===2||a===9||a===3||a===6)&&(a=Sr.current,a!==null&&a.tag===13&&(a.flags|=16384))),cm(t,e)):Es(t)}function Es(e){var t=e;do{if((t.flags&32768)!==0){cm(t,aa);return}e=t.return;var n=vk(t.alternate,t,Bn);if(n!==null){Le=n;return}if(t=t.sibling,t!==null){Le=t;return}Le=t=e}while(t!==null);vt===0&&(vt=5)}function cm(e,t){do{var n=bk(e.alternate,e);if(n!==null){n.flags&=32767,Le=n;return}if(n=e.return,n!==null&&(n.flags|=32768,n.subtreeFlags=0,n.deletions=null),!t&&(e=e.sibling,e!==null)){Le=e;return}Le=e=n}while(e!==null);vt=6,Le=null}function dm(e,t,n,a,s,c,p,g,w){e.cancelPendingCommit=null;do Ss();while(jt!==0);if((Ye&6)!==0)throw Error(u(327));if(t!==null){if(t===e.current)throw Error(u(177));if(c=t.lanes|t.childLanes,c|=qu,cn(e,n,c,p,g,w),e===nt&&(Le=nt=null,$e=0),Io=t,ia=e,Nn=n,Yc=c,Gc=s,em=a,(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?(e.callbackNode=null,e.callbackPriority=0,Nk(en,function(){return gm(),null})):(e.callbackNode=null,e.callbackPriority=0),a=(t.flags&13878)!==0,(t.subtreeFlags&13878)!==0||a){a=q.T,q.T=null,s=z.p,z.p=2,p=Ye,Ye|=4;try{kk(e,t,n)}finally{Ye=p,z.p=s,q.T=a}}jt=1,fm(),pm(),hm()}}function fm(){if(jt===1){jt=0;var e=ia,t=Io,n=(t.flags&13878)!==0;if((t.subtreeFlags&13878)!==0||n){n=q.T,q.T=null;var a=z.p;z.p=2;var s=Ye;Ye|=4;try{Wh(t,e);var c=dd,p=Gf(e.containerInfo),g=c.focusedElem,w=c.selectionRange;if(p!==g&&g&&g.ownerDocument&&Yf(g.ownerDocument.documentElement,g)){if(w!==null&&Lu(g)){var R=w.start,M=w.end;if(M===void 0&&(M=R),"selectionStart"in g)g.selectionStart=R,g.selectionEnd=Math.min(M,g.value.length);else{var W=g.ownerDocument||document,O=W&&W.defaultView||window;if(O.getSelection){var T=O.getSelection(),ie=g.textContent.length,Ee=Math.min(w.start,ie),rt=w.end===void 0?Ee:Math.min(w.end,ie);!T.extend&&Ee>rt&&(p=rt,rt=Ee,Ee=p);var A=Xf(g,Ee),S=Xf(g,rt);if(A&&S&&(T.rangeCount!==1||T.anchorNode!==A.node||T.anchorOffset!==A.offset||T.focusNode!==S.node||T.focusOffset!==S.offset)){var _=W.createRange();_.setStart(A.node,A.offset),T.removeAllRanges(),Ee>rt?(T.addRange(_),T.extend(S.node,S.offset)):(_.setEnd(S.node,S.offset),T.addRange(_))}}}}for(W=[],T=g;T=T.parentNode;)T.nodeType===1&&W.push({element:T,left:T.scrollLeft,top:T.scrollTop});for(typeof g.focus=="function"&&g.focus(),g=0;g<W.length;g++){var $=W[g];$.element.scrollLeft=$.left,$.element.scrollTop=$.top}}Ls=!!cd,dd=cd=null}finally{Ye=s,z.p=a,q.T=n}}e.current=t,jt=2}}function pm(){if(jt===2){jt=0;var e=ia,t=Io,n=(t.flags&8772)!==0;if((t.subtreeFlags&8772)!==0||n){n=q.T,q.T=null;var a=z.p;z.p=2;var s=Ye;Ye|=4;try{$h(e,t.alternate,t)}finally{Ye=s,z.p=a,q.T=n}}jt=3}}function hm(){if(jt===4||jt===3){jt=0,lt();var e=ia,t=Io,n=Nn,a=em;(t.subtreeFlags&10256)!==0||(t.flags&10256)!==0?jt=5:(jt=0,Io=ia=null,mm(e,e.pendingLanes));var s=e.pendingLanes;if(s===0&&(la=null),Un(n),t=t.stateNode,Yt&&typeof Yt.onCommitFiberRoot=="function")try{Yt.onCommitFiberRoot(Mn,t,void 0,(t.current.flags&128)===128)}catch{}if(a!==null){t=q.T,s=z.p,z.p=2,q.T=null;try{for(var c=e.onRecoverableError,p=0;p<a.length;p++){var g=a[p];c(g.value,{componentStack:g.stack})}}finally{q.T=t,z.p=s}}(Nn&3)!==0&&Ss(),on(e),s=e.pendingLanes,(n&261930)!==0&&(s&42)!==0?e===Zc?Yl++:(Yl=0,Zc=e):Yl=0,Gl(0)}}function mm(e,t){(e.pooledCacheLanes&=t)===0&&(t=e.pooledCache,t!=null&&(e.pooledCache=null,Rl(t)))}function Ss(){return fm(),pm(),hm(),gm()}function gm(){if(jt!==5)return!1;var e=ia,t=Yc;Yc=0;var n=Un(Nn),a=q.T,s=z.p;try{z.p=32>n?32:n,q.T=null,n=Gc,Gc=null;var c=ia,p=Nn;if(jt=0,Io=ia=null,Nn=0,(Ye&6)!==0)throw Error(u(331));var g=Ye;if(Ye|=4,Yh(c.current),Kh(c,c.current,p,n),Ye=g,Gl(0,!1),Yt&&typeof Yt.onPostCommitFiberRoot=="function")try{Yt.onPostCommitFiberRoot(Mn,c)}catch{}return!0}finally{z.p=s,q.T=a,mm(e,t)}}function vm(e,t,n){t=Or(n,t),t=_c(e.stateNode,t,2),e=ea(e,t,2),e!==null&&(Hr(e,2),on(e))}function Ze(e,t,n){if(e.tag===3)vm(e,e,n);else for(;t!==null;){if(t.tag===3){vm(t,e,n);break}else if(t.tag===1){var a=t.stateNode;if(typeof t.type.getDerivedStateFromError=="function"||typeof a.componentDidCatch=="function"&&(la===null||!la.has(a))){e=Or(n,e),n=bh(2),a=ea(t,n,2),a!==null&&(kh(n,a,t,e),Hr(a,2),on(a));break}}t=t.return}}function rd(e,t,n){var a=e.pingCache;if(a===null){a=e.pingCache=new xk;var s=new Set;a.set(t,s)}else s=a.get(t),s===void 0&&(s=new Set,a.set(t,s));s.has(n)||(Kc=!0,s.add(n),e=Dk.bind(null,e,t,n),t.then(e,e))}function Dk(e,t,n){var a=e.pingCache;a!==null&&a.delete(t),e.pingedLanes|=e.suspendedLanes&n,e.warmLanes&=~n,nt===e&&($e&n)===n&&(vt===4||vt===3&&($e&62914560)===$e&&300>Bt()-bs?(Ye&2)===0&&Mo(e,0):Jc|=n,Lo===$e&&(Lo=0)),on(e)}function bm(e,t){t===0&&(t=Di()),e=za(e,t),e!==null&&(Hr(e,t),on(e))}function Ak(e){var t=e.memoizedState,n=0;t!==null&&(n=t.retryLane),bm(e,n)}function Bk(e,t){var n=0;switch(e.tag){case 31:case 13:var a=e.stateNode,s=e.memoizedState;s!==null&&(n=s.retryLane);break;case 19:a=e.stateNode;break;case 22:a=e.stateNode._retryCache;break;default:throw Error(u(314))}a!==null&&a.delete(t),bm(e,n)}function Nk(e,t){return ze(e,t)}var Cs=null,Uo=null,nd=!1,Fs=!1,ad=!1,ua=0;function on(e){e!==Uo&&e.next===null&&(Uo===null?Cs=Uo=e:Uo=Uo.next=e),Fs=!0,nd||(nd=!0,Rk())}function Gl(e,t){if(!ad&&Fs){ad=!0;do for(var n=!1,a=Cs;a!==null;){if(e!==0){var s=a.pendingLanes;if(s===0)var c=0;else{var p=a.suspendedLanes,g=a.pingedLanes;c=(1<<31-Gt(42|e)+1)-1,c&=s&~(p&~g),c=c&201326741?c&201326741|1:c?c|2:0}c!==0&&(n=!0,xm(a,c))}else c=$e,c=kt(a,a===nt?c:0,a.cancelPendingCommit!==null||a.timeoutHandle!==-1),(c&3)===0||Pe(a,c)||(n=!0,xm(a,c));a=a.next}while(n);ad=!1}}function _k(){km()}function km(){Fs=nd=!1;var e=0;ua!==0&&Mk()&&(e=ua);for(var t=Bt(),n=null,a=Cs;a!==null;){var s=a.next,c=ym(a,t);c===0?(a.next=null,n===null?Cs=s:n.next=s,s===null&&(Uo=n)):(n=a,(e!==0||(c&3)!==0)&&(Fs=!0)),a=s}jt!==0&&jt!==5||Gl(e),ua!==0&&(ua=0)}function ym(e,t){for(var n=e.suspendedLanes,a=e.pingedLanes,s=e.expirationTimes,c=e.pendingLanes&-62914561;0<c;){var p=31-Gt(c),g=1<<p,w=s[p];w===-1?((g&n)===0||(g&a)!==0)&&(s[p]=Ne(g,t)):w<=t&&(e.expiredLanes|=g),c&=~g}if(t=nt,n=$e,n=kt(e,e===t?n:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a=e.callbackNode,n===0||e===t&&(Ge===2||Ge===9)||e.cancelPendingCommit!==null)return a!==null&&a!==null&&ht(a),e.callbackNode=null,e.callbackPriority=0;if((n&3)===0||Pe(e,n)){if(t=n&-n,t===e.callbackPriority)return t;switch(a!==null&&ht(a),Un(n)){case 2:case 8:n=lo;break;case 32:n=en;break;case 268435456:n=Sa;break;default:n=en}return a=wm.bind(null,e),n=ze(n,a),e.callbackPriority=t,e.callbackNode=n,t}return a!==null&&a!==null&&ht(a),e.callbackPriority=2,e.callbackNode=null,2}function wm(e,t){if(jt!==0&&jt!==5)return e.callbackNode=null,e.callbackPriority=0,null;var n=e.callbackNode;if(Ss()&&e.callbackNode!==n)return null;var a=$e;return a=kt(e,e===nt?a:0,e.cancelPendingCommit!==null||e.timeoutHandle!==-1),a===0?null:(rm(e,a,t),ym(e,Bt()),e.callbackNode!=null&&e.callbackNode===n?wm.bind(null,e):null)}function xm(e,t){if(Ss())return null;rm(e,t,!0)}function Rk(){Uk(function(){(Ye&6)!==0?ze(Si,_k):km()})}function od(){if(ua===0){var e=Do;e===0&&(e=Fa,Fa<<=1,(Fa&261888)===0&&(Fa=256)),ua=e}return ua}function Em(e){return e==null||typeof e=="symbol"||typeof e=="boolean"?null:typeof e=="function"?e:ji(""+e)}function Sm(e,t){var n=t.ownerDocument.createElement("input");return n.name=t.name,n.value=t.value,e.id&&n.setAttribute("form",e.id),t.parentNode.insertBefore(n,t),e=new FormData(e),n.parentNode.removeChild(n),e}function jk(e,t,n,a,s){if(t==="submit"&&n&&n.stateNode===s){var c=Em((s[Wt]||null).action),p=a.submitter;p&&(t=(t=p[Wt]||null)?Em(t.formAction):p.getAttribute("formAction"),t!==null&&(c=t,p=null));var g=new Ti("action","action",null,a,s);e.push({event:g,listeners:[{instance:null,listener:function(){if(a.defaultPrevented){if(ua!==0){var w=p?Sm(s,p):new FormData(s);Cc(n,{pending:!0,data:w,method:s.method,action:c},null,w)}}else typeof c=="function"&&(g.preventDefault(),w=p?Sm(s,p):new FormData(s),Cc(n,{pending:!0,data:w,method:s.method,action:c},c,w))},currentTarget:s}]})}}for(As=0;As<Uu.length;As++)Ds=Uu[As],Cm=Ds.toLowerCase(),Fm=Ds[0].toUpperCase()+Ds.slice(1),Jr(Cm,"on"+Fm);var Ds,Cm,Fm,As;Jr(tp,"onAnimationEnd"),Jr(rp,"onAnimationIteration"),Jr(np,"onAnimationStart"),Jr("dblclick","onDoubleClick"),Jr("focusin","onFocus"),Jr("focusout","onBlur"),Jr(Yb,"onTransitionRun"),Jr(Gb,"onTransitionStart"),Jr(Zb,"onTransitionCancel"),Jr(ap,"onTransitionEnd"),Vn("onMouseEnter",["mouseout","mouseover"]),Vn("onMouseLeave",["mouseout","mouseover"]),Vn("onPointerEnter",["pointerout","pointerover"]),Vn("onPointerLeave",["pointerout","pointerover"]),hn("onChange","change click focusin focusout input keydown keyup selectionchange".split(" ")),hn("onSelect","focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")),hn("onBeforeInput",["compositionend","keypress","textInput","paste"]),hn("onCompositionEnd","compositionend focusout keydown keypress keyup mousedown".split(" ")),hn("onCompositionStart","compositionstart focusout keydown keypress keyup mousedown".split(" ")),hn("onCompositionUpdate","compositionupdate focusout keydown keypress keyup mousedown".split(" "));var Zl="abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "),Ok=new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(Zl));function Dm(e,t){t=(t&4)!==0;for(var n=0;n<e.length;n++){var a=e[n],s=a.event;a=a.listeners;e:{var c=void 0;if(t)for(var p=a.length-1;0<=p;p--){var g=a[p],w=g.instance,R=g.currentTarget;if(g=g.listener,w!==c&&s.isPropagationStopped())break e;c=g,s.currentTarget=R;try{c(s)}catch(M){$i(M)}s.currentTarget=null,c=w}else for(p=0;p<a.length;p++){if(g=a[p],w=g.instance,R=g.currentTarget,g=g.listener,w!==c&&s.isPropagationStopped())break e;c=g,s.currentTarget=R;try{c(s)}catch(M){$i(M)}s.currentTarget=null,c=w}}}}function Ie(e,t){var n=t[uo];n===void 0&&(n=t[uo]=new Set);var a=e+"__bubble";n.has(a)||(Am(t,e,2,!1),n.add(a))}function ld(e,t,n){var a=0;t&&(a|=4),Am(n,e,a,t)}var Bs="_reactListening"+Math.random().toString(36).slice(2);function id(e){if(!e[Bs]){e[Bs]=!0,tn.forEach(function(n){n!=="selectionchange"&&(Ok.has(n)||ld(n,!1,e),ld(n,!0,e))});var t=e.nodeType===9?e:e.ownerDocument;t===null||t[Bs]||(t[Bs]=!0,ld("selectionchange",!1,t))}}function Am(e,t,n,a){switch(ng(t)){case 2:var s=sy;break;case 8:s=uy;break;default:s=xd}n=s.bind(null,t,n,e),s=void 0,!Bu||t!=="touchstart"&&t!=="touchmove"&&t!=="wheel"||(s=!0),a?s!==void 0?e.addEventListener(t,n,{capture:!0,passive:s}):e.addEventListener(t,n,!0):s!==void 0?e.addEventListener(t,n,{passive:s}):e.addEventListener(t,n,!1)}function sd(e,t,n,a,s){var c=a;if((t&1)===0&&(t&2)===0&&a!==null)e:for(;;){if(a===null)return;var p=a.tag;if(p===3||p===4){var g=a.stateNode.containerInfo;if(g===s)break;if(p===4)for(p=a.return;p!==null;){var w=p.tag;if((w===3||w===4)&&p.stateNode.containerInfo===s)return;p=p.return}for(;g!==null;){if(p=Zt(g),p===null)return;if(w=p.tag,w===5||w===6||w===26||w===27){a=c=p;continue e}g=g.parentNode}}a=a.return}Rf(function(){var R=c,M=Du(n),W=[];e:{var O=op.get(e);if(O!==void 0){var T=Ti,ie=e;switch(e){case"keypress":if(zi(n)===0)break e;case"keydown":case"keyup":T=Bb;break;case"focusin":ie="focus",T=ju;break;case"focusout":ie="blur",T=ju;break;case"beforeblur":case"afterblur":T=ju;break;case"click":if(n.button===2)break e;case"auxclick":case"dblclick":case"mousedown":case"mousemove":case"mouseup":case"mouseout":case"mouseover":case"contextmenu":T=zf;break;case"drag":case"dragend":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"dragstart":case"drop":T=vb;break;case"touchcancel":case"touchend":case"touchmove":case"touchstart":T=Rb;break;case tp:case rp:case np:T=yb;break;case ap:T=Ob;break;case"scroll":case"scrollend":T=mb;break;case"wheel":T=Pb;break;case"copy":case"cut":case"paste":T=xb;break;case"gotpointercapture":case"lostpointercapture":case"pointercancel":case"pointerdown":case"pointermove":case"pointerout":case"pointerover":case"pointerup":T=Tf;break;case"toggle":case"beforetoggle":T=Lb}var Ee=(t&4)!==0,rt=!Ee&&(e==="scroll"||e==="scrollend"),A=Ee?O!==null?O+"Capture":null:O;Ee=[];for(var S=R,_;S!==null;){var $=S;if(_=$.stateNode,$=$.tag,$!==5&&$!==26&&$!==27||_===null||A===null||($=xl(S,A),$!=null&&Ee.push(ei(S,$,_))),rt)break;S=S.return}0<Ee.length&&(O=new T(O,ie,null,n,M),W.push({event:O,listeners:Ee}))}}if((t&7)===0){e:{if(O=e==="mouseover"||e==="pointerover",T=e==="mouseout"||e==="pointerout",O&&n!==Fu&&(ie=n.relatedTarget||n.fromElement)&&(Zt(ie)||ie[qn]))break e;if((T||O)&&(O=M.window===M?M:(O=M.ownerDocument)?O.defaultView||O.parentWindow:window,T?(ie=n.relatedTarget||n.toElement,T=R,ie=ie?Zt(ie):null,ie!==null&&(rt=f(ie),Ee=ie.tag,ie!==rt||Ee!==5&&Ee!==27&&Ee!==6)&&(ie=null)):(T=null,ie=R),T!==ie)){if(Ee=zf,$="onMouseLeave",A="onMouseEnter",S="mouse",(e==="pointerout"||e==="pointerover")&&(Ee=Tf,$="onPointerLeave",A="onPointerEnter",S="pointer"),rt=T==null?O:pn(T),_=ie==null?O:pn(ie),O=new Ee($,S+"leave",T,n,M),O.target=rt,O.relatedTarget=_,$=null,Zt(M)===R&&(Ee=new Ee(A,S+"enter",ie,n,M),Ee.target=_,Ee.relatedTarget=rt,$=Ee),rt=$,T&&ie)t:{for(Ee=zk,A=T,S=ie,_=0,$=A;$;$=Ee($))_++;$=0;for(var be=S;be;be=Ee(be))$++;for(;0<_-$;)A=Ee(A),_--;for(;0<$-_;)S=Ee(S),$--;for(;_--;){if(A===S||S!==null&&A===S.alternate){Ee=A;break t}A=Ee(A),S=Ee(S)}Ee=null}else Ee=null;T!==null&&Bm(W,O,T,Ee,!1),ie!==null&&rt!==null&&Bm(W,rt,ie,Ee,!0)}}e:{if(O=R?pn(R):window,T=O.nodeName&&O.nodeName.toLowerCase(),T==="select"||T==="input"&&O.type==="file")var Je=Vf;else if(qf(O))if(Wf)Je=Kb;else{Je=Wb;var he=Vb}else T=O.nodeName,!T||T.toLowerCase()!=="input"||O.type!=="checkbox"&&O.type!=="radio"?R&&er(R.elementType)&&(Je=Vf):Je=Qb;if(Je&&(Je=Je(e,R))){Hf(W,Je,n,M);break e}he&&he(e,O,R),e==="focusout"&&R&&O.type==="number"&&R.memoizedProps.value!=null&&G(O,"number",O.value)}switch(he=R?pn(R):window,e){case"focusin":(qf(he)||he.contentEditable==="true")&&(ko=he,Iu=R,Bl=null);break;case"focusout":Bl=Iu=ko=null;break;case"mousedown":Mu=!0;break;case"contextmenu":case"mouseup":case"dragend":Mu=!1,Zf(W,n,M);break;case"selectionchange":if(Xb)break;case"keydown":case"keyup":Zf(W,n,M)}var je;if(zu)e:{switch(e){case"compositionstart":var Ue="onCompositionStart";break e;case"compositionend":Ue="onCompositionEnd";break e;case"compositionupdate":Ue="onCompositionUpdate";break e}Ue=void 0}else bo?$f(e,n)&&(Ue="onCompositionEnd"):e==="keydown"&&n.keyCode===229&&(Ue="onCompositionStart");Ue&&(Lf&&n.locale!=="ko"&&(bo||Ue!=="onCompositionStart"?Ue==="onCompositionEnd"&&bo&&(je=jf()):(Qn=M,Nu="value"in Qn?Qn.value:Qn.textContent,bo=!0)),he=Ns(R,Ue),0<he.length&&(Ue=new Pf(Ue,e,null,n,M),W.push({event:Ue,listeners:he}),je?Ue.data=je:(je=Uf(n),je!==null&&(Ue.data=je)))),(je=Mb?$b(e,n):Ub(e,n))&&(Ue=Ns(R,"onBeforeInput"),0<Ue.length&&(he=new Pf("onBeforeInput","beforeinput",null,n,M),W.push({event:he,listeners:Ue}),he.data=je)),jk(W,e,R,n,M)}Dm(W,t)})}function ei(e,t,n){return{instance:e,listener:t,currentTarget:n}}function Ns(e,t){for(var n=t+"Capture",a=[];e!==null;){var s=e,c=s.stateNode;if(s=s.tag,s!==5&&s!==26&&s!==27||c===null||(s=xl(e,n),s!=null&&a.unshift(ei(e,s,c)),s=xl(e,t),s!=null&&a.push(ei(e,s,c))),e.tag===3)return a;e=e.return}return[]}function zk(e){if(e===null)return null;do e=e.return;while(e&&e.tag!==5&&e.tag!==27);return e||null}function Bm(e,t,n,a,s){for(var c=t._reactName,p=[];n!==null&&n!==a;){var g=n,w=g.alternate,R=g.stateNode;if(g=g.tag,w!==null&&w===a)break;g!==5&&g!==26&&g!==27||R===null||(w=R,s?(R=xl(n,c),R!=null&&p.unshift(ei(n,R,w))):s||(R=xl(n,c),R!=null&&p.push(ei(n,R,w)))),n=n.return}p.length!==0&&e.push({event:t,listeners:p})}var Pk=/\r\n?/g,Tk=/\u0000|\uFFFD/g;function Nm(e){return(typeof e=="string"?e:""+e).replace(Pk,`
`).replace(Tk,"")}function _m(e,t){return t=Nm(t),Nm(e)===t}function tt(e,t,n,a,s,c){switch(n){case"children":typeof a=="string"?t==="body"||t==="textarea"&&a===""||ye(e,a):(typeof a=="number"||typeof a=="bigint")&&t!=="body"&&ye(e,""+a);break;case"className":Na(e,"class",a);break;case"tabIndex":Na(e,"tabindex",a);break;case"dir":case"role":case"viewBox":case"width":case"height":Na(e,n,a);break;case"style":wr(e,a,c);break;case"data":if(t!=="object"){Na(e,"data",a);break}case"src":case"href":if(a===""&&(t!=="a"||n!=="href")){e.removeAttribute(n);break}if(a==null||typeof a=="function"||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=ji(""+a),e.setAttribute(n,a);break;case"action":case"formAction":if(typeof a=="function"){e.setAttribute(n,"javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");break}else typeof c=="function"&&(n==="formAction"?(t!=="input"&&tt(e,t,"name",s.name,s,null),tt(e,t,"formEncType",s.formEncType,s,null),tt(e,t,"formMethod",s.formMethod,s,null),tt(e,t,"formTarget",s.formTarget,s,null)):(tt(e,t,"encType",s.encType,s,null),tt(e,t,"method",s.method,s,null),tt(e,t,"target",s.target,s,null)));if(a==null||typeof a=="symbol"||typeof a=="boolean"){e.removeAttribute(n);break}a=ji(""+a),e.setAttribute(n,a);break;case"onClick":a!=null&&(e.onclick=mn);break;case"onScroll":a!=null&&Ie("scroll",e);break;case"onScrollEnd":a!=null&&Ie("scrollend",e);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(s.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"multiple":e.multiple=a&&typeof a!="function"&&typeof a!="symbol";break;case"muted":e.muted=a&&typeof a!="function"&&typeof a!="symbol";break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"defaultValue":case"defaultChecked":case"innerHTML":case"ref":break;case"autoFocus":break;case"xlinkHref":if(a==null||typeof a=="function"||typeof a=="boolean"||typeof a=="symbol"){e.removeAttribute("xlink:href");break}n=ji(""+a),e.setAttributeNS("http://www.w3.org/1999/xlink","xlink:href",n);break;case"contentEditable":case"spellCheck":case"draggable":case"value":case"autoReverse":case"externalResourcesRequired":case"focusable":case"preserveAlpha":a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""+a):e.removeAttribute(n);break;case"inert":case"allowFullScreen":case"async":case"autoPlay":case"controls":case"default":case"defer":case"disabled":case"disablePictureInPicture":case"disableRemotePlayback":case"formNoValidate":case"hidden":case"loop":case"noModule":case"noValidate":case"open":case"playsInline":case"readOnly":case"required":case"reversed":case"scoped":case"seamless":case"itemScope":a&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,""):e.removeAttribute(n);break;case"capture":case"download":a===!0?e.setAttribute(n,""):a!==!1&&a!=null&&typeof a!="function"&&typeof a!="symbol"?e.setAttribute(n,a):e.removeAttribute(n);break;case"cols":case"rows":case"size":case"span":a!=null&&typeof a!="function"&&typeof a!="symbol"&&!isNaN(a)&&1<=a?e.setAttribute(n,a):e.removeAttribute(n);break;case"rowSpan":case"start":a==null||typeof a=="function"||typeof a=="symbol"||isNaN(a)?e.removeAttribute(n):e.setAttribute(n,a);break;case"popover":Ie("beforetoggle",e),Ie("toggle",e),Ba(e,"popover",a);break;case"xlinkActuate":Kr(e,"http://www.w3.org/1999/xlink","xlink:actuate",a);break;case"xlinkArcrole":Kr(e,"http://www.w3.org/1999/xlink","xlink:arcrole",a);break;case"xlinkRole":Kr(e,"http://www.w3.org/1999/xlink","xlink:role",a);break;case"xlinkShow":Kr(e,"http://www.w3.org/1999/xlink","xlink:show",a);break;case"xlinkTitle":Kr(e,"http://www.w3.org/1999/xlink","xlink:title",a);break;case"xlinkType":Kr(e,"http://www.w3.org/1999/xlink","xlink:type",a);break;case"xmlBase":Kr(e,"http://www.w3.org/XML/1998/namespace","xml:base",a);break;case"xmlLang":Kr(e,"http://www.w3.org/XML/1998/namespace","xml:lang",a);break;case"xmlSpace":Kr(e,"http://www.w3.org/XML/1998/namespace","xml:space",a);break;case"is":Ba(e,"is",a);break;case"innerText":case"textContent":break;default:(!(2<n.length)||n[0]!=="o"&&n[0]!=="O"||n[1]!=="n"&&n[1]!=="N")&&(n=wl.get(n)||n,Ba(e,n,a))}}function ud(e,t,n,a,s,c){switch(n){case"style":wr(e,a,c);break;case"dangerouslySetInnerHTML":if(a!=null){if(typeof a!="object"||!("__html"in a))throw Error(u(61));if(n=a.__html,n!=null){if(s.children!=null)throw Error(u(60));e.innerHTML=n}}break;case"children":typeof a=="string"?ye(e,a):(typeof a=="number"||typeof a=="bigint")&&ye(e,""+a);break;case"onScroll":a!=null&&Ie("scroll",e);break;case"onScrollEnd":a!=null&&Ie("scrollend",e);break;case"onClick":a!=null&&(e.onclick=mn);break;case"suppressContentEditableWarning":case"suppressHydrationWarning":case"innerHTML":case"ref":break;case"innerText":case"textContent":break;default:if(!kl.hasOwnProperty(n))e:{if(n[0]==="o"&&n[1]==="n"&&(s=n.endsWith("Capture"),t=n.slice(2,s?n.length-7:void 0),c=e[Wt]||null,c=c!=null?c[n]:null,typeof c=="function"&&e.removeEventListener(t,c,s),typeof a=="function")){typeof c!="function"&&c!==null&&(n in e?e[n]=null:e.hasAttribute(n)&&e.removeAttribute(n)),e.addEventListener(t,a,s);break e}n in e?e[n]=a:a===!0?e.setAttribute(n,""):Ba(e,n,a)}}}function qt(e,t,n){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"img":Ie("error",e),Ie("load",e);var a=!1,s=!1,c;for(c in n)if(n.hasOwnProperty(c)){var p=n[c];if(p!=null)switch(c){case"src":a=!0;break;case"srcSet":s=!0;break;case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:tt(e,t,c,p,n,null)}}s&&tt(e,t,"srcSet",n.srcSet,n,null),a&&tt(e,t,"src",n.src,n,null);return;case"input":Ie("invalid",e);var g=c=p=s=null,w=null,R=null;for(a in n)if(n.hasOwnProperty(a)){var M=n[a];if(M!=null)switch(a){case"name":s=M;break;case"type":p=M;break;case"checked":w=M;break;case"defaultChecked":R=M;break;case"value":c=M;break;case"defaultValue":g=M;break;case"children":case"dangerouslySetInnerHTML":if(M!=null)throw Error(u(137,t));break;default:tt(e,t,a,M,n,null)}}N(e,c,g,w,R,p,s,!1);return;case"select":Ie("invalid",e),a=p=c=null;for(s in n)if(n.hasOwnProperty(s)&&(g=n[s],g!=null))switch(s){case"value":c=g;break;case"defaultValue":p=g;break;case"multiple":a=g;default:tt(e,t,s,g,n,null)}t=c,n=p,e.multiple=!!a,t!=null?ae(e,!!a,t,!1):n!=null&&ae(e,!!a,n,!0);return;case"textarea":Ie("invalid",e),c=s=a=null;for(p in n)if(n.hasOwnProperty(p)&&(g=n[p],g!=null))switch(p){case"value":a=g;break;case"defaultValue":s=g;break;case"children":c=g;break;case"dangerouslySetInnerHTML":if(g!=null)throw Error(u(91));break;default:tt(e,t,p,g,n,null)}ve(e,a,s,c);return;case"option":for(w in n)if(n.hasOwnProperty(w)&&(a=n[w],a!=null))switch(w){case"selected":e.selected=a&&typeof a!="function"&&typeof a!="symbol";break;default:tt(e,t,w,a,n,null)}return;case"dialog":Ie("beforetoggle",e),Ie("toggle",e),Ie("cancel",e),Ie("close",e);break;case"iframe":case"object":Ie("load",e);break;case"video":case"audio":for(a=0;a<Zl.length;a++)Ie(Zl[a],e);break;case"image":Ie("error",e),Ie("load",e);break;case"details":Ie("toggle",e);break;case"embed":case"source":case"link":Ie("error",e),Ie("load",e);case"area":case"base":case"br":case"col":case"hr":case"keygen":case"meta":case"param":case"track":case"wbr":case"menuitem":for(R in n)if(n.hasOwnProperty(R)&&(a=n[R],a!=null))switch(R){case"children":case"dangerouslySetInnerHTML":throw Error(u(137,t));default:tt(e,t,R,a,n,null)}return;default:if(er(t)){for(M in n)n.hasOwnProperty(M)&&(a=n[M],a!==void 0&&ud(e,t,M,a,n,void 0));return}}for(g in n)n.hasOwnProperty(g)&&(a=n[g],a!=null&&tt(e,t,g,a,n,null))}function Lk(e,t,n,a){switch(t){case"div":case"span":case"svg":case"path":case"a":case"g":case"p":case"li":break;case"input":var s=null,c=null,p=null,g=null,w=null,R=null,M=null;for(T in n){var W=n[T];if(n.hasOwnProperty(T)&&W!=null)switch(T){case"checked":break;case"value":break;case"defaultValue":w=W;default:a.hasOwnProperty(T)||tt(e,t,T,null,a,W)}}for(var O in a){var T=a[O];if(W=n[O],a.hasOwnProperty(O)&&(T!=null||W!=null))switch(O){case"type":c=T;break;case"name":s=T;break;case"checked":R=T;break;case"defaultChecked":M=T;break;case"value":p=T;break;case"defaultValue":g=T;break;case"children":case"dangerouslySetInnerHTML":if(T!=null)throw Error(u(137,t));break;default:T!==W&&tt(e,t,O,T,a,W)}}ho(e,p,g,w,R,M,c,s);return;case"select":T=p=g=O=null;for(c in n)if(w=n[c],n.hasOwnProperty(c)&&w!=null)switch(c){case"value":break;case"multiple":T=w;default:a.hasOwnProperty(c)||tt(e,t,c,null,a,w)}for(s in a)if(c=a[s],w=n[s],a.hasOwnProperty(s)&&(c!=null||w!=null))switch(s){case"value":O=c;break;case"defaultValue":g=c;break;case"multiple":p=c;default:c!==w&&tt(e,t,s,c,a,w)}t=g,n=p,a=T,O!=null?ae(e,!!n,O,!1):!!a!=!!n&&(t!=null?ae(e,!!n,t,!0):ae(e,!!n,n?[]:"",!1));return;case"textarea":T=O=null;for(g in n)if(s=n[g],n.hasOwnProperty(g)&&s!=null&&!a.hasOwnProperty(g))switch(g){case"value":break;case"children":break;default:tt(e,t,g,null,a,s)}for(p in a)if(s=a[p],c=n[p],a.hasOwnProperty(p)&&(s!=null||c!=null))switch(p){case"value":O=s;break;case"defaultValue":T=s;break;case"children":break;case"dangerouslySetInnerHTML":if(s!=null)throw Error(u(91));break;default:s!==c&&tt(e,t,p,s,a,c)}ge(e,O,T);return;case"option":for(var ie in n)if(O=n[ie],n.hasOwnProperty(ie)&&O!=null&&!a.hasOwnProperty(ie))switch(ie){case"selected":e.selected=!1;break;default:tt(e,t,ie,null,a,O)}for(w in a)if(O=a[w],T=n[w],a.hasOwnProperty(w)&&O!==T&&(O!=null||T!=null))switch(w){case"selected":e.selected=O&&typeof O!="function"&&typeof O!="symbol";break;default:tt(e,t,w,O,a,T)}return;case"img":case"link":case"area":case"base":case"br":case"col":case"embed":case"hr":case"keygen":case"meta":case"param":case"source":case"track":case"wbr":case"menuitem":for(var Ee in n)O=n[Ee],n.hasOwnProperty(Ee)&&O!=null&&!a.hasOwnProperty(Ee)&&tt(e,t,Ee,null,a,O);for(R in a)if(O=a[R],T=n[R],a.hasOwnProperty(R)&&O!==T&&(O!=null||T!=null))switch(R){case"children":case"dangerouslySetInnerHTML":if(O!=null)throw Error(u(137,t));break;default:tt(e,t,R,O,a,T)}return;default:if(er(t)){for(var rt in n)O=n[rt],n.hasOwnProperty(rt)&&O!==void 0&&!a.hasOwnProperty(rt)&&ud(e,t,rt,void 0,a,O);for(M in a)O=a[M],T=n[M],!a.hasOwnProperty(M)||O===T||O===void 0&&T===void 0||ud(e,t,M,O,a,T);return}}for(var A in n)O=n[A],n.hasOwnProperty(A)&&O!=null&&!a.hasOwnProperty(A)&&tt(e,t,A,null,a,O);for(W in a)O=a[W],T=n[W],!a.hasOwnProperty(W)||O===T||O==null&&T==null||tt(e,t,W,O,a,T)}function Rm(e){switch(e){case"css":case"script":case"font":case"img":case"image":case"input":case"link":return!0;default:return!1}}function Ik(){if(typeof performance.getEntriesByType=="function"){for(var e=0,t=0,n=performance.getEntriesByType("resource"),a=0;a<n.length;a++){var s=n[a],c=s.transferSize,p=s.initiatorType,g=s.duration;if(c&&g&&Rm(p)){for(p=0,g=s.responseEnd,a+=1;a<n.length;a++){var w=n[a],R=w.startTime;if(R>g)break;var M=w.transferSize,W=w.initiatorType;M&&Rm(W)&&(w=w.responseEnd,p+=M*(w<g?1:(g-R)/(w-R)))}if(--a,t+=8*(c+p)/(s.duration/1e3),e++,10<e)break}}if(0<e)return t/e/1e6}return navigator.connection&&(e=navigator.connection.downlink,typeof e=="number")?e:5}var cd=null,dd=null;function _s(e){return e.nodeType===9?e:e.ownerDocument}function jm(e){switch(e){case"http://www.w3.org/2000/svg":return 1;case"http://www.w3.org/1998/Math/MathML":return 2;default:return 0}}function Om(e,t){if(e===0)switch(t){case"svg":return 1;case"math":return 2;default:return 0}return e===1&&t==="foreignObject"?0:e}function fd(e,t){return e==="textarea"||e==="noscript"||typeof t.children=="string"||typeof t.children=="number"||typeof t.children=="bigint"||typeof t.dangerouslySetInnerHTML=="object"&&t.dangerouslySetInnerHTML!==null&&t.dangerouslySetInnerHTML.__html!=null}var pd=null;function Mk(){var e=window.event;return e&&e.type==="popstate"?e===pd?!1:(pd=e,!0):(pd=null,!1)}var zm=typeof setTimeout=="function"?setTimeout:void 0,$k=typeof clearTimeout=="function"?clearTimeout:void 0,Pm=typeof Promise=="function"?Promise:void 0,Uk=typeof queueMicrotask=="function"?queueMicrotask:typeof Pm<"u"?function(e){return Pm.resolve(null).then(e).catch(qk)}:zm;function qk(e){setTimeout(function(){throw e})}function ca(e){return e==="head"}function Tm(e,t){var n=t,a=0;do{var s=n.nextSibling;if(e.removeChild(n),s&&s.nodeType===8)if(n=s.data,n==="/$"||n==="/&"){if(a===0){e.removeChild(s),Wo(t);return}a--}else if(n==="$"||n==="$?"||n==="$~"||n==="$!"||n==="&")a++;else if(n==="html")ti(e.ownerDocument.documentElement);else if(n==="head"){n=e.ownerDocument.head,ti(n);for(var c=n.firstChild;c;){var p=c.nextSibling,g=c.nodeName;c[fn]||g==="SCRIPT"||g==="STYLE"||g==="LINK"&&c.rel.toLowerCase()==="stylesheet"||n.removeChild(c),c=p}}else n==="body"&&ti(e.ownerDocument.body);n=s}while(n);Wo(t)}function Lm(e,t){var n=e;e=0;do{var a=n.nextSibling;if(n.nodeType===1?t?(n._stashedDisplay=n.style.display,n.style.display="none"):(n.style.display=n._stashedDisplay||"",n.getAttribute("style")===""&&n.removeAttribute("style")):n.nodeType===3&&(t?(n._stashedText=n.nodeValue,n.nodeValue=""):n.nodeValue=n._stashedText||""),a&&a.nodeType===8)if(n=a.data,n==="/$"){if(e===0)break;e--}else n!=="$"&&n!=="$?"&&n!=="$~"&&n!=="$!"||e++;n=a}while(n)}function hd(e){var t=e.firstChild;for(t&&t.nodeType===10&&(t=t.nextSibling);t;){var n=t;switch(t=t.nextSibling,n.nodeName){case"HTML":case"HEAD":case"BODY":hd(n),fo(n);continue;case"SCRIPT":case"STYLE":continue;case"LINK":if(n.rel.toLowerCase()==="stylesheet")continue}e.removeChild(n)}}function Hk(e,t,n,a){for(;e.nodeType===1;){var s=n;if(e.nodeName.toLowerCase()!==t.toLowerCase()){if(!a&&(e.nodeName!=="INPUT"||e.type!=="hidden"))break}else if(a){if(!e[fn])switch(t){case"meta":if(!e.hasAttribute("itemprop"))break;return e;case"link":if(c=e.getAttribute("rel"),c==="stylesheet"&&e.hasAttribute("data-precedence")||c!==s.rel||e.getAttribute("href")!==(s.href==null||s.href===""?null:s.href)||e.getAttribute("crossorigin")!==(s.crossOrigin==null?null:s.crossOrigin)||e.getAttribute("title")!==(s.title==null?null:s.title))break;return e;case"style":if(e.hasAttribute("data-precedence"))break;return e;case"script":if(c=e.getAttribute("src"),(c!==(s.src==null?null:s.src)||e.getAttribute("type")!==(s.type==null?null:s.type)||e.getAttribute("crossorigin")!==(s.crossOrigin==null?null:s.crossOrigin))&&c&&e.hasAttribute("async")&&!e.hasAttribute("itemprop"))break;return e;default:return e}}else if(t==="input"&&e.type==="hidden"){var c=s.name==null?null:""+s.name;if(s.type==="hidden"&&e.getAttribute("name")===c)return e}else return e;if(e=Lr(e.nextSibling),e===null)break}return null}function Vk(e,t,n){if(t==="")return null;for(;e.nodeType!==3;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!n||(e=Lr(e.nextSibling),e===null))return null;return e}function Im(e,t){for(;e.nodeType!==8;)if((e.nodeType!==1||e.nodeName!=="INPUT"||e.type!=="hidden")&&!t||(e=Lr(e.nextSibling),e===null))return null;return e}function md(e){return e.data==="$?"||e.data==="$~"}function gd(e){return e.data==="$!"||e.data==="$?"&&e.ownerDocument.readyState!=="loading"}function Wk(e,t){var n=e.ownerDocument;if(e.data==="$~")e._reactRetry=t;else if(e.data!=="$?"||n.readyState!=="loading")t();else{var a=function(){t(),n.removeEventListener("DOMContentLoaded",a)};n.addEventListener("DOMContentLoaded",a),e._reactRetry=a}}function Lr(e){for(;e!=null;e=e.nextSibling){var t=e.nodeType;if(t===1||t===3)break;if(t===8){if(t=e.data,t==="$"||t==="$!"||t==="$?"||t==="$~"||t==="&"||t==="F!"||t==="F")break;if(t==="/$"||t==="/&")return null}}return e}var vd=null;function Mm(e){e=e.nextSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="/$"||n==="/&"){if(t===0)return Lr(e.nextSibling);t--}else n!=="$"&&n!=="$!"&&n!=="$?"&&n!=="$~"&&n!=="&"||t++}e=e.nextSibling}return null}function $m(e){e=e.previousSibling;for(var t=0;e;){if(e.nodeType===8){var n=e.data;if(n==="$"||n==="$!"||n==="$?"||n==="$~"||n==="&"){if(t===0)return e;t--}else n!=="/$"&&n!=="/&"||t++}e=e.previousSibling}return null}function Um(e,t,n){switch(t=_s(n),e){case"html":if(e=t.documentElement,!e)throw Error(u(452));return e;case"head":if(e=t.head,!e)throw Error(u(453));return e;case"body":if(e=t.body,!e)throw Error(u(454));return e;default:throw Error(u(451))}}function ti(e){for(var t=e.attributes;t.length;)e.removeAttributeNode(t[0]);fo(e)}var Ir=new Map,qm=new Set;function Rs(e){return typeof e.getRootNode=="function"?e.getRootNode():e.nodeType===9?e:e.ownerDocument}var _n=z.d;z.d={f:Qk,r:Kk,D:Jk,C:Xk,L:Yk,m:Gk,X:ey,S:Zk,M:ty};function Qk(){var e=_n.f(),t=ws();return e||t}function Kk(e){var t=Qr(e);t!==null&&t.tag===5&&t.type==="form"?ah(t):_n.r(e)}var qo=typeof document>"u"?null:document;function Hm(e,t,n){var a=qo;if(a&&typeof t=="string"&&t){var s=sr(t);s='link[rel="'+e+'"][href="'+s+'"]',typeof n=="string"&&(s+='[crossorigin="'+n+'"]'),qm.has(s)||(qm.add(s),e={rel:e,crossOrigin:n,href:t},a.querySelector(s)===null&&(t=a.createElement("link"),qt(t,"link",e),mt(t),a.head.appendChild(t)))}}function Jk(e){_n.D(e),Hm("dns-prefetch",e,null)}function Xk(e,t){_n.C(e,t),Hm("preconnect",e,t)}function Yk(e,t,n){_n.L(e,t,n);var a=qo;if(a&&e&&t){var s='link[rel="preload"][as="'+sr(t)+'"]';t==="image"&&n&&n.imageSrcSet?(s+='[imagesrcset="'+sr(n.imageSrcSet)+'"]',typeof n.imageSizes=="string"&&(s+='[imagesizes="'+sr(n.imageSizes)+'"]')):s+='[href="'+sr(e)+'"]';var c=s;switch(t){case"style":c=Ho(e);break;case"script":c=Vo(e)}Ir.has(c)||(e=k({rel:"preload",href:t==="image"&&n&&n.imageSrcSet?void 0:e,as:t},n),Ir.set(c,e),a.querySelector(s)!==null||t==="style"&&a.querySelector(ri(c))||t==="script"&&a.querySelector(ni(c))||(t=a.createElement("link"),qt(t,"link",e),mt(t),a.head.appendChild(t)))}}function Gk(e,t){_n.m(e,t);var n=qo;if(n&&e){var a=t&&typeof t.as=="string"?t.as:"script",s='link[rel="modulepreload"][as="'+sr(a)+'"][href="'+sr(e)+'"]',c=s;switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":c=Vo(e)}if(!Ir.has(c)&&(e=k({rel:"modulepreload",href:e},t),Ir.set(c,e),n.querySelector(s)===null)){switch(a){case"audioworklet":case"paintworklet":case"serviceworker":case"sharedworker":case"worker":case"script":if(n.querySelector(ni(c)))return}a=n.createElement("link"),qt(a,"link",e),mt(a),n.head.appendChild(a)}}}function Zk(e,t,n){_n.S(e,t,n);var a=qo;if(a&&e){var s=Hn(a).hoistableStyles,c=Ho(e);t=t||"default";var p=s.get(c);if(!p){var g={loading:0,preload:null};if(p=a.querySelector(ri(c)))g.loading=5;else{e=k({rel:"stylesheet",href:e,"data-precedence":t},n),(n=Ir.get(c))&&bd(e,n);var w=p=a.createElement("link");mt(w),qt(w,"link",e),w._p=new Promise(function(R,M){w.onload=R,w.onerror=M}),w.addEventListener("load",function(){g.loading|=1}),w.addEventListener("error",function(){g.loading|=2}),g.loading|=4,js(p,t,a)}p={type:"stylesheet",instance:p,count:1,state:g},s.set(c,p)}}}function ey(e,t){_n.X(e,t);var n=qo;if(n&&e){var a=Hn(n).hoistableScripts,s=Vo(e),c=a.get(s);c||(c=n.querySelector(ni(s)),c||(e=k({src:e,async:!0},t),(t=Ir.get(s))&&kd(e,t),c=n.createElement("script"),mt(c),qt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(s,c))}}function ty(e,t){_n.M(e,t);var n=qo;if(n&&e){var a=Hn(n).hoistableScripts,s=Vo(e),c=a.get(s);c||(c=n.querySelector(ni(s)),c||(e=k({src:e,async:!0,type:"module"},t),(t=Ir.get(s))&&kd(e,t),c=n.createElement("script"),mt(c),qt(c,"link",e),n.head.appendChild(c)),c={type:"script",instance:c,count:1,state:null},a.set(s,c))}}function Vm(e,t,n,a){var s=(s=Z.current)?Rs(s):null;if(!s)throw Error(u(446));switch(e){case"meta":case"title":return null;case"style":return typeof n.precedence=="string"&&typeof n.href=="string"?(t=Ho(n.href),n=Hn(s).hoistableStyles,a=n.get(t),a||(a={type:"style",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};case"link":if(n.rel==="stylesheet"&&typeof n.href=="string"&&typeof n.precedence=="string"){e=Ho(n.href);var c=Hn(s).hoistableStyles,p=c.get(e);if(p||(s=s.ownerDocument||s,p={type:"stylesheet",instance:null,count:0,state:{loading:0,preload:null}},c.set(e,p),(c=s.querySelector(ri(e)))&&!c._p&&(p.instance=c,p.state.loading=5),Ir.has(e)||(n={rel:"preload",as:"style",href:n.href,crossOrigin:n.crossOrigin,integrity:n.integrity,media:n.media,hrefLang:n.hrefLang,referrerPolicy:n.referrerPolicy},Ir.set(e,n),c||ry(s,e,n,p.state))),t&&a===null)throw Error(u(528,""));return p}if(t&&a!==null)throw Error(u(529,""));return null;case"script":return t=n.async,n=n.src,typeof n=="string"&&t&&typeof t!="function"&&typeof t!="symbol"?(t=Vo(n),n=Hn(s).hoistableScripts,a=n.get(t),a||(a={type:"script",instance:null,count:0,state:null},n.set(t,a)),a):{type:"void",instance:null,count:0,state:null};default:throw Error(u(444,e))}}function Ho(e){return'href="'+sr(e)+'"'}function ri(e){return'link[rel="stylesheet"]['+e+"]"}function Wm(e){return k({},e,{"data-precedence":e.precedence,precedence:null})}function ry(e,t,n,a){e.querySelector('link[rel="preload"][as="style"]['+t+"]")?a.loading=1:(t=e.createElement("link"),a.preload=t,t.addEventListener("load",function(){return a.loading|=1}),t.addEventListener("error",function(){return a.loading|=2}),qt(t,"link",n),mt(t),e.head.appendChild(t))}function Vo(e){return'[src="'+sr(e)+'"]'}function ni(e){return"script[async]"+e}function Qm(e,t,n){if(t.count++,t.instance===null)switch(t.type){case"style":var a=e.querySelector('style[data-href~="'+sr(n.href)+'"]');if(a)return t.instance=a,mt(a),a;var s=k({},n,{"data-href":n.href,"data-precedence":n.precedence,href:null,precedence:null});return a=(e.ownerDocument||e).createElement("style"),mt(a),qt(a,"style",s),js(a,n.precedence,e),t.instance=a;case"stylesheet":s=Ho(n.href);var c=e.querySelector(ri(s));if(c)return t.state.loading|=4,t.instance=c,mt(c),c;a=Wm(n),(s=Ir.get(s))&&bd(a,s),c=(e.ownerDocument||e).createElement("link"),mt(c);var p=c;return p._p=new Promise(function(g,w){p.onload=g,p.onerror=w}),qt(c,"link",a),t.state.loading|=4,js(c,n.precedence,e),t.instance=c;case"script":return c=Vo(n.src),(s=e.querySelector(ni(c)))?(t.instance=s,mt(s),s):(a=n,(s=Ir.get(c))&&(a=k({},n),kd(a,s)),e=e.ownerDocument||e,s=e.createElement("script"),mt(s),qt(s,"link",a),e.head.appendChild(s),t.instance=s);case"void":return null;default:throw Error(u(443,t.type))}else t.type==="stylesheet"&&(t.state.loading&4)===0&&(a=t.instance,t.state.loading|=4,js(a,n.precedence,e));return t.instance}function js(e,t,n){for(var a=n.querySelectorAll('link[rel="stylesheet"][data-precedence],style[data-precedence]'),s=a.length?a[a.length-1]:null,c=s,p=0;p<a.length;p++){var g=a[p];if(g.dataset.precedence===t)c=g;else if(c!==s)break}c?c.parentNode.insertBefore(e,c.nextSibling):(t=n.nodeType===9?n.head:n,t.insertBefore(e,t.firstChild))}function bd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.title==null&&(e.title=t.title)}function kd(e,t){e.crossOrigin==null&&(e.crossOrigin=t.crossOrigin),e.referrerPolicy==null&&(e.referrerPolicy=t.referrerPolicy),e.integrity==null&&(e.integrity=t.integrity)}var Os=null;function Km(e,t,n){if(Os===null){var a=new Map,s=Os=new Map;s.set(n,a)}else s=Os,a=s.get(n),a||(a=new Map,s.set(n,a));if(a.has(e))return a;for(a.set(e,null),n=n.getElementsByTagName(e),s=0;s<n.length;s++){var c=n[s];if(!(c[fn]||c[Nt]||e==="link"&&c.getAttribute("rel")==="stylesheet")&&c.namespaceURI!=="http://www.w3.org/2000/svg"){var p=c.getAttribute(t)||"";p=e+p;var g=a.get(p);g?g.push(c):a.set(p,[c])}}return a}function Jm(e,t,n){e=e.ownerDocument||e,e.head.insertBefore(n,t==="title"?e.querySelector("head > title"):null)}function ny(e,t,n){if(n===1||t.itemProp!=null)return!1;switch(e){case"meta":case"title":return!0;case"style":if(typeof t.precedence!="string"||typeof t.href!="string"||t.href==="")break;return!0;case"link":if(typeof t.rel!="string"||typeof t.href!="string"||t.href===""||t.onLoad||t.onError)break;switch(t.rel){case"stylesheet":return e=t.disabled,typeof t.precedence=="string"&&e==null;default:return!0}case"script":if(t.async&&typeof t.async!="function"&&typeof t.async!="symbol"&&!t.onLoad&&!t.onError&&t.src&&typeof t.src=="string")return!0}return!1}function Xm(e){return!(e.type==="stylesheet"&&(e.state.loading&3)===0)}function ay(e,t,n,a){if(n.type==="stylesheet"&&(typeof a.media!="string"||matchMedia(a.media).matches!==!1)&&(n.state.loading&4)===0){if(n.instance===null){var s=Ho(a.href),c=t.querySelector(ri(s));if(c){t=c._p,t!==null&&typeof t=="object"&&typeof t.then=="function"&&(e.count++,e=zs.bind(e),t.then(e,e)),n.state.loading|=4,n.instance=c,mt(c);return}c=t.ownerDocument||t,a=Wm(a),(s=Ir.get(s))&&bd(a,s),c=c.createElement("link"),mt(c);var p=c;p._p=new Promise(function(g,w){p.onload=g,p.onerror=w}),qt(c,"link",a),n.instance=c}e.stylesheets===null&&(e.stylesheets=new Map),e.stylesheets.set(n,t),(t=n.state.preload)&&(n.state.loading&3)===0&&(e.count++,n=zs.bind(e),t.addEventListener("load",n),t.addEventListener("error",n))}}var yd=0;function oy(e,t){return e.stylesheets&&e.count===0&&Ts(e,e.stylesheets),0<e.count||0<e.imgCount?function(n){var a=setTimeout(function(){if(e.stylesheets&&Ts(e,e.stylesheets),e.unsuspend){var c=e.unsuspend;e.unsuspend=null,c()}},6e4+t);0<e.imgBytes&&yd===0&&(yd=62500*Ik());var s=setTimeout(function(){if(e.waitingForImages=!1,e.count===0&&(e.stylesheets&&Ts(e,e.stylesheets),e.unsuspend)){var c=e.unsuspend;e.unsuspend=null,c()}},(e.imgBytes>yd?50:800)+t);return e.unsuspend=n,function(){e.unsuspend=null,clearTimeout(a),clearTimeout(s)}}:null}function zs(){if(this.count--,this.count===0&&(this.imgCount===0||!this.waitingForImages)){if(this.stylesheets)Ts(this,this.stylesheets);else if(this.unsuspend){var e=this.unsuspend;this.unsuspend=null,e()}}}var Ps=null;function Ts(e,t){e.stylesheets=null,e.unsuspend!==null&&(e.count++,Ps=new Map,t.forEach(ly,e),Ps=null,zs.call(e))}function ly(e,t){if(!(t.state.loading&4)){var n=Ps.get(e);if(n)var a=n.get(null);else{n=new Map,Ps.set(e,n);for(var s=e.querySelectorAll("link[data-precedence],style[data-precedence]"),c=0;c<s.length;c++){var p=s[c];(p.nodeName==="LINK"||p.getAttribute("media")!=="not all")&&(n.set(p.dataset.precedence,p),a=p)}a&&n.set(null,a)}s=t.instance,p=s.getAttribute("data-precedence"),c=n.get(p)||a,c===a&&n.set(null,s),n.set(p,s),this.count++,a=zs.bind(this),s.addEventListener("load",a),s.addEventListener("error",a),c?c.parentNode.insertBefore(s,c.nextSibling):(e=e.nodeType===9?e.head:e,e.insertBefore(s,e.firstChild)),t.state.loading|=4}}var ai={$$typeof:V,Provider:null,Consumer:null,_currentValue:ke,_currentValue2:ke,_threadCount:0};function iy(e,t,n,a,s,c,p,g,w){this.tag=1,this.containerInfo=e,this.pingCache=this.current=this.pendingChildren=null,this.timeoutHandle=-1,this.callbackNode=this.next=this.pendingContext=this.context=this.cancelPendingCommit=null,this.callbackPriority=0,this.expirationTimes=so(-1),this.entangledLanes=this.shellSuspendCounter=this.errorRecoveryDisabledLanes=this.expiredLanes=this.warmLanes=this.pingedLanes=this.suspendedLanes=this.pendingLanes=0,this.entanglements=so(0),this.hiddenUpdates=so(null),this.identifierPrefix=a,this.onUncaughtError=s,this.onCaughtError=c,this.onRecoverableError=p,this.pooledCache=null,this.pooledCacheLanes=0,this.formState=w,this.incompleteTransitions=new Map}function Ym(e,t,n,a,s,c,p,g,w,R,M,W){return e=new iy(e,t,n,p,w,R,M,W,g),t=1,c===!0&&(t|=24),c=Er(3,null,null,t),e.current=c,c.stateNode=e,t=tc(),t.refCount++,e.pooledCache=t,t.refCount++,c.memoizedState={element:a,isDehydrated:n,cache:t},oc(c),e}function Gm(e){return e?(e=xo,e):xo}function Zm(e,t,n,a,s,c){s=Gm(s),a.context===null?a.context=s:a.pendingContext=s,a=Zn(t),a.payload={element:n},c=c===void 0?null:c,c!==null&&(a.callback=c),n=ea(e,a,t),n!==null&&(hr(n,e,t),Pl(n,e,t))}function eg(e,t){if(e=e.memoizedState,e!==null&&e.dehydrated!==null){var n=e.retryLane;e.retryLane=n!==0&&n<t?n:t}}function wd(e,t){eg(e,t),(e=e.alternate)&&eg(e,t)}function tg(e){if(e.tag===13||e.tag===31){var t=za(e,67108864);t!==null&&hr(t,e,67108864),wd(e,67108864)}}function rg(e){if(e.tag===13||e.tag===31){var t=Ar();t=bl(t);var n=za(e,t);n!==null&&hr(n,e,t),wd(e,t)}}var Ls=!0;function sy(e,t,n,a){var s=q.T;q.T=null;var c=z.p;try{z.p=2,xd(e,t,n,a)}finally{z.p=c,q.T=s}}function uy(e,t,n,a){var s=q.T;q.T=null;var c=z.p;try{z.p=8,xd(e,t,n,a)}finally{z.p=c,q.T=s}}function xd(e,t,n,a){if(Ls){var s=Ed(a);if(s===null)sd(e,t,a,Is,n),ag(e,a);else if(dy(s,e,t,n,a))a.stopPropagation();else if(ag(e,a),t&4&&-1<cy.indexOf(e)){for(;s!==null;){var c=Qr(s);if(c!==null)switch(c.tag){case 3:if(c=c.stateNode,c.current.memoizedState.isDehydrated){var p=Rr(c.pendingLanes);if(p!==0){var g=c;for(g.pendingLanes|=2,g.entangledLanes|=2;p;){var w=1<<31-Gt(p);g.entanglements[1]|=w,p&=~w}on(c),(Ye&6)===0&&(ks=Bt()+500,Gl(0))}}break;case 31:case 13:g=za(c,2),g!==null&&hr(g,c,2),ws(),wd(c,2)}if(c=Ed(a),c===null&&sd(e,t,a,Is,n),c===s)break;s=c}s!==null&&a.stopPropagation()}else sd(e,t,a,null,n)}}function Ed(e){return e=Du(e),Sd(e)}var Is=null;function Sd(e){if(Is=null,e=Zt(e),e!==null){var t=f(e);if(t===null)e=null;else{var n=t.tag;if(n===13){if(e=h(t),e!==null)return e;e=null}else if(n===31){if(e=b(t),e!==null)return e;e=null}else if(n===3){if(t.stateNode.current.memoizedState.isDehydrated)return t.tag===3?t.stateNode.containerInfo:null;e=null}else t!==e&&(e=null)}}return Is=e,null}function ng(e){switch(e){case"beforetoggle":case"cancel":case"click":case"close":case"contextmenu":case"copy":case"cut":case"auxclick":case"dblclick":case"dragend":case"dragstart":case"drop":case"focusin":case"focusout":case"input":case"invalid":case"keydown":case"keypress":case"keyup":case"mousedown":case"mouseup":case"paste":case"pause":case"play":case"pointercancel":case"pointerdown":case"pointerup":case"ratechange":case"reset":case"resize":case"seeked":case"submit":case"toggle":case"touchcancel":case"touchend":case"touchstart":case"volumechange":case"change":case"selectionchange":case"textInput":case"compositionstart":case"compositionend":case"compositionupdate":case"beforeblur":case"afterblur":case"beforeinput":case"blur":case"fullscreenchange":case"focus":case"hashchange":case"popstate":case"select":case"selectstart":return 2;case"drag":case"dragenter":case"dragexit":case"dragleave":case"dragover":case"mousemove":case"mouseout":case"mouseover":case"pointermove":case"pointerout":case"pointerover":case"scroll":case"touchmove":case"wheel":case"mouseenter":case"mouseleave":case"pointerenter":case"pointerleave":return 8;case"message":switch(ml()){case Si:return 2;case lo:return 8;case en:case Ci:return 32;case Sa:return 268435456;default:return 32}default:return 32}}var Cd=!1,da=null,fa=null,pa=null,oi=new Map,li=new Map,ha=[],cy="mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");function ag(e,t){switch(e){case"focusin":case"focusout":da=null;break;case"dragenter":case"dragleave":fa=null;break;case"mouseover":case"mouseout":pa=null;break;case"pointerover":case"pointerout":oi.delete(t.pointerId);break;case"gotpointercapture":case"lostpointercapture":li.delete(t.pointerId)}}function ii(e,t,n,a,s,c){return e===null||e.nativeEvent!==c?(e={blockedOn:t,domEventName:n,eventSystemFlags:a,nativeEvent:c,targetContainers:[s]},t!==null&&(t=Qr(t),t!==null&&tg(t)),e):(e.eventSystemFlags|=a,t=e.targetContainers,s!==null&&t.indexOf(s)===-1&&t.push(s),e)}function dy(e,t,n,a,s){switch(t){case"focusin":return da=ii(da,e,t,n,a,s),!0;case"dragenter":return fa=ii(fa,e,t,n,a,s),!0;case"mouseover":return pa=ii(pa,e,t,n,a,s),!0;case"pointerover":var c=s.pointerId;return oi.set(c,ii(oi.get(c)||null,e,t,n,a,s)),!0;case"gotpointercapture":return c=s.pointerId,li.set(c,ii(li.get(c)||null,e,t,n,a,s)),!0}return!1}function og(e){var t=Zt(e.target);if(t!==null){var n=f(t);if(n!==null){if(t=n.tag,t===13){if(t=h(n),t!==null){e.blockedOn=t,dn(e.priority,function(){rg(n)});return}}else if(t===31){if(t=b(n),t!==null){e.blockedOn=t,dn(e.priority,function(){rg(n)});return}}else if(t===3&&n.stateNode.current.memoizedState.isDehydrated){e.blockedOn=n.tag===3?n.stateNode.containerInfo:null;return}}}e.blockedOn=null}function Ms(e){if(e.blockedOn!==null)return!1;for(var t=e.targetContainers;0<t.length;){var n=Ed(e.nativeEvent);if(n===null){n=e.nativeEvent;var a=new n.constructor(n.type,n);Fu=a,n.target.dispatchEvent(a),Fu=null}else return t=Qr(n),t!==null&&tg(t),e.blockedOn=n,!1;t.shift()}return!0}function lg(e,t,n){Ms(e)&&n.delete(t)}function fy(){Cd=!1,da!==null&&Ms(da)&&(da=null),fa!==null&&Ms(fa)&&(fa=null),pa!==null&&Ms(pa)&&(pa=null),oi.forEach(lg),li.forEach(lg)}function $s(e,t){e.blockedOn===t&&(e.blockedOn=null,Cd||(Cd=!0,o.unstable_scheduleCallback(o.unstable_NormalPriority,fy)))}var Us=null;function ig(e){Us!==e&&(Us=e,o.unstable_scheduleCallback(o.unstable_NormalPriority,function(){Us===e&&(Us=null);for(var t=0;t<e.length;t+=3){var n=e[t],a=e[t+1],s=e[t+2];if(typeof a!="function"){if(Sd(a||n)===null)continue;break}var c=Qr(n);c!==null&&(e.splice(t,3),t-=3,Cc(c,{pending:!0,data:s,method:n.method,action:a},a,s))}}))}function Wo(e){function t(w){return $s(w,e)}da!==null&&$s(da,e),fa!==null&&$s(fa,e),pa!==null&&$s(pa,e),oi.forEach(t),li.forEach(t);for(var n=0;n<ha.length;n++){var a=ha[n];a.blockedOn===e&&(a.blockedOn=null)}for(;0<ha.length&&(n=ha[0],n.blockedOn===null);)og(n),n.blockedOn===null&&ha.shift();if(n=(e.ownerDocument||e).$$reactFormReplay,n!=null)for(a=0;a<n.length;a+=3){var s=n[a],c=n[a+1],p=s[Wt]||null;if(typeof c=="function")p||ig(n);else if(p){var g=null;if(c&&c.hasAttribute("formAction")){if(s=c,p=c[Wt]||null)g=p.formAction;else if(Sd(s)!==null)continue}else g=p.action;typeof g=="function"?n[a+1]=g:(n.splice(a,3),a-=3),ig(n)}}}function sg(){function e(c){c.canIntercept&&c.info==="react-transition"&&c.intercept({handler:function(){return new Promise(function(p){return s=p})},focusReset:"manual",scroll:"manual"})}function t(){s!==null&&(s(),s=null),a||setTimeout(n,20)}function n(){if(!a&&!navigation.transition){var c=navigation.currentEntry;c&&c.url!=null&&navigation.navigate(c.url,{state:c.getState(),info:"react-transition",history:"replace"})}}if(typeof navigation=="object"){var a=!1,s=null;return navigation.addEventListener("navigate",e),navigation.addEventListener("navigatesuccess",t),navigation.addEventListener("navigateerror",t),setTimeout(n,100),function(){a=!0,navigation.removeEventListener("navigate",e),navigation.removeEventListener("navigatesuccess",t),navigation.removeEventListener("navigateerror",t),s!==null&&(s(),s=null)}}}function Fd(e){this._internalRoot=e}qs.prototype.render=Fd.prototype.render=function(e){var t=this._internalRoot;if(t===null)throw Error(u(409));var n=t.current,a=Ar();Zm(n,a,e,t,null,null)},qs.prototype.unmount=Fd.prototype.unmount=function(){var e=this._internalRoot;if(e!==null){this._internalRoot=null;var t=e.containerInfo;Zm(e.current,2,null,e,null,null),ws(),t[qn]=null}};function qs(e){this._internalRoot=e}qs.prototype.unstable_scheduleHydration=function(e){if(e){var t=Vr();e={blockedOn:null,target:e,priority:t};for(var n=0;n<ha.length&&t!==0&&t<ha[n].priority;n++);ha.splice(n,0,e),n===0&&og(e)}};var ug=l.version;if(ug!=="19.2.4")throw Error(u(527,ug,"19.2.4"));z.findDOMNode=function(e){var t=e._reactInternals;if(t===void 0)throw typeof e.render=="function"?Error(u(188)):(e=Object.keys(e).join(","),Error(u(268,e)));return e=m(t),e=e!==null?y(e):null,e=e===null?null:e.stateNode,e};var py={bundleType:0,version:"19.2.4",rendererPackageName:"react-dom",currentDispatcherRef:q,reconcilerVersion:"19.2.4"};if(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__<"u"&&(si=__REACT_DEVTOOLS_GLOBAL_HOOK__,!si.isDisabled&&si.supportsFiber))try{Mn=si.inject(py),Yt=si}catch{}var si;r.createRoot=function(e,t){if(!d(e))throw Error(u(299));var n=!1,a="",s=hh,c=mh,p=gh;return t!=null&&(t.unstable_strictMode===!0&&(n=!0),t.identifierPrefix!==void 0&&(a=t.identifierPrefix),t.onUncaughtError!==void 0&&(s=t.onUncaughtError),t.onCaughtError!==void 0&&(c=t.onCaughtError),t.onRecoverableError!==void 0&&(p=t.onRecoverableError)),t=Ym(e,1,!1,null,null,n,a,null,s,c,p,sg),e[qn]=t.current,id(e),new Fd(t)},r.hydrateRoot=function(e,t,n){if(!d(e))throw Error(u(299));var a=!1,s="",c=hh,p=mh,g=gh,w=null;return n!=null&&(n.unstable_strictMode===!0&&(a=!0),n.identifierPrefix!==void 0&&(s=n.identifierPrefix),n.onUncaughtError!==void 0&&(c=n.onUncaughtError),n.onCaughtError!==void 0&&(p=n.onCaughtError),n.onRecoverableError!==void 0&&(g=n.onRecoverableError),n.formState!==void 0&&(w=n.formState)),t=Ym(e,1,!0,t,n??null,a,s,w,c,p,g,sg),t.context=Gm(null),n=t.current,a=Ar(),a=bl(a),s=Zn(a),s.callback=null,ea(n,s,a),n=a,t.current.lanes=n,Hr(t,n),on(t),e[qn]=t.current,id(e),new qs(t)},r.version="19.2.4"}),ew=sn((r,o)=>{function l(){if(!(typeof __REACT_DEVTOOLS_GLOBAL_HOOK__>"u"||typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE!="function"))try{__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(l)}catch(i){console.error(i)}}l(),o.exports=Zy()}),tw=sn(r=>{var o=Symbol.for("react.transitional.element"),l=Symbol.for("react.fragment");function i(u,d,f){var h=null;if(f!==void 0&&(h=""+f),d.key!==void 0&&(h=""+d.key),"key"in d){f={};for(var b in d)b!=="key"&&(f[b]=d[b])}else f=d;return d=f.ref,{$$typeof:o,type:u,key:h,ref:d!==void 0?d:null,props:f}}r.Fragment=l,r.jsx=i,r.jsxs=i}),ft=sn((r,o)=>{o.exports=tw()}),Xt=le(Re(),1),rw=le(ew(),1),N0=["A楼","B楼","C楼","D楼","E楼","H楼","110站"],_0=le(Re(),1),ff=(0,_0.createContext)(null);function vu(){let r=(0,_0.useContext)(ff);if(!r)throw new Error("未取得灯塔盘点身份");return r}var nw=le(Re(),1),pf=(0,nw.createContext)(null),ar=le(Re(),1),aw=le(Re(),1);function kg(r,o){if(typeof r=="function")return r(o);r!=null&&(r.current=o)}function bu(...r){return o=>{let l=!1,i=r.map(u=>{let d=kg(u,o);return!l&&typeof d=="function"&&(l=!0),d});if(l)return()=>{for(let u=0;u<i.length;u++){let d=i[u];typeof d=="function"?d():kg(r[u],null)}}}}function oo(...r){return aw.useCallback(bu(...r),r)}var yg=le(ft(),1),ow=Symbol.for("react.lazy"),lu=ar[" use ".trim().toString()];function lw(r){return typeof r=="object"&&r!==null&&"then"in r}function R0(r){return r!=null&&typeof r=="object"&&"$$typeof"in r&&r.$$typeof===ow&&"_payload"in r&&lw(r._payload)}function iw(r){let o=sw(r),l=ar.forwardRef((i,u)=>{let{children:d,...f}=i;R0(d)&&typeof lu=="function"&&(d=lu(d._payload));let h=ar.Children.toArray(d),b=h.find(cw);if(b){let v=b.props.children,m=h.map(y=>y===b?ar.Children.count(v)>1?ar.Children.only(null):ar.isValidElement(v)?v.props.children:null:y);return(0,yg.jsx)(o,{...f,ref:u,children:ar.isValidElement(v)?ar.cloneElement(v,void 0,m):null})}return(0,yg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}var j0=iw("Slot");function sw(r){let o=ar.forwardRef((l,i)=>{let{children:u,...d}=l;if(R0(u)&&typeof lu=="function"&&(u=lu(u._payload)),ar.isValidElement(u)){let f=fw(u),h=dw(d,u.props);return u.type!==ar.Fragment&&(h.ref=i?bu(i,f):f),ar.cloneElement(u,h)}return ar.Children.count(u)>1?ar.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var uw=Symbol("radix.slottable");function cw(r){return ar.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===uw}function dw(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function fw(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}function O0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=O0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function pw(){for(var r,o,l=0,i="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=O0(r))&&(i&&(i+=" "),i+=o);return i}var wg=r=>typeof r=="boolean"?`${r}`:r===0?"0":r,xg=pw,z0=(r,o)=>l=>{var i;if((o==null?void 0:o.variants)==null)return xg(r,l==null?void 0:l.class,l==null?void 0:l.className);let{variants:u,defaultVariants:d}=o,f=Object.keys(u).map(v=>{let m=l==null?void 0:l[v],y=d==null?void 0:d[v];if(m===null)return null;let k=wg(m)||wg(y);return u[v][k]}),h=l&&Object.entries(l).reduce((v,m)=>{let[y,k]=m;return k===void 0||(v[y]=k),v},{}),b=o==null||(i=o.compoundVariants)===null||i===void 0?void 0:i.reduce((v,m)=>{let{class:y,className:k,...B}=m;return Object.entries(B).every(I=>{let[x,Q]=I;return Array.isArray(Q)?Q.includes({...d,...h}[x]):{...d,...h}[x]===Q})?[...v,y,k]:v},[]);return xg(r,f,b,l==null?void 0:l.class,l==null?void 0:l.className)};function P0(r){var o,l,i="";if(typeof r=="string"||typeof r=="number")i+=r;else if(typeof r=="object")if(Array.isArray(r)){var u=r.length;for(o=0;o<u;o++)r[o]&&(l=P0(r[o]))&&(i&&(i+=" "),i+=l)}else for(l in r)r[l]&&(i&&(i+=" "),i+=l);return i}function hw(){for(var r,o,l=0,i="",u=arguments.length;l<u;l++)(r=arguments[l])&&(o=P0(r))&&(i&&(i+=" "),i+=o);return i}var mw=(r,o)=>{let l=new Array(r.length+o.length);for(let i=0;i<r.length;i++)l[i]=r[i];for(let i=0;i<o.length;i++)l[r.length+i]=o[i];return l},gw=(r,o)=>({classGroupId:r,validator:o}),T0=(r=new Map,o=null,l)=>({nextPart:r,validators:o,classGroupId:l}),Eg=[],vw="arbitrary..",bw=r=>{let o=yw(r),{conflictingClassGroups:l,conflictingClassGroupModifiers:i}=r;return{getClassGroupId:u=>{if(u.startsWith("[")&&u.endsWith("]"))return kw(u);let d=u.split("-"),f=d[0]===""&&d.length>1?1:0;return L0(d,f,o)},getConflictingClassGroupIds:(u,d)=>{if(d){let f=i[u],h=l[u];return f?h?mw(h,f):f:h||Eg}return l[u]||Eg}}},L0=(r,o,l)=>{if(r.length-o===0)return l.classGroupId;let i=r[o],u=l.nextPart.get(i);if(u){let b=L0(r,o+1,u);if(b)return b}let d=l.validators;if(d===null)return;let f=o===0?r.join("-"):r.slice(o).join("-"),h=d.length;for(let b=0;b<h;b++){let v=d[b];if(v.validator(f))return v.classGroupId}},kw=r=>r.slice(1,-1).indexOf(":")===-1?void 0:(()=>{let o=r.slice(1,-1),l=o.indexOf(":"),i=o.slice(0,l);return i?vw+i:void 0})(),yw=r=>{let{theme:o,classGroups:l}=r;return ww(l,o)},ww=(r,o)=>{let l=T0();for(let i in r){let u=r[i];hf(u,l,i,o)}return l},hf=(r,o,l,i)=>{let u=r.length;for(let d=0;d<u;d++){let f=r[d];xw(f,o,l,i)}},xw=(r,o,l,i)=>{if(typeof r=="string"){Ew(r,o,l);return}if(typeof r=="function"){Sw(r,o,l,i);return}Cw(r,o,l,i)},Ew=(r,o,l)=>{let i=r===""?o:I0(o,r);i.classGroupId=l},Sw=(r,o,l,i)=>{if(Fw(r)){hf(r(i),o,l,i);return}o.validators===null&&(o.validators=[]),o.validators.push(gw(l,r))},Cw=(r,o,l,i)=>{let u=Object.entries(r),d=u.length;for(let f=0;f<d;f++){let[h,b]=u[f];hf(b,I0(o,h),l,i)}},I0=(r,o)=>{let l=r,i=o.split("-"),u=i.length;for(let d=0;d<u;d++){let f=i[d],h=l.nextPart.get(f);h||(h=T0(),l.nextPart.set(f,h)),l=h}return l},Fw=r=>"isThemeGetter"in r&&r.isThemeGetter===!0,Dw=r=>{if(r<1)return{get:()=>{},set:()=>{}};let o=0,l=Object.create(null),i=Object.create(null),u=(d,f)=>{l[d]=f,o++,o>r&&(o=0,i=l,l=Object.create(null))};return{get(d){let f=l[d];if(f!==void 0)return f;if((f=i[d])!==void 0)return u(d,f),f},set(d,f){d in l?l[d]=f:u(d,f)}}},Aw=[],Sg=(r,o,l,i,u)=>({modifiers:r,hasImportantModifier:o,baseClassName:l,maybePostfixModifierPosition:i,isExternal:u}),Bw=r=>{let{prefix:o,experimentalParseClassName:l}=r,i=u=>{let d=[],f=0,h=0,b=0,v,m=u.length;for(let x=0;x<m;x++){let Q=u[x];if(f===0&&h===0){if(Q===":"){d.push(u.slice(b,x)),b=x+1;continue}if(Q==="/"){v=x;continue}}Q==="["?f++:Q==="]"?f--:Q==="("?h++:Q===")"&&h--}let y=d.length===0?u:u.slice(b),k=y,B=!1;y.endsWith("!")?(k=y.slice(0,-1),B=!0):y.startsWith("!")&&(k=y.slice(1),B=!0);let I=v&&v>b?v-b:void 0;return Sg(d,B,k,I)};if(o){let u=o+":",d=i;i=f=>f.startsWith(u)?d(f.slice(u.length)):Sg(Aw,!1,f,void 0,!0)}if(l){let u=i;i=d=>l({className:d,parseClassName:u})}return i},Nw=r=>{let o=new Map;return r.orderSensitiveModifiers.forEach((l,i)=>{o.set(l,1e6+i)}),l=>{let i=[],u=[];for(let d=0;d<l.length;d++){let f=l[d],h=f[0]==="[",b=o.has(f);h||b?(u.length>0&&(u.sort(),i.push(...u),u=[]),i.push(f)):u.push(f)}return u.length>0&&(u.sort(),i.push(...u)),i}},_w=r=>({cache:Dw(r.cacheSize),parseClassName:Bw(r),sortModifiers:Nw(r),...bw(r)}),Rw=/\s+/,jw=(r,o)=>{let{parseClassName:l,getClassGroupId:i,getConflictingClassGroupIds:u,sortModifiers:d}=o,f=[],h=r.trim().split(Rw),b="";for(let v=h.length-1;v>=0;v-=1){let m=h[v],{isExternal:y,modifiers:k,hasImportantModifier:B,baseClassName:I,maybePostfixModifierPosition:x}=l(m);if(y){b=m+(b.length>0?" "+b:b);continue}let Q=!!x,D=i(Q?I.substring(0,x):I);if(!D){if(!Q){b=m+(b.length>0?" "+b:b);continue}if(D=i(I),!D){b=m+(b.length>0?" "+b:b);continue}Q=!1}let j=k.length===0?"":k.length===1?k[0]:d(k).join(":"),L=B?j+"!":j,V=L+D;if(f.indexOf(V)>-1)continue;f.push(V);let F=u(D,Q);for(let oe=0;oe<F.length;++oe){let ne=F[oe];f.push(L+ne)}b=m+(b.length>0?" "+b:b)}return b},Ow=(...r)=>{let o=0,l,i,u="";for(;o<r.length;)(l=r[o++])&&(i=M0(l))&&(u&&(u+=" "),u+=i);return u},M0=r=>{if(typeof r=="string")return r;let o,l="";for(let i=0;i<r.length;i++)r[i]&&(o=M0(r[i]))&&(l&&(l+=" "),l+=o);return l},zw=(r,...o)=>{let l,i,u,d,f=b=>{let v=o.reduce((m,y)=>y(m),r());return l=_w(v),i=l.cache.get,u=l.cache.set,d=h,h(b)},h=b=>{let v=i(b);if(v)return v;let m=jw(b,l);return u(b,m),m};return d=f,(...b)=>d(Ow(...b))},Pw=[],Ot=r=>{let o=l=>l[r]||Pw;return o.isThemeGetter=!0,o},$0=/^\[(?:(\w[\w-]*):)?(.+)\]$/i,U0=/^\((?:(\w[\w-]*):)?(.+)\)$/i,Tw=/^\d+\/\d+$/,Lw=/^(\d+(\.\d+)?)?(xs|sm|md|lg|xl)$/,Iw=/\d+(%|px|r?em|[sdl]?v([hwib]|min|max)|pt|pc|in|cm|mm|cap|ch|ex|r?lh|cq(w|h|i|b|min|max))|\b(calc|min|max|clamp)\(.+\)|^0$/,Mw=/^(rgba?|hsla?|hwb|(ok)?(lab|lch)|color-mix)\(.+\)$/,$w=/^(inset_)?-?((\d+)?\.?(\d+)[a-z]+|0)_-?((\d+)?\.?(\d+)[a-z]+|0)/,Uw=/^(url|image|image-set|cross-fade|element|(repeating-)?(linear|radial|conic)-gradient)\(.+\)$/,Jo=r=>Tw.test(r),Te=r=>!!r&&!Number.isNaN(Number(r)),va=r=>!!r&&Number.isInteger(Number(r)),Ad=r=>r.endsWith("%")&&Te(r.slice(0,-1)),Rn=r=>Lw.test(r),qw=()=>!0,Hw=r=>Iw.test(r)&&!Mw.test(r),q0=()=>!1,Vw=r=>$w.test(r),Ww=r=>Uw.test(r),Qw=r=>!de(r)&&!fe(r),Kw=r=>il(r,W0,q0),de=r=>$0.test(r),Ka=r=>il(r,Q0,Hw),Bd=r=>il(r,Zw,Te),Cg=r=>il(r,H0,q0),Jw=r=>il(r,V0,Ww),Hs=r=>il(r,K0,Vw),fe=r=>U0.test(r),ui=r=>sl(r,Q0),Xw=r=>sl(r,e1),Fg=r=>sl(r,H0),Yw=r=>sl(r,W0),Gw=r=>sl(r,V0),Vs=r=>sl(r,K0,!0),il=(r,o,l)=>{let i=$0.exec(r);return i?i[1]?o(i[1]):l(i[2]):!1},sl=(r,o,l=!1)=>{let i=U0.exec(r);return i?i[1]?o(i[1]):l:!1},H0=r=>r==="position"||r==="percentage",V0=r=>r==="image"||r==="url",W0=r=>r==="length"||r==="size"||r==="bg-size",Q0=r=>r==="length",Zw=r=>r==="number",e1=r=>r==="family-name",K0=r=>r==="shadow",t1=()=>{let r=Ot("color"),o=Ot("font"),l=Ot("text"),i=Ot("font-weight"),u=Ot("tracking"),d=Ot("leading"),f=Ot("breakpoint"),h=Ot("container"),b=Ot("spacing"),v=Ot("radius"),m=Ot("shadow"),y=Ot("inset-shadow"),k=Ot("text-shadow"),B=Ot("drop-shadow"),I=Ot("blur"),x=Ot("perspective"),Q=Ot("aspect"),D=Ot("ease"),j=Ot("animate"),L=()=>["auto","avoid","all","avoid-page","page","left","right","column"],V=()=>["center","top","bottom","left","right","top-left","left-top","top-right","right-top","bottom-right","right-bottom","bottom-left","left-bottom"],F=()=>[...V(),fe,de],oe=()=>["auto","hidden","clip","visible","scroll"],ne=()=>["auto","contain","none"],J=()=>[fe,de,b],we=()=>[Jo,"full","auto",...J()],se=()=>[va,"none","subgrid",fe,de],pe=()=>["auto",{span:["full",va,fe,de]},va,fe,de],De=()=>[va,"auto",fe,de],Y=()=>["auto","min","max","fr",fe,de],ue=()=>["start","end","center","between","around","evenly","stretch","baseline","center-safe","end-safe"],Ce=()=>["start","end","center","stretch","center-safe","end-safe"],U=()=>["auto",...J()],q=()=>[Jo,"auto","full","dvw","dvh","lvw","lvh","svw","svh","min","max","fit",...J()],z=()=>[r,fe,de],ke=()=>[...V(),Fg,Cg,{position:[fe,de]}],Se=()=>["no-repeat",{repeat:["","x","y","space","round"]}],X=()=>["auto","cover","contain",Yw,Kw,{size:[fe,de]}],E=()=>[Ad,ui,Ka],P=()=>["","none","full",v,fe,de],H=()=>["",Te,ui,Ka],ee=()=>["solid","dashed","dotted","double"],re=()=>["normal","multiply","screen","overlay","darken","lighten","color-dodge","color-burn","hard-light","soft-light","difference","exclusion","hue","saturation","color","luminosity"],Z=()=>[Te,Ad,Fg,Cg],xe=()=>["","none",I,fe,de],We=()=>["none",Te,fe,de],Me=()=>["none",Te,fe,de],Ae=()=>[Te,fe,de],Be=()=>[Jo,"full",...J()];return{cacheSize:500,theme:{animate:["spin","ping","pulse","bounce"],aspect:["video"],blur:[Rn],breakpoint:[Rn],color:[qw],container:[Rn],"drop-shadow":[Rn],ease:["in","out","in-out"],font:[Qw],"font-weight":["thin","extralight","light","normal","medium","semibold","bold","extrabold","black"],"inset-shadow":[Rn],leading:["none","tight","snug","normal","relaxed","loose"],perspective:["dramatic","near","normal","midrange","distant","none"],radius:[Rn],shadow:[Rn],spacing:["px",Te],text:[Rn],"text-shadow":[Rn],tracking:["tighter","tight","normal","wide","wider","widest"]},classGroups:{aspect:[{aspect:["auto","square",Jo,de,fe,Q]}],container:["container"],columns:[{columns:[Te,de,fe,h]}],"break-after":[{"break-after":L()}],"break-before":[{"break-before":L()}],"break-inside":[{"break-inside":["auto","avoid","avoid-page","avoid-column"]}],"box-decoration":[{"box-decoration":["slice","clone"]}],box:[{box:["border","content"]}],display:["block","inline-block","inline","flex","inline-flex","table","inline-table","table-caption","table-cell","table-column","table-column-group","table-footer-group","table-header-group","table-row-group","table-row","flow-root","grid","inline-grid","contents","list-item","hidden"],sr:["sr-only","not-sr-only"],float:[{float:["right","left","none","start","end"]}],clear:[{clear:["left","right","both","none","start","end"]}],isolation:["isolate","isolation-auto"],"object-fit":[{object:["contain","cover","fill","none","scale-down"]}],"object-position":[{object:F()}],overflow:[{overflow:oe()}],"overflow-x":[{"overflow-x":oe()}],"overflow-y":[{"overflow-y":oe()}],overscroll:[{overscroll:ne()}],"overscroll-x":[{"overscroll-x":ne()}],"overscroll-y":[{"overscroll-y":ne()}],position:["static","fixed","absolute","relative","sticky"],inset:[{inset:we()}],"inset-x":[{"inset-x":we()}],"inset-y":[{"inset-y":we()}],start:[{start:we()}],end:[{end:we()}],top:[{top:we()}],right:[{right:we()}],bottom:[{bottom:we()}],left:[{left:we()}],visibility:["visible","invisible","collapse"],z:[{z:[va,"auto",fe,de]}],basis:[{basis:[Jo,"full","auto",h,...J()]}],"flex-direction":[{flex:["row","row-reverse","col","col-reverse"]}],"flex-wrap":[{flex:["nowrap","wrap","wrap-reverse"]}],flex:[{flex:[Te,Jo,"auto","initial","none",de]}],grow:[{grow:["",Te,fe,de]}],shrink:[{shrink:["",Te,fe,de]}],order:[{order:[va,"first","last","none",fe,de]}],"grid-cols":[{"grid-cols":se()}],"col-start-end":[{col:pe()}],"col-start":[{"col-start":De()}],"col-end":[{"col-end":De()}],"grid-rows":[{"grid-rows":se()}],"row-start-end":[{row:pe()}],"row-start":[{"row-start":De()}],"row-end":[{"row-end":De()}],"grid-flow":[{"grid-flow":["row","col","dense","row-dense","col-dense"]}],"auto-cols":[{"auto-cols":Y()}],"auto-rows":[{"auto-rows":Y()}],gap:[{gap:J()}],"gap-x":[{"gap-x":J()}],"gap-y":[{"gap-y":J()}],"justify-content":[{justify:[...ue(),"normal"]}],"justify-items":[{"justify-items":[...Ce(),"normal"]}],"justify-self":[{"justify-self":["auto",...Ce()]}],"align-content":[{content:["normal",...ue()]}],"align-items":[{items:[...Ce(),{baseline:["","last"]}]}],"align-self":[{self:["auto",...Ce(),{baseline:["","last"]}]}],"place-content":[{"place-content":ue()}],"place-items":[{"place-items":[...Ce(),"baseline"]}],"place-self":[{"place-self":["auto",...Ce()]}],p:[{p:J()}],px:[{px:J()}],py:[{py:J()}],ps:[{ps:J()}],pe:[{pe:J()}],pt:[{pt:J()}],pr:[{pr:J()}],pb:[{pb:J()}],pl:[{pl:J()}],m:[{m:U()}],mx:[{mx:U()}],my:[{my:U()}],ms:[{ms:U()}],me:[{me:U()}],mt:[{mt:U()}],mr:[{mr:U()}],mb:[{mb:U()}],ml:[{ml:U()}],"space-x":[{"space-x":J()}],"space-x-reverse":["space-x-reverse"],"space-y":[{"space-y":J()}],"space-y-reverse":["space-y-reverse"],size:[{size:q()}],w:[{w:[h,"screen",...q()]}],"min-w":[{"min-w":[h,"screen","none",...q()]}],"max-w":[{"max-w":[h,"screen","none","prose",{screen:[f]},...q()]}],h:[{h:["screen","lh",...q()]}],"min-h":[{"min-h":["screen","lh","none",...q()]}],"max-h":[{"max-h":["screen","lh",...q()]}],"font-size":[{text:["base",l,ui,Ka]}],"font-smoothing":["antialiased","subpixel-antialiased"],"font-style":["italic","not-italic"],"font-weight":[{font:[i,fe,Bd]}],"font-stretch":[{"font-stretch":["ultra-condensed","extra-condensed","condensed","semi-condensed","normal","semi-expanded","expanded","extra-expanded","ultra-expanded",Ad,de]}],"font-family":[{font:[Xw,de,o]}],"fvn-normal":["normal-nums"],"fvn-ordinal":["ordinal"],"fvn-slashed-zero":["slashed-zero"],"fvn-figure":["lining-nums","oldstyle-nums"],"fvn-spacing":["proportional-nums","tabular-nums"],"fvn-fraction":["diagonal-fractions","stacked-fractions"],tracking:[{tracking:[u,fe,de]}],"line-clamp":[{"line-clamp":[Te,"none",fe,Bd]}],leading:[{leading:[d,...J()]}],"list-image":[{"list-image":["none",fe,de]}],"list-style-position":[{list:["inside","outside"]}],"list-style-type":[{list:["disc","decimal","none",fe,de]}],"text-alignment":[{text:["left","center","right","justify","start","end"]}],"placeholder-color":[{placeholder:z()}],"text-color":[{text:z()}],"text-decoration":["underline","overline","line-through","no-underline"],"text-decoration-style":[{decoration:[...ee(),"wavy"]}],"text-decoration-thickness":[{decoration:[Te,"from-font","auto",fe,Ka]}],"text-decoration-color":[{decoration:z()}],"underline-offset":[{"underline-offset":[Te,"auto",fe,de]}],"text-transform":["uppercase","lowercase","capitalize","normal-case"],"text-overflow":["truncate","text-ellipsis","text-clip"],"text-wrap":[{text:["wrap","nowrap","balance","pretty"]}],indent:[{indent:J()}],"vertical-align":[{align:["baseline","top","middle","bottom","text-top","text-bottom","sub","super",fe,de]}],whitespace:[{whitespace:["normal","nowrap","pre","pre-line","pre-wrap","break-spaces"]}],break:[{break:["normal","words","all","keep"]}],wrap:[{wrap:["break-word","anywhere","normal"]}],hyphens:[{hyphens:["none","manual","auto"]}],content:[{content:["none",fe,de]}],"bg-attachment":[{bg:["fixed","local","scroll"]}],"bg-clip":[{"bg-clip":["border","padding","content","text"]}],"bg-origin":[{"bg-origin":["border","padding","content"]}],"bg-position":[{bg:ke()}],"bg-repeat":[{bg:Se()}],"bg-size":[{bg:X()}],"bg-image":[{bg:["none",{linear:[{to:["t","tr","r","br","b","bl","l","tl"]},va,fe,de],radial:["",fe,de],conic:[va,fe,de]},Gw,Jw]}],"bg-color":[{bg:z()}],"gradient-from-pos":[{from:E()}],"gradient-via-pos":[{via:E()}],"gradient-to-pos":[{to:E()}],"gradient-from":[{from:z()}],"gradient-via":[{via:z()}],"gradient-to":[{to:z()}],rounded:[{rounded:P()}],"rounded-s":[{"rounded-s":P()}],"rounded-e":[{"rounded-e":P()}],"rounded-t":[{"rounded-t":P()}],"rounded-r":[{"rounded-r":P()}],"rounded-b":[{"rounded-b":P()}],"rounded-l":[{"rounded-l":P()}],"rounded-ss":[{"rounded-ss":P()}],"rounded-se":[{"rounded-se":P()}],"rounded-ee":[{"rounded-ee":P()}],"rounded-es":[{"rounded-es":P()}],"rounded-tl":[{"rounded-tl":P()}],"rounded-tr":[{"rounded-tr":P()}],"rounded-br":[{"rounded-br":P()}],"rounded-bl":[{"rounded-bl":P()}],"border-w":[{border:H()}],"border-w-x":[{"border-x":H()}],"border-w-y":[{"border-y":H()}],"border-w-s":[{"border-s":H()}],"border-w-e":[{"border-e":H()}],"border-w-t":[{"border-t":H()}],"border-w-r":[{"border-r":H()}],"border-w-b":[{"border-b":H()}],"border-w-l":[{"border-l":H()}],"divide-x":[{"divide-x":H()}],"divide-x-reverse":["divide-x-reverse"],"divide-y":[{"divide-y":H()}],"divide-y-reverse":["divide-y-reverse"],"border-style":[{border:[...ee(),"hidden","none"]}],"divide-style":[{divide:[...ee(),"hidden","none"]}],"border-color":[{border:z()}],"border-color-x":[{"border-x":z()}],"border-color-y":[{"border-y":z()}],"border-color-s":[{"border-s":z()}],"border-color-e":[{"border-e":z()}],"border-color-t":[{"border-t":z()}],"border-color-r":[{"border-r":z()}],"border-color-b":[{"border-b":z()}],"border-color-l":[{"border-l":z()}],"divide-color":[{divide:z()}],"outline-style":[{outline:[...ee(),"none","hidden"]}],"outline-offset":[{"outline-offset":[Te,fe,de]}],"outline-w":[{outline:["",Te,ui,Ka]}],"outline-color":[{outline:z()}],shadow:[{shadow:["","none",m,Vs,Hs]}],"shadow-color":[{shadow:z()}],"inset-shadow":[{"inset-shadow":["none",y,Vs,Hs]}],"inset-shadow-color":[{"inset-shadow":z()}],"ring-w":[{ring:H()}],"ring-w-inset":["ring-inset"],"ring-color":[{ring:z()}],"ring-offset-w":[{"ring-offset":[Te,Ka]}],"ring-offset-color":[{"ring-offset":z()}],"inset-ring-w":[{"inset-ring":H()}],"inset-ring-color":[{"inset-ring":z()}],"text-shadow":[{"text-shadow":["none",k,Vs,Hs]}],"text-shadow-color":[{"text-shadow":z()}],opacity:[{opacity:[Te,fe,de]}],"mix-blend":[{"mix-blend":[...re(),"plus-darker","plus-lighter"]}],"bg-blend":[{"bg-blend":re()}],"mask-clip":[{"mask-clip":["border","padding","content","fill","stroke","view"]},"mask-no-clip"],"mask-composite":[{mask:["add","subtract","intersect","exclude"]}],"mask-image-linear-pos":[{"mask-linear":[Te]}],"mask-image-linear-from-pos":[{"mask-linear-from":Z()}],"mask-image-linear-to-pos":[{"mask-linear-to":Z()}],"mask-image-linear-from-color":[{"mask-linear-from":z()}],"mask-image-linear-to-color":[{"mask-linear-to":z()}],"mask-image-t-from-pos":[{"mask-t-from":Z()}],"mask-image-t-to-pos":[{"mask-t-to":Z()}],"mask-image-t-from-color":[{"mask-t-from":z()}],"mask-image-t-to-color":[{"mask-t-to":z()}],"mask-image-r-from-pos":[{"mask-r-from":Z()}],"mask-image-r-to-pos":[{"mask-r-to":Z()}],"mask-image-r-from-color":[{"mask-r-from":z()}],"mask-image-r-to-color":[{"mask-r-to":z()}],"mask-image-b-from-pos":[{"mask-b-from":Z()}],"mask-image-b-to-pos":[{"mask-b-to":Z()}],"mask-image-b-from-color":[{"mask-b-from":z()}],"mask-image-b-to-color":[{"mask-b-to":z()}],"mask-image-l-from-pos":[{"mask-l-from":Z()}],"mask-image-l-to-pos":[{"mask-l-to":Z()}],"mask-image-l-from-color":[{"mask-l-from":z()}],"mask-image-l-to-color":[{"mask-l-to":z()}],"mask-image-x-from-pos":[{"mask-x-from":Z()}],"mask-image-x-to-pos":[{"mask-x-to":Z()}],"mask-image-x-from-color":[{"mask-x-from":z()}],"mask-image-x-to-color":[{"mask-x-to":z()}],"mask-image-y-from-pos":[{"mask-y-from":Z()}],"mask-image-y-to-pos":[{"mask-y-to":Z()}],"mask-image-y-from-color":[{"mask-y-from":z()}],"mask-image-y-to-color":[{"mask-y-to":z()}],"mask-image-radial":[{"mask-radial":[fe,de]}],"mask-image-radial-from-pos":[{"mask-radial-from":Z()}],"mask-image-radial-to-pos":[{"mask-radial-to":Z()}],"mask-image-radial-from-color":[{"mask-radial-from":z()}],"mask-image-radial-to-color":[{"mask-radial-to":z()}],"mask-image-radial-shape":[{"mask-radial":["circle","ellipse"]}],"mask-image-radial-size":[{"mask-radial":[{closest:["side","corner"],farthest:["side","corner"]}]}],"mask-image-radial-pos":[{"mask-radial-at":V()}],"mask-image-conic-pos":[{"mask-conic":[Te]}],"mask-image-conic-from-pos":[{"mask-conic-from":Z()}],"mask-image-conic-to-pos":[{"mask-conic-to":Z()}],"mask-image-conic-from-color":[{"mask-conic-from":z()}],"mask-image-conic-to-color":[{"mask-conic-to":z()}],"mask-mode":[{mask:["alpha","luminance","match"]}],"mask-origin":[{"mask-origin":["border","padding","content","fill","stroke","view"]}],"mask-position":[{mask:ke()}],"mask-repeat":[{mask:Se()}],"mask-size":[{mask:X()}],"mask-type":[{"mask-type":["alpha","luminance"]}],"mask-image":[{mask:["none",fe,de]}],filter:[{filter:["","none",fe,de]}],blur:[{blur:xe()}],brightness:[{brightness:[Te,fe,de]}],contrast:[{contrast:[Te,fe,de]}],"drop-shadow":[{"drop-shadow":["","none",B,Vs,Hs]}],"drop-shadow-color":[{"drop-shadow":z()}],grayscale:[{grayscale:["",Te,fe,de]}],"hue-rotate":[{"hue-rotate":[Te,fe,de]}],invert:[{invert:["",Te,fe,de]}],saturate:[{saturate:[Te,fe,de]}],sepia:[{sepia:["",Te,fe,de]}],"backdrop-filter":[{"backdrop-filter":["","none",fe,de]}],"backdrop-blur":[{"backdrop-blur":xe()}],"backdrop-brightness":[{"backdrop-brightness":[Te,fe,de]}],"backdrop-contrast":[{"backdrop-contrast":[Te,fe,de]}],"backdrop-grayscale":[{"backdrop-grayscale":["",Te,fe,de]}],"backdrop-hue-rotate":[{"backdrop-hue-rotate":[Te,fe,de]}],"backdrop-invert":[{"backdrop-invert":["",Te,fe,de]}],"backdrop-opacity":[{"backdrop-opacity":[Te,fe,de]}],"backdrop-saturate":[{"backdrop-saturate":[Te,fe,de]}],"backdrop-sepia":[{"backdrop-sepia":["",Te,fe,de]}],"border-collapse":[{border:["collapse","separate"]}],"border-spacing":[{"border-spacing":J()}],"border-spacing-x":[{"border-spacing-x":J()}],"border-spacing-y":[{"border-spacing-y":J()}],"table-layout":[{table:["auto","fixed"]}],caption:[{caption:["top","bottom"]}],transition:[{transition:["","all","colors","opacity","shadow","transform","none",fe,de]}],"transition-behavior":[{transition:["normal","discrete"]}],duration:[{duration:[Te,"initial",fe,de]}],ease:[{ease:["linear","initial",D,fe,de]}],delay:[{delay:[Te,fe,de]}],animate:[{animate:["none",j,fe,de]}],backface:[{backface:["hidden","visible"]}],perspective:[{perspective:[x,fe,de]}],"perspective-origin":[{"perspective-origin":F()}],rotate:[{rotate:We()}],"rotate-x":[{"rotate-x":We()}],"rotate-y":[{"rotate-y":We()}],"rotate-z":[{"rotate-z":We()}],scale:[{scale:Me()}],"scale-x":[{"scale-x":Me()}],"scale-y":[{"scale-y":Me()}],"scale-z":[{"scale-z":Me()}],"scale-3d":["scale-3d"],skew:[{skew:Ae()}],"skew-x":[{"skew-x":Ae()}],"skew-y":[{"skew-y":Ae()}],transform:[{transform:[fe,de,"","none","gpu","cpu"]}],"transform-origin":[{origin:F()}],"transform-style":[{transform:["3d","flat"]}],translate:[{translate:Be()}],"translate-x":[{"translate-x":Be()}],"translate-y":[{"translate-y":Be()}],"translate-z":[{"translate-z":Be()}],"translate-none":["translate-none"],accent:[{accent:z()}],appearance:[{appearance:["none","auto"]}],"caret-color":[{caret:z()}],"color-scheme":[{scheme:["normal","dark","light","light-dark","only-dark","only-light"]}],cursor:[{cursor:["auto","default","pointer","wait","text","move","help","not-allowed","none","context-menu","progress","cell","crosshair","vertical-text","alias","copy","no-drop","grab","grabbing","all-scroll","col-resize","row-resize","n-resize","e-resize","s-resize","w-resize","ne-resize","nw-resize","se-resize","sw-resize","ew-resize","ns-resize","nesw-resize","nwse-resize","zoom-in","zoom-out",fe,de]}],"field-sizing":[{"field-sizing":["fixed","content"]}],"pointer-events":[{"pointer-events":["auto","none"]}],resize:[{resize:["none","","y","x"]}],"scroll-behavior":[{scroll:["auto","smooth"]}],"scroll-m":[{"scroll-m":J()}],"scroll-mx":[{"scroll-mx":J()}],"scroll-my":[{"scroll-my":J()}],"scroll-ms":[{"scroll-ms":J()}],"scroll-me":[{"scroll-me":J()}],"scroll-mt":[{"scroll-mt":J()}],"scroll-mr":[{"scroll-mr":J()}],"scroll-mb":[{"scroll-mb":J()}],"scroll-ml":[{"scroll-ml":J()}],"scroll-p":[{"scroll-p":J()}],"scroll-px":[{"scroll-px":J()}],"scroll-py":[{"scroll-py":J()}],"scroll-ps":[{"scroll-ps":J()}],"scroll-pe":[{"scroll-pe":J()}],"scroll-pt":[{"scroll-pt":J()}],"scroll-pr":[{"scroll-pr":J()}],"scroll-pb":[{"scroll-pb":J()}],"scroll-pl":[{"scroll-pl":J()}],"snap-align":[{snap:["start","end","center","align-none"]}],"snap-stop":[{snap:["normal","always"]}],"snap-type":[{snap:["none","x","y","both"]}],"snap-strictness":[{snap:["mandatory","proximity"]}],touch:[{touch:["auto","none","manipulation"]}],"touch-x":[{"touch-pan":["x","left","right"]}],"touch-y":[{"touch-pan":["y","up","down"]}],"touch-pz":["touch-pinch-zoom"],select:[{select:["none","text","all","auto"]}],"will-change":[{"will-change":["auto","scroll","contents","transform",fe,de]}],fill:[{fill:["none",...z()]}],"stroke-w":[{stroke:[Te,ui,Ka,Bd]}],stroke:[{stroke:["none",...z()]}],"forced-color-adjust":[{"forced-color-adjust":["auto","none"]}]},conflictingClassGroups:{overflow:["overflow-x","overflow-y"],overscroll:["overscroll-x","overscroll-y"],inset:["inset-x","inset-y","start","end","top","right","bottom","left"],"inset-x":["right","left"],"inset-y":["top","bottom"],flex:["basis","grow","shrink"],gap:["gap-x","gap-y"],p:["px","py","ps","pe","pt","pr","pb","pl"],px:["pr","pl"],py:["pt","pb"],m:["mx","my","ms","me","mt","mr","mb","ml"],mx:["mr","ml"],my:["mt","mb"],size:["w","h"],"font-size":["leading"],"fvn-normal":["fvn-ordinal","fvn-slashed-zero","fvn-figure","fvn-spacing","fvn-fraction"],"fvn-ordinal":["fvn-normal"],"fvn-slashed-zero":["fvn-normal"],"fvn-figure":["fvn-normal"],"fvn-spacing":["fvn-normal"],"fvn-fraction":["fvn-normal"],"line-clamp":["display","overflow"],rounded:["rounded-s","rounded-e","rounded-t","rounded-r","rounded-b","rounded-l","rounded-ss","rounded-se","rounded-ee","rounded-es","rounded-tl","rounded-tr","rounded-br","rounded-bl"],"rounded-s":["rounded-ss","rounded-es"],"rounded-e":["rounded-se","rounded-ee"],"rounded-t":["rounded-tl","rounded-tr"],"rounded-r":["rounded-tr","rounded-br"],"rounded-b":["rounded-br","rounded-bl"],"rounded-l":["rounded-tl","rounded-bl"],"border-spacing":["border-spacing-x","border-spacing-y"],"border-w":["border-w-x","border-w-y","border-w-s","border-w-e","border-w-t","border-w-r","border-w-b","border-w-l"],"border-w-x":["border-w-r","border-w-l"],"border-w-y":["border-w-t","border-w-b"],"border-color":["border-color-x","border-color-y","border-color-s","border-color-e","border-color-t","border-color-r","border-color-b","border-color-l"],"border-color-x":["border-color-r","border-color-l"],"border-color-y":["border-color-t","border-color-b"],translate:["translate-x","translate-y","translate-none"],"translate-none":["translate","translate-x","translate-y","translate-z"],"scroll-m":["scroll-mx","scroll-my","scroll-ms","scroll-me","scroll-mt","scroll-mr","scroll-mb","scroll-ml"],"scroll-mx":["scroll-mr","scroll-ml"],"scroll-my":["scroll-mt","scroll-mb"],"scroll-p":["scroll-px","scroll-py","scroll-ps","scroll-pe","scroll-pt","scroll-pr","scroll-pb","scroll-pl"],"scroll-px":["scroll-pr","scroll-pl"],"scroll-py":["scroll-pt","scroll-pb"],touch:["touch-x","touch-y","touch-pz"],"touch-x":["touch"],"touch-y":["touch"],"touch-pz":["touch"]},conflictingClassGroupModifiers:{"font-size":["leading"]},orderSensitiveModifiers:["*","**","after","backdrop","before","details-content","file","first-letter","first-line","marker","placeholder","selection"]}},r1=zw(t1);function or(...r){return r1(hw(r))}var n1=le(ft(),1),a1=z0("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-normal transition-all disabled:cursor-not-allowed disabled:opacity-50 [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-4 shrink-0 [&_svg]:shrink-0 outline-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",{variants:{variant:{default:"bg-primary text-primary-foreground not-disabled:hover:bg-primary/90",destructive:"bg-destructive text-white not-disabled:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"border not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:bg-input/30 dark:border-input dark:not-disabled:hover:bg-input/50",secondary:"bg-secondary text-secondary-foreground not-disabled:hover:bg-secondary/80",ghost:"not-disabled:hover:bg-accent not-disabled:hover:text-accent-foreground dark:not-disabled:hover:bg-accent/50",link:"text-primary underline-offset-4 not-disabled:hover:underline"},size:{default:"min-h-9 px-4 py-2 has-[>svg]:px-3",sm:"min-h-8 rounded-md gap-1.5 px-3 has-[>svg]:px-2.5",lg:"min-h-10 rounded-md px-6 has-[>svg]:px-4",icon:"size-9","icon-sm":"size-8","icon-lg":"size-10","icon-xs":"size-7","icon-2xs":"size-6 [&_svg:not([class*='size-'])]:size-3.5","icon-3xs":"size-5 [&_svg:not([class*='size-'])]:size-3"}},defaultVariants:{variant:"default",size:"default"}});function qe({className:r,variant:o,size:l,asChild:i=!1,...u}){return(0,n1.jsx)(i?j0:"button",{"data-slot":"button",className:or(a1({variant:o,size:l,className:r})),...u})}var o1=le(ft(),1);function al({className:r,type:o,...l}){return(0,o1.jsx)("input",{type:o,"data-slot":"input",className:or("file:text-foreground placeholder:text-muted-foreground selection:bg-primary selection:text-primary-foreground dark:bg-input/30 border-input h-9 w-full min-w-0 rounded-md border bg-transparent px-3 py-1 text-base transition-[color,box-shadow] outline-none file:inline-flex file:h-7 file:border-0 file:bg-transparent file:text-sm file:font-medium disabled:cursor-not-allowed disabled:opacity-50 md:text-sm","enabled:hover:border-ring focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px]","aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive",r),...l})}function J0(r,o){return function(){return r.apply(o,arguments)}}var{toString:l1}=Object.prototype,{getPrototypeOf:ol}=Object,{iterator:yi,toStringTag:X0}=Symbol,iu=(({hasOwnProperty:r})=>(o,l)=>r.call(o,l))(Object.prototype),gi=(r,o)=>{let l=r,i=[];for(;l!=null&&l!==Object.prototype;){if(i.indexOf(l)!==-1)return!1;if(i.push(l),iu(l,o))return!0;l=ol(l)}return!1},i1=(r,o)=>r!=null&&gi(r,o)?r[o]:void 0,mf=(r=>o=>{let l=l1.call(o);return r[l]||(r[l]=l.slice(8,-1).toLowerCase())})(Object.create(null)),Ur=r=>(r=r.toLowerCase(),o=>mf(o)===r),ku=r=>o=>typeof o===r,{isArray:eo}=Array,to=ku("undefined");function ul(r){return r!==null&&!to(r)&&r.constructor!==null&&!to(r.constructor)&&br(r.constructor.isBuffer)&&r.constructor.isBuffer(r)}var Y0=Ur("ArrayBuffer");function s1(r){let o;return typeof ArrayBuffer<"u"&&ArrayBuffer.isView?o=ArrayBuffer.isView(r):o=r&&r.buffer&&Y0(r.buffer),o}var u1=ku("string"),br=ku("function"),G0=ku("number"),cl=r=>r!==null&&typeof r=="object",c1=r=>r===!0||r===!1,Ys=r=>{if(!cl(r))return!1;let o=ol(r);return(o===null||o===Object.prototype||ol(o)===null)&&!gi(r,X0)&&!gi(r,yi)},d1=r=>{if(!cl(r)||ul(r))return!1;try{return Object.keys(r).length===0&&Object.getPrototypeOf(r)===Object.prototype}catch{return!1}},f1=Ur("Date"),p1=Ur("File"),h1=r=>!!(r&&typeof r.uri<"u"),m1=r=>r&&typeof r.getParts<"u",g1=Ur("Blob"),v1=Ur("FileList"),b1=Ur("Set"),k1=r=>cl(r)&&br(r.pipe);function y1(){return typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:typeof global<"u"?global:{}}var Dg=y1(),Ag=typeof Dg.FormData<"u"?Dg.FormData:void 0,w1=r=>{if(!r)return!1;if(Ag&&r instanceof Ag)return!0;let o=ol(r);if(!o||o===Object.prototype||!br(r.append))return!1;let l=mf(r);return l==="formdata"||l==="object"&&br(r.toString)&&r.toString()==="[object FormData]"},x1=Ur("URLSearchParams"),[E1,S1,C1,F1]=["ReadableStream","Request","Response","Headers"].map(Ur),D1=r=>r.trim?r.trim():r.replace(/^[\s\uFEFF\xA0]+|[\s\uFEFF\xA0]+$/g,"");function wi(r,o,{allOwnKeys:l=!1}={}){if(r===null||typeof r>"u")return;let i,u;if(typeof r!="object"&&(r=[r]),eo(r))for(i=0,u=r.length;i<u;i++)o.call(null,r[i],i,r);else{if(ul(r))return;let d=l?Object.getOwnPropertyNames(r):Object.keys(r),f=d.length,h;for(i=0;i<f;i++)h=d[i],o.call(null,r[h],h,r)}}function Z0(r,o){if(ul(r))return null;o=o.toLowerCase();let l=Object.keys(r),i=l.length,u;for(;i-- >0;)if(u=l[i],o===u.toLowerCase())return u;return null}var Ya=typeof globalThis<"u"?globalThis:typeof self<"u"?self:typeof window<"u"?window:global,ev=r=>!to(r)&&r!==Ya;function Gd(...r){let{caseless:o,skipUndefined:l}=ev(this)&&this||{},i={},u=(d,f)=>{if(f==="__proto__"||f==="constructor"||f==="prototype")return;let h=o&&typeof f=="string"&&Z0(i,f)||f,b=iu(i,h)?i[h]:void 0;Ys(b)&&Ys(d)?i[h]=Gd(b,d):Ys(d)?i[h]=Gd({},d):eo(d)?i[h]=d.slice():(!l||!to(d))&&(i[h]=d)};for(let d=0,f=r.length;d<f;d++){let h=r[d];if(!h||ul(h)||(wi(h,u),typeof h!="object"||eo(h)))continue;let b=Object.getOwnPropertySymbols(h);for(let v=0;v<b.length;v++){let m=b[v];I1.call(h,m)&&u(h[m],m)}}return i}var A1=(r,o,l,{allOwnKeys:i}={})=>(wi(o,(u,d)=>{l&&br(u)?Object.defineProperty(r,d,{__proto__:null,value:J0(u,l),writable:!0,enumerable:!0,configurable:!0}):Object.defineProperty(r,d,{__proto__:null,value:u,writable:!0,enumerable:!0,configurable:!0})},{allOwnKeys:i}),r),B1=r=>(r.charCodeAt(0)===65279&&(r=r.slice(1)),r),N1=(r,o,l,i)=>{r.prototype=Object.create(o.prototype,i),Object.defineProperty(r.prototype,"constructor",{__proto__:null,value:r,writable:!0,enumerable:!1,configurable:!0}),Object.defineProperty(r,"super",{__proto__:null,value:o.prototype}),l&&Object.assign(r.prototype,l)},_1=(r,o,l,i)=>{let u,d,f,h={};if(o=o||{},r==null)return o;do{for(u=Object.getOwnPropertyNames(r),d=u.length;d-- >0;)f=u[d],(!i||i(f,r,o))&&!h[f]&&(o[f]=r[f],h[f]=!0);r=l!==!1&&ol(r)}while(r&&(!l||l(r,o))&&r!==Object.prototype);return o},R1=(r,o,l)=>{r=String(r),(l===void 0||l>r.length)&&(l=r.length),l-=o.length;let i=r.indexOf(o,l);return i!==-1&&i===l},j1=r=>{if(!r)return null;if(eo(r))return r;let o=r.length;if(!G0(o))return null;let l=new Array(o);for(;o-- >0;)l[o]=r[o];return l},O1=(r=>o=>r&&o instanceof r)(typeof Uint8Array<"u"&&ol(Uint8Array)),z1=(r,o)=>{let l=(r&&r[yi]).call(r),i;for(;(i=l.next())&&!i.done;){let u=i.value;o.call(r,u[0],u[1])}},P1=(r,o)=>{let l,i=[];for(;(l=r.exec(o))!==null;)i.push(l);return i},T1=Ur("HTMLFormElement"),L1=r=>r.toLowerCase().replace(/[-_\s]([a-z\d])(\w*)/g,function(o,l,i){return l.toUpperCase()+i}),{propertyIsEnumerable:I1}=Object.prototype,M1=Ur("RegExp"),tv=(r,o)=>{let l=Object.getOwnPropertyDescriptors(r),i={};wi(l,(u,d)=>{let f;(f=o(u,d,r))!==!1&&(i[d]=f||u)}),Object.defineProperties(r,i)},$1=r=>{tv(r,(o,l)=>{if(br(r)&&["arguments","caller","callee"].includes(l))return!1;let i=r[l];if(br(i)){if(o.enumerable=!1,"writable"in o){o.writable=!1;return}o.set||(o.set=()=>{throw Error("Can not rewrite read-only method '"+l+"'")})}})},U1=(r,o)=>{let l={},i=u=>{u.forEach(d=>{l[d]=!0})};return eo(r)?i(r):i(String(r).split(o)),l},q1=()=>{},H1=(r,o)=>r!=null&&Number.isFinite(r=+r)?r:o;function V1(r){return!!(r&&br(r.append)&&r[X0]==="FormData"&&r[yi])}var W1=r=>{let o=new WeakSet,l=i=>{if(cl(i)){if(o.has(i))return;if(ul(i))return i;if(!("toJSON"in i)){o.add(i);let u;if(b1(i)){u=[];for(let d of i){let f=l(d);!to(f)&&u.push(f)}}else u=eo(i)?[]:{},wi(i,(d,f)=>{let h=l(d);!to(h)&&(u[f]=h)});return o.delete(i),u}}return i};return l(r)},Q1=Ur("AsyncFunction"),K1=r=>r&&(cl(r)||br(r))&&br(r.then)&&br(r.catch),rv=((r,o)=>r?setImmediate:o?((l,i)=>(Ya.addEventListener("message",({source:u,data:d})=>{u===Ya&&d===l&&i.length&&i.shift()()},!1),u=>{i.push(u),Ya.postMessage(l,"*")}))(`axios@${Math.random()}`,[]):l=>setTimeout(l))(typeof setImmediate=="function",br(Ya.postMessage)),J1=typeof queueMicrotask<"u"?queueMicrotask.bind(Ya):typeof process<"u"&&process.nextTick||rv,nv=r=>r!=null&&br(r[yi]),X1=r=>r!=null&&gi(r,yi)&&nv(r),C={isArray:eo,isArrayBuffer:Y0,isBuffer:ul,isFormData:w1,isArrayBufferView:s1,isString:u1,isNumber:G0,isBoolean:c1,isObject:cl,isPlainObject:Ys,isEmptyObject:d1,isReadableStream:E1,isRequest:S1,isResponse:C1,isHeaders:F1,isUndefined:to,isDate:f1,isFile:p1,isReactNativeBlob:h1,isReactNative:m1,isBlob:g1,isRegExp:M1,isFunction:br,isStream:k1,isURLSearchParams:x1,isTypedArray:O1,isFileList:v1,forEach:wi,merge:Gd,extend:A1,trim:D1,stripBOM:B1,inherits:N1,toFlatObject:_1,kindOf:mf,kindOfTest:Ur,endsWith:R1,toArray:j1,forEachEntry:z1,matchAll:P1,isHTMLForm:T1,hasOwnProperty:iu,hasOwnProp:iu,hasOwnInPrototypeChain:gi,getSafeProp:i1,reduceDescriptors:tv,freezeMethods:$1,toObjectSet:U1,toCamelCase:L1,noop:q1,toFiniteNumber:H1,findKey:Z0,global:Ya,isContextDefined:ev,isSpecCompliantForm:V1,toJSONObject:W1,isAsyncFn:Q1,isThenable:K1,setImmediate:rv,asap:J1,isIterable:nv,isSafeIterable:X1},Y1=C.toObjectSet(["age","authorization","content-length","content-type","etag","expires","from","host","if-modified-since","if-unmodified-since","last-modified","location","max-forwards","proxy-authorization","referer","retry-after","user-agent"]),G1=r=>{let o={},l,i,u;return r&&r.split(`
`).forEach(function(d){u=d.indexOf(":"),l=d.substring(0,u).trim().toLowerCase(),i=d.substring(u+1).trim();let f=C.hasOwnProp(o,l);!l||f&&C.hasOwnProp(Y1,l)||(l==="set-cookie"?f?o[l].push(i):o[l]=[i]:o[l]=f?o[l]+", "+i:i)}),o};function Z1(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}var e5=new RegExp("[\\u0000-\\u0008\\u000a-\\u001f\\u007f]+","g"),t5=new RegExp("[^\\u0009\\u0020-\\u007e\\u0080-\\u00ff]+","g");function gf(r,o){return C.isArray(r)?r.map(l=>gf(l,o)):Z1(String(r).replace(o,""))}var r5=r=>gf(r,e5),n5=r=>gf(r,t5);function av(r){let o=Object.create(null);return C.forEach(r.toJSON(),(l,i)=>{o[i]=n5(l)}),o}var Bg=Symbol("internals");function ci(r){return r&&String(r).trim().toLowerCase()}function Gs(r){return r===!1||r==null?r:C.isArray(r)?r.map(Gs):r5(String(r))}function a5(r){let o=Object.create(null),l=/([^\s,;=]+)\s*(?:=\s*([^,;]+))?/g,i;for(;i=l.exec(r);)o[i[1]]=i[2];return o}var o5=/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;function Nd(r){let o=0,l=r.length;for(;o<l;){let i=r.charCodeAt(o);if(i!==9&&i!==32)break;o+=1}for(;l>o;){let i=r.charCodeAt(l-1);if(i!==9&&i!==32)break;l-=1}return o===0&&l===r.length?r:r.slice(o,l)}function l5(r){let o=r.length-1;if(o<1||r.charCodeAt(0)!==34||r.charCodeAt(o)!==34)return r;let l="";for(let i=1;i<o;i++){let u=r.charCodeAt(i);if(u===34||u===92&&(i+=1,i>=o))return r;l+=r[i]}return l}function i5(r){let o=Object.create(null),l=String(r),i=0,u=!1,d=!1;function f(h){let b=Nd(l.slice(i,h)),v=b.indexOf("=");if(v<1)return;let m=Nd(b.slice(0,v));if(!o5.test(m))return;let y=m.toLowerCase();if(y==="__proto__"||y==="constructor"||y==="prototype")return;let k=Nd(b.slice(v+1));o[y]=l5(k)}for(let h=0;h<l.length;h++){let b=l.charCodeAt(h);u?d?d=!1:b===92?d=!0:b===34&&(u=!1):b===34?u=!0:(b===44||b===59)&&(f(h),i=h+1)}return f(l.length),o}var s5=r=>/^[-_a-zA-Z0-9^`|~,!#$%&'*+.]+$/.test(r.trim());function _d(r,o,l,i,u){if(C.isFunction(i))return i.call(this,o,l);if(u&&(o=l),!!C.isString(o)){if(C.isString(i))return o.indexOf(i)!==-1;if(C.isRegExp(i))return i.test(o)}}function u5(r){return r.trim().toLowerCase().replace(/([a-z\d])(\w*)/g,(o,l,i)=>l.toUpperCase()+i)}function c5(r,o){let l=C.toCamelCase(" "+o);["get","set","has"].forEach(i=>{Object.defineProperty(r,i+l,{__proto__:null,value:function(u,d,f){return this[i].call(this,o,u,d,f)},configurable:!0})})}var yu=class{constructor(r){r&&this.set(r)}set(r,o,l){let i=this;function u(f,h,b){let v=ci(h);if(!v)return;let m=C.findKey(i,v);(!m||i[m]===void 0||b===!0||b===void 0&&i[m]!==!1)&&(i[m||h]=Gs(f))}let d=(f,h)=>C.forEach(f,(b,v)=>u(b,v,h));if(C.isPlainObject(r)||r instanceof this.constructor)d(r,o);else if(C.isString(r)&&(r=r.trim())&&!s5(r))d(G1(r),o);else if(C.isObject(r)&&C.isSafeIterable(r)){let f=Object.create(null),h,b;for(let v of r){if(!C.isArray(v))throw new TypeError("Object iterator must return a key-value pair");b=v[0],C.hasOwnProp(f,b)?(h=f[b],f[b]=C.isArray(h)?[...h,v[1]]:[h,v[1]]):f[b]=v[1]}d(f,o)}else r!=null&&u(o,r,l);return this}get(r,o){if(r=ci(r),r){let l=C.findKey(this,r);if(l){let i=this[l];if(!o)return i;if(o===!0)return a5(i);if(C.isFunction(o))return o.call(this,i,l);if(C.isRegExp(o))return o.exec(i);throw new TypeError("parser must be boolean|regexp|function")}}}has(r,o){if(r=ci(r),r){let l=C.findKey(this,r);return!!(l&&this[l]!==void 0&&(!o||_d(this,this[l],l,o)))}return!1}delete(r,o){let l=this,i=!1;function u(d){if(d=ci(d),d){let f=C.findKey(l,d);f&&(!o||_d(l,l[f],f,o))&&(delete l[f],i=!0)}}return C.isArray(r)?r.forEach(u):u(r),i}clear(r){let o=Object.keys(this),l=o.length,i=!1;for(;l--;){let u=o[l];(!r||_d(this,this[u],u,r,!0))&&(delete this[u],i=!0)}return i}normalize(r){let o=this,l={};return C.forEach(this,(i,u)=>{let d=C.findKey(l,u);if(d){o[d]=Gs(i),delete o[u];return}let f=r?u5(u):String(u).trim();f!==u&&delete o[u],o[f]=Gs(i),l[f]=!0}),this}concat(...r){return this.constructor.concat(this,...r)}toJSON(r){let o=Object.create(null);return C.forEach(this,(l,i)=>{l!=null&&l!==!1&&(o[i]=r&&C.isArray(l)?l.join(", "):l)}),o}[Symbol.iterator](){return Object.entries(this.toJSON())[Symbol.iterator]()}toString(){return Object.entries(this.toJSON()).map(([r,o])=>r+": "+o).join(`
`)}getSetCookie(){let r=this.get("set-cookie");return C.isArray(r)?r:r==null||r===!1?[]:[r]}get[Symbol.toStringTag](){return"AxiosHeaders"}static from(r){return r instanceof this?r:new this(r)}static parseParameters(r){return i5(r)}static concat(r,...o){let l=new this(r);return o.forEach(i=>l.set(i)),l}static accessor(r){let o=(this[Bg]=this[Bg]={accessors:{}}).accessors,l=this.prototype;function i(u){let d=ci(u);o[d]||(c5(l,u),o[d]=!0)}return C.isArray(r)?r.forEach(i):i(r),this}};yu.accessor(["Content-Type","Content-Length","Accept","Accept-Encoding","User-Agent","Authorization"]);C.reduceDescriptors(yu.prototype,({value:r},o)=>{let l=o[0].toUpperCase()+o.slice(1);return{get:()=>r,set(i){this[l]=i}}});C.freezeMethods(yu);var _r=yu,su="[REDACTED ****]";function d5(r){if(C.hasOwnProp(r,"toJSON"))return!0;let o=Object.getPrototypeOf(r);for(;o&&o!==Object.prototype;){if(C.hasOwnProp(o,"toJSON"))return!0;o=Object.getPrototypeOf(o)}return!1}function f5(r,o){let l=new Set(o.map(d=>String(d).toLowerCase())),i=[],u=d=>{if(d===null||typeof d!="object"||C.isBuffer(d))return d;if(i.indexOf(d)!==-1)return;d instanceof _r&&(d=d.toJSON()),i.push(d);let f;if(C.isArray(d))f=[],d.forEach((h,b)=>{let v=u(h);C.isUndefined(v)||(f[b]=v)});else{if(!C.isPlainObject(d)&&d5(d))return i.pop(),d;f=Object.create(null);for(let[h,b]of Object.entries(d)){let v=l.has(h.toLowerCase())?su:u(b);C.isUndefined(v)||(f[h]=v)}}return i.pop(),f};return u(r)}function Ng(r){try{return String(r)}catch{return""}}function p5(r){return r.errors.map(o=>{try{return o&&o.message?Ng(o.message):Ng(o)}catch{return""}}).filter(Boolean).join("; ")||r.name||"AggregateError"}var lr=class ov extends Error{static from(o,l,i,u,d,f){let h=o.message;!h&&C.isArray(o.errors)&&o.errors.length&&(h=p5(o));let b=new ov(h,l||o.code,i,u,d);return Object.defineProperty(b,"cause",{__proto__:null,value:o,writable:!0,enumerable:!1,configurable:!0}),b.name=o.name,o.status!=null&&b.status==null&&(b.status=o.status),f&&Object.assign(b,f),b}constructor(o,l,i,u,d){super(o),Object.defineProperty(this,"message",{__proto__:null,value:o,enumerable:!0,writable:!0,configurable:!0}),this.name="AxiosError",this.isAxiosError=!0,l&&(this.code=l),i&&(this.config=i),u&&(this.request=u),d&&(this.response=d,this.status=d.status)}toJSON(){let o=this.config,l=o&&C.hasOwnProp(o,"redact")?o.redact:void 0,i=C.isArray(l)&&l.length>0?f5(o,l):C.toJSONObject(o);return{message:this.message,name:this.name,description:this.description,number:this.number,fileName:this.fileName,lineNumber:this.lineNumber,columnNumber:this.columnNumber,stack:this.stack,config:i,code:this.code,status:this.status}}};lr.ERR_BAD_OPTION_VALUE="ERR_BAD_OPTION_VALUE";lr.ERR_BAD_OPTION="ERR_BAD_OPTION";lr.ECONNABORTED="ECONNABORTED";lr.ETIMEDOUT="ETIMEDOUT";lr.ECONNREFUSED="ECONNREFUSED";lr.ERR_NETWORK="ERR_NETWORK";lr.ERR_FR_TOO_MANY_REDIRECTS="ERR_FR_TOO_MANY_REDIRECTS";lr.ERR_DEPRECATED="ERR_DEPRECATED";lr.ERR_BAD_RESPONSE="ERR_BAD_RESPONSE";lr.ERR_BAD_REQUEST="ERR_BAD_REQUEST";lr.ERR_CANCELED="ERR_CANCELED";lr.ERR_NOT_SUPPORT="ERR_NOT_SUPPORT";lr.ERR_INVALID_URL="ERR_INVALID_URL";lr.ERR_FORM_DATA_DEPTH_EXCEEDED="ERR_FORM_DATA_DEPTH_EXCEEDED";var me=lr,h5=null,lv=100;function Zd(r){return C.isPlainObject(r)||C.isArray(r)}function iv(r){return C.endsWith(r,"[]")?r.slice(0,-2):r}function Rd(r,o,l){return r?r.concat(o).map(function(i,u){return i=iv(i),!l&&u?"["+i+"]":i}).join(l?".":""):o}function m5(r){return C.isArray(r)&&!r.some(Zd)}var g5=C.toFlatObject(C,{},null,function(r){return/^is[A-Z]/.test(r)});function v5(r,o,l){if(!C.isObject(r))throw new TypeError("target must be an object");o=o||new FormData,l=C.toFlatObject(l,{metaTokens:!0,dots:!1,indexes:!1},!1,function(D,j){return!C.isUndefined(j[D])});let i=l.metaTokens,u=l.visitor||I,d=l.dots,f=l.indexes,h=l.Blob||typeof Blob<"u"&&Blob,b=l.maxDepth===void 0?lv:l.maxDepth,v=h&&C.isSpecCompliantForm(o),m=[];if(!C.isFunction(u))throw new TypeError("visitor must be a function");function y(D){if(D===null)return"";if(C.isDate(D))return D.toISOString();if(C.isBoolean(D))return D.toString();if(!v&&C.isBlob(D))throw new me("Blob is not supported. Use a Buffer instead.");if(C.isArrayBuffer(D)||C.isTypedArray(D)){if(v&&typeof h=="function")return new h([D]);throw new me("Blob is not supported. Use a Buffer instead.",me.ERR_NOT_SUPPORT)}return D}function k(D){if(D>b)throw new me("Object is too deeply nested ("+D+" levels). Max depth: "+b,me.ERR_FORM_DATA_DEPTH_EXCEEDED)}function B(D,j){if(b===1/0)return JSON.stringify(D);let L=[];return JSON.stringify(D,function(V,F){if(!C.isObject(F))return F;for(;L.length&&L[L.length-1]!==this;)L.pop();return L.push(F),k(j+L.length-1),F})}function I(D,j,L){let V=D;if(C.isReactNative(o)&&C.isReactNativeBlob(D))return o.append(Rd(L,j,d),y(D)),!1;if(D&&!L&&typeof D=="object"){if(C.endsWith(j,"{}"))j=i?j:j.slice(0,-2),D=B(D,1);else if(C.isArray(D)&&m5(D)||(C.isFileList(D)||C.endsWith(j,"[]"))&&(V=C.toArray(D)))return j=iv(j),V.forEach(function(F,oe){!(C.isUndefined(F)||F===null)&&o.append(f===!0?Rd([j],oe,d):f===null?j:j+"[]",y(F))}),!1}return Zd(D)?!0:(o.append(Rd(L,j,d),y(D)),!1)}let x=Object.assign(g5,{defaultVisitor:I,convertValue:y,isVisitable:Zd});function Q(D,j,L=0){if(!C.isUndefined(D)){if(k(L),m.indexOf(D)!==-1)throw new Error("Circular reference detected in "+j.join("."));m.push(D),C.forEach(D,function(V,F){(!(C.isUndefined(V)||V===null)&&u.call(o,V,C.isString(F)?F.trim():F,j,x))===!0&&Q(V,j?j.concat(F):[F],L+1)}),m.pop()}}if(!C.isObject(r))throw new TypeError("data must be an object");return Q(r),o}var wu=v5;function _g(r){let o={"!":"%21","'":"%27","(":"%28",")":"%29","~":"%7E","%20":"+"};return encodeURIComponent(r).replace(/[!'()~]|%20/g,function(l){return o[l]})}function sv(r,o){this._pairs=[],r&&wu(r,this,o)}var uv=sv.prototype;uv.append=function(r,o){this._pairs.push([r,o])};uv.toString=function(r){let o=r?l=>r.call(this,l,_g):_g;return this._pairs.map(function(l){return o(l[0])+"="+o(l[1])},"").join("&")};var cv=sv;function b5(r){return encodeURIComponent(r).replace(/%3A/gi,":").replace(/%24/g,"$").replace(/%2C/gi,",").replace(/%20/g,"+")}function dv(r,o,l){if(!o)return r;r=r||"";let i=C.isFunction(l)?{serialize:l}:l,u=C.getSafeProp(i,"encode")||b5,d=C.getSafeProp(i,"serialize"),f;if(d?f=d(o,i):f=C.isURLSearchParams(o)?o.toString():new cv(o,i).toString(u),f){let h=r.indexOf("#");h!==-1&&(r=r.slice(0,h)),r+=(r.indexOf("?")===-1?"?":"&")+f}return r}var k5=class{constructor(){this.handlers=[]}use(r,o,l){return this.handlers.push({fulfilled:r,rejected:o,synchronous:l?l.synchronous:!1,runWhen:l?l.runWhen:null}),this.handlers.length-1}eject(r){this.handlers[r]&&(this.handlers[r]=null)}clear(){this.handlers&&(this.handlers=[])}forEach(r){C.forEach(this.handlers,function(o){o!==null&&r(o)})}},Rg=k5,vf={silentJSONParsing:!0,forcedJSONParsing:!0,clarifyTimeoutError:!1,legacyInterceptorReqResOrdering:!0,advertiseZstdAcceptEncoding:!1,validateStatusUndefinedResolves:!0},y5=typeof URLSearchParams<"u"?URLSearchParams:cv,w5=typeof FormData<"u"?FormData:null,x5=typeof Blob<"u"?Blob:null,E5={isBrowser:!0,classes:{URLSearchParams:y5,FormData:w5,Blob:x5},protocols:["http","https","file","blob","url","data"]},fv={};xy(fv,{hasBrowserEnv:()=>bf,hasStandardBrowserEnv:()=>S5,hasStandardBrowserWebWorkerEnv:()=>C5,navigator:()=>ef,origin:()=>F5});var bf=typeof window<"u"&&typeof document<"u",ef=typeof navigator=="object"&&navigator||void 0,S5=bf&&(!ef||["ReactNative","NativeScript","NS"].indexOf(ef.product)<0),C5=typeof WorkerGlobalScope<"u"&&self instanceof WorkerGlobalScope&&typeof self.importScripts=="function",F5=bf&&window.location.href||"http://localhost",Vt={...fv,...E5};function D5(r,o){return wu(r,new Vt.classes.URLSearchParams,{visitor:function(l,i,u,d){return Vt.isNode&&C.isBuffer(l)?(this.append(i,l.toString("base64")),!1):d.defaultVisitor.apply(this,arguments)},...o})}var jg=lv;function pv(r){if(r>jg)throw new me("FormData field is too deeply nested ("+r+" levels). Max depth: "+jg,me.ERR_FORM_DATA_DEPTH_EXCEEDED)}function A5(r){let o=[],l=/[^.[\]]+|\[([^.[\]]*)]/g,i;for(;(i=l.exec(r))!==null;)pv(o.length),o.push(i[0]==="[]"?"":i[1]||i[0]);return o}function B5(r){let o={},l=Object.keys(r),i,u=l.length,d;for(i=0;i<u;i++)d=l[i],o[d]=r[d];return o}function N5(r){function o(l,i,u,d){pv(d);let f=l[d++];if(f==="__proto__")return!0;let h=Number.isFinite(+f),b=d>=l.length;return f=!f&&C.isArray(u)?u.length:f,b?(C.hasOwnProp(u,f)?u[f]=C.isArray(u[f])?u[f].concat(i):[u[f],i]:u[f]=i,!h):((!C.hasOwnProp(u,f)||!C.isObject(u[f]))&&(u[f]=[]),o(l,i,u[f],d)&&C.isArray(u[f])&&(u[f]=B5(u[f])),!h)}if(C.isFormData(r)&&C.isFunction(r.entries)){let l={};return C.forEachEntry(r,(i,u)=>{o(A5(i),u,l,0)}),l}return null}var hv=N5,Xo=(r,o)=>r!=null&&C.hasOwnProp(r,o)?r[o]:void 0;function _5(r,o,l){if(C.isString(r))try{return(o||JSON.parse)(r),C.trim(r)}catch(i){if(i.name!=="SyntaxError")throw i}return(l||JSON.stringify)(r)}var kf={transitional:vf,adapter:["xhr","http","fetch"],transformRequest:[function(r,o){let l=o.getContentType()||"",i=l.indexOf("application/json")>-1,u=C.isObject(r);if(u&&C.isHTMLForm(r)&&(r=new FormData(r)),C.isFormData(r))return i?JSON.stringify(hv(r)):r;if(C.isArrayBuffer(r)||C.isBuffer(r)||C.isStream(r)||C.isFile(r)||C.isBlob(r)||C.isReadableStream(r))return r;if(C.isArrayBufferView(r))return r.buffer;if(C.isURLSearchParams(r))return o.setContentType("application/x-www-form-urlencoded;charset=utf-8",!1),r.toString();let d;if(u){let f=Xo(this,"formSerializer");if(l.indexOf("application/x-www-form-urlencoded")>-1)return D5(r,f).toString();if((d=C.isFileList(r))||l.indexOf("multipart/form-data")>-1){let h=Xo(this,"env"),b=h&&h.FormData;return wu(d?{"files[]":r}:r,b&&new b,f)}}return u||i?(o.setContentType("application/json",!1),_5(r)):r}],transformResponse:[function(r){let o=Xo(this,"transitional")||kf.transitional,l=o&&o.forcedJSONParsing,i=Xo(this,"responseType"),u=i==="json";if(C.isResponse(r)||C.isReadableStream(r))return r;if(r&&C.isString(r)&&(l&&!i||u)){let d=!(o&&o.silentJSONParsing)&&u;try{return JSON.parse(r,Xo(this,"parseReviver"))}catch(f){if(d)throw f.name==="SyntaxError"?me.from(f,me.ERR_BAD_RESPONSE,this,null,Xo(this,"response")):f}}return r}],timeout:0,xsrfCookieName:"XSRF-TOKEN",xsrfHeaderName:"X-XSRF-TOKEN",maxContentLength:-1,maxBodyLength:-1,env:{FormData:Vt.classes.FormData,Blob:Vt.classes.Blob},validateStatus:function(r){return r>=200&&r<300},headers:{common:{Accept:"application/json, text/plain, */*","Content-Type":void 0}}};C.forEach(["delete","get","head","post","put","patch","query"],r=>{kf.headers[r]={}});var yf=kf;function jd(r,o){let l=this||yf,i=o||l,u=_r.from(i.headers),d=i.data;return C.forEach(r,function(f){d=f.call(l,d,u.normalize(),o?o.status:void 0)}),u.normalize(),d}function mv(r){return!!(r&&r.__CANCEL__)}var R5=class extends me{constructor(r,o,l){super(r??"canceled",me.ERR_CANCELED,o,l),this.name="CanceledError",this.__CANCEL__=!0}},xi=R5;function gv(r,o,l){let i=l.config.validateStatus;!l.status||!i||i(l.status)?r(l):o(new me("Request failed with status code "+l.status,l.status>=400&&l.status<500?me.ERR_BAD_REQUEST:me.ERR_BAD_RESPONSE,l.config,l.request,l))}function j5(r){let o=/^([-+\w]{1,25}):(?:\/\/)?/.exec(r);return o&&o[1]||""}function O5(r,o){r=r||10;let l=new Array(r),i=new Array(r),u=0,d=0,f;return o=o!==void 0?o:1e3,function(h){let b=Date.now(),v=i[d];f||(f=b),l[u]=h,i[u]=b;let m=d,y=0;for(;m!==u;)y+=l[m++],m=m%r;if(u=(u+1)%r,u===d&&(d=(d+1)%r),b-f<o)return;let k=v&&b-v;return k?Math.round(y*1e3/k):void 0}}var z5=O5;function P5(r,o){let l=0,i=1e3/o,u,d,f=(h,b=Date.now())=>{l=b,u=null,d&&(clearTimeout(d),d=null),r(...h)};return[(...h)=>{let b=Date.now(),v=b-l;v>=i?f(h,b):(u=h,d||(d=setTimeout(()=>{d=null,f(u)},i-v)))},()=>u&&f(u)]}var T5=P5,uu=(r,o,l=3)=>{let i=0,u=z5(50,250);return T5(d=>{if(!d||typeof d.loaded!="number")return;let f=d.loaded,h=d.lengthComputable?d.total:void 0,b=Math.max(0,h!=null?Math.min(f,h):f),v=Math.max(0,b-i),m=u(v);i=Math.max(i,b);let y={loaded:b,total:h,progress:h?b/h:void 0,bytes:v,rate:m||void 0,estimated:m&&h?(h-b)/m:void 0,event:d,lengthComputable:h!=null,[o?"download":"upload"]:!0};r(y)},l)},Og=(r,o)=>{let l=r!=null;return[i=>o[0]({lengthComputable:l,total:r,loaded:i}),o[1]]},zg=(r,o=C.asap)=>(...l)=>o(()=>r(...l)),L5=Vt.hasStandardBrowserEnv?((r,o)=>l=>(l=new URL(l,Vt.origin),r.protocol===l.protocol&&r.host===l.host&&(o||r.port===l.port)))(new URL(Vt.origin),Vt.navigator&&/(msie|trident)/i.test(Vt.navigator.userAgent)):()=>!0,I5=Vt.hasStandardBrowserEnv?{write(r,o,l,i,u,d,f){if(typeof document>"u")return;let h=[`${r}=${encodeURIComponent(o)}`];C.isNumber(l)&&h.push(`expires=${new Date(l).toUTCString()}`),C.isString(i)&&h.push(`path=${i}`),C.isString(u)&&h.push(`domain=${u}`),d===!0&&h.push("secure"),C.isString(f)&&h.push(`SameSite=${f}`),document.cookie=h.join("; ")},read(r){if(typeof document>"u")return null;let o=document.cookie.split(";");for(let l=0;l<o.length;l++){let i=o[l].replace(/^\s+/,""),u=i.indexOf("=");if(u!==-1&&i.slice(0,u)===r)try{return decodeURIComponent(i.slice(u+1))}catch{return i.slice(u+1)}}return null},remove(r){this.write(r,"",Date.now()-864e5,"/")}}:{write(){},read(){return null},remove(){}};function M5(r){return typeof r!="string"?!1:/^([a-z][a-z\d+\-.]*:)?\/\//i.test(r)}function $5(r,o){if(!o)return r;let l=r.length;for(;l>0&&r.charCodeAt(l-1)===47;)l--;return r.slice(0,l)+"/"+o.replace(/^\/+/,"")}var U5=/^https?:(?!\/\/)/i,q5=/[\t\n\r]/g;function H5(r){let o=0;for(;o<r.length&&r.charCodeAt(o)<=32;)o++;return r.slice(o)}function V5(r){return H5(r).replace(q5,"")}function W5(r){return r&&r.replace(/(^|&)([^=&]*=)?[^&]+/g,(o,l,i="")=>`${l}${i}${su}`)}function Q5(r){let o=r.replace(/^(https?:\/{0,2})[^/?#]*@/i,`$1${su}@`),l=o.indexOf("#"),i=(l===-1?o:o.slice(0,l)).replace(/([?&][^=&#]*=)[^&#]*/g,`$1${su}`);return l===-1?i:`${i}#${W5(o.slice(l+1))}`}function Pg(r,o){if(typeof r=="string"){let l=V5(r);if(U5.test(l))throw new me(`Invalid URL ${JSON.stringify(Q5(l))}: missing "//" after protocol`,me.ERR_INVALID_URL,o)}}function vv(r,o,l,i){Pg(o,i);let u=!M5(o);return r&&(u||l===!1)?(Pg(r,i),$5(r,o)):o}var Tg=r=>r instanceof _r?{...r}:r,K5=r=>Object.getOwnPropertySymbols&&Object.getOwnPropertyDescriptor?Object.keys(r).concat(Object.getOwnPropertySymbols(r).filter(o=>Object.getOwnPropertyDescriptor(r,o).enumerable)):Object.keys(r);function ro(r,o){r=r||{},o=o||{};let l=Object.create(null);Object.defineProperty(l,"hasOwnProperty",{__proto__:null,value:Object.prototype.hasOwnProperty,enumerable:!1,writable:!0,configurable:!0});function i(m,y,k,B){return C.isPlainObject(m)&&C.isPlainObject(y)?C.merge.call({caseless:B},m,y):C.isPlainObject(y)?C.merge({},y):C.isArray(y)?y.slice():y}function u(m,y,k,B){if(C.isUndefined(y)){if(!C.isUndefined(m))return i(void 0,m,k,B)}else return i(m,y,k,B)}function d(m,y){if(!C.isUndefined(y))return i(void 0,y)}function f(m,y){if(C.isUndefined(y)){if(!C.isUndefined(m))return i(void 0,m)}else return i(void 0,y)}function h(m){let y=C.hasOwnProp(o,"transitional")?o.transitional:void 0;if(!C.isUndefined(y))if(C.isPlainObject(y)){if(C.hasOwnProp(y,m))return y[m]}else return;let k=C.hasOwnProp(r,"transitional")?r.transitional:void 0;if(C.isPlainObject(k)&&C.hasOwnProp(k,m))return k[m]}function b(m,y,k){if(C.hasOwnProp(o,k))return i(m,y);if(C.hasOwnProp(r,k))return i(void 0,m)}let v={url:d,method:d,data:d,baseURL:f,transformRequest:f,transformResponse:f,paramsSerializer:f,timeout:f,timeoutMessage:f,withCredentials:f,withXSRFToken:f,adapter:f,responseType:f,xsrfCookieName:f,xsrfHeaderName:f,onUploadProgress:f,onDownloadProgress:f,decompress:f,maxContentLength:f,maxBodyLength:f,beforeRedirect:f,transport:f,httpAgent:f,httpsAgent:f,cancelToken:f,socketPath:f,allowedSocketPaths:f,responseEncoding:f,validateStatus:b,headers:(m,y,k)=>u(Tg(m),Tg(y),k,!0)};return C.forEach(K5({...r,...o}),function(m){if(m==="__proto__"||m==="constructor"||m==="prototype")return;let y=C.hasOwnProp(v,m)?v[m]:u,k=C.hasOwnProp(r,m)?r[m]:void 0,B=C.hasOwnProp(o,m)?o[m]:void 0,I=y(k,B,m);C.isUndefined(I)&&y!==b||(l[m]=I)}),C.hasOwnProp(o,"validateStatus")&&C.isUndefined(o.validateStatus)&&h("validateStatusUndefinedResolves")===!1&&(C.hasOwnProp(r,"validateStatus")?l.validateStatus=i(void 0,r.validateStatus):delete l.validateStatus),l}var J5=["content-type","content-length"];function X5(r,o,l){if(l!=="content-only"){r.set(o);return}Object.entries(o||{}).forEach(([i,u])=>{J5.includes(i.toLowerCase())&&r.set(i,u)})}var Y5=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16)));function G5(r){let o=ro({},r),l=k=>C.hasOwnProp(o,k)?o[k]:void 0,i=l("data"),u=l("withXSRFToken"),d=l("xsrfHeaderName"),f=l("xsrfCookieName"),h=l("headers"),b=l("auth"),v=l("baseURL"),m=l("allowAbsoluteUrls"),y=l("url");if(o.headers=h=_r.from(h),o.url=dv(vv(v,y,m,o),l("params"),l("paramsSerializer")),b){let k=C.getSafeProp(b,"username")||"",B=C.getSafeProp(b,"password")||"";try{h.set("Authorization","Basic "+btoa(k+":"+(B?Y5(B):"")))}catch(I){throw me.from(I,me.ERR_BAD_OPTION_VALUE,r)}}if(C.isFormData(i)&&(Vt.hasStandardBrowserEnv||Vt.hasStandardBrowserWebWorkerEnv||C.isReactNative(i)?h.setContentType(void 0):C.isFunction(i.getHeaders)&&X5(h,i.getHeaders(),l("formDataHeaderPolicy"))),Vt.hasStandardBrowserEnv&&(C.isFunction(u)&&(u=u(o)),u===!0||u==null&&L5(o.url))){let k=d&&f&&I5.read(f);k&&h.set(d,k)}return o}var bv=G5,Z5=typeof XMLHttpRequest<"u",ex=Z5&&function(r){return new Promise(function(o,l){let i=bv(r),u=i.data,d=_r.from(i.headers).normalize(),{responseType:f,onUploadProgress:h,onDownloadProgress:b}=i,v,m,y,k,B;function I(){k&&k(),B&&B(),i.cancelToken&&i.cancelToken.unsubscribe(v),i.signal&&i.signal.removeEventListener("abort",v)}let x=new XMLHttpRequest;x.open(i.method.toUpperCase(),i.url,!0),x.timeout=i.timeout;function Q(){if(!x)return;let j=_r.from("getAllResponseHeaders"in x&&x.getAllResponseHeaders()),L={data:!f||f==="text"||f==="json"?x.responseText:x.response,status:x.status,statusText:x.statusText,headers:j,config:r,request:x};gv(function(V){o(V),I()},function(V){l(V),I()},L),x=null}"onloadend"in x?x.onloadend=Q:x.onreadystatechange=function(){!x||x.readyState!==4||x.status===0&&!(x.responseURL&&x.responseURL.startsWith("file:"))||setTimeout(Q)},x.onabort=function(){x&&(l(new me("Request aborted",me.ECONNABORTED,r,x)),I(),x=null)},x.onerror=function(j){let L=j&&j.message?j.message:"Network Error",V=new me(L,me.ERR_NETWORK,r,x);V.event=j||null,l(V),I(),x=null},x.ontimeout=function(){let j=i.timeout?"timeout of "+i.timeout+"ms exceeded":"timeout exceeded",L=i.transitional||vf;i.timeoutErrorMessage&&(j=i.timeoutErrorMessage),l(new me(j,L.clarifyTimeoutError?me.ETIMEDOUT:me.ECONNABORTED,r,x)),I(),x=null},u===void 0&&d.setContentType(null),"setRequestHeader"in x&&C.forEach(av(d),function(j,L){x.setRequestHeader(L,j)}),C.isUndefined(i.withCredentials)||(x.withCredentials=!!i.withCredentials),f&&f!=="json"&&(x.responseType=i.responseType),b&&([y,B]=uu(b,!0),x.addEventListener("progress",y)),h&&x.upload&&([m,k]=uu(h),x.upload.addEventListener("progress",m),x.upload.addEventListener("loadend",k)),(i.cancelToken||i.signal)&&(v=j=>{x&&(l(!j||j.type?new xi(null,r,x):j),x.abort(),I(),x=null)},i.cancelToken&&i.cancelToken.subscribe(v),i.signal&&(i.signal.aborted?v():i.signal.addEventListener("abort",v)));let D=j5(i.url);if(D&&!Vt.protocols.includes(D)){l(new me("Unsupported protocol "+D+":",me.ERR_BAD_REQUEST,r)),I();return}x.send(u||null)})},tx=(r,o)=>{if(r=r?r.filter(Boolean):[],!o&&!r.length)return;let l=new AbortController,i=!1,u=function(b){if(!i){i=!0,f();let v=b instanceof Error?b:this.reason;l.abort(v instanceof me?v:new xi(v instanceof Error?v.message:v))}},d=o&&setTimeout(()=>{d=null,u(new me(`timeout of ${o}ms exceeded`,me.ETIMEDOUT))},o),f=()=>{r&&(d&&clearTimeout(d),d=null,r.forEach(b=>{b.unsubscribe?b.unsubscribe(u):b.removeEventListener("abort",u)}),r=null)};r.forEach(b=>{if(!i){if(b.aborted){u.call(b);return}b.addEventListener("abort",u,{once:!0})}});let{signal:h}=l;return h.unsubscribe=()=>C.asap(f),h},rx=tx,nx=function*(r,o){let l=r.byteLength;if(l<o){yield r;return}let i=0,u;for(;i<l;)u=i+o,yield r.slice(i,u),i=u},ax=async function*(r,o){for await(let l of ox(r))yield*nx(l,o)},ox=async function*(r){if(r[Symbol.asyncIterator]){yield*r;return}let o=r.getReader();try{for(;;){let{done:l,value:i}=await o.read();if(l)break;yield i}}finally{await o.cancel()}},Lg=(r,o,l,i)=>{let u=ax(r,o),d=0,f,h=b=>{f||(f=!0,i&&i(b))};return new ReadableStream({async pull(b){try{let{done:v,value:m}=await u.next();if(v){h(),b.close();return}let y=m.byteLength;if(l){let k=d+=y;l(k)}b.enqueue(new Uint8Array(m))}catch(v){throw h(v),v}},cancel(b){return h(b),u.return()}},{highWaterMark:2})},Ig=r=>r>=48&&r<=57||r>=65&&r<=70||r>=97&&r<=102,kv=(r,o,l)=>o+2<l&&Ig(r.charCodeAt(o+1))&&Ig(r.charCodeAt(o+2)),Mg=r=>r<=57?r-48:(r&223)-55,lx=r=>r>=65&&r<=90||r>=97&&r<=122||r>=48&&r<=57||r===43||r===47||r===45||r===95,ix=r=>r===9||r===10||r===12||r===13||r===32,sx=r=>{let o=Math.floor(r/4),l=r%4;return o*3+(l===2?1:l===3?2:0)},ux=r=>{let o=r.length,l=0;return o>0&&r.charCodeAt(o-1)===61&&(l++,o>1&&r.charCodeAt(o-2)===61&&l++),Math.floor((o-l)*3/4)},cx=r=>{let o=r.length,l=0,i=0,u=!1;for(let d=0;d<o;d++){let f=r.charCodeAt(d);if(f===37&&kv(r,d,o)&&(f=Mg(r.charCodeAt(d+1))*16+Mg(r.charCodeAt(d+2)),d+=2),!ix(f)){if(f===61){i++;continue}if(!lx(f)||i>0){u=!0;continue}l++}}return u||i>2||i>0&&(l+i)%4!==0||l%4===1?ux(r):sx(l)},dx=(r,o)=>{if(!r||typeof r!="string"||!r.startsWith("data:"))return 0;let l=r.indexOf(",");if(l<0)return 0;let i=r.slice(5,l),u=r.slice(l+1);if(/;base64/i.test(i))return o(u);let d=0;for(let f=0,h=u.length;f<h;f++){let b=u.charCodeAt(f);if(b===37&&kv(u,f,h))d+=1,f+=2;else if(b<128)d+=1;else if(b<2048)d+=2;else if(b>=55296&&b<=56319&&f+1<h){let v=u.charCodeAt(f+1);v>=56320&&v<=57343?(d+=4,f++):d+=3}else d+=3}return d};function fx(r){let o=typeof r=="string"?r.indexOf("#"):-1;return dx(o===-1?r:r.slice(0,o),cx)}var wf="1.19.0",$g=64*1024,{isFunction:Ws}=C,px=r=>encodeURIComponent(r).replace(/%([0-9A-F]{2})/gi,(o,l)=>String.fromCharCode(parseInt(l,16))),Ug=r=>{if(!C.isString(r))return r;try{return decodeURIComponent(r)}catch{return r}},qg=(r,...o)=>{try{return!!r(...o)}catch{return!1}},hx=r=>{let o=r.indexOf("://"),l=r;return o!==-1&&(l=l.slice(o+3)),l.includes("@")||l.includes(":")},mx=r=>{let o=C.global!==void 0&&C.global!==null?C.global:globalThis,{ReadableStream:l,TextEncoder:i}=o;r=C.merge.call({skipUndefined:!0},{Request:o.Request,Response:o.Response},r);let{fetch:u,Request:d,Response:f}=r,h=u?Ws(u):typeof fetch=="function",b=Ws(d),v=Ws(f);if(!h)return!1;let m=h&&Ws(l),y=h&&(typeof i=="function"?(D=>j=>D.encode(j))(new i):async D=>new Uint8Array(await new d(D).arrayBuffer())),k=b&&m&&qg(()=>{let D=!1,j=new d(Vt.origin,{body:new l,method:"POST",get duplex(){return D=!0,"half"}}),L=j.headers.has("Content-Type");return j.body!=null&&j.body.cancel(),D&&!L}),B=v&&m&&qg(()=>C.isReadableStream(new f("").body)),I={stream:B&&(D=>D.body)};h&&["text","arrayBuffer","blob","formData","stream"].forEach(D=>{!I[D]&&(I[D]=(j,L)=>{let V=j&&j[D];if(V)return V.call(j);throw new me(`Response type '${D}' is not supported`,me.ERR_NOT_SUPPORT,L)})});let x=async D=>{if(D==null)return 0;if(C.isBlob(D))return D.size;if(C.isSpecCompliantForm(D))return(await new d(Vt.origin,{method:"POST",body:D}).arrayBuffer()).byteLength;if(C.isArrayBufferView(D)||C.isArrayBuffer(D))return D.byteLength;if(C.isURLSearchParams(D)&&(D=D+""),C.isString(D))return(await y(D)).byteLength},Q=async(D,j)=>C.toFiniteNumber(D.getContentLength())??x(j);return async D=>{let{url:j,method:L,data:V,signal:F,cancelToken:oe,timeout:ne,onDownloadProgress:J,onUploadProgress:we,responseType:se,headers:pe,withCredentials:De="same-origin",fetchOptions:Y,maxContentLength:ue,maxBodyLength:Ce}=bv(D),U=C.isNumber(ue)&&ue>-1,q=C.isNumber(Ce)&&Ce>-1,z=re=>C.hasOwnProp(D,re)?D[re]:void 0,ke=u||fetch;se=se?(se+"").toLowerCase():"text";let Se=rx([F,oe&&oe.toAbortSignal()],ne),X=null,E=Se&&Se.unsubscribe&&(()=>{Se.unsubscribe()}),P,H=null,ee=()=>new me("Request body larger than maxBodyLength limit",me.ERR_BAD_REQUEST,D,X);try{let re,Z=z("auth");if(Z){let te=C.getSafeProp(Z,"username")||"",Ke=C.getSafeProp(Z,"password")||"";re={username:te,password:Ke}}if(hx(j)){let te=new URL(j,Vt.origin);if(!re&&(te.username||te.password)){let Ke=Ug(te.username),ot=Ug(te.password);re={username:Ke,password:ot}}(te.username||te.password)&&(te.username="",te.password="",j=te.href)}if(re&&(pe.delete("authorization"),pe.set("Authorization","Basic "+btoa(px((re.username||"")+":"+(re.password||""))))),U&&typeof j=="string"&&j.startsWith("data:")&&fx(j)>ue)throw new me("maxContentLength size of "+ue+" exceeded",me.ERR_BAD_RESPONSE,D,X);if(q&&L!=="get"&&L!=="head"){let te=await x(V);if(typeof te=="number"&&isFinite(te)&&(P=te,te>Ce))throw ee()}let xe=q&&(C.isReadableStream(V)||C.isStream(V)),We=(te,Ke,ot)=>Lg(te,$g,Oe=>{if(q&&Oe>Ce)throw H=ee();Ke&&Ke(Oe)},ot);if(k&&L!=="get"&&L!=="head"&&(we||xe)){if(P=P??await Q(pe,V),P!==0||xe){let te=new d(j,{method:"POST",body:V,duplex:"half"}),Ke;if(C.isFormData(V)&&(Ke=te.headers.get("content-type"))&&pe.setContentType(Ke),te.body){let[ot,Oe]=we&&Og(P,uu(zg(we)))||[];V=We(te.body,ot,Oe)}}}else if(xe&&!b&&m&&L!=="get"&&L!=="head")V=We(V);else if(xe&&b&&!k&&L!=="get"&&L!=="head")throw new me("Stream request bodies are not supported by the current fetch implementation",me.ERR_NOT_SUPPORT,D,X);C.isString(De)||(De=De?"include":"omit");let Me=b&&"credentials"in d.prototype;if(C.isFormData(V)){let te=pe.getContentType();te&&/^multipart\/form-data/i.test(te)&&!/boundary=/i.test(te)&&pe.delete("content-type")}pe.set("User-Agent","axios/"+wf,!1);let Ae={...Y,signal:Se,method:L.toUpperCase(),headers:av(pe.normalize()),body:V,duplex:"half",credentials:Me?De:void 0};X=b&&new d(j,Ae);let Be=await(b?ke(X,Y):ke(j,Ae)),bt=_r.from(Be.headers);if(U){let te=C.toFiniteNumber(bt.getContentLength());if(te!=null&&te>ue)throw new me("maxContentLength size of "+ue+" exceeded",me.ERR_BAD_RESPONSE,D,X)}let pt=B&&(se==="stream"||se==="response");if(B&&Be.body&&(J||U||pt&&E)){let te={};["status","statusText","headers"].forEach(ht=>{te[ht]=Be[ht]});let Ke=C.toFiniteNumber(bt.getContentLength()),[ot,Oe]=J&&Og(Ke,uu(zg(J),!0))||[],Pt=0,ze=ht=>{if(U&&(Pt=ht,Pt>ue))throw new me("maxContentLength size of "+ue+" exceeded",me.ERR_BAD_RESPONSE,D,X);ot&&ot(ht)};Be=new f(Lg(Be.body,$g,ze,()=>{Oe&&Oe(),E&&E()}),te)}se=se||"text";let Qe=await I[C.findKey(I,se)||"text"](Be,D);if(U&&!B&&!pt){let te;if(Qe!=null&&(typeof Qe.byteLength=="number"?te=Qe.byteLength:typeof Qe.size=="number"?te=Qe.size:typeof Qe=="string"&&(te=typeof i=="function"?new i().encode(Qe).byteLength:Qe.length)),typeof te=="number"&&te>ue)throw new me("maxContentLength size of "+ue+" exceeded",me.ERR_BAD_RESPONSE,D,X)}return!pt&&E&&E(),await new Promise((te,Ke)=>{gv(te,Ke,{data:Qe,headers:_r.from(Be.headers),status:Be.status,statusText:Be.statusText,config:D,request:X})})}catch(re){if(E&&E(),Se&&Se.aborted&&Se.reason instanceof me){let Z=Se.reason;throw Z.config=D,X&&(Z.request=X),re!==Z&&Object.defineProperty(Z,"cause",{__proto__:null,value:re,writable:!0,enumerable:!1,configurable:!0}),Z}if(H)throw X&&!H.request&&(H.request=X),H;if(re instanceof me)throw X&&!re.request&&(re.request=X),re;if(re&&re.name==="TypeError"&&/Load failed|fetch/i.test(re.message)){let Z=new me("Network Error",me.ERR_NETWORK,D,X,re&&re.response);throw Object.defineProperty(Z,"cause",{__proto__:null,value:re.cause||re,writable:!0,enumerable:!1,configurable:!0}),Z}throw me.from(re,re&&re.code,D,X,re&&re.response)}}},gx=new Map,yv=r=>{let o=r&&r.env||{},{fetch:l,Request:i,Response:u}=o,d=[i,u,l],f=d.length,h=f,b,v,m=gx;for(;h--;)b=d[h],v=m.get(b),v===void 0&&m.set(b,v=h?new Map:mx(o)),m=v;return v};yv();var xf={http:h5,xhr:ex,fetch:{get:yv}};C.forEach(xf,(r,o)=>{if(r){try{Object.defineProperty(r,"name",{__proto__:null,value:o})}catch{}Object.defineProperty(r,"adapterName",{__proto__:null,value:o})}});var Hg=r=>`- ${r}`,vx=r=>C.isFunction(r)||r===null||r===!1;function bx(r,o){r=C.isArray(r)?r:[r];let{length:l}=r,i,u,d={};for(let f=0;f<l;f++){i=r[f];let h;if(u=i,!vx(i)&&(u=xf[(h=String(i)).toLowerCase()],u===void 0))throw new me(`Unknown adapter '${h}'`);if(u&&(C.isFunction(u)||(u=u.get(o))))break;d[h||"#"+f]=u}if(!u){let f=Object.entries(d).map(([b,v])=>`adapter ${b} `+(v===!1?"is not supported by the environment":"is not available in the build")),h=l?f.length>1?`since :
`+f.map(Hg).join(`
`):" "+Hg(f[0]):"as no adapter specified";throw new me("There is no suitable adapter to dispatch the request "+h,me.ERR_NOT_SUPPORT)}return u}var wv={getAdapter:bx,adapters:xf};function Od(r){if(r.cancelToken&&r.cancelToken.throwIfRequested(),r.signal&&r.signal.aborted)throw new xi(null,r)}function zd(r){return Od(r),r.headers=_r.from(r.headers),r.data=jd.call(r,r.transformRequest),["post","put","patch"].indexOf(r.method)!==-1&&r.headers.setContentType("application/x-www-form-urlencoded",!1),wv.getAdapter(r.adapter||yf.adapter,r)(r).then(function(o){Od(r),r.response=o;try{o.data=jd.call(r,r.transformResponse,o)}finally{delete r.response}return o.headers=_r.from(o.headers),o},function(o){if(!mv(o)&&(Od(r),o&&o.response)){r.response=o.response;try{o.response.data=jd.call(r,r.transformResponse,o.response)}finally{delete r.response}o.response.headers=_r.from(o.response.headers)}return Promise.reject(o)})}var xu={};["object","boolean","number","function","string","symbol"].forEach((r,o)=>{xu[r]=function(l){return typeof l===r||"a"+(o<1?"n ":" ")+r}});var Vg={};xu.transitional=function(r,o,l){function i(u,d){return"[Axios v"+wf+"] Transitional option '"+u+"'"+d+(l?". "+l:"")}return(u,d,f)=>{if(r===!1)throw new me(i(d," has been removed"+(o?" in "+o:"")),me.ERR_DEPRECATED);return o&&!Vg[d]&&(Vg[d]=!0,console.warn(i(d," has been deprecated since v"+o+" and will be removed in the near future"))),r?r(u,d,f):!0}};xu.spelling=function(r){return(o,l)=>(console.warn(`${l} is likely a misspelling of ${r}`),!0)};function kx(r,o,l){if(typeof r!="object"||r===null)throw new me("options must be an object",me.ERR_BAD_OPTION_VALUE);let i=Object.keys(r),u=i.length;for(;u-- >0;){let d=i[u],f=Object.prototype.hasOwnProperty.call(o,d)?o[d]:void 0;if(f){let h=r[d],b=h===void 0||f(h,d,r);if(b!==!0)throw new me("option "+d+" must be "+b,me.ERR_BAD_OPTION_VALUE);continue}if(l!==!0)throw new me("Unknown option "+d,me.ERR_BAD_OPTION)}}var Zs={assertOptions:kx,validators:xu},Kt=Zs.validators,cu=class{constructor(r){this.defaults=r||{},this.interceptors={request:new Rg,response:new Rg}}async request(r,o){try{return await this._request(r,o)}catch(l){if(l instanceof Error){let i={};Error.captureStackTrace?Error.captureStackTrace(i):i=new Error;let u=(()=>{if(!i.stack)return"";let d=i.stack.indexOf(`
`);return d===-1?"":i.stack.slice(d+1)})();try{if(!l.stack)l.stack=u;else if(u){let d=u.indexOf(`
`),f=d===-1?-1:u.indexOf(`
`,d+1),h=f===-1?"":u.slice(f+1);String(l.stack).endsWith(h)||(l.stack+=`
`+u)}}catch{}}throw l}}_request(r,o){typeof r=="string"?(o=o||{},o.url=r):o=r||{},o=ro(this.defaults,o);let{transitional:l,paramsSerializer:i,headers:u}=o;l!==void 0&&Zs.assertOptions(l,{silentJSONParsing:Kt.transitional(Kt.boolean),forcedJSONParsing:Kt.transitional(Kt.boolean),clarifyTimeoutError:Kt.transitional(Kt.boolean),legacyInterceptorReqResOrdering:Kt.transitional(Kt.boolean),advertiseZstdAcceptEncoding:Kt.transitional(Kt.boolean),validateStatusUndefinedResolves:Kt.transitional(Kt.boolean)},!1),i!=null&&(C.isFunction(i)?o.paramsSerializer={serialize:i}:Zs.assertOptions(i,{encode:Kt.function,serialize:Kt.function},!0)),o.allowAbsoluteUrls!==void 0||(this.defaults.allowAbsoluteUrls!==void 0?o.allowAbsoluteUrls=this.defaults.allowAbsoluteUrls:o.allowAbsoluteUrls=!0),Zs.assertOptions(o,{baseUrl:Kt.spelling("baseURL"),withXsrfToken:Kt.spelling("withXSRFToken")},!0),o.method=(o.method||this.defaults.method||"get").toLowerCase();let d=u&&C.merge(u.common,u[o.method]);u&&C.forEach(["delete","get","head","post","put","patch","query","common"],B=>{delete u[B]}),o.headers=_r.concat(d,u);let f=[],h=!0;this.interceptors.request.forEach(function(B){if(typeof B.runWhen=="function"&&B.runWhen(o)===!1)return;h=h&&B.synchronous;let I=o.transitional||vf;I&&I.legacyInterceptorReqResOrdering?f.unshift(B.fulfilled,B.rejected):f.push(B.fulfilled,B.rejected)});let b=[];this.interceptors.response.forEach(function(B){b.push(B.fulfilled,B.rejected)});let v,m=0,y;if(!h){let B=[zd.bind(this),void 0];for(B.unshift(...f),B.push(...b),y=B.length,v=Promise.resolve(o);m<y;)v=v.then(B[m++],B[m++]);return v}y=f.length;let k=o;for(;m<y;){let B=f[m++],I=f[m++];try{k=B?B(k):k}catch(x){if(!I){v=Promise.reject(x);break}try{let Q=I.call(this,x);C.isThenable(Q)&&(v=Promise.resolve(Q).then(()=>zd.call(this,k)))}catch(Q){v=Promise.reject(Q)}break}}if(!v)try{v=zd.call(this,k)}catch(B){v=Promise.reject(B)}for(m=0,y=b.length;m<y;)v=v.then(b[m++],b[m++]);return v}getUri(r){r=ro(this.defaults,r);let o=vv(r.baseURL,r.url,r.allowAbsoluteUrls,r);return dv(o,r.params,r.paramsSerializer)}};C.forEach(["delete","get","head","options"],function(r){cu.prototype[r]=function(o,l){return this.request(ro(l||{},{method:r,url:o,data:l&&C.hasOwnProp(l,"data")?l.data:void 0}))}});C.forEach(["post","put","patch","query"],function(r){function o(l){return function(i,u,d){return this.request(ro(d||{},{method:r,headers:l?{"Content-Type":"multipart/form-data"}:{},url:i,data:u}))}}cu.prototype[r]=o(),r!=="query"&&(cu.prototype[r+"Form"]=o(!0))});var eu=cu,yx=class xv{constructor(o){if(typeof o!="function")throw new TypeError("executor must be a function.");let l;this.promise=new Promise(function(u){l=u});let i=this;this.promise.then(u=>{if(!i._listeners)return;let d=i._listeners.length;for(;d-- >0;)i._listeners[d](u);i._listeners=null}),this.promise.then=u=>{let d,f=new Promise(h=>{i.subscribe(h),d=h}).then(u);return f.cancel=function(){i.unsubscribe(d)},f},o(function(u,d,f){i.reason||(i.reason=new xi(u,d,f),l(i.reason))})}throwIfRequested(){if(this.reason)throw this.reason}subscribe(o){if(this.reason){o(this.reason);return}this._listeners?this._listeners.push(o):this._listeners=[o]}unsubscribe(o){if(!this._listeners)return;let l=this._listeners.indexOf(o);l!==-1&&this._listeners.splice(l,1)}toAbortSignal(){let o=new AbortController,l=i=>{o.abort(i)};return this.subscribe(l),o.signal.unsubscribe=()=>this.unsubscribe(l),o.signal}static source(){let o;return{token:new xv(function(l){o=l}),cancel:o}}},wx=yx;function xx(r){return function(o){return r.apply(null,o)}}function Ex(r){return C.isObject(r)&&r.isAxiosError===!0}var tf={Continue:100,SwitchingProtocols:101,Processing:102,EarlyHints:103,Ok:200,Created:201,Accepted:202,NonAuthoritativeInformation:203,NoContent:204,ResetContent:205,PartialContent:206,MultiStatus:207,AlreadyReported:208,ImUsed:226,MultipleChoices:300,MovedPermanently:301,Found:302,SeeOther:303,NotModified:304,UseProxy:305,Unused:306,TemporaryRedirect:307,PermanentRedirect:308,BadRequest:400,Unauthorized:401,PaymentRequired:402,Forbidden:403,NotFound:404,MethodNotAllowed:405,NotAcceptable:406,ProxyAuthenticationRequired:407,RequestTimeout:408,Conflict:409,Gone:410,LengthRequired:411,PreconditionFailed:412,PayloadTooLarge:413,UriTooLong:414,UnsupportedMediaType:415,RangeNotSatisfiable:416,ExpectationFailed:417,ImATeapot:418,MisdirectedRequest:421,UnprocessableEntity:422,Locked:423,FailedDependency:424,TooEarly:425,UpgradeRequired:426,PreconditionRequired:428,TooManyRequests:429,RequestHeaderFieldsTooLarge:431,UnavailableForLegalReasons:451,InternalServerError:500,NotImplemented:501,BadGateway:502,ServiceUnavailable:503,GatewayTimeout:504,HttpVersionNotSupported:505,VariantAlsoNegotiates:506,InsufficientStorage:507,LoopDetected:508,NotExtended:510,NetworkAuthenticationRequired:511,WebServerReturnsAnUnknownError:520,WebServerIsDown:521,ConnectionTimedOut:522,OriginIsUnreachable:523,TimeoutOccurred:524,SslHandshakeFailed:525,InvalidSslCertificate:526};Object.entries(tf).forEach(([r,o])=>{tf[o]=r});var Sx=tf;function Ev(r){let o=new eu(r),l=J0(eu.prototype.request,o);return C.extend(l,eu.prototype,o,{allOwnKeys:!0}),C.extend(l,o,null,{allOwnKeys:!0}),l.create=function(i){return Ev(ro(r,i))},l}var At=Ev(yf);At.Axios=eu;At.CanceledError=xi;At.CancelToken=wx;At.isCancel=mv;At.VERSION=wf;At.toFormData=wu;At.AxiosError=me;At.Cancel=At.CanceledError;At.all=function(r){return Promise.all(r)};At.spread=xx;At.isAxiosError=Ex;At.mergeConfig=ro;At.AxiosHeaders=_r;At.formToJSON=r=>hv(C.isHTMLForm(r)?new FormData(r):r);At.getAdapter=wv.getAdapter;At.HttpStatusCode=Sx;At.default=At;var Sv=At,{Axios:GE,AxiosError:ZE,CanceledError:e7,isCancel:t7,CancelToken:r7,VERSION:n7,all:a7,Cancel:o7,isAxiosError:l7,spread:i7,toFormData:s7,AxiosHeaders:u7,HttpStatusCode:c7,formToJSON:d7,getAdapter:f7,mergeConfig:p7,create:h7}=Sv,$r=Sv.create({baseURL:"/",withCredentials:!0,timeout:2e4});$r.interceptors.request.use(r=>{let o=new URL(r.url??"",window.location.origin);if(o.origin!==window.location.origin||!o.pathname.startsWith("/api/inventory-management/stocktake/"))throw new Error("盘点接口地址无效");return r});$r.interceptors.response.use(r=>r,r=>{var o,l,i,u;return(((o=r==null?void 0:r.response)==null?void 0:o.status)===401||((l=r==null?void 0:r.response)==null?void 0:l.status)===403&&((i=r==null?void 0:r.config)==null?void 0:i.method)==="get")&&(String((u=r==null?void 0:r.config)==null?void 0:u.url).endsWith("/session")||window.dispatchEvent(new CustomEvent("lighthouse-stocktake-access",{detail:r.response.status}))),Promise.reject(r)});function ll(){if(typeof crypto.randomUUID=="function")return crypto.randomUUID();let r=crypto.getRandomValues(new Uint8Array(16));r[6]=r[6]&15|64,r[8]=r[8]&63|128;let o=Array.from(r,l=>l.toString(16).padStart(2,"0")).join("");return[o.slice(0,8),o.slice(8,12),o.slice(12,16),o.slice(16,20),o.slice(20)].join("-")}function no(r,o,l){return!r.effectiveAuthorization||r.stocktakeReadOnly&&o!=="read"&&o!=="export"?!1:l?zy(r,{module:"stocktake",action:o,building:l.building,specialty:l.specialty}).allowed:Ly(r,{module:"stocktake",action:o})}function Ga(r,o,l){return no(r,o)&&l.every(i=>no(r,o,i.inventory))}function Cv(r,o){if(!(o!=null&&o.latestBulk))return!1;let l=o.latestBulk.recordIds;if(!l)return Ga(r,"delete",o.lines);if(l.length!==o.latestBulk.count||new Set(l).size!==l.length)return!1;let i=l.map(u=>o.lines.find(d=>d.inventory.recordId===u));return i.every(u=>!!u)&&Ga(r,"delete",i)}var ce=le(Re(),1),Wg=le(Re()),Cx=r=>r.replace(/([a-z0-9])([A-Z])/g,"$1-$2").toLowerCase(),Fx=r=>r.replace(/^([A-Z])|[\s-_]+(\w)/g,(o,l,i)=>i?i.toUpperCase():l.toLowerCase()),Qg=r=>{let o=Fx(r);return o.charAt(0).toUpperCase()+o.slice(1)},Fv=(...r)=>r.filter((o,l,i)=>!!o&&o.trim()!==""&&i.indexOf(o)===l).join(" ").trim(),Dx=r=>{for(let o in r)if(o.startsWith("aria-")||o==="role"||o==="title")return!0},Pd=le(Re()),Ax={xmlns:"http://www.w3.org/2000/svg",width:24,height:24,viewBox:"0 0 24 24",fill:"none",stroke:"currentColor",strokeWidth:2,strokeLinecap:"round",strokeLinejoin:"round"},Bx=(0,Pd.forwardRef)(({color:r="currentColor",size:o=24,strokeWidth:l=2,absoluteStrokeWidth:i,className:u="",children:d,iconNode:f,...h},b)=>(0,Pd.createElement)("svg",{ref:b,...Ax,width:o,height:o,stroke:r,strokeWidth:i?Number(l)*24/Number(o):l,className:Fv("lucide",u),...!d&&!Dx(h)&&{"aria-hidden":"true"},...h},[...f.map(([v,m])=>(0,Pd.createElement)(v,m)),...Array.isArray(d)?d:[d]])),kr=(r,o)=>{let l=(0,Wg.forwardRef)(({className:i,...u},d)=>(0,Wg.createElement)(Bx,{ref:d,iconNode:o,className:Fv(`lucide-${Cx(Qg(r))}`,`lucide-${r}`,i),...u}));return l.displayName=Qg(r),l},Nx=[["path",{d:"m12 19-7-7 7-7",key:"1l729n"}],["path",{d:"M19 12H5",key:"x3x0zl"}]],_x=kr("arrow-left",Nx),Rx=[["path",{d:"M13.997 4a2 2 0 0 1 1.76 1.05l.486.9A2 2 0 0 0 18.003 7H20a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h1.997a2 2 0 0 0 1.759-1.048l.489-.904A2 2 0 0 1 10.004 4z",key:"18u6gg"}],["circle",{cx:"12",cy:"13",r:"3",key:"1vg3eu"}]],jx=kr("camera",Rx),Ox=[["path",{d:"m15 18-6-6 6-6",key:"1wnfg3"}]],Dv=kr("chevron-left",Ox),zx=[["path",{d:"m9 18 6-6-6-6",key:"mthhwq"}]],Av=kr("chevron-right",zx),Px=[["rect",{width:"8",height:"4",x:"8",y:"2",rx:"1",ry:"1",key:"tgr4d6"}],["path",{d:"M16 4h2a2 2 0 0 1 2 2v14a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h2",key:"116196"}],["path",{d:"m9 14 2 2 4-4",key:"df797q"}]],rf=kr("clipboard-check",Px),Tx=[["path",{d:"M12 15V3",key:"m9g1x1"}],["path",{d:"M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4",key:"ih7n3h"}],["path",{d:"m7 10 5 5 5-5",key:"brsn70"}]],Lx=kr("download",Tx),Ix=[["line",{x1:"2",x2:"22",y1:"2",y2:"22",key:"a6p6uj"}],["path",{d:"M10.41 10.41a2 2 0 1 1-2.83-2.83",key:"1bzlo9"}],["line",{x1:"13.5",x2:"6",y1:"13.5",y2:"21",key:"1q0aeu"}],["line",{x1:"18",x2:"21",y1:"12",y2:"15",key:"5mozeu"}],["path",{d:"M3.59 3.59A1.99 1.99 0 0 0 3 5v14a2 2 0 0 0 2 2h14c.55 0 1.052-.22 1.41-.59",key:"mmje98"}],["path",{d:"M21 15V5a2 2 0 0 0-2-2H9",key:"43el77"}]],Mx=kr("image-off",Ix),$x=[["path",{d:"m22 11-1.296-1.296a2.4 2.4 0 0 0-3.408 0L11 16",key:"9kzy35"}],["path",{d:"M4 8a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2",key:"1t0f0t"}],["circle",{cx:"13",cy:"7",r:"1",fill:"currentColor",key:"1obus6"}],["rect",{x:"8",y:"2",width:"14",height:"14",rx:"2",key:"1gvhby"}]],Ux=kr("images",$x),qx=[["path",{d:"M21 5H3",key:"1fi0y6"}],["path",{d:"M7 12H3",key:"13ou7f"}],["path",{d:"M7 19H3",key:"wbqt3n"}],["path",{d:"M12 18a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L11 14",key:"qth677"}],["path",{d:"M11 10v4h4",key:"172dkj"}]],Hx=kr("list-restart",qx),Vx=[["path",{d:"M21 12a9 9 0 1 1-6.219-8.56",key:"13zald"}]],Xa=kr("loader-circle",Vx),Wx=[["path",{d:"M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8",key:"v9h5vc"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}],["path",{d:"M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16",key:"3uifl3"}],["path",{d:"M8 16H3v5",key:"1cv678"}]],Qx=kr("refresh-cw",Wx),Kx=[["path",{d:"M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8",key:"1p45f6"}],["path",{d:"M21 3v5h-5",key:"1q7to0"}]],Jx=kr("rotate-cw",Kx),Xx=[["path",{d:"m21 21-4.34-4.34",key:"14j7rj"}],["circle",{cx:"11",cy:"11",r:"8",key:"4ej97u"}]],Yx=kr("search",Xx),Gx=[["path",{d:"M18 6 6 18",key:"1bl5f8"}],["path",{d:"m6 6 12 12",key:"d8bk6v"}]],Bv=kr("x",Gx),dl=le(Re(),1),fl=le(ft(),1),Nv=dl.forwardRef(({className:r,...o},l)=>(0,fl.jsx)("div",{ref:l,className:or("rounded-xl border bg-card border-card-border text-card-foreground shadow-sm",r),...o}));Nv.displayName="Card";var _v=dl.forwardRef(({className:r,...o},l)=>(0,fl.jsx)("div",{ref:l,className:or("flex flex-col space-y-1.5 p-6",r),...o}));_v.displayName="CardHeader";var Zx=dl.forwardRef(({className:r,...o},l)=>(0,fl.jsx)("div",{ref:l,className:or("text-2xl font-semibold leading-none tracking-tight",r),...o}));Zx.displayName="CardTitle";var e2=dl.forwardRef(({className:r,...o},l)=>(0,fl.jsx)("div",{ref:l,className:or("text-sm text-muted-foreground",r),...o}));e2.displayName="CardDescription";var t2=dl.forwardRef(({className:r,...o},l)=>(0,fl.jsx)("div",{ref:l,className:or("p-6 pt-0",r),...o}));t2.displayName="CardContent";var r2=dl.forwardRef(({className:r,...o},l)=>(0,fl.jsx)("div",{ref:l,className:or("flex items-center p-6 pt-0",r),...o}));r2.displayName="CardFooter";var n2=le(ft(),1),a2=z0("inline-flex items-center justify-center rounded-full border px-2 py-0.5 text-xs font-normal w-fit whitespace-nowrap shrink-0 [&>svg]:size-3 gap-1 [&>svg]:pointer-events-none focus-visible:border-ring focus-visible:ring-ring/20 focus-visible:ring-[3px] aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40 aria-invalid:border-destructive transition-[color,box-shadow] overflow-hidden",{variants:{variant:{default:"border-transparent bg-primary text-primary-foreground [a&]:hover:bg-primary/90",secondary:"border-transparent bg-secondary text-secondary-foreground [a&]:hover:bg-secondary/90",destructive:"border-transparent bg-destructive text-white [a&]:hover:bg-destructive/90 focus-visible:ring-destructive/20 dark:focus-visible:ring-destructive/40 dark:bg-destructive/60",outline:"text-foreground [a&]:hover:bg-accent [a&]:hover:text-accent-foreground"},color:{blue:"border-transparent bg-badge-blue text-badge-blue-foreground [a&]:hover:bg-badge-blue/90",emerald:"border-transparent bg-badge-emerald text-badge-emerald-foreground [a&]:hover:bg-badge-emerald/90",orange:"border-transparent bg-badge-orange text-badge-orange-foreground [a&]:hover:bg-badge-orange/90",red:"border-transparent bg-badge-red text-badge-red-foreground [a&]:hover:bg-badge-red/90",indigo:"border-transparent bg-badge-indigo text-badge-indigo-foreground [a&]:hover:bg-badge-indigo/90",neutral:"border-transparent bg-badge-neutral text-badge-neutral-foreground [a&]:hover:bg-badge-neutral/90"}},defaultVariants:{variant:"default"}});function pi({className:r,variant:o,color:l,asChild:i=!1,...u}){return(0,n2.jsx)(i?j0:"span",{"data-slot":"badge",className:or(a2({variant:o,color:l}),r),...u})}var Yo=le(ft(),1);function o2({title:r,updatedAt:o,actions:l}){return(0,Yo.jsxs)("header",{className:"flex flex-wrap items-center justify-between gap-4 rounded-lg bg-blue-900 px-4 py-4 text-white md:px-6",children:[(0,Yo.jsxs)("div",{className:"flex items-center gap-3",children:[(0,Yo.jsx)(rf,{"aria-hidden":"true",className:"size-7"}),(0,Yo.jsxs)("div",{children:[(0,Yo.jsx)("h1",{className:"text-xl font-semibold",children:r}),(0,Yo.jsxs)("p",{className:"text-xs text-blue-100",children:["数据更新时间：",o]})]})]}),l]})}var pl="/api/inventory-management/stocktake";function Kg(r,o,l){let i=new URLSearchParams({...r,id:o,variant:l,browse:"1"});return`${pl}/photo?${i}`}async function l2(r,o,l,i,u){let d=new FormData;for(let[h,b]of Object.entries({...r,source:l,clientMutationId:i}))d.append(h,b);d.append("file",o);let{data:f}=await $r({url:`${pl}/photo`,method:"POST",data:d,timeout:9e4,signal:u});if(typeof(f==null?void 0:f.id)!="string"||!f.id||f.source!==l||typeof f.uploadedAt!="string"||!Number.isFinite(Date.parse(f.uploadedAt))||typeof f.uploadedBy!="string"||!f.uploadedBy)throw new Error("未取得照片保存回执，可使用原请求重试");return f}async function Ei(r,o){return(await $r({url:`${pl}/${r}`,method:"GET",params:o,timeout:2e4})).data}async function hl(r,o,l=2e4){return(await $r({url:`${pl}/${r}`,method:"POST",data:o,timeout:l})).data}async function i2(r){let o=await $r({url:`${pl}/people`,method:"GET",params:{query:r,limit:30},timeout:6e4});if(!Array.isArray(o.data))throw new Error("盘点人员搜索返回格式无效");return o.data}var Jg=r=>Ei("overview",{month:r,browse:"1"});async function s2(r,o,l,i,u=!1){let{data:d}=await $r.get(`${pl}/pending-quantities`,{params:{month:r,building:o,scope:l,browse:"1",...u&&{refresh:"1"}},signal:i,timeout:3e4});if(!Array.isArray(d==null?void 0:d.rows)||!Number.isSafeInteger(d.unavailable))throw new Error("台账数据暂未读到");return d}var u2=(r,o,l)=>Ei("export",{month:r,building:o,scope:l});async function du(r,o,l="sample"){let i=await Ei("sheet",{browse:"1",month:r,building:o,scope:l});if(i===""||i===null)return null;if(!i||typeof i!="object"||!Array.isArray(i.lines))throw new Error("盘点清单返回格式异常，请重试");if(i.month!==r||i.building!==o||(i.scope??"sample")!==l)throw new Error("返回的清单与所选月份、楼栋或盘点类型不一致，请刷新重试");return i.scope?i:{...i,scope:l}}var c2=r=>hl("generate",r),Ef=r=>Ei("bulk-status",{id:r.id,month:r.month,building:r.building});async function Rv(r,o){let l=Date.now()+12e4;for(;;){if(o==null||o(r),r.status==="error")throw new Error(r.error||"批量确认失败，请保留草稿并重试");if(r.status==="success"){let i=await du(r.month,r.building,"review");if(!i)throw new Error("批量确认结果读取失败，请重新查询");return i}if(!["queued","running"].includes(r.status))throw new Error("批量确认任务返回格式异常");if(Date.now()>=l)throw new Error("任务仍在后台处理，请保留草稿并查询原任务结果");await new Promise(i=>setTimeout(i,2e3));try{r=await Ef(r)}catch{throw new Error("任务结果查询失败，原任务继续处理，请保留草稿并重新查询")}}}async function d2(r,o){let l;try{l=await hl("bulk-confirm",r)}catch(i){try{l=await Ef({...r,id:r.clientMutationId})}catch{throw i}}return"lines"in l&&Array.isArray(l.lines)?l:Rv(l,o)}var f2=r=>hl("bulk-undo",r),p2=(r,o,l)=>Ei("sync-status",{month:r,building:o,scope:l}),h2=r=>hl("retry-sync",r);async function m2(r,o){var l,i;try{return await hl(r,o,35e3)}catch(u){let d=u;if(!["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((d==null?void 0:d.code)||"")&&(d==null?void 0:d.name)!=="TimeoutError"&&![502,503,504].includes(((l=d==null?void 0:d.response)==null?void 0:l.status)||0))throw u;let f=await du(o.month,o.building,o.scope).catch(()=>null),h=f==null?void 0:f.lines.find(b=>b.inventory.recordId===o.recordId);if(f&&(h==null?void 0:h.version)===o.expectedVersion+1&&((i=h.sync)==null?void 0:i.clientMutationId)===o.clientMutationId&&h.sync.version===h.version)return{line:h,sheetVersion:f.version};throw u}}var g2=r=>hl("complete",r);function v2(r){var o;return JSON.stringify([r.accountId||r.principalFingerprint||"",((o=r.impersonation)==null?void 0:o.actorAccountId)||"",r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]])}var b2="inventory-stocktake-drafts:v1:";function k2(r){let o=2166136261;for(let l=0;l<r.length;l++)o=Math.imul(o^r.charCodeAt(l),16777619);return(o>>>0).toString(16)}function Ln(r){return!!(r&&typeof r=="object"&&!Array.isArray(r))}function Td(r){return!Ln(r)||typeof r.quantity!="string"||r.quantity.length>100||typeof r.note!="string"||r.note.length>1e3||typeof r.dirty!="boolean"||r.baseVersion!==void 0&&(!Number.isSafeInteger(r.baseVersion)||r.baseVersion<0)||r.quantityUnit!==void 0&&typeof r.quantityUnit!="string"||r.person!==null&&(!Ln(r.person)||typeof r.person.recordId!="string"||typeof r.person.openId!="string"||typeof r.person.name!="string")?!1:r.retry===null||Ln(r.retry)&&typeof r.retry.signature=="string"&&Ln(r.retry.request)&&typeof r.retry.request.clientMutationId=="string"&&!!r.retry.request.clientMutationId}function Xg(r,o){if(!/^(sample|review):\d{4}-\d{2}:[^:]+:.+$/.test(r))return!1;if(!o.retry)return!0;try{let[l,i]=JSON.parse(o.retry.signature),{clientMutationId:u,...d}=o.retry.request;return["draft","confirm","refresh-line"].includes(l)&&JSON.stringify(i)===JSON.stringify(d)&&r===`${d.scope||"sample"}:${d.month}:${d.building}:${d.recordId}`}catch{return!1}}function Yg(r,o){if(!/^bulk:review:\d{4}-\d{2}:[^:]+$/.test(r)||!Ln(o))return!1;if(o.retry!==null){if(!Ln(o.retry)||!Ln(o.retry.request)||typeof o.retry.signature!="string")return!1;let{clientMutationId:l,...i}=o.retry.request;if(typeof l!="string"||!l||!Number.isSafeInteger(i.expectedVersion)||!Array.isArray(i.lines)||!i.lines.length||i.scope!=="review"||r!==`bulk:review:${i.month}:${i.building}`||JSON.stringify(i)!==o.retry.signature)return!1}return o.accepted!==null&&(!Ln(o.accepted)||typeof o.accepted.id!="string"||!o.accepted.id||r!==`bulk:review:${o.accepted.month}:${o.accepted.building}`||!["queued","running","success","error"].includes(o.accepted.status))?!1:!!(o.retry||o.accepted)}var nr=class extends Map{constructor(r,o){var i;super(),ga(this,"errors",new Map),ga(this,"blocked",new Map),ga(this,"tasks",new Map),ga(this,"owner"),ga(this,"permission"),ga(this,"prefix"),ga(this,"storage"),ga(this,"hasIdentity"),this.hasIdentity=!!(r.accountId||r.principalFingerprint),this.owner=JSON.stringify([r.accountId||r.principalFingerprint||"",((i=r.impersonation)==null?void 0:i.actorAccountId)||""]),this.permission=JSON.stringify([r.authorizationVersion??null,r.role,r.purchaseBuilding,r.buildings||[],r.specialties||[],r.effectiveAuthorization||null,r.personalRules||[]]);let l=b2+encodeURIComponent(this.owner)+":";this.prefix=l+k2(this.permission)+":";try{this.storage=o===void 0?window.sessionStorage:o}catch{this.storage=null}if(!(!this.storage||!r.accountId&&!r.principalFingerprint))try{for(let u=0;u<this.storage.length;u++){let d=this.storage.key(u);if(d!=null&&d.startsWith(l))try{let f=JSON.parse(this.storage.getItem(d)||"null");if(!Ln(f)||f.version!==1||f.owner!==this.owner||typeof f.key!="string")throw new Error("invalid");if(f.permission!==this.permission){this.blocked.set(f.key,[...this.blocked.get(f.key)||[],d]);continue}if(d!==this.prefix+encodeURIComponent(f.key))throw new Error("invalid");if(f.key.startsWith("bulk:")&&Yg(f.key,f.value))this.tasks.set(f.key,f.value);else if(Td(f.value)&&Xg(f.key,f.value))super.set(f.key,f.value);else throw new Error("invalid")}catch{this.errors.set("*","盘点恢复记录无法核验，原记录已保留，请联系管理员核对后继续")}}}catch{this.errors.set("*","本浏览器暂不能读取盘点草稿，请保留页面后重试")}}issue(r){return this.errors.get("*")||this.errors.get(r)||(this.blocked.has(r)?"该条盘点有权限变更前的未完成请求，请联系管理员核对；原记录已保留":"")}recoveryBlocked(r){return this.errors.has("*")||this.blocked.has(r)}write(r,o){if(!this.recoveryBlocked(r))try{if(!this.storage||!this.hasIdentity)throw new Error("no storage or identity");let l=JSON.stringify({version:1,owner:this.owner,permission:this.permission,key:r,value:o});if(l.length>2e6)throw new Error("too large");let i=this.prefix+encodeURIComponent(r);if(this.storage.setItem(i,l),this.storage.getItem(i)!==l)throw new Error("readback");this.errors.delete(r)}catch{this.errors.set(r,"盘点草稿未能安全保存到浏览器，请保留页面并重试；本次不会提交")}}set(r,o){return!Td(o)||!Xg(r,o)?(this.errors.set(r,"盘点草稿格式无效，未提交"),this):(this.write(r,o),super.set(r,o),this)}delete(r){if(this.recoveryBlocked(r))return!1;try{if(!this.storage)throw new Error("storage unavailable");let o=this.prefix+encodeURIComponent(r);if(this.storage.removeItem(o),this.storage.getItem(o)!==null)throw new Error("remove readback failed");this.errors.delete(r)}catch{return this.errors.set(r,"本地草稿未能清理，原内容已保留，请重试"),!1}return super.delete(r)}canDiscardObsoleteDraft(r){let o=this.blocked.get(r);if(!(o!=null&&o.length)||!this.storage||this.errors.has("*")||r.startsWith("bulk:"))return!1;try{return o.every(l=>{let i=JSON.parse(this.storage.getItem(l)||"null");return(i==null?void 0:i.owner)===this.owner&&i.key===r&&Td(i.value)&&i.value.retry===null})}catch{return!1}}discardObsoleteDraft(r){if(!this.canDiscardObsoleteDraft(r))return!1;try{for(let o of this.blocked.get(r)||[])if(this.storage.removeItem(o),this.storage.getItem(o)!==null)return!1;return this.blocked.delete(r),this.errors.delete(r),!0}catch{return!1}}clearConfirmed(r){var o;try{for(let l of this.blocked.get(r)||[])(o=this.storage)==null||o.removeItem(l);this.blocked.delete(r)}catch{this.errors.set(r,"已确认结果的旧恢复记录清理失败，请刷新核对");return}this.delete(r)}saveTask(r,o){if(!Yg(r,o)){this.errors.set(r,"原批量盘点请求格式无法核验，已保留原记录");return}this.write(r,o),this.tasks.set(r,o)}readTask(r){return this.issue(r)?null:this.tasks.get(r)||null}deleteTask(r){this.delete(r),this.tasks.delete(r)}assertSaved(r){let o=this.issue(r);if(o)throw new Error(o);if(!this.storage)throw new Error("盘点请求无法安全保存，本次未提交")}};function y2(r,o,l,i){return l||{signature:JSON.stringify([r,o]),request:{...o,clientMutationId:i()}}}function w2(r,o,l,i){if(l.status==="confirmed"){r instanceof nr?r.clearConfirmed(o):r.delete(o);return}let u=D0(l,i);u?r.set(o,{...i,baseVersion:l.version,quantityUnit:l.inventory.unit,dirty:u,retry:null}):r.delete(o)}function x2(r,o,l){var i;return!l||(i=r.get(o))!=null&&i.retry||r instanceof nr&&r.recoveryBlocked(o)?!1:(r.delete(o),!r.has(o)&&!(r instanceof nr&&r.issue(o)))}var rr=le(Re(),1);function E2(r){return(r==null?void 0:r.status)==="error"&&r.error==="历史回执待核对，未加入灯塔同步队列"}function S2(r){var o;return E2(r.sync)?"historical":((o=r.sync)==null?void 0:o.version)===r.version?r.sync.status:"pending"}var jn=le(Re(),1),On=le(ft(),1);function jv({value:r,onChange:o,search:l,disabled:i,label:u}){let[d,f]=(0,jn.useState)(""),[h,b]=(0,jn.useState)([]),[v,m]=(0,jn.useState)("idle"),[y,k]=(0,jn.useState)(!1),[B,I]=(0,jn.useState)(0),x=(0,jn.useRef)(0),Q=(0,jn.useId)();return(0,jn.useEffect)(()=>{r&&(f(""),k(!1))},[r]),(0,jn.useEffect)(()=>{let D=++x.current;if(!y||r||!d.trim()){m("idle");return}m("loading"),b([]);let j=window.setTimeout(()=>{l(d.trim()).then(L=>{x.current===D&&(b(L),m("ready"))}).catch(()=>{x.current===D&&m("error")})},180);return()=>{window.clearTimeout(j),x.current===D&&x.current++}},[d,y,r,l,B]),(0,On.jsxs)("div",{className:"stocktake-person",onBlur:D=>{D.currentTarget.contains(D.relatedTarget)||k(!1)},children:[(0,On.jsx)(al,{"aria-label":u,role:"combobox","aria-expanded":y&&!r&&!!d.trim(),"aria-controls":Q,"aria-autocomplete":"list",value:(r==null?void 0:r.name)??d,disabled:i,placeholder:"姓名 / 工号",autoComplete:"off",onFocus:()=>k(!0),onKeyDown:D=>{D.key==="Escape"&&k(!1)},onChange:D=>{x.current++,f(D.target.value),k(!0),o(null)}}),y&&!r&&d.trim()&&(0,On.jsxs)("div",{id:Q,className:"stocktake-person-results",role:"listbox","aria-label":"在职员工",children:[v==="loading"&&(0,On.jsx)("p",{role:"status",children:"查找中…"}),v==="error"&&(0,On.jsx)("button",{type:"button",onClick:()=>I(D=>D+1),children:"搜索失败，重试"}),v==="ready"&&(h.length?h.map(D=>(0,On.jsxs)("button",{type:"button",role:"option","aria-selected":"false",onClick:()=>{x.current++,o(D),f(""),k(!1)},children:[(0,On.jsx)("span",{children:D.name}),(0,On.jsx)("small",{children:[D.employeeNo,D.building,D.position].filter(Boolean).join(" · ")})]},`${D.recordId}:${D.openId}`)):(0,On.jsx)("p",{children:"无匹配在职员工"}))]})]})}var mr=le(Re(),1),tu=le(Re(),1),C2=le(gu(),1),xt=le(Re(),1);function wa(r,o,{checkForDefaultPrevented:l=!0}={}){return function(i){if(r==null||r(i),l===!1||!i.defaultPrevented)return o==null?void 0:o(i)}}var Tn=le(Re(),1),Ov=le(ft(),1);function F2(r,o){let l=Tn.createContext(o),i=d=>{let{children:f,...h}=d,b=Tn.useMemo(()=>h,Object.values(h));return(0,Ov.jsx)(l.Provider,{value:b,children:f})};i.displayName=r+"Provider";function u(d){let f=Tn.useContext(l);if(f)return f;if(o!==void 0)return o;throw new Error(`\`${d}\` must be used within \`${r}\``)}return[i,u]}function D2(r,o=[]){let l=[];function i(d,f){let h=Tn.createContext(f),b=l.length;l=[...l,f];let v=y=>{var D;let{scope:k,children:B,...I}=y,x=((D=k==null?void 0:k[r])==null?void 0:D[b])||h,Q=Tn.useMemo(()=>I,Object.values(I));return(0,Ov.jsx)(x.Provider,{value:Q,children:B})};v.displayName=d+"Provider";function m(y,k){var x;let B=((x=k==null?void 0:k[r])==null?void 0:x[b])||h,I=Tn.useContext(B);if(I)return I;if(f!==void 0)return f;throw new Error(`\`${y}\` must be used within \`${d}\``)}return[v,m]}let u=()=>{let d=l.map(f=>Tn.createContext(f));return function(f){let h=(f==null?void 0:f[r])||d;return Tn.useMemo(()=>({[`__scope${r}`]:{...f,[r]:h}}),[f,h])}};return u.scopeName=r,[i,A2(u,...o)]}function A2(...r){let o=r[0];if(r.length===1)return o;let l=()=>{let i=r.map(u=>({useScope:u(),scopeName:u.scopeName}));return function(u){let d=i.reduce((f,{useScope:h,scopeName:b})=>{let v=h(u)[`__scope${b}`];return{...f,...v}},{});return Tn.useMemo(()=>({[`__scope${o.scopeName}`]:d}),[d])}};return l.scopeName=o.scopeName,l}var zv=le(Re(),1),B2=le(Re(),1),vi=globalThis!=null&&globalThis.document?B2.useLayoutEffect:()=>{},N2=zv[" useId ".trim().toString()]||(()=>{}),_2=0;function Ld(r){let[o,l]=zv.useState(N2());return vi(()=>{l(i=>i??String(_2++))},[r]),r||(o?`radix-${o}`:"")}var ya=le(Re(),1);le(Re(),1);var R2=ya[" useInsertionEffect ".trim().toString()]||vi;function j2({prop:r,defaultProp:o,onChange:l=()=>{},caller:i}){let[u,d,f]=O2({defaultProp:o,onChange:l}),h=r!==void 0,b=h?r:u;{let m=ya.useRef(r!==void 0);ya.useEffect(()=>{let y=m.current;y!==h&&console.warn(`${i} is changing from ${y?"controlled":"uncontrolled"} to ${h?"controlled":"uncontrolled"}. Components should not switch from controlled to uncontrolled (or vice versa). Decide between using a controlled or uncontrolled value for the lifetime of the component.`),m.current=h},[h,i])}let v=ya.useCallback(m=>{var y;if(h){let k=z2(m)?m(r):m;k!==r&&((y=f.current)==null||y.call(f,k))}else d(m)},[h,r,d,f]);return[b,v]}function O2({defaultProp:r,onChange:o}){let[l,i]=ya.useState(r),u=ya.useRef(l),d=ya.useRef(o);return R2(()=>{d.current=o},[o]),ya.useEffect(()=>{var f;u.current!==l&&((f=d.current)==null||f.call(d,l),u.current=l)},[l,u]),[l,i,d]}function z2(r){return typeof r=="function"}var Ht=le(Re(),1),P2=le(Re(),1),T2=le(gu(),1),gr=le(Re(),1),Gg=le(ft(),1);function L2(r){let o=I2(r),l=gr.forwardRef((i,u)=>{let{children:d,...f}=i,h=gr.Children.toArray(d),b=h.find($2);if(b){let v=b.props.children,m=h.map(y=>y===b?gr.Children.count(v)>1?gr.Children.only(null):gr.isValidElement(v)?v.props.children:null:y);return(0,Gg.jsx)(o,{...f,ref:u,children:gr.isValidElement(v)?gr.cloneElement(v,void 0,m):null})}return(0,Gg.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function I2(r){let o=gr.forwardRef((l,i)=>{let{children:u,...d}=l;if(gr.isValidElement(u)){let f=q2(u),h=U2(d,u.props);return u.type!==gr.Fragment&&(h.ref=i?bu(i,f):f),gr.cloneElement(u,h)}return gr.Children.count(u)>1?gr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var M2=Symbol("radix.slottable");function $2(r){return gr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===M2}function U2(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function q2(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var H2=le(ft(),1),V2=["a","button","div","form","h2","h3","img","input","label","li","nav","ol","p","select","span","svg","ul"],In=V2.reduce((r,o)=>{let l=L2(`Primitive.${o}`),i=P2.forwardRef((u,d)=>{let{asChild:f,...h}=u,b=f?l:o;return typeof window<"u"&&(window[Symbol.for("radix-ui")]=!0),(0,H2.jsx)(b,{...h,ref:d})});return i.displayName=`Primitive.${o}`,{...r,[o]:i}},{});function W2(r,o){r&&T2.flushSync(()=>r.dispatchEvent(o))}var Id=le(Re(),1);function bi(r){let o=Id.useRef(r);return Id.useEffect(()=>{o.current=r}),Id.useMemo(()=>(...l)=>{var i;return(i=o.current)==null?void 0:i.call(o,...l)},[])}var Q2=le(Re(),1);function K2(r,o=globalThis==null?void 0:globalThis.document){let l=bi(r);Q2.useEffect(()=>{let i=u=>{u.key==="Escape"&&l(u)};return o.addEventListener("keydown",i,{capture:!0}),()=>o.removeEventListener("keydown",i,{capture:!0})},[l,o])}var Pv=le(ft(),1),J2="DismissableLayer",nf="dismissableLayer.update",X2="dismissableLayer.pointerDownOutside",Y2="dismissableLayer.focusOutside",Zg,Tv=Ht.createContext({layers:new Set,layersWithOutsidePointerEventsDisabled:new Set,branches:new Set}),Lv=Ht.forwardRef((r,o)=>{let{disableOutsidePointerEvents:l=!1,onEscapeKeyDown:i,onPointerDownOutside:u,onFocusOutside:d,onInteractOutside:f,onDismiss:h,...b}=r,v=Ht.useContext(Tv),[m,y]=Ht.useState(null),k=(m==null?void 0:m.ownerDocument)??(globalThis==null?void 0:globalThis.document),[,B]=Ht.useState({}),I=oo(o,ne=>y(ne)),x=Array.from(v.layers),[Q]=[...v.layersWithOutsidePointerEventsDisabled].slice(-1),D=x.indexOf(Q),j=m?x.indexOf(m):-1,L=v.layersWithOutsidePointerEventsDisabled.size>0,V=j>=D,F=e6(ne=>{let J=ne.target,we=[...v.branches].some(se=>se.contains(J));!V||we||(u==null||u(ne),f==null||f(ne),ne.defaultPrevented||(h==null||h()))},k),oe=t6(ne=>{let J=ne.target;[...v.branches].some(we=>we.contains(J))||(d==null||d(ne),f==null||f(ne),ne.defaultPrevented||(h==null||h()))},k);return K2(ne=>{j===v.layers.size-1&&(i==null||i(ne),!ne.defaultPrevented&&h&&(ne.preventDefault(),h()))},k),Ht.useEffect(()=>{if(m)return l&&(v.layersWithOutsidePointerEventsDisabled.size===0&&(Zg=k.body.style.pointerEvents,k.body.style.pointerEvents="none"),v.layersWithOutsidePointerEventsDisabled.add(m)),v.layers.add(m),e0(),()=>{l&&v.layersWithOutsidePointerEventsDisabled.size===1&&(k.body.style.pointerEvents=Zg)}},[m,k,l,v]),Ht.useEffect(()=>()=>{m&&(v.layers.delete(m),v.layersWithOutsidePointerEventsDisabled.delete(m),e0())},[m,v]),Ht.useEffect(()=>{let ne=()=>B({});return document.addEventListener(nf,ne),()=>document.removeEventListener(nf,ne)},[]),(0,Pv.jsx)(In.div,{...b,ref:I,style:{pointerEvents:L?V?"auto":"none":void 0,...r.style},onFocusCapture:wa(r.onFocusCapture,oe.onFocusCapture),onBlurCapture:wa(r.onBlurCapture,oe.onBlurCapture),onPointerDownCapture:wa(r.onPointerDownCapture,F.onPointerDownCapture)})});Lv.displayName=J2;var G2="DismissableLayerBranch",Z2=Ht.forwardRef((r,o)=>{let l=Ht.useContext(Tv),i=Ht.useRef(null),u=oo(o,i);return Ht.useEffect(()=>{let d=i.current;if(d)return l.branches.add(d),()=>{l.branches.delete(d)}},[l.branches]),(0,Pv.jsx)(In.div,{...r,ref:u})});Z2.displayName=G2;function e6(r,o=globalThis==null?void 0:globalThis.document){let l=bi(r),i=Ht.useRef(!1),u=Ht.useRef(()=>{});return Ht.useEffect(()=>{let d=h=>{if(h.target&&!i.current){let b=function(){Iv(X2,l,v,{discrete:!0})},v={originalEvent:h};h.pointerType==="touch"?(o.removeEventListener("click",u.current),u.current=b,o.addEventListener("click",u.current,{once:!0})):b()}else o.removeEventListener("click",u.current);i.current=!1},f=window.setTimeout(()=>{o.addEventListener("pointerdown",d)},0);return()=>{window.clearTimeout(f),o.removeEventListener("pointerdown",d),o.removeEventListener("click",u.current)}},[o,l]),{onPointerDownCapture:()=>i.current=!0}}function t6(r,o=globalThis==null?void 0:globalThis.document){let l=bi(r),i=Ht.useRef(!1);return Ht.useEffect(()=>{let u=d=>{d.target&&!i.current&&Iv(Y2,l,{originalEvent:d},{discrete:!1})};return o.addEventListener("focusin",u),()=>o.removeEventListener("focusin",u)},[o,l]),{onFocusCapture:()=>i.current=!0,onBlurCapture:()=>i.current=!1}}function e0(){let r=new CustomEvent(nf);document.dispatchEvent(r)}function Iv(r,o,l,{discrete:i}){let u=l.originalEvent.target,d=new CustomEvent(r,{bubbles:!1,cancelable:!0,detail:l});o&&u.addEventListener(r,o,{once:!0}),i?W2(u,d):u.dispatchEvent(d)}var Ja=le(Re(),1),r6=le(ft(),1),Md="focusScope.autoFocusOnMount",$d="focusScope.autoFocusOnUnmount",t0={bubbles:!1,cancelable:!0},n6="FocusScope",Mv=Ja.forwardRef((r,o)=>{let{loop:l=!1,trapped:i=!1,onMountAutoFocus:u,onUnmountAutoFocus:d,...f}=r,[h,b]=Ja.useState(null),v=bi(u),m=bi(d),y=Ja.useRef(null),k=oo(o,x=>b(x)),B=Ja.useRef({paused:!1,pause(){this.paused=!0},resume(){this.paused=!1}}).current;Ja.useEffect(()=>{if(i){let x=function(L){if(B.paused||!h)return;let V=L.target;h.contains(V)?y.current=V:ba(y.current,{select:!0})},Q=function(L){if(B.paused||!h)return;let V=L.relatedTarget;V!==null&&(h.contains(V)||ba(y.current,{select:!0}))},D=function(L){if(document.activeElement===document.body)for(let V of L)V.removedNodes.length>0&&ba(h)};document.addEventListener("focusin",x),document.addEventListener("focusout",Q);let j=new MutationObserver(D);return h&&j.observe(h,{childList:!0,subtree:!0}),()=>{document.removeEventListener("focusin",x),document.removeEventListener("focusout",Q),j.disconnect()}}},[i,h,B.paused]),Ja.useEffect(()=>{if(h){n0.add(B);let x=document.activeElement;if(!h.contains(x)){let Q=new CustomEvent(Md,t0);h.addEventListener(Md,v),h.dispatchEvent(Q),Q.defaultPrevented||(a6(u6($v(h)),{select:!0}),document.activeElement===x&&ba(h))}return()=>{h.removeEventListener(Md,v),setTimeout(()=>{let Q=new CustomEvent($d,t0);h.addEventListener($d,m),h.dispatchEvent(Q),Q.defaultPrevented||ba(x??document.body,{select:!0}),h.removeEventListener($d,m),n0.remove(B)},0)}}},[h,v,m,B]);let I=Ja.useCallback(x=>{if(!l&&!i||B.paused)return;let Q=x.key==="Tab"&&!x.altKey&&!x.ctrlKey&&!x.metaKey,D=document.activeElement;if(Q&&D){let j=x.currentTarget,[L,V]=o6(j);L&&V?!x.shiftKey&&D===V?(x.preventDefault(),l&&ba(L,{select:!0})):x.shiftKey&&D===L&&(x.preventDefault(),l&&ba(V,{select:!0})):D===j&&x.preventDefault()}},[l,i,B.paused]);return(0,r6.jsx)(In.div,{tabIndex:-1,...f,ref:k,onKeyDown:I})});Mv.displayName=n6;function a6(r,{select:o=!1}={}){let l=document.activeElement;for(let i of r)if(ba(i,{select:o}),document.activeElement!==l)return}function o6(r){let o=$v(r),l=r0(o,r),i=r0(o.reverse(),r);return[l,i]}function $v(r){let o=[],l=document.createTreeWalker(r,NodeFilter.SHOW_ELEMENT,{acceptNode:i=>{let u=i.tagName==="INPUT"&&i.type==="hidden";return i.disabled||i.hidden||u?NodeFilter.FILTER_SKIP:i.tabIndex>=0?NodeFilter.FILTER_ACCEPT:NodeFilter.FILTER_SKIP}});for(;l.nextNode();)o.push(l.currentNode);return o}function r0(r,o){for(let l of r)if(!l6(l,{upTo:o}))return l}function l6(r,{upTo:o}){if(getComputedStyle(r).visibility==="hidden")return!0;for(;r;){if(o!==void 0&&r===o)return!1;if(getComputedStyle(r).display==="none")return!0;r=r.parentElement}return!1}function i6(r){return r instanceof HTMLInputElement&&"select"in r}function ba(r,{select:o=!1}={}){if(r&&r.focus){let l=document.activeElement;r.focus({preventScroll:!0}),r!==l&&i6(r)&&o&&r.select()}}var n0=s6();function s6(){let r=[];return{add(o){let l=r[0];o!==l&&(l==null||l.pause()),r=a0(r,o),r.unshift(o)},remove(o){var l;r=a0(r,o),(l=r[0])==null||l.resume()}}}function a0(r,o){let l=[...r],i=l.indexOf(o);return i!==-1&&l.splice(i,1),l}function u6(r){return r.filter(o=>o.tagName!=="A")}var o0=le(Re(),1),c6=le(gu(),1),d6=le(ft(),1),f6="Portal",Uv=o0.forwardRef((r,o)=>{var h;let{container:l,...i}=r,[u,d]=o0.useState(!1);vi(()=>d(!0),[]);let f=l||u&&((h=globalThis==null?void 0:globalThis.document)==null?void 0:h.body);return f?c6.default.createPortal((0,d6.jsx)(In.div,{...i,ref:o}),f):null});Uv.displayName=f6;var ka=le(Re(),1),p6=le(Re(),1);function h6(r,o){return p6.useReducer((l,i)=>o[l][i]??l,r)}var Eu=r=>{let{present:o,children:l}=r,i=m6(o),u=typeof l=="function"?l({present:i.isPresent}):ka.Children.only(l),d=oo(i.ref,g6(u));return typeof l=="function"||i.isPresent?ka.cloneElement(u,{ref:d}):null};Eu.displayName="Presence";function m6(r){let[o,l]=ka.useState(),i=ka.useRef(null),u=ka.useRef(r),d=ka.useRef("none"),f=r?"mounted":"unmounted",[h,b]=h6(f,{mounted:{UNMOUNT:"unmounted",ANIMATION_OUT:"unmountSuspended"},unmountSuspended:{MOUNT:"mounted",ANIMATION_END:"unmounted"},unmounted:{MOUNT:"mounted"}});return ka.useEffect(()=>{let v=Qs(i.current);d.current=h==="mounted"?v:"none"},[h]),vi(()=>{let v=i.current,m=u.current;if(m!==r){let y=d.current,k=Qs(v);r?b("MOUNT"):k==="none"||(v==null?void 0:v.display)==="none"?b("UNMOUNT"):b(m&&y!==k?"ANIMATION_OUT":"UNMOUNT"),u.current=r}},[r,b]),vi(()=>{if(o){let v,m=o.ownerDocument.defaultView??window,y=B=>{let I=Qs(i.current).includes(CSS.escape(B.animationName));if(B.target===o&&I&&(b("ANIMATION_END"),!u.current)){let x=o.style.animationFillMode;o.style.animationFillMode="forwards",v=m.setTimeout(()=>{o.style.animationFillMode==="forwards"&&(o.style.animationFillMode=x)})}},k=B=>{B.target===o&&(d.current=Qs(i.current))};return o.addEventListener("animationstart",k),o.addEventListener("animationcancel",y),o.addEventListener("animationend",y),()=>{m.clearTimeout(v),o.removeEventListener("animationstart",k),o.removeEventListener("animationcancel",y),o.removeEventListener("animationend",y)}}else b("ANIMATION_END")},[o,b]),{isPresent:["mounted","unmountSuspended"].includes(h),ref:ka.useCallback(v=>{i.current=v?getComputedStyle(v):null,l(v)},[])}}function Qs(r){return(r==null?void 0:r.animationName)||"none"}function g6(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var v6=le(Re(),1),Ud=0;function b6(){v6.useEffect(()=>{let r=document.querySelectorAll("[data-radix-focus-guard]");return document.body.insertAdjacentElement("afterbegin",r[0]??l0()),document.body.insertAdjacentElement("beforeend",r[1]??l0()),Ud++,()=>{Ud===1&&document.querySelectorAll("[data-radix-focus-guard]").forEach(o=>o.remove()),Ud--}},[])}function l0(){let r=document.createElement("span");return r.setAttribute("data-radix-focus-guard",""),r.tabIndex=0,r.style.outline="none",r.style.opacity="0",r.style.position="fixed",r.style.pointerEvents="none",r}var ln=function(){return ln=Object.assign||function(r){for(var o,l=1,i=arguments.length;l<i;l++){o=arguments[l];for(var u in o)Object.prototype.hasOwnProperty.call(o,u)&&(r[u]=o[u])}return r},ln.apply(this,arguments)};function qv(r,o){var l={};for(var i in r)Object.prototype.hasOwnProperty.call(r,i)&&o.indexOf(i)<0&&(l[i]=r[i]);if(r!=null&&typeof Object.getOwnPropertySymbols=="function")for(var u=0,i=Object.getOwnPropertySymbols(r);u<i.length;u++)o.indexOf(i[u])<0&&Object.prototype.propertyIsEnumerable.call(r,i[u])&&(l[i[u]]=r[i[u]]);return l}function k6(r,o,l){for(var i=0,u=o.length,d;i<u;i++)(d||!(i in o))&&(d||(d=Array.prototype.slice.call(o,0,i)),d[i]=o[i]);return r.concat(d||Array.prototype.slice.call(o))}var i0=le(Re()),zn=le(Re()),ru="right-scroll-bar-position",nu="width-before-scroll-bar",y6="with-scroll-bars-hidden",w6="--removed-body-scroll-bar-size";function qd(r,o){return typeof r=="function"?r(o):r&&(r.current=o),r}var x6=le(Re());function E6(r,o){var l=(0,x6.useState)(function(){return{value:r,callback:o,facade:{get current(){return l.value},set current(i){var u=l.value;u!==i&&(l.value=i,l.callback(i,u))}}}})[0];return l.callback=o,l.facade}var s0=le(Re()),S6=typeof window<"u"?s0.useLayoutEffect:s0.useEffect,u0=new WeakMap;function C6(r,o){var l=E6(null,function(i){return r.forEach(function(u){return qd(u,i)})});return S6(function(){var i=u0.get(l);if(i){var u=new Set(i),d=new Set(r),f=l.current;u.forEach(function(h){d.has(h)||qd(h,null)}),d.forEach(function(h){u.has(h)||qd(h,f)})}u0.set(l,r)},[r]),l}function F6(r){return r}function D6(r,o){o===void 0&&(o=F6);var l=[],i=!1,u={read:function(){if(i)throw new Error("Sidecar: could not `read` from an `assigned` medium. `read` could be used only with `useMedium`.");return l.length?l[l.length-1]:r},useMedium:function(d){var f=o(d,i);return l.push(f),function(){l=l.filter(function(h){return h!==f})}},assignSyncMedium:function(d){for(i=!0;l.length;){var f=l;l=[],f.forEach(d)}l={push:function(h){return d(h)},filter:function(){return l}}},assignMedium:function(d){i=!0;var f=[];if(l.length){var h=l;l=[],h.forEach(d),f=l}var b=function(){var m=f;f=[],m.forEach(d)},v=function(){return Promise.resolve().then(b)};v(),l={push:function(m){f.push(m),v()},filter:function(m){return f=f.filter(m),l}}}};return u}function A6(r){r===void 0&&(r={});var o=D6(null);return o.options=ln({async:!0,ssr:!1},r),o}var B6=le(Re()),Hv=function(r){var o=r.sideCar,l=qv(r,["sideCar"]);if(!o)throw new Error("Sidecar: please provide `sideCar` property to import the right car");var i=o.read();if(!i)throw new Error("Sidecar medium not found");return B6.createElement(i,ln({},l))};Hv.isSideCarExport=!0;function N6(r,o){return r.useMedium(o),Hv}var Vv=A6(),Hd=function(){},Su=zn.forwardRef(function(r,o){var l=zn.useRef(null),i=zn.useState({onScrollCapture:Hd,onWheelCapture:Hd,onTouchMoveCapture:Hd}),u=i[0],d=i[1],f=r.forwardProps,h=r.children,b=r.className,v=r.removeScrollBar,m=r.enabled,y=r.shards,k=r.sideCar,B=r.noRelative,I=r.noIsolation,x=r.inert,Q=r.allowPinchZoom,D=r.as,j=D===void 0?"div":D,L=r.gapMode,V=qv(r,["forwardProps","children","className","removeScrollBar","enabled","shards","sideCar","noRelative","noIsolation","inert","allowPinchZoom","as","gapMode"]),F=k,oe=C6([l,o]),ne=ln(ln({},V),u);return zn.createElement(zn.Fragment,null,m&&zn.createElement(F,{sideCar:Vv,removeScrollBar:v,shards:y,noRelative:B,noIsolation:I,inert:x,setCallbacks:d,allowPinchZoom:!!Q,lockRef:l,gapMode:L}),f?zn.cloneElement(zn.Children.only(h),ln(ln({},ne),{ref:oe})):zn.createElement(j,ln({},ne,{className:b,ref:oe}),h))});Su.defaultProps={enabled:!0,removeScrollBar:!0,inert:!1};Su.classNames={fullWidth:nu,zeroRight:ru};var zt=le(Re()),af=le(Re()),_6=le(Re()),R6=function(){if(typeof __webpack_nonce__<"u")return __webpack_nonce__};function j6(){if(!document)return null;var r=document.createElement("style");r.type="text/css";var o=R6();return o&&r.setAttribute("nonce",o),r}function O6(r,o){r.styleSheet?r.styleSheet.cssText=o:r.appendChild(document.createTextNode(o))}function z6(r){var o=document.head||document.getElementsByTagName("head")[0];o.appendChild(r)}var P6=function(){var r=0,o=null;return{add:function(l){r==0&&(o=j6())&&(O6(o,l),z6(o)),r++},remove:function(){r--,!r&&o&&(o.parentNode&&o.parentNode.removeChild(o),o=null)}}},T6=function(){var r=P6();return function(o,l){_6.useEffect(function(){return r.add(o),function(){r.remove()}},[o&&l])}},Wv=function(){var r=T6(),o=function(l){var i=l.styles,u=l.dynamic;return r(i,u),null};return o},L6={left:0,top:0,right:0,gap:0},Vd=function(r){return parseInt(r||"",10)||0},I6=function(r){var o=window.getComputedStyle(document.body),l=o[r==="padding"?"paddingLeft":"marginLeft"],i=o[r==="padding"?"paddingTop":"marginTop"],u=o[r==="padding"?"paddingRight":"marginRight"];return[Vd(l),Vd(i),Vd(u)]},M6=function(r){if(r===void 0&&(r="margin"),typeof window>"u")return L6;var o=I6(r),l=document.documentElement.clientWidth,i=window.innerWidth;return{left:o[0],top:o[1],right:o[2],gap:Math.max(0,i-l+o[2]-o[0])}},$6=Wv(),nl="data-scroll-locked",U6=function(r,o,l,i){var u=r.left,d=r.top,f=r.right,h=r.gap;return l===void 0&&(l="margin"),`
  .`.concat(y6,` {
   overflow: hidden `).concat(i,`;
   padding-right: `).concat(h,"px ").concat(i,`;
  }
  body[`).concat(nl,`] {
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
  
  .`).concat(ru,` {
    right: `).concat(h,"px ").concat(i,`;
  }
  
  .`).concat(nu,` {
    margin-right: `).concat(h,"px ").concat(i,`;
  }
  
  .`).concat(ru," .").concat(ru,` {
    right: 0 `).concat(i,`;
  }
  
  .`).concat(nu," .").concat(nu,` {
    margin-right: 0 `).concat(i,`;
  }
  
  body[`).concat(nl,`] {
    `).concat(w6,": ").concat(h,`px;
  }
`)},c0=function(){var r=parseInt(document.body.getAttribute(nl)||"0",10);return isFinite(r)?r:0},q6=function(){af.useEffect(function(){return document.body.setAttribute(nl,(c0()+1).toString()),function(){var r=c0()-1;r<=0?document.body.removeAttribute(nl):document.body.setAttribute(nl,r.toString())}},[])},H6=function(r){var o=r.noRelative,l=r.noImportant,i=r.gapMode,u=i===void 0?"margin":i;q6();var d=af.useMemo(function(){return M6(u)},[u]);return af.createElement($6,{styles:U6(d,!o,u,l?"":"!important")})},of=!1;if(typeof window<"u")try{di=Object.defineProperty({},"passive",{get:function(){return of=!0,!0}}),window.addEventListener("test",di,di),window.removeEventListener("test",di,di)}catch{of=!1}var di,Go=of?{passive:!1}:!1,V6=function(r){return r.tagName==="TEXTAREA"},Qv=function(r,o){if(!(r instanceof Element))return!1;var l=window.getComputedStyle(r);return l[o]!=="hidden"&&!(l.overflowY===l.overflowX&&!V6(r)&&l[o]==="visible")},W6=function(r){return Qv(r,"overflowY")},Q6=function(r){return Qv(r,"overflowX")},d0=function(r,o){var l=o.ownerDocument,i=o;do{typeof ShadowRoot<"u"&&i instanceof ShadowRoot&&(i=i.host);var u=Kv(r,i);if(u){var d=Jv(r,i),f=d[1],h=d[2];if(f>h)return!0}i=i.parentNode}while(i&&i!==l.body);return!1},K6=function(r){var o=r.scrollTop,l=r.scrollHeight,i=r.clientHeight;return[o,l,i]},J6=function(r){var o=r.scrollLeft,l=r.scrollWidth,i=r.clientWidth;return[o,l,i]},Kv=function(r,o){return r==="v"?W6(o):Q6(o)},Jv=function(r,o){return r==="v"?K6(o):J6(o)},X6=function(r,o){return r==="h"&&o==="rtl"?-1:1},Y6=function(r,o,l,i,u){var d=X6(r,window.getComputedStyle(o).direction),f=d*i,h=l.target,b=o.contains(h),v=!1,m=f>0,y=0,k=0;do{if(!h)break;var B=Jv(r,h),I=B[0],x=B[1],Q=B[2],D=x-Q-d*I;(I||D)&&Kv(r,h)&&(y+=D,k+=I);var j=h.parentNode;h=j&&j.nodeType===Node.DOCUMENT_FRAGMENT_NODE?j.host:j}while(!b&&h!==document.body||b&&(o.contains(h)||o===h));return(m&&Math.abs(y)<1||!m&&Math.abs(k)<1)&&(v=!0),v},Ks=function(r){return"changedTouches"in r?[r.changedTouches[0].clientX,r.changedTouches[0].clientY]:[0,0]},f0=function(r){return[r.deltaX,r.deltaY]},p0=function(r){return r&&"current"in r?r.current:r},G6=function(r,o){return r[0]===o[0]&&r[1]===o[1]},Z6=function(r){return`
  .block-interactivity-`.concat(r,` {pointer-events: none;}
  .allow-interactivity-`).concat(r,` {pointer-events: all;}
`)},eE=0,Zo=[];function tE(r){var o=zt.useRef([]),l=zt.useRef([0,0]),i=zt.useRef(),u=zt.useState(eE++)[0],d=zt.useState(Wv)[0],f=zt.useRef(r);zt.useEffect(function(){f.current=r},[r]),zt.useEffect(function(){if(r.inert){document.body.classList.add("block-interactivity-".concat(u));var x=k6([r.lockRef.current],(r.shards||[]).map(p0)).filter(Boolean);return x.forEach(function(Q){return Q.classList.add("allow-interactivity-".concat(u))}),function(){document.body.classList.remove("block-interactivity-".concat(u)),x.forEach(function(Q){return Q.classList.remove("allow-interactivity-".concat(u))})}}},[r.inert,r.lockRef.current,r.shards]);var h=zt.useCallback(function(x,Q){if("touches"in x&&x.touches.length===2||x.type==="wheel"&&x.ctrlKey)return!f.current.allowPinchZoom;var D=Ks(x),j=l.current,L="deltaX"in x?x.deltaX:j[0]-D[0],V="deltaY"in x?x.deltaY:j[1]-D[1],F,oe=x.target,ne=Math.abs(L)>Math.abs(V)?"h":"v";if("touches"in x&&ne==="h"&&oe.type==="range")return!1;var J=window.getSelection(),we=J&&J.anchorNode,se=we?we===oe||we.contains(oe):!1;if(se)return!1;var pe=d0(ne,oe);if(!pe)return!0;if(pe?F=ne:(F=ne==="v"?"h":"v",pe=d0(ne,oe)),!pe)return!1;if(!i.current&&"changedTouches"in x&&(L||V)&&(i.current=F),!F)return!0;var De=i.current||F;return Y6(De,Q,x,De==="h"?L:V)},[]),b=zt.useCallback(function(x){var Q=x;if(!(!Zo.length||Zo[Zo.length-1]!==d)){var D="deltaY"in Q?f0(Q):Ks(Q),j=o.current.filter(function(F){return F.name===Q.type&&(F.target===Q.target||Q.target===F.shadowParent)&&G6(F.delta,D)})[0];if(j&&j.should){Q.cancelable&&Q.preventDefault();return}if(!j){var L=(f.current.shards||[]).map(p0).filter(Boolean).filter(function(F){return F.contains(Q.target)}),V=L.length>0?h(Q,L[0]):!f.current.noIsolation;V&&Q.cancelable&&Q.preventDefault()}}},[]),v=zt.useCallback(function(x,Q,D,j){var L={name:x,delta:Q,target:D,should:j,shadowParent:rE(D)};o.current.push(L),setTimeout(function(){o.current=o.current.filter(function(V){return V!==L})},1)},[]),m=zt.useCallback(function(x){l.current=Ks(x),i.current=void 0},[]),y=zt.useCallback(function(x){v(x.type,f0(x),x.target,h(x,r.lockRef.current))},[]),k=zt.useCallback(function(x){v(x.type,Ks(x),x.target,h(x,r.lockRef.current))},[]);zt.useEffect(function(){return Zo.push(d),r.setCallbacks({onScrollCapture:y,onWheelCapture:y,onTouchMoveCapture:k}),document.addEventListener("wheel",b,Go),document.addEventListener("touchmove",b,Go),document.addEventListener("touchstart",m,Go),function(){Zo=Zo.filter(function(x){return x!==d}),document.removeEventListener("wheel",b,Go),document.removeEventListener("touchmove",b,Go),document.removeEventListener("touchstart",m,Go)}},[]);var B=r.removeScrollBar,I=r.inert;return zt.createElement(zt.Fragment,null,I?zt.createElement(d,{styles:Z6(u)}):null,B?zt.createElement(H6,{noRelative:r.noRelative,gapMode:r.gapMode}):null)}function rE(r){for(var o=null;r!==null;)r instanceof ShadowRoot&&(o=r.host,r=r.host),r=r.parentNode;return o}var nE=N6(Vv,tE),Xv=i0.forwardRef(function(r,o){return i0.createElement(Su,ln({},r,{ref:o,sideCar:nE}))});Xv.classNames=Su.classNames;var aE=Xv,oE=function(r){if(typeof document>"u")return null;var o=Array.isArray(r)?r[0]:r;return o.ownerDocument.body},el=new WeakMap,Js=new WeakMap,Xs={},Wd=0,Yv=function(r){return r&&(r.host||Yv(r.parentNode))},lE=function(r,o){return o.map(function(l){if(r.contains(l))return l;var i=Yv(l);return i&&r.contains(i)?i:(console.error("aria-hidden",l,"in not contained inside",r,". Doing nothing"),null)}).filter(function(l){return!!l})},iE=function(r,o,l,i){var u=lE(o,Array.isArray(r)?r:[r]);Xs[l]||(Xs[l]=new WeakMap);var d=Xs[l],f=[],h=new Set,b=new Set(u),v=function(y){!y||h.has(y)||(h.add(y),v(y.parentNode))};u.forEach(v);var m=function(y){!y||b.has(y)||Array.prototype.forEach.call(y.children,function(k){if(h.has(k))m(k);else try{var B=k.getAttribute(i),I=B!==null&&B!=="false",x=(el.get(k)||0)+1,Q=(d.get(k)||0)+1;el.set(k,x),d.set(k,Q),f.push(k),x===1&&I&&Js.set(k,!0),Q===1&&k.setAttribute(l,"true"),I||k.setAttribute(i,"true")}catch(D){console.error("aria-hidden: cannot operate on ",k,D)}})};return m(o),h.clear(),Wd++,function(){f.forEach(function(y){var k=el.get(y)-1,B=d.get(y)-1;el.set(y,k),d.set(y,B),k||(Js.has(y)||y.removeAttribute(i),Js.delete(y)),B||y.removeAttribute(l)}),Wd--,Wd||(el=new WeakMap,el=new WeakMap,Js=new WeakMap,Xs={})}},sE=function(r,o,l){l===void 0&&(l="data-aria-hidden");var i=Array.from(Array.isArray(r)?r:[r]),u=o||oE(r);return u?(i.push.apply(i,Array.from(u.querySelectorAll("[aria-live], script"))),iE(i,u,l,"aria-hidden")):function(){return null}},vr=le(Re(),1),h0=le(ft(),1);function uE(r){let o=cE(r),l=vr.forwardRef((i,u)=>{let{children:d,...f}=i,h=vr.Children.toArray(d),b=h.find(fE);if(b){let v=b.props.children,m=h.map(y=>y===b?vr.Children.count(v)>1?vr.Children.only(null):vr.isValidElement(v)?v.props.children:null:y);return(0,h0.jsx)(o,{...f,ref:u,children:vr.isValidElement(v)?vr.cloneElement(v,void 0,m):null})}return(0,h0.jsx)(o,{...f,ref:u,children:d})});return l.displayName=`${r}.Slot`,l}function cE(r){let o=vr.forwardRef((l,i)=>{let{children:u,...d}=l;if(vr.isValidElement(u)){let f=hE(u),h=pE(d,u.props);return u.type!==vr.Fragment&&(h.ref=i?bu(i,f):f),vr.cloneElement(u,h)}return vr.Children.count(u)>1?vr.Children.only(null):null});return o.displayName=`${r}.SlotClone`,o}var dE=Symbol("radix.slottable");function fE(r){return vr.isValidElement(r)&&typeof r.type=="function"&&"__radixId"in r.type&&r.type.__radixId===dE}function pE(r,o){let l={...o};for(let i in o){let u=r[i],d=o[i];/^on[A-Z]/.test(i)?u&&d?l[i]=(...f)=>{let h=d(...f);return u(...f),h}:u&&(l[i]=u):i==="style"?l[i]={...u,...d}:i==="className"&&(l[i]=[u,d].filter(Boolean).join(" "))}return{...r,...l}}function hE(r){var i,u;let o=(i=Object.getOwnPropertyDescriptor(r.props,"ref"))==null?void 0:i.get,l=o&&"isReactWarning"in o&&o.isReactWarning;return l?r.ref:(o=(u=Object.getOwnPropertyDescriptor(r,"ref"))==null?void 0:u.get,l=o&&"isReactWarning"in o&&o.isReactWarning,l?r.props.ref:r.props.ref||r.ref)}var ct=le(ft(),1),Cu="Dialog",[Gv]=D2(Cu),[mE,Zr]=Gv(Cu),Zv=r=>{let{__scopeDialog:o,children:l,open:i,defaultOpen:u,onOpenChange:d,modal:f=!0}=r,h=xt.useRef(null),b=xt.useRef(null),[v,m]=j2({prop:i,defaultProp:u??!1,onChange:d,caller:Cu});return(0,ct.jsx)(mE,{scope:o,triggerRef:h,contentRef:b,contentId:Ld(),titleId:Ld(),descriptionId:Ld(),open:v,onOpenChange:m,onOpenToggle:xt.useCallback(()=>m(y=>!y),[m]),modal:f,children:l})};Zv.displayName=Cu;var eb="DialogTrigger",gE=xt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=Zr(eb,l),d=oo(o,u.triggerRef);return(0,ct.jsx)(In.button,{type:"button","aria-haspopup":"dialog","aria-expanded":u.open,"aria-controls":u.contentId,"data-state":Ff(u.open),...i,ref:d,onClick:wa(r.onClick,u.onOpenToggle)})});gE.displayName=eb;var Sf="DialogPortal",[vE,tb]=Gv(Sf,{forceMount:void 0}),rb=r=>{let{__scopeDialog:o,forceMount:l,children:i,container:u}=r,d=Zr(Sf,o);return(0,ct.jsx)(vE,{scope:o,forceMount:l,children:xt.Children.map(i,f=>(0,ct.jsx)(Eu,{present:l||d.open,children:(0,ct.jsx)(Uv,{asChild:!0,container:u,children:f})}))})};rb.displayName=Sf;var fu="DialogOverlay",nb=xt.forwardRef((r,o)=>{let l=tb(fu,r.__scopeDialog),{forceMount:i=l.forceMount,...u}=r,d=Zr(fu,r.__scopeDialog);return d.modal?(0,ct.jsx)(Eu,{present:i||d.open,children:(0,ct.jsx)(kE,{...u,ref:o})}):null});nb.displayName=fu;var bE=uE("DialogOverlay.RemoveScroll"),kE=xt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=Zr(fu,l);return(0,ct.jsx)(aE,{as:bE,allowPinchZoom:!0,shards:[u.contentRef],children:(0,ct.jsx)(In.div,{"data-state":Ff(u.open),...i,ref:o,style:{pointerEvents:"auto",...i.style}})})}),ao="DialogContent",ab=xt.forwardRef((r,o)=>{let l=tb(ao,r.__scopeDialog),{forceMount:i=l.forceMount,...u}=r,d=Zr(ao,r.__scopeDialog);return(0,ct.jsx)(Eu,{present:i||d.open,children:d.modal?(0,ct.jsx)(yE,{...u,ref:o}):(0,ct.jsx)(wE,{...u,ref:o})})});ab.displayName=ao;var yE=xt.forwardRef((r,o)=>{let l=Zr(ao,r.__scopeDialog),i=xt.useRef(null),u=oo(o,l.contentRef,i);return xt.useEffect(()=>{let d=i.current;if(d)return sE(d)},[]),(0,ct.jsx)(ob,{...r,ref:u,trapFocus:l.open,disableOutsidePointerEvents:!0,onCloseAutoFocus:wa(r.onCloseAutoFocus,d=>{var f;d.preventDefault(),(f=l.triggerRef.current)==null||f.focus()}),onPointerDownOutside:wa(r.onPointerDownOutside,d=>{let f=d.detail.originalEvent,h=f.button===0&&f.ctrlKey===!0;(f.button===2||h)&&d.preventDefault()}),onFocusOutside:wa(r.onFocusOutside,d=>d.preventDefault())})}),wE=xt.forwardRef((r,o)=>{let l=Zr(ao,r.__scopeDialog),i=xt.useRef(!1),u=xt.useRef(!1);return(0,ct.jsx)(ob,{...r,ref:o,trapFocus:!1,disableOutsidePointerEvents:!1,onCloseAutoFocus:d=>{var f,h;(f=r.onCloseAutoFocus)==null||f.call(r,d),d.defaultPrevented||(i.current||((h=l.triggerRef.current)==null||h.focus()),d.preventDefault()),i.current=!1,u.current=!1},onInteractOutside:d=>{var h,b;(h=r.onInteractOutside)==null||h.call(r,d),d.defaultPrevented||(i.current=!0,d.detail.originalEvent.type==="pointerdown"&&(u.current=!0));let f=d.target;(b=l.triggerRef.current)!=null&&b.contains(f)&&d.preventDefault(),d.detail.originalEvent.type==="focusin"&&u.current&&d.preventDefault()}})}),ob=xt.forwardRef((r,o)=>{let{__scopeDialog:l,trapFocus:i,onOpenAutoFocus:u,onCloseAutoFocus:d,...f}=r,h=Zr(ao,l),b=xt.useRef(null),v=oo(o,b);return b6(),(0,ct.jsxs)(ct.Fragment,{children:[(0,ct.jsx)(Mv,{asChild:!0,loop:!0,trapped:i,onMountAutoFocus:u,onUnmountAutoFocus:d,children:(0,ct.jsx)(Lv,{role:"dialog",id:h.contentId,"aria-describedby":h.descriptionId,"aria-labelledby":h.titleId,"data-state":Ff(h.open),...f,ref:v,onDismiss:()=>h.onOpenChange(!1)})}),(0,ct.jsxs)(ct.Fragment,{children:[(0,ct.jsx)(xE,{titleId:h.titleId}),(0,ct.jsx)(SE,{contentRef:b,descriptionId:h.descriptionId})]})]})}),Cf="DialogTitle",lb=xt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=Zr(Cf,l);return(0,ct.jsx)(In.h2,{id:u.titleId,...i,ref:o})});lb.displayName=Cf;var ib="DialogDescription",sb=xt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=Zr(ib,l);return(0,ct.jsx)(In.p,{id:u.descriptionId,...i,ref:o})});sb.displayName=ib;var ub="DialogClose",cb=xt.forwardRef((r,o)=>{let{__scopeDialog:l,...i}=r,u=Zr(ub,l);return(0,ct.jsx)(In.button,{type:"button",...i,ref:o,onClick:wa(r.onClick,()=>u.onOpenChange(!1))})});cb.displayName=ub;function Ff(r){return r?"open":"closed"}var db="DialogTitleWarning",[m7,fb]=F2(db,{contentName:ao,titleName:Cf,docsSlug:"dialog"}),xE=({titleId:r})=>{let o=fb(db),l=`\`${o.contentName}\` requires a \`${o.titleName}\` for the component to be accessible for screen reader users.

If you want to hide the \`${o.titleName}\`, you can wrap it with our VisuallyHidden component.

For more information, see https://radix-ui.com/primitives/docs/components/${o.docsSlug}`;return xt.useEffect(()=>{r&&(document.getElementById(r)||console.error(l))},[l,r]),null},EE="DialogDescriptionWarning",SE=({contentRef:r,descriptionId:o})=>{let l=`Warning: Missing \`Description\` or \`aria-describedby={undefined}\` for {${fb(EE).contentName}}.`;return xt.useEffect(()=>{var u;let i=(u=r.current)==null?void 0:u.getAttribute("aria-describedby");o&&i&&(document.getElementById(o)||console.warn(l))},[l,r,o]),null},CE=Zv,FE=rb,DE=nb,AE=ab,BE=lb,NE=sb,_E=cb,Nr=le(ft(),1);function Df({...r}){return(0,Nr.jsx)(CE,{"data-slot":"dialog",...r})}function RE({...r}){let o=tu.useContext(pf);return o?(0,Nr.jsx)(FE,{"data-slot":"dialog-portal",container:o,...r}):null}function jE({children:r}){let o=tu.useContext(pf),[l,i]=tu.useState(!1);return tu.useEffect(()=>i(!0),[]),l&&o?(0,C2.createPortal)(r,o):null}function OE({className:r,...o}){return(0,Nr.jsx)(DE,{"data-slot":"dialog-overlay",className:or("data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 motion-reduce:!animate-none fixed inset-0 z-50 bg-black/50",r),...o})}function Af({className:r,children:o,showCloseButton:l=!0,singleContainer:i=!1,...u}){return(0,Nr.jsxs)(i?jE:RE,{"data-slot":"dialog-portal",children:[(0,Nr.jsx)(OE,{}),(0,Nr.jsxs)(AE,{"data-slot":"dialog-content",className:or("bg-background data-[state=open]:animate-in data-[state=closed]:animate-out data-[state=closed]:fade-out-0 data-[state=open]:fade-in-0 data-[state=closed]:zoom-out-95 data-[state=open]:zoom-in-95 motion-reduce:!animate-none fixed top-[50%] left-[50%] z-50 grid w-full max-sm:max-w-[calc(100%-2rem)] translate-x-[-50%] translate-y-[-50%] gap-4 rounded-lg border p-6 shadow-lg duration-200 max-w-lg",r),...u,children:[o,l&&(0,Nr.jsxs)(_E,{"data-slot":"dialog-close",className:"ring-offset-background focus:ring-ring data-[state=open]:bg-accent data-[state=open]:text-muted-foreground absolute top-4 right-4 rounded-xs opacity-70 transition-opacity enabled:hover:opacity-100 focus:ring-2 focus:ring-offset-2 focus:outline-hidden disabled:cursor-not-allowed [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-4",children:[(0,Nr.jsx)(Bv,{}),(0,Nr.jsx)("span",{className:"sr-only",children:"Close"})]})]})]})}function zE({className:r,...o}){return(0,Nr.jsx)("div",{"data-slot":"dialog-header",className:or("flex flex-col gap-2 text-center sm:text-left",r),...o})}function pb({className:r,...o}){return(0,Nr.jsx)("div",{"data-slot":"dialog-footer",className:or("flex flex-col-reverse gap-2 sm:flex-row sm:justify-end",r),...o})}function Bf({className:r,...o}){return(0,Nr.jsx)(BE,{"data-slot":"dialog-title",className:or("text-lg leading-none font-semibold",r),...o})}function Nf({className:r,...o}){return(0,Nr.jsx)(NE,{"data-slot":"dialog-description",className:or("text-muted-foreground text-sm",r),...o})}var Ve=le(ft(),1),Qd="image/jpeg,image/png,image/webp",PE={camera:"拍照入口",album:"相册或文件",paste:"剪贴板",drop:"拖放"};function TE(r){var l,i,u;let o=r;return((l=o==null?void 0:o.response)==null?void 0:l.status)===400&&((i=o.response.data)==null?void 0:i.detail)==="Bad Request"?"照片请求格式未被接收，请重新选择 JPEG、PNG 或 WebP 图片":["ECONNABORTED","ETIMEDOUT","ERR_NETWORK"].includes((o==null?void 0:o.code)||"")||[502,504].includes(((u=o==null?void 0:o.response)==null?void 0:u.status)||0)?"暂未收到照片保存回执，可点击重试上传。":Br(r)}function LE({target:r,name:o,photos:l=[],canUpload:i,onBusy:u,onPhotoSaved:d,children:f}){let h=(0,mr.useRef)(null),b=(0,mr.useRef)(null),v=(0,mr.useRef)(null),[m,y]=(0,mr.useState)(!1),[k,B]=(0,mr.useState)(!1),[I,x]=(0,mr.useState)([]),[Q,D]=(0,mr.useState)(""),[j,L]=(0,mr.useState)(""),[V,F]=(0,mr.useState)(null),oe=l.length>=6,ne=oe?"已达到每条 6 张照片上限":void 0,J=!i||m||oe||I.length>0;(0,mr.useEffect)(()=>()=>{var Y;return(Y=v.current)==null?void 0:Y.abort()},[]);async function we(Y){if(!i||v.current||!Y.length)return;let ue=new AbortController;v.current=ue,y(!0),D(""),L(""),x([]),u(!0);let Ce=0;try{for(;Ce<Y.length;Ce++){let U=Y[Ce],q=await l2(r,U.file,U.source,U.id,ue.signal);d(r,q)}L(`已保存 ${Y.length} 张`)}catch(U){ue.signal.aborted||(x(Y.slice(Ce)),D(`${Y[Ce].file.name}：${TE(U)}`))}finally{v.current=null,y(!1),u(!1)}}function se(Y,ue){if(!Y.length||J||v.current)return;if(L(""),Y.length+l.length>6){D(`每条记录最多 6 张，还可添加 ${6-l.length} 张。`);return}let Ce=Y.find(U=>!Qd.split(",").includes(U.type)||!U.size||U.size>10485760);if(Ce){D(`${Ce.name}：请选择 JPEG、PNG 或 WebP 图片，每张不超过 ${10485760/1024/1024} MB。`);return}we(Y.map(U=>({file:U,source:ue,id:ll()})))}function pe(Y){if(!Y.currentTarget.contains(Y.target))return;let ue=Array.from(Y.clipboardData.files),Ce=ue.length?ue:Array.from(Y.clipboardData.items).filter(U=>U.kind==="file").map(U=>U.getAsFile()).filter(U=>U!==null);Ce.length&&!J&&(Y.preventDefault(),se(Ce,"paste"))}function De(Y){Y.dataTransfer.types.includes("Files")&&(Y.preventDefault(),B(!1),Y.currentTarget.contains(Y.target)&&se(Array.from(Y.dataTransfer.files),"drop"))}return(0,Ve.jsxs)("article",{className:`stocktake-row stocktake-photo-row${k?" is-dragging":""}`,"aria-label":`${o}盘点`,tabIndex:i?0:void 0,onPaste:pe,onDrop:De,onDragOver:Y=>{!Y.dataTransfer.types.includes("Files")||!Y.currentTarget.contains(Y.target)||(Y.preventDefault(),Y.dataTransfer.dropEffect=J?"none":"copy",J||B(!0))},onDragLeave:Y=>{(!(Y.relatedTarget instanceof Node)||!Y.currentTarget.contains(Y.relatedTarget))&&B(!1)},children:[f(i&&(0,Ve.jsxs)("div",{className:"stocktake-evidence",role:"group","aria-label":`${o}核验照片上传`,title:ne,children:[(0,Ve.jsx)("input",{ref:h,type:"file",hidden:!0,accept:Qd,capture:"environment",disabled:J,"aria-label":`拍摄${o}核验照片`,onChange:Y=>{let ue=Array.from(Y.target.files||[]);Y.target.value="",se(ue,"camera")}}),(0,Ve.jsx)("input",{ref:b,type:"file",hidden:!0,accept:Qd,multiple:!0,disabled:J,"aria-label":`选择${o}核验照片`,onChange:Y=>{let ue=Array.from(Y.target.files||[]);Y.target.value="",se(ue,"album")}}),I.length>0?(0,Ve.jsxs)(Ve.Fragment,{children:[(0,Ve.jsx)(qe,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"重试上传",title:"重试上传",onClick:()=>void we(I),children:(0,Ve.jsx)(Jx,{})}),(0,Ve.jsx)(qe,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"取消重试",title:"取消重试",onClick:()=>{x([]),D("")},children:(0,Ve.jsx)(Bv,{})})]}):(0,Ve.jsxs)(Ve.Fragment,{children:[(0,Ve.jsx)(qe,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"outline","aria-label":"拍照","aria-description":ne,title:ne||"拍摄核验照片",disabled:J,onClick:()=>{var Y;return(Y=h.current)==null?void 0:Y.click()},children:m?(0,Ve.jsx)(Xa,{className:"animate-spin","aria-hidden":"true"}):(0,Ve.jsx)(jx,{"aria-hidden":"true"})}),(0,Ve.jsx)(qe,{type:"button",className:"stocktake-evidence-action",size:"icon",variant:"ghost","aria-label":"选择相册","aria-description":ne,title:ne||"从相册或文件选择照片",disabled:J,onClick:()=>{var Y;return(Y=b.current)==null?void 0:Y.click()},children:(0,Ve.jsx)(Ux,{"aria-hidden":"true"})})]}),(0,Ve.jsx)("span",{role:"status",className:"sr-only",children:m?"保存照片中":j})]}),l.length>0&&(0,Ve.jsx)("div",{className:"stocktake-evidence-strip",role:"group","aria-label":`${o}核验照片`,children:l.map((Y,ue)=>(0,Ve.jsxs)("button",{type:"button",className:"stocktake-evidence-thumb","aria-label":`查看${o}第 ${ue+1} 张核验照片`,onClick:()=>F(Y),children:[(0,Ve.jsx)(m0,{url:Kg(r,Y.id,"thumbnail"),thumbnail:!0}),ue===0&&l.length>1&&(0,Ve.jsx)("span",{className:"stocktake-evidence-count","aria-hidden":"true",children:l.length})]},Y.id))})),Q&&(0,Ve.jsx)("div",{role:"alert",className:"stocktake-evidence-error",children:Q}),V&&(0,Ve.jsx)(Df,{open:!0,onOpenChange:Y=>{Y||F(null)},children:(0,Ve.jsxs)(Af,{className:"max-h-[90dvh] overflow-auto sm:max-w-2xl",children:[(0,Ve.jsxs)(zE,{children:[(0,Ve.jsxs)(Bf,{children:[o," · 核验照片"]}),(0,Ve.jsxs)(Nf,{children:[PE[V.source]," · ",V.uploadedBy," · 登记于 ",new Date(V.uploadedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"})]})]}),(0,Ve.jsx)(m0,{url:Kg(r,V.id,"original")})]})})]})}function m0({url:r,thumbnail:o=!1}){var b;let l=(b=(0,mr.useContext)(ff))==null?void 0:b.stocktakeImpersonating,[i,u]=(0,mr.useState)(!1),[d,f]=(0,mr.useState)();if((0,mr.useEffect)(()=>{if(!l||i)return;let v=new AbortController,m="";return $r.get(r,{responseType:"blob",signal:v.signal}).then(({data:y})=>{v.signal.aborted||(m=URL.createObjectURL(y),f({url:r,src:m}))}).catch(()=>{v.signal.aborted||u(!0)}),()=>{v.abort(),m&&URL.revokeObjectURL(m)}},[i,l,r]),i)return o?(0,Ve.jsx)(Mx,{"aria-hidden":"true"}):(0,Ve.jsxs)("div",{className:"stocktake-evidence-status",children:["照片加载失败 ",(0,Ve.jsx)(qe,{variant:"outline",onClick:()=>{f(void 0),u(!1)},children:"重新加载"})]});let h=l?(d==null?void 0:d.url)===r?d.src:"":r;return h?(0,Ve.jsx)("img",{src:h,alt:o?"":"带水印的盘点核验照片",loading:o?"lazy":void 0,decoding:"async",onError:()=>u(!0),className:o?"":"mx-auto max-h-[65dvh] max-w-full object-contain"}):(0,Ve.jsx)(Xa,{className:"animate-spin","aria-label":"正在读取照片"})}var Fe=le(ft(),1),IE=(0,rr.memo)(function({line:r,month:o,scope:l="sample",readOnly:i,syncState:u,syncWorkerEnabled:d,searchPeople:f,onSaved:h,onPhotoSaved:b,onBusy:v,drafts:m}){let y=u??S2(r),k=vu(),B=no(k,"update",r.inventory),I=no(k,"confirm",r.inventory),x=`${l}:${o}:${r.inventory.building}:${r.inventory.recordId}`,Q=(0,rr.useId)(),D=r.status==="confirmed"||i||!B&&!I?void 0:m.get(x),j=r.inventory.unit,L=D&&!D.retry&&Yd(r,D)?{...D,baseVersion:r.version,quantityUnit:j,quantity:""}:D,[V,F]=(0,rr.useState)((L==null?void 0:L.quantity)??(r.actualQuantity===null?"":String(r.actualQuantity))),[oe,ne]=(0,rr.useState)(L?L.person:r.confirmer),[J,we]=(0,rr.useState)(!1),[se,pe]=(0,rr.useState)((L==null?void 0:L.note)??r.note),[,De]=(0,rr.useState)(0),[Y,ue]=(0,rr.useState)(L!=null&&L.retry?"error":"ready"),[Ce,U]=(0,rr.useState)(null),[q,z]=(0,rr.useState)(L!=null&&L.retry?"上次保存结果待核对，请使用原请求重试。":""),ke=D0(r,{quantity:V,person:oe,note:se}),Se=(0,rr.useRef)(!1),X=(0,rr.useRef)((L==null?void 0:L.retry)??null),[E,P]=(0,rr.useState)(r.version);E!==r.version&&(P(r.version),!L&&!X.current&&(F(r.actualQuantity===null?"":String(r.actualQuantity)),ne(r.confirmer),pe(r.note))),(0,rr.useEffect)(()=>{if(i||!B&&!I)return;if(!ke&&!X.current){m.delete(x);return}m.set(x,{baseVersion:(L==null?void 0:L.baseVersion)??r.version,quantityUnit:X.current?L==null?void 0:L.quantityUnit:j,quantity:V,person:oe,note:se,dirty:ke,retry:X.current});let te=m instanceof nr?m.issue(x):"";te&&(z(te),ue("error"))},[m,x,V,oe,se,ke,j,i,B,I]),(0,rr.useEffect)(()=>{r.status==="confirmed"&&(F(String(r.actualQuantity)),ne(r.confirmer),pe(r.note),m instanceof nr?m.clearConfirmed(x):m.delete(x))},[r.status,r.actualQuantity,r.confirmer,r.note,m,x]);let H=!!X.current,ee;try{ee=X.current?JSON.parse(X.current.signature)[0]:void 0}catch{}let re=m instanceof nr?m.issue(x):"",Z=l==="review"&&m instanceof nr&&!!m.readTask(`bulk:review:${o}:${r.inventory.building}`),xe=(L==null?void 0:L.baseVersion)!==void 0&&L.baseVersion!==r.version&&!H,We=J||!!Z||i||!B&&!I||r.status==="confirmed"||Y==="submitting"||m instanceof nr&&m.recoveryBlocked(x)||xe,Me=!i&&(B||I)&&!Z&&!H&&Y!=="submitting"&&!(m instanceof nr&&m.recoveryBlocked(x)),Ae=!!Z||H||xe||!!re||i||!B&&!I||r.status==="confirmed"||Y==="submitting",Be=V.trim()&&Number.isFinite(Number(V))?Math.round((Number(V)-r.inventory.quantity)*1e3)/1e3:null,bt=()=>{ue("ready"),z("")};async function pt(te){var Pt;if(Se.current||We||X.current&&ee!==te)return;let Ke=!!X.current;if(te==="confirm"?!I:!B)return;let ot;try{if(ot=X.current?X.current.request.actualQuantity:A0(V),te==="confirm"&&!X.current){if(ot===null)throw new Error("请填写实际数量");if(!oe)throw new Error("请从在职员工中选择确认人");if(Be!==0&&!se.trim())throw new Error("请填写差异说明")}}catch(ze){ue("error"),z(Br(ze));return}let Oe={scope:l,month:o,building:r.inventory.building,recordId:r.inventory.recordId,expectedVersion:r.version,...te==="confirm"?{expectedBookQuantity:r.inventory.quantity}:{},actualQuantity:ot,confirmer:oe,note:se};X.current=y2(te,Oe,X.current,()=>ll()),m.set(x,{quantityUnit:Ke?L==null?void 0:L.quantityUnit:j,quantity:V,person:oe,note:se,dirty:ke,retry:X.current});try{m instanceof nr&&m.assertSaved(x)}catch(ze){Ke||(X.current=null,m.set(x,{baseVersion:r.version,quantityUnit:j,quantity:V,person:oe,note:se,dirty:ke,retry:null})),ue("error"),z(Br(ze));return}Se.current=!0,ue("submitting"),U(te),z(""),v(r.inventory.recordId,!0);try{let ze=await m2(te,X.current.request);X.current=null,w2(m,x,ze.line,{quantity:ze.line.inventory.unit===j?V:"",person:oe,note:se}),h(ze.line,ze.sheetVersion);let ht=m instanceof nr?m.issue(x):"";z(ht),ue(ht?"error":"success")}catch(ze){let ht=(Pt=ze==null?void 0:ze.response)==null?void 0:Pt.status;!Ke&&ht&&[400,403,404,409,422].includes(ht)&&(X.current=null,m.set(x,{baseVersion:r.version,quantityUnit:j,quantity:V,person:oe,note:se,dirty:ke,retry:null})),ue("error"),z(Br(ze))}finally{Se.current=!1,U(null),v(r.inventory.recordId,!1)}}let Qe=(te,Ke)=>{var ot;return(0,Fe.jsxs)(Fe.Fragment,{children:[(0,Fe.jsxs)("div",{className:"stocktake-item",children:[(0,Fe.jsx)("strong",{title:r.inventory.name,children:r.inventory.name}),(0,Fe.jsx)("small",{children:[r.inventory.sku,r.inventory.specification,r.inventory.specialty||"未填专业"].filter(Boolean).join(" · ")}),(0,Fe.jsx)("span",{className:"stocktake-mobile-location",children:r.inventory.location}),Ke]}),(0,Fe.jsx)("span",{className:"stocktake-location",children:r.inventory.location||"—"}),(0,Fe.jsx)("div",{className:"stocktake-reasons",children:r.reasons.map(Oe=>(0,Fe.jsx)(pi,{variant:"outline",className:Oe==="random"?"border-blue-100 bg-blue-50 text-blue-700":"border-amber-200 bg-amber-50 text-amber-800",children:Oe==="random"?"抽查":"变动"},Oe))}),(0,Fe.jsxs)("div",{className:"stocktake-number",children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"台账"}),r.inventory.quantity,(0,Fe.jsx)("small",{children:r.inventory.unit})]}),(0,Fe.jsxs)("div",{className:"stocktake-actual",children:[(0,Fe.jsxs)("label",{children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"实盘"}),r.quantityReviewRequired&&(0,Fe.jsxs)("small",{children:["单位已变更，请按",j||"新单位","重新填写数量"]}),(0,Fe.jsx)(al,{"aria-label":`${r.inventory.name}实际数量`,inputMode:"decimal",value:V,placeholder:"数量",disabled:Ae,onChange:Oe=>{F(Oe.target.value),bt()}})]}),te]}),(0,Fe.jsxs)("div",{className:`stocktake-number ${Be?"stocktake-difference":""}`,children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"差异"}),Be===null?"—":Be>0?`+${Be}`:Be]}),(0,Fe.jsxs)("div",{className:"stocktake-confirmer",children:[(0,Fe.jsx)("span",{className:"stocktake-mobile-label",children:"确认人"}),r.status==="confirmed"?(0,Fe.jsxs)("span",{children:[(ot=r.confirmer)==null?void 0:ot.name,(0,Fe.jsx)("small",{className:"stocktake-confirmed-time",children:r.confirmedAt?new Date(r.confirmedAt).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",timeZone:"Asia/Shanghai"}):""})]}):(0,Fe.jsx)(jv,{label:`${r.inventory.name}确认人`,value:oe,disabled:Ae,search:f,onChange:Oe=>{ne(Oe),bt()}})]}),(0,Fe.jsx)("div",{className:"stocktake-row-actions",children:r.status==="confirmed"?d&&y==="error"?(0,Fe.jsx)(pi,{variant:"outline",role:"alert",className:"border-amber-300 bg-amber-50 text-amber-800",children:"已确认 · 结果待核对"}):d&&(y==="pending"||y==="syncing")?(0,Fe.jsx)(pi,{variant:"outline",role:"status",className:"border-blue-200 bg-blue-50 text-blue-700",children:"已确认 · 后台同步中"}):(0,Fe.jsx)(pi,{variant:"outline",className:"border-green-200 bg-green-50 text-green-700",children:"已确认"}):(0,Fe.jsxs)(Fe.Fragment,{children:[B&&(0,Fe.jsx)(qe,{size:"sm",variant:"ghost",disabled:We||!B||H&&ee!=="draft",onClick:()=>void pt("draft"),children:Y==="submitting"&&Ce==="draft"?"暂存中":H&&ee==="draft"?"核对原暂存":"暂存"}),I&&(0,Fe.jsx)(qe,{size:"sm",disabled:We||!I||H&&ee!=="confirm",onClick:()=>void pt("confirm"),children:Y==="submitting"&&Ce==="confirm"?"确认中":H&&ee==="confirm"?"核对原确认":"确认"})]})}),(se.length>0||Be!==null&&Be!==0)&&(0,Fe.jsxs)("label",{className:"stocktake-line-note",children:[(0,Fe.jsx)("span",{children:"差异说明"}),(0,Fe.jsx)(al,{"aria-label":`${r.inventory.name}差异说明`,value:se,disabled:Ae,maxLength:1e3,onChange:Oe=>{pe(Oe.target.value),bt()}})]}),Z&&(0,Fe.jsx)("div",{role:"status",className:"stocktake-line-feedback",children:"本楼批量请求结果待核对，请打开批量确认查询原任务。"}),H&&ee==="refresh-line"&&(0,Fe.jsx)(qe,{size:"sm",variant:"outline",disabled:We||!B,onClick:()=>void pt("refresh-line"),children:"核对原台账刷新"}),re&&(0,Fe.jsxs)("div",{role:"alert",className:"stocktake-line-feedback",children:[re,m instanceof nr&&m.canDiscardObsoleteDraft(x)&&(0,Fe.jsx)(qe,{size:"sm",variant:"outline",disabled:i||!B&&!I||!!Z||H||Y==="submitting",onClick:()=>{if(!(i||!B&&!I||Z||H||Y==="submitting")){if(!m.discardObsoleteDraft(x)){z("旧草稿未能清理，原记录已保留"),ue("error");return}F(r.actualQuantity===null?"":String(r.actualQuantity)),ne(r.confirmer),pe(r.note),z(""),ue("ready"),De(Oe=>Oe+1)}},children:"放弃旧草稿，重新核对"})]}),xe&&(0,Fe.jsxs)("div",{role:"alert",children:["服务器盘点数据已更新，原草稿已保留。",(0,Fe.jsx)(qe,{variant:"outline",size:"sm",disabled:!Me,onClick:()=>{if(!x2(m,x,Me)){z("原草稿未能清理，内容已保留，请重试"),ue("error");return}F(r.actualQuantity===null?"":String(r.actualQuantity)),ne(r.confirmer),pe(r.note),z(""),ue("ready")},children:"使用服务器最新数据"})]}),(ke||Y==="error"||Y==="success")&&r.status!=="confirmed"&&(0,Fe.jsx)("div",{className:"stocktake-line-feedback",role:Y==="error"?"alert":"status",children:Y==="error"?(0,Fe.jsxs)(Fe.Fragment,{children:[(0,Fe.jsx)("span",{children:q}),B&&!H&&q.includes("库存已变化")&&(0,Fe.jsx)(qe,{size:"sm",variant:"outline",onClick:()=>void pt("refresh-line"),children:"更新台账数量"})]}):Y==="success"&&!ke?"草稿已保存":ke?"未保存":null})]})};return(0,Fe.jsx)(LE,{target:{month:o,building:r.inventory.building,recordId:r.inventory.recordId,scope:l},name:r.inventory.name,photos:r.photos,canUpload:!Ae&&B,onBusy:te=>{we(te),v(`photo:${x}:${Q}`,te)},onPhotoSaved:b,children:Qe})}),tl=le(ft(),1);function ME({month:r,onChange:o,label:l,disabled:i=!1}){let u=df();return(0,tl.jsxs)("div",{role:"group","aria-label":`${l}切换`,className:"inline-flex shrink-0 items-center gap-1",children:[(0,tl.jsx)(qe,{variant:"ghost",size:"icon-sm","aria-label":`${l}上个月`,disabled:i||r<="2000-01",onClick:()=>o(bg(r,-1)),children:(0,tl.jsx)(Dv,{})}),(0,tl.jsx)(al,{"aria-label":l,type:"month",value:r,min:"2000-01",max:u,disabled:i,className:"h-9 w-36 border-blue-100 bg-white text-sm",onChange:d=>{let f=d.target.value;f&&F0(f,u)===f&&o(f)}}),(0,tl.jsx)(qe,{variant:"ghost",size:"icon-sm","aria-label":`${l}下个月`,disabled:i||r>=u,onClick:()=>o(bg(r,1)),children:(0,tl.jsx)(Av,{})})]})}var Pn=le(Re(),1),at=le(ft(),1);function $E({open:r,onOpenChange:o,sheet:l,pending:i,currentMatches:u,profession:d,search:f,drafts:h,searchPeople:b,onSubmitting:v,onSaved:m,onAccepted:y}){var ee,re,Z,xe,We,Me;let k=h instanceof nr?h:null,B=`bulk:review:${l.month}:${l.building}`,I=k==null?void 0:k.readTask(B),x=(ee=I==null?void 0:I.retry)==null?void 0:ee.request,Q=!I||!!(x&&x.month===l.month&&x.building===l.building&&x.scope==="review"&&typeof x.clientMutationId=="string"&&Array.isArray(x.lines)||!x&&((re=I.accepted)==null?void 0:re.month)===l.month&&((Z=I.accepted)==null?void 0:Z.building)===l.building&&typeof((xe=I.accepted)==null?void 0:xe.id)=="string"),[D,j]=(0,Pn.useState)(Q&&(x==null?void 0:x.confirmer)||null),[L,V]=(0,Pn.useState)("ready"),[F,oe]=(0,Pn.useState)(""),[ne,J]=(0,Pn.useState)([]),we=(0,Pn.useRef)(!1),se=(0,Pn.useRef)(Q&&(I==null?void 0:I.accepted)||null),pe=(0,Pn.useRef)(Q&&(I==null?void 0:I.retry)||null),[De,Y]=(0,Pn.useState)(0),ue=(We=pe.current)==null?void 0:We.request,Ce=!!(ue||se.current),U=(ue==null?void 0:ue.lines.length)??((Me=se.current)==null?void 0:Me.count)??i.length,q=vu(),z=q.specialties||[],ke=Ga(q,"confirm",i),Se=d==="unassigned"?"未填专业":d==="all"||d==="own"?z.join("、")||"全部专业":d;(0,Pn.useEffect)(()=>{var Ae;r&&(V("ready"),oe(""),l.bulkTask&&["queued","running"].includes(l.bulkTask.status)?(se.current=l.bulkTask,j(l.bulkTask.confirmer||null),P()):(Ae=l.bulkTask)!=null&&Ae.confirmer&&j(l.bulkTask.confirmer))},[r]);let X=Ae=>`review:${l.month}:${l.building}:${Ae}`,E=Ae=>{var pt,Qe,te,Ke,ot;let Be=((pt=se.current)==null?void 0:pt.status)==="success"?se.current.failures??[]:((Qe=Ae.latestBulk)==null?void 0:Qe.failures)??[],bt=((te=pe.current)==null?void 0:te.request.lines.map(Oe=>Oe.recordId))??((Ke=Ae.latestBulk)==null?void 0:Ke.recordIds)??[];Y(((ot=se.current)==null?void 0:ot.confirmedCount)??bt.length-Be.length);for(let Oe of $y(Ae.lines,bt,Be))h.delete(X(Oe));pe.current=null,se.current=null,k==null||k.deleteTask(B),m(Ae),J(Be),V("success")};async function P(){var Be,bt,pt;if(we.current)return;if(!Q||k!=null&&k.recoveryBlocked(B)){oe((k==null?void 0:k.issue(B))||"原批量请求记录无法核验，请联系管理员；原记录已保留"),V("error");return}let Ae=!!(pe.current||se.current);oe("");try{let Qe=lt=>{se.current=lt.status==="error"?null:lt,k==null||k.saveTask(B,{retry:pe.current,accepted:se.current}),V("accepted"),y==null||y(lt)},te=(Be=pe.current)==null?void 0:Be.request,Ke=(te==null?void 0:te.lines)??i.map(lt=>({recordId:lt.inventory.recordId,expectedVersion:lt.version})),ot=new Map(u.map(lt=>[lt.inventory.recordId,lt.version])),Oe=Ke.length===ot.size&&Ke.every(lt=>ot.get(lt.recordId)===lt.expectedVersion);if(te&&!se.current&&!Oe){we.current=!0,V("accepted"),v(!0);let lt=await Ef({...te,id:te.clientMutationId});if(lt.status==="error")throw new Error("原批次未完成，请恢复原筛选范围后重试。");se.current=lt}if(se.current){we.current=!0,V("accepted"),v(!0);let lt=await Rv(se.current,Qe);E(lt);return}if(!Oe||!i.length)throw new Error("筛选结果已变化，请关闭后重新核对。");if(!pe.current&&i.some(lt=>{var Bt;return(Bt=h.get(X(lt.inventory.recordId)))==null?void 0:Bt.retry}))throw new Error("请先核对原单条盘点请求，再办理批量确认");if(!ke)throw new Error("当前权限不能确认所选盘点条目");if(!D)throw new Error("请从在职员工中选择确认人");let Pt=((bt=pe.current)==null?void 0:bt.request.lines)||Qy({...l,lines:i},h),ze={scope:"review",month:l.month,building:l.building,expectedVersion:l.version,confirmer:D,lines:Pt},ht=JSON.stringify(ze);pe.current||(pe.current={signature:ht,request:{...ze,clientMutationId:ll()}}),k==null||k.saveTask(B,{retry:pe.current,accepted:se.current}),k==null||k.assertSaved(B),we.current=!0,V("submitting"),v(!0);let qr=await d2(pe.current.request,Qe);E(qr)}catch(Qe){let te=(pt=Qe==null?void 0:Qe.response)==null?void 0:pt.status;pe.current&&!Ae&&!se.current&&(!we.current||te&&[400,403,404,409,422].includes(te))&&(pe.current=null,k==null||k.deleteTask(B)),oe(Br(Qe)),V("error")}finally{we.current=!1,v(!1)}}let H=Ae=>{L==="submitting"||L==="accepted"||(Ae&&(V("ready"),oe("")),o(Ae))};return(0,at.jsx)(Df,{open:r,onOpenChange:H,children:(0,at.jsxs)(Af,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,at.jsx)(Bf,{children:L==="success"?ne.length?"核盘部分确认":"核盘已确认":"一键确认库存核盘"}),(0,at.jsx)(Nf,{className:"sr-only",children:Ce?"核对上次批量确认的结果":"确认当前筛选范围内所有分页的待盘条目"}),L==="success"?ne.length?(0,at.jsxs)("div",{className:"space-y-2",children:[(0,at.jsxs)("p",{role:"status",className:"text-sm text-amber-700",children:[l.building,"本次已确认 ",De," 项，",ne.length," 项未确认，已保留草稿供重试。"]}),(0,at.jsx)("ul",{className:"max-h-40 space-y-1 overflow-y-auto rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900",children:ne.map(Ae=>(0,at.jsxs)("li",{children:[Ae.name,"：",Ae.reason]},Ae.recordId))})]}):(0,at.jsxs)("p",{role:"status",className:"text-sm text-green-700",children:[l.building,"库存核盘已确认 ",De," 项，飞书同步中"]}):(0,at.jsxs)(at.Fragment,{children:[(0,at.jsxs)("div",{className:"flex items-center justify-between rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,at.jsxs)("span",{children:[l.month," · ",l.building]}),(0,at.jsx)("strong",{children:Ce?`原批次 ${U} 项`:`${U} 项待确认`})]}),Ce?(0,at.jsx)("p",{className:"text-sm text-slate-600",children:"正在核对原批次。筛选范围变化后只查询原结果，不提交新记录。"}):(0,at.jsxs)("div",{className:"space-y-1 text-sm text-slate-600",children:[(0,at.jsxs)("p",{className:"break-all",children:[Se,f&&` · 搜索“${f}”`]}),(0,at.jsx)("p",{children:"仅确认当前筛选命中的可办理待盘项，包含其他分页。已盘和筛选外的记录保持不变。"}),(0,at.jsx)("p",{children:"保留手填数量，空白数量按台账补齐。"})]}),(0,at.jsxs)("label",{className:"space-y-2 text-sm",children:[(0,at.jsx)("span",{children:"批量确认人"}),(0,at.jsx)(jv,{label:"批量确认人",value:D,onChange:j,search:b,disabled:L==="submitting"||L==="accepted"||!!pe.current})]}),L==="accepted"&&(0,at.jsx)("p",{role:"status",className:"text-sm text-blue-600",children:"请求已受理，正在核查人员和库存…"}),F&&(0,at.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:F})]}),(0,at.jsxs)(pb,{children:[(0,at.jsx)(qe,{variant:"outline",disabled:L==="submitting"||L==="accepted",onClick:()=>H(!1),children:L==="success"?"关闭":"取消"}),L!=="success"&&(0,at.jsx)(qe,{disabled:L==="submitting"||L==="accepted"||!Ce&&!ke||!i.length&&!se.current&&!pe.current,onClick:()=>void P(),children:L==="accepted"?"处理中…":L==="submitting"?"正在提交…":se.current?"查询处理结果":pe.current?"核对原批量请求":`确认这 ${U} 项`})]})]})})}var fi=le(Re(),1),Jt=le(ft(),1);function UE({open:r,onOpenChange:o,sheet:l,onSubmitting:i,onSaved:u}){let d=Cv(vu(),l),[f,h]=(0,fi.useState)("ready"),[b,v]=(0,fi.useState)(""),m=(0,fi.useRef)(!1),y=(0,fi.useRef)(null);(0,fi.useEffect)(()=>{r&&(h("ready"),v(""))},[r]);let k=l.latestBulk;async function B(){if(!(!d||m.current||!k||k.status!=="confirmed")){m.current=!0,h("submitting"),v(""),i(!0);try{(!y.current||y.current.batchId!==k.id||y.current.expectedVersion!==l.version)&&(y.current={month:l.month,building:l.building,scope:"review",expectedVersion:l.version,batchId:k.id,clientMutationId:ll()}),u(await f2(y.current)),y.current=null,h("success")}catch(I){v(Br(I)),h("error")}finally{m.current=!1,i(!1)}}}return(0,Jt.jsx)(Df,{open:r,onOpenChange:I=>{m.current||o(I)},children:(0,Jt.jsxs)(Af,{showCloseButton:!1,className:"border-blue-100 bg-white",children:[(0,Jt.jsx)(Bf,{children:f==="success"?"批量确认已撤销":"撤销最近一次批量确认"}),(0,Jt.jsx)(Nf,{className:"sr-only",children:"恢复本批条目的确认前草稿，保留其他确认记录"}),f==="success"?(0,Jt.jsx)("p",{role:"status",className:"text-sm text-green-700",children:"已恢复待盘，飞书同步中"}):(0,Jt.jsxs)(Jt.Fragment,{children:[(0,Jt.jsxs)("div",{className:"flex flex-wrap justify-between gap-2 rounded-lg bg-blue-50 px-4 py-3 text-sm",children:[(0,Jt.jsxs)("span",{children:[l.month," · ",l.building]}),(0,Jt.jsxs)("strong",{children:[(k==null?void 0:k.count)||0," 项"]})]}),(0,Jt.jsxs)("p",{className:"text-sm text-slate-600",children:["确认人：",k==null?void 0:k.confirmer.name," ·"," ",k!=null&&k.confirmedAt?new Date(k.confirmedAt).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):"—"]}),(0,Jt.jsx)("p",{className:"text-sm text-slate-600",children:"恢复这批条目确认前的数量、确认人和待盘状态。此前逐项确认的记录保留。"}),b&&(0,Jt.jsx)("p",{role:"alert",className:"text-sm text-red-600",children:b})]}),(0,Jt.jsxs)(pb,{children:[(0,Jt.jsx)(qe,{variant:"outline",disabled:f==="submitting",onClick:()=>o(!1),children:f==="success"?"关闭":"取消"}),f!=="success"&&(0,Jt.jsx)(qe,{disabled:!d||f==="submitting"||(k==null?void 0:k.status)!=="confirmed",onClick:()=>void B(),children:f==="submitting"?"正在撤销…":"撤销本批确认"})]})]})})}var K=le(ft(),1),g0=50,v0=df;function qE({onBack:r,allowedBuildings:o=N0,month:l,onMonthChange:i,scope:u,onScopeChange:d,initialBuilding:f,onBuildingChange:h,initialFilter:b,drafts:v,readOnlyReason:m}){var po,yl,_a,Ri,sr,ho;let y=vu(),k=y.specialties||[],[B,I]=(0,ce.useState)(()=>k.length?"own":"all"),x=(0,ce.useCallback)(N=>My(N,B,y.specialties||[]),[B,y.specialties]),Q=y.stocktakeReadOnly===!0,D=no(y,"create"),j=f&&o.includes(f)?f:o[0],[L,V]=(0,ce.useState)(null),[F,oe]=(0,ce.useState)(null),ne=!!F&&(F.lines.length>0?F.lines.every(N=>x(N.inventory.specialty)):!k.length&&B==="all"),J=Ga(y,"confirm",(F==null?void 0:F.lines)||[]),we=Ga(y,"update",(F==null?void 0:F.lines)||[]),se=Cv(y,F),[pe,De]=(0,ce.useState)("loading"),[Y,ue]=(0,ce.useState)(""),[Ce,U]=(0,ce.useState)(!1),[q,z]=(0,ce.useState)(null),ke=(0,ce.useRef)(!1),Se=(0,ce.useRef)(!0);(0,ce.useEffect)(()=>(Se.current=!0,()=>{Se.current=!1}),[]);let[X,E]=(0,ce.useState)(null),[P,H]=(0,ce.useState)("idle"),[ee,re]=(0,ce.useState)(""),[Z,xe]=(0,ce.useState)(!1),[We,Me]=(0,ce.useState)(0),[Ae,Be]=(0,ce.useState)(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),[bt,pt]=(0,ce.useState)(""),[Qe,te]=(0,ce.useState)(1),[Ke,ot]=(0,ce.useState)(new Set),Oe=(0,ce.useRef)(0),Pt=(0,ce.useRef)(!1),ze=(0,ce.useRef)(new Map),ht=(0,ce.useRef)(new Map),qr=(0,ce.useRef)(new Map),lt=(0,ce.useRef)(new Map),[Bt,ml]=(0,ce.useState)(null),[Si,lo]=(0,ce.useState)(!1),[en,Ci]=(0,ce.useState)(null),[Sa,Ca]=(0,ce.useState)(""),[Fi,Mn]=(0,ce.useState)(!1),[Yt,yr]=(0,ce.useState)(0),[Gt,gl]=(0,ce.useState)(0),vl=(0,ce.useRef)(""),[io,Fa]=(0,ce.useState)(),un=(0,ce.useRef)(0),$n=(0,ce.useRef)(!1),Rr=(0,ce.useRef)(null),kt=(0,ce.useRef)(""),Pe=`${u}:${l}:${j}`,Ne=(en==null?void 0:en.key)===Pe&&en.version===(F==null?void 0:F.version)?en.status:null,Di=(0,ce.useMemo)(()=>{var N;return new Map((N=Ne==null?void 0:Ne.lineStates)==null?void 0:N.map(G=>[G[0],G]))},[Ne]),so=Ne?Ne.pending+Ne.syncing+Ne.success+Ne.error:0,Hr=hi(F),cn=JSON.stringify([y.accountId,Hr,Pe]),Da=!Q&&!!F&&(F.browseStatus||F.status)==="open"&&F.month===l&&F.building===j&&F.scope===u&&l===v0()&&(F.lines.some(N=>N.status==="draft")||!!((po=F.browseLines)!=null&&po.some(N=>N.status==="draft"))),Et=Da&&(io==null?void 0:io.key)===cn?io:void 0,ir=(0,ce.useMemo)(()=>{var ae,ge;if(!F||!((ae=Et==null?void 0:Et.value)!=null&&ae.rows.length))return F;let N=new Map(Et.value.rows.map(ve=>[ve.recordId,ve])),G=ve=>{let ye=N.get(ve.inventory.recordId);return ve.status==="draft"&&ye&&ye.stockFingerprint===ve.stockFingerprint&&Number.isFinite(ye.quantity)&&ye.quantity>=0&&ye.quantity!==ve.inventory.quantity?{...ve,inventory:{...ve.inventory,quantity:ye.quantity}}:ve};return{...F,lines:F.lines.map(G),browseLines:(ge=F.browseLines)==null?void 0:ge.map(G)}},[F,Et==null?void 0:Et.value]);kt.current=Pe,(0,ce.useEffect)(()=>z(null),[Pe]),(0,ce.useEffect)(()=>{if(!Da)return;let N=new AbortController,G=!1;async function ae(){if(G||N.signal.aborted||document.visibilityState==="hidden")return;G=!0;let ve=vl.current===cn;vl.current="";try{let ye=await s2(l,j,u,N.signal,ve);N.signal.aborted||Fa({key:cn,value:ye,unavailable:!1})}catch{N.signal.aborted||Fa(ye=>({key:cn,value:(ye==null?void 0:ye.key)===cn?ye.value:null,unavailable:!0}))}finally{G=!1}}ae();let ge=setInterval(()=>void ae(),3e4);return document.addEventListener("visibilitychange",ae),()=>{N.abort(),clearInterval(ge),document.removeEventListener("visibilitychange",ae)}},[Da,cn,Gt,l,j,u]),(0,ce.useEffect)(()=>{let N=!1,G,ae=Date.now();if(Ca(""),Q||!F||F.month!==l||F.building!==j||F.scope!==u||l<"2026-10")return;let ge=F.version;async function ve(){try{let ye=await p2(l,j,u);if(N)return;Ci({key:Pe,version:ge,status:ye}),Ca("");let _t=Date.now()-ae,Rt=ye.pending+ye.syncing>0;if(ye.workerEnabled!==!1&&(Rt||_t<12e4&&ye.error>0)){let wr=Rt&&Date.now()<un.current?250:Rt&&_t<12e3?1200:_t<12e4?5e3:3e4;G=setTimeout(()=>void ve(),wr)}}catch(ye){if(N)return;Ca(Br(ye)),Date.now()-ae<12e4&&(G=setTimeout(()=>void ve(),5e3))}}return ve(),()=>{N=!0,G&&clearTimeout(G)}},[l,j,u,F==null?void 0:F.month,F==null?void 0:F.building,F==null?void 0:F.scope,F==null?void 0:F.version,Yt,Q]);async function bl(){var G;if(Q||!we||!F||!(Ne!=null&&Ne.error)||Ne.workerEnabled===!1||$n.current)return;$n.current=!0;let N=Pe;((G=Rr.current)==null?void 0:G.key)!==N&&(Rr.current={key:N,id:ll()}),Mn(!0),Ca("");try{let ae=await h2({month:l,building:j,scope:u,clientMutationId:Rr.current.id});Rr.current=null,kt.current===N&&(un.current=Date.now()+3e3,Ci({key:N,version:F.version,status:ae}),yr(ge=>ge+1))}catch(ae){kt.current===N&&Ca(Br(ae))}finally{Mn(!1),$n.current=!1}}let Un=u==="review"?"库存核盘":"重点抽盘",Vr=l===v0(),dn=(0,ce.useCallback)(async(N=!1)=>{var ge;let G=++Oe.current;N&&(Me(ve=>ve+1),yr(ve=>ve+1),gl(ve=>ve+1)),ue("");let ae=`${u}:${l}:${j}`;if(!N&&ze.current.get(ae)){oe(ze.current.get(ae)),V(ht.current.get(l)||null),E(((ge=ht.current.get(l))==null?void 0:ge.generation)||null),De("ready");return}ze.current.get(ae)||(oe(null),De("loading"));try{let[ve,ye]=await Promise.all([du(l,j,u),Jg(l)]);if(G!==Oe.current)return;let _t=ze.current.get(ae),Rt=vg(ve,_t);ze.current.set(ae,Rt),ht.current.set(l,ye),oe(Rt),V(ye),E(ye.generation||null),xe(!1),De("ready")}catch(ve){G===Oe.current&&(ue(Br(ve)),De("error"))}},[l,j,u]);(0,ce.useEffect)(()=>(dn(),()=>{Oe.current++}),[dn]),(0,ce.useEffect)(()=>{te(1),pt(""),Be(b&&["all","pending","confirmed","difference","surplus","shortage","matched"].includes(b)?b:"all"),ml(null),lo(!1)},[u,l,j,b]),(0,ce.useEffect)(()=>{re(""),H("idle"),xe(!1)},[l]),(0,ce.useEffect)(()=>{if(!X||X.month!==l||Z||!(X.status==="queued"||X.status==="running"||X.status==="error"&&X.retryAt))return;let N=!1,G,ae=Oe.current,ge=Date.now()+12e4,ve=async()=>{try{let ye=await Jg(l);if(N||ae!==Oe.current)return;if(ht.current.set(l,ye),V(ye),re(""),!ze.current.get(Pe)&&ye.buildings.some(Rt=>{var wr;return Rt.building===j&&(u==="review"?(wr=Rt.review)==null?void 0:wr.status:Rt.status)!=="not_started"})){let Rt=await du(l,j,u);if(N||ae!==Oe.current)return;let wr=vg(Rt,ze.current.get(Pe));ze.current.set(Pe,wr),oe(wr),De("ready")}E(ye.generation||null);let _t=ye.generation;if(!_t||!(_t.status==="queued"||_t.status==="running"||_t.status==="error"&&_t.retryAt))return;if(Date.now()>=ge){xe(!0);return}G=setTimeout(()=>void ve(),2e3)}catch(ye){!N&&ae===Oe.current&&(re(`生成状态读取失败：${Br(ye)}`),xe(!0))}};return G=setTimeout(()=>void ve(),500),()=>{N=!0,clearTimeout(G)}},[X==null?void 0:X.id,X==null?void 0:X.status,X==null?void 0:X.retryAt,l,j,Pe,u,Z,We]);let Wr=(0,ce.useCallback)(N=>{let G=N.toLocaleLowerCase(),ae=qr.current.get(G);if(!ae){ae=i2(N),qr.current.set(G,ae);let ge=ae;ge.finally(()=>{qr.current.get(G)===ge&&qr.current.delete(G)}).catch(()=>{}),qr.current.size>100&&qr.current.delete(qr.current.keys().next().value)}return ae},[]),Nt=(0,ce.useCallback)((N,G)=>{let ae=ze.current.get(Pe);if(!ae||hi(ae)!==Hr)return;ue(ve=>ve==="仍有未确认条目"?"":ve);let ge={...ae,version:Math.max(ae.version,G),lines:ae.lines.map(ve=>ve.inventory.recordId!==N.inventory.recordId||ve.inventory.building!==N.inventory.building||ve.inventory.specialty!==N.inventory.specialty?ve:ve.version>N.version?ou(ve,N):ou(N,ve))};ze.current.set(Pe,ge),kt.current===Pe&&(N.status==="confirmed"&&(un.current=Date.now()+3e3),N.status==="draft"&&ae.lines.some(ve=>ve.inventory.recordId===N.inventory.recordId&&ve.stockFingerprint!==N.stockFingerprint)&&gl(ve=>ve+1),oe(ge))},[Pe,Hr]),Wt=(0,ce.useCallback)((N,G)=>{let ae=`${N.scope}:${N.month}:${N.building}`,ge=ze.current.get(ae);if(ae!==Pe||!ge||hi(ge)!==Hr)return;let ve={...ge,lines:ge.lines.map(ye=>{var _t;return ye.inventory.recordId===N.recordId&&!((_t=ye.photos)!=null&&_t.some(Rt=>Rt.id===G.id))?{...ye,photos:[...ye.photos||[],G]}:ye})};ze.current.set(ae,ve),kt.current===ae&&oe(ve)},[Pe,Hr]),qn=(0,ce.useCallback)((N,G)=>ot(ae=>{let ge=new Set(ae);return G?ge.add(N):ge.delete(N),ge}),[]),uo=(0,ce.useMemo)(()=>({filter:Ae,search:bt}),[Ae,bt]),Aa=(0,ce.useDeferredValue)(uo),co=Aa!==uo,Qt=(0,ce.useMemo)(()=>[...(ir==null?void 0:ir.lines)||[],...(ir==null?void 0:ir.browseLines)||[]].filter(N=>x(N.inventory.specialty)),[ir,x]),fn=(0,ce.useMemo)(()=>Qt.filter(N=>N.status==="confirmed").length,[Qt]),fo=(0,ce.useMemo)(()=>Qt.filter(B0).length,[Qt]),Zt=(0,ce.useMemo)(()=>Ky(Qt,Aa.filter,Aa.search),[Qt,Aa]),Qr=(0,ce.useMemo)(()=>{if(u!=="review"||!ir)return[];let N=new Set(Zt);return ir.lines.filter(G=>G.status==="draft"&&N.has(G))},[u,ir,Zt]),pn=u==="review"&&(((yl=F==null?void 0:F.bulkTask)==null?void 0:yl.status)==="queued"||((_a=F==null?void 0:F.bulkTask)==null?void 0:_a.status)==="running"||v instanceof nr&&!!v.readTask(`bulk:${Pe}`)),Hn=(0,ce.useMemo)(()=>{var ae;let N=(ae=F==null?void 0:F.latestBulk)==null?void 0:ae.recordIds;if(ne||!(N!=null&&N.length))return ne;let G=new Set(Qt.map(ge=>ge.inventory.recordId));return N.every(ge=>G.has(ge))},[ne,F==null?void 0:F.latestBulk,Qt]),mt=Math.max(1,Math.ceil(Zt.length/g0)),tn=Math.min(Qe,mt),kl=(0,ce.useMemo)(()=>Vy(Zt),[Zt]),hn=(0,ce.useMemo)(()=>Wy(kl,tn,g0),[kl,tn]),Vn=(F==null?void 0:F.lines.filter(N=>N.status==="confirmed").length)||0,Ai=N=>{let G=lt.current.get(N);return G||(G=ll(),lt.current.set(N,G)),G};async function Bi(){if(!(!D||Pt.current||!Vr)){Pt.current=!0,H("submitting"),re("");try{let N=await c2({month:l,clientMutationId:Ai(`generate:${l}`)});if(lt.current.delete(`generate:${l}`),H("idle"),kt.current!==Pe)return;E(N),xe(!1),(N.status==="success"||N.status==="error"&&!N.retryAt)&&await dn(!0)}catch(N){if(kt.current!==Pe){H("idle");return}re(`生成请求未确认，请刷新状态或重试：${Br(N)}`),H("error")}finally{Pt.current=!1}}}async function Ni(){if(!(!J||!F||Pt.current||Ke.size)){if(Vn!==F.lines.length){Be("pending"),pt(""),te(1),ue("仍有未确认条目");return}Pt.current=!0,De("submitting"),ue("");try{let N=await g2({scope:u,month:l,building:j,expectedVersion:F.version,clientMutationId:Ai(`finish:${Pe}:${F.version}`)}),G={...F,...N};ze.current.set(Pe,G),kt.current===Pe&&(oe(G),De("ready"))}catch(N){kt.current===Pe&&(ue(Br(N)),De("error"))}finally{Pt.current=!1}}}let It=Ke.size>0||pe==="submitting"||P==="submitting",Ba=Ga(y,"export",(F==null?void 0:F.lines)||[]),Na=!!(F&&F.month===l&&F.building===j&&F.scope===u&&F.lines.length&&o.includes(j)&&Ga(y,"read",F.lines)&&Ba);async function Kr(){if(!Na||!F||ke.current||It||pe==="loading")return;ke.current=!0,U(!0),z(null);let N=Pe;try{let[G,{downloadStocktakeExport:ae}]=await Promise.all([u2(l,j,u),my(()=>import("./part-v2-BLwuWUeU.js"),__vite__mapDeps([0,1,2]))]);if(!Se.current||kt.current!==N)return;if(!G||G.month!==l||G.building!==j||G.scope!==u)throw new Error("导出清单与所选月份或楼栋不一致，请刷新后重试");let ge=ae(G);z({error:!1,text:`已生成 ${j}${Un}表格，共 ${ge} 条记录`})}catch(G){Se.current&&kt.current===N&&z({error:!0,text:`导出失败：${Br(G)}`})}finally{ke.current=!1,Se.current&&U(!1)}}let Tt=(X==null?void 0:X.month)===l&&(X.status==="queued"||X.status==="running"),Wn=(X==null?void 0:X.month)===l?X.buildings.filter(N=>N.status==="error")||[]:[],_i=(0,ce.useMemo)(()=>{if(!F)return null;let N=F.createdAt;F.completedAt&&F.completedAt>N&&(N=F.completedAt);for(let G of[F.lines,F.browseLines??[]])for(let ae of G)ae.updatedAt>N&&(N=ae.updatedAt);return N},[F]);return(0,K.jsxs)("div",{className:"stocktake-page min-h-screen bg-gradient-to-b from-[#eef4ff] via-[#f8fbff] to-[#eef5ff] text-slate-900",children:[(0,K.jsx)(o2,{title:Un,updatedAt:_i?new Date(_i).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:!1}):"—",actions:(0,K.jsxs)(qe,{"aria-label":"返回灯塔工作台",variant:"outline",disabled:It,className:"h-11 border-white/20 bg-white/10 text-white hover:bg-white/20 hover:text-white",onClick:r,children:[(0,K.jsx)(_x,{className:"h-4 w-4"}),"返回工作台"]})}),(0,K.jsxs)("main",{className:"inventory-stocktake mx-auto w-full max-w-[1800px] px-4 py-6 md:px-8 [--stocktake-gap:0.75rem] [--stocktake-border:var(--color-blue-100)] [--stocktake-divider:var(--color-slate-100)]",children:[y.stocktakeImpersonating&&(0,K.jsx)("p",{className:"mb-3 text-sm text-slate-600",children:"代登录 · 只读"}),m==="unverified-ledger"&&(0,K.jsx)("p",{role:"status",className:"mb-3 rounded-lg border bg-white p-3",children:"历史盘点只读，尚未核验接管"}),(0,K.jsxs)(Nv,{className:"stocktake-workspace rounded-lg border-blue-100 bg-white/95 shadow-sm",children:[(0,K.jsxs)(_v,{className:"stocktake-command border-b border-blue-100",children:[(0,K.jsx)("nav",{className:"stocktake-scope-nav","aria-label":"盘点页面",children:["sample","review"].map(N=>(0,K.jsx)(qe,{variant:u===N?"secondary":"ghost","aria-current":u===N?"page":void 0,disabled:It,onClick:()=>{N!==u&&(oe(null),De("loading"),d(N))},children:N==="sample"?"重点抽盘":"库存核盘"},N))}),(0,K.jsxs)("div",{className:"stocktake-title",children:[(0,K.jsxs)("div",{className:"stocktake-title-left",children:[(0,K.jsxs)("h2",{className:"flex items-center gap-2",children:[(0,K.jsx)(rf,{className:"h-5 w-5 text-blue-600"}),Un,"清单"]}),!!Qt.length&&fn===Qt.length&&(0,K.jsx)(pi,{variant:"secondary",children:"已完成"})]}),(0,K.jsxs)("div",{className:"stocktake-command-actions",children:[(0,K.jsxs)("label",{className:"inline-flex items-center gap-2 text-sm",children:["专业",(0,K.jsxs)("select",{"aria-label":"盘点专业",value:B,disabled:It,className:"rounded-md border bg-white px-2 py-1.5 text-slate-900",onChange:N=>{I(N.target.value),te(1)},children:[!!k.length&&(0,K.jsxs)("option",{value:"own",children:["本专业（",k.join("、"),"）及未填专业"]}),(0,K.jsx)("option",{value:"all",children:"全部专业"}),ki.map(N=>(0,K.jsx)("option",{value:N,children:N},N)),(0,K.jsx)("option",{value:"unassigned",children:"未填专业"})]})]}),Ba&&(0,K.jsxs)(qe,{variant:"outline",size:"sm",disabled:!Na||Ce||It||pe==="loading",onClick:()=>void Kr(),title:"导出当前楼栋有导出权限的全部记录",children:[Ce?(0,K.jsx)(Xa,{className:"h-4 w-4 animate-spin"}):(0,K.jsx)(Lx,{className:"h-4 w-4"}),Ce?"导出中…":`导出${j}${k.length?"本专业":"全部"}记录`]}),(0,K.jsx)(ME,{label:"盘点月份",month:l,disabled:It,onChange:N=>{i(N),te(1),Be("all")}}),(0,K.jsxs)(qe,{variant:"outline",size:"sm",disabled:It||pe==="loading",onClick:()=>{yr(N=>N+1),Da&&(vl.current=cn,gl(N=>N+1)),dn(!0)},"aria-label":"刷新盘点状态",children:[(0,K.jsx)(Qx,{className:"h-4 w-4"}),"刷新"]}),Vr&&D&&(0,K.jsxs)(qe,{size:"sm",disabled:It||Tt||pe==="loading",onClick:()=>void Bi(),children:[(0,K.jsx)(Hx,{className:"h-4 w-4"}),P==="submitting"?"提交中…":Tt?"生成中":"生成本月清单"]})]})]}),(0,K.jsx)("nav",{className:"stocktake-building-nav","aria-label":"盘点楼栋",children:o.map(N=>{var wr;let G=ze.current.get(`${u}:${l}:${N}`),ae=(L==null?void 0:L.month)===l?L.buildings.find(er=>er.building===N):null,ge=u==="review"?ae==null?void 0:ae.review:ae,ve=G&&[...G.lines,...G.browseLines||[]].filter(er=>x(er.inventory.specialty)),ye=(wr=ge==null?void 0:ge.professionCounts)==null?void 0:wr.filter(er=>x(er.specialty)),_t=(ve==null?void 0:ve.length)??(ye==null?void 0:ye.reduce((er,wl)=>er+wl.total,0))??(B==="all"?ge==null?void 0:ge.total:void 0),Rt=(ve==null?void 0:ve.filter(er=>er.status==="confirmed").length)??(ye==null?void 0:ye.reduce((er,wl)=>er+wl.confirmed,0))??(ge==null?void 0:ge.confirmed)??0;return(0,K.jsxs)(qe,{disabled:It,"aria-pressed":N===j,variant:"ghost",onClick:()=>{h(N),te(1),Be("all")},children:[N,(0,K.jsx)("span",{children:(ge==null?void 0:ge.status)==="not_started"&&!G?"未生成":_t===void 0?"—":`${Rt}/${_t}`})]},N)})})]}),(P==="submitting"||Tt||Wn.length>0||ee||(X==null?void 0:X.month)===l&&X.status==="success")&&(0,K.jsxs)("div",{className:`stocktake-generation ${Wn.length||ee?"stocktake-generation-error":""}`,role:Wn.length||ee?"alert":"status",children:[P==="submitting"?(0,K.jsxs)(K.Fragment,{children:[(0,K.jsx)(Xa,{className:"h-4 w-4 animate-spin"}),"正在提交生成任务…"]}):ee?(0,K.jsx)("span",{children:ee}):Tt?(0,K.jsxs)(K.Fragment,{children:[(0,K.jsx)(Xa,{className:`h-4 w-4 ${Z?"":"animate-spin"}`}),(0,K.jsx)("span",{children:Z?"后台仍在生成，可离开页面":`正在生成 · ${(X==null?void 0:X.buildings.filter(N=>N.status==="done").length)||0}/${(X==null?void 0:X.buildings.length)||0} 栋`})]}):Wn.length?(0,K.jsxs)("span",{children:[Uy(Wn),X!=null&&X.retryAt?" · 将自动重试":""]}):(0,K.jsx)("span",{children:"本月清单已生成"}),Z&&(0,K.jsx)(qe,{size:"sm",variant:"outline",onClick:()=>void dn(!0),children:"查看进度"})]}),q&&(0,K.jsx)("div",{className:q.error?"stocktake-error":"stocktake-generation",role:q.error?"alert":"status",children:q.text}),Y&&(0,K.jsxs)("div",{className:"stocktake-error",role:"alert",children:[(0,K.jsx)("span",{children:Y}),(0,K.jsx)(qe,{size:"sm",variant:"outline",disabled:It,onClick:()=>void dn(!0),children:"重新加载"})]}),pe==="loading"&&(0,K.jsxs)("div",{className:"stocktake-empty",role:"status",children:[(0,K.jsx)(Xa,{className:"animate-spin"}),"加载中"]}),pe!=="loading"&&!F&&pe!=="error"&&(0,K.jsxs)("div",{className:"stocktake-empty",children:[(0,K.jsx)(rf,{className:"h-7 w-7 text-slate-300"}),(0,K.jsxs)("span",{children:[j," ·"," ",Tt?"清单生成中":Vr?"尚未生成盘点清单":"本月暂无盘点明细"]})]}),F&&F.scope===u&&F.month===l&&F.building===j&&(0,K.jsxs)("section",{"aria-busy":co,className:"stocktake-list",children:[F.bulkTask&&(0,K.jsx)("div",{className:"stocktake-generation",role:F.bulkTask.status==="error"?"alert":"status",children:F.bulkTask.status==="error"?F.bulkTask.error:"批量确认处理中，草稿已保留"}),!Q&&(Sa||so>0)&&(0,K.jsxs)("div",{className:"stocktake-generation",role:Sa||Ne!=null&&Ne.error?"alert":"status",children:[(0,K.jsx)("span",{children:(Ne==null?void 0:Ne.workerEnabled)===!1?"飞书结果同步未启用":Sa||(Ne!=null&&Ne.error?`飞书同步失败 ${Ne.error} 项 · ${Ne.message}`:Ne&&Ne.pending+Ne.syncing>0?`飞书同步中 · 已同步 ${Ne.success}/${so}`:"飞书已同步")}),we&&(Ne==null?void 0:Ne.workerEnabled)!==!1&&!!(Ne!=null&&Ne.error)&&(0,K.jsx)(qe,{size:"sm",variant:"outline",disabled:Fi||!we,onClick:()=>void bl(),children:Fi?"提交中…":"重试同步"}),Sa&&!(Ne!=null&&Ne.error)&&(0,K.jsx)(qe,{size:"sm",variant:"outline",onClick:()=>yr(N=>N+1),children:"重新查询同步状态"})]}),(0,K.jsxs)("div",{className:"stocktake-list-header border-b border-blue-100 bg-slate-50/50",children:[(0,K.jsxs)("div",{className:"stocktake-list-title",children:[j,Un,"清单",(0,K.jsxs)("span",{className:"stocktake-progress",children:["已盘 ",(0,K.jsx)("b",{children:fn})," / ",Qt.length]}),(0,K.jsxs)("span",{className:"stocktake-progress",children:["待盘 ",(0,K.jsx)("b",{children:Qt.length-fn})]}),(0,K.jsxs)("span",{className:`stocktake-progress ${fo?"stocktake-difference":""}`,children:["差异 ",(0,K.jsx)("b",{children:fo})]}),co&&(0,K.jsx)(Xa,{"aria-label":"筛选中",className:"h-4 w-4 animate-spin text-blue-600"})]}),(0,K.jsxs)("div",{className:"stocktake-toolbar",children:[(0,K.jsx)("div",{className:"stocktake-filter","aria-label":"盘点状态",children:[["all","全部"],["pending","待盘"],["confirmed","已盘"],["difference","差异"],["surplus","盘盈"],["shortage","盘亏"],["matched","一致"]].map(([N,G])=>(0,K.jsx)(qe,{size:"sm",variant:Ae===N?"secondary":"ghost","aria-pressed":Ae===N,onClick:()=>{Be(N),te(1)},children:G},N))}),u==="review"&&J&&Vr&&(pn||F.status==="open"&&(ne||Qr.length>0))&&(0,K.jsx)(qe,{size:"sm",disabled:It||pe==="loading"||co||!pn&&!Qr.length,onClick:()=>ml(Qr),children:pn?"查看处理结果":k.length?"一键确认本专业":"一键确认"}),u==="review"&&se&&Hn&&Vr&&((Ri=F.latestBulk)==null?void 0:Ri.status)==="confirmed"&&(0,K.jsx)(qe,{size:"sm",variant:"outline",disabled:It,onClick:()=>lo(!0),children:"一键撤销"}),(0,K.jsxs)("div",{className:"stocktake-search",children:[(0,K.jsx)(Yx,{"aria-hidden":"true"}),(0,K.jsx)(al,{"aria-label":"查找盘点条目",placeholder:"名称、类别号、库位等",title:"可按名称、类别号、规格、品牌、库位、专业、确认人或工号组合搜索，关键词用空格分隔",value:bt,onChange:N=>{pt(N.target.value),te(1)}})]})]}),(Ae!=="all"||bt.trim())&&(0,K.jsxs)("div",{className:"stocktake-filter-summary",children:[(0,K.jsx)("span",{role:"status",children:co?"筛选中…":`筛选结果 ${Zt.length} / ${Qt.length} 项`}),(0,K.jsx)(qe,{size:"sm",variant:"ghost",onClick:()=>{pt(""),Be("all"),te(1)},children:"清除搜索和状态筛选"})]})]}),F.shortfall>0&&(0,K.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:["随机候选不足 ",F.shortfall," 项，近期已盘条目未重复抽取。"]}),Vr&&F.status!=="completed"&&no(y,"update")&&(0,K.jsx)("p",{className:"stocktake-photo-hint",children:"可将照片拖到对应记录，或选中记录后按 Ctrl+V 粘贴。"}),(Et==null?void 0:Et.unavailable)&&(0,K.jsx)("p",{className:"stocktake-shortfall",role:"status",children:"台账暂未更新，显示最近可用的数量。"}),!(Et!=null&&Et.unavailable)&&!!((sr=Et==null?void 0:Et.value)!=null&&sr.unavailable)&&(0,K.jsxs)("p",{className:"stocktake-shortfall",role:"status",children:[Et.value.unavailable," 项暂未取得可用的剩余库存，请核对库存条目或单位。"]}),(0,K.jsxs)("div",{className:"stocktake-row stocktake-column-head","aria-hidden":"true",children:[(0,K.jsx)("span",{children:"物品 / 类别号"}),(0,K.jsx)("span",{className:"stocktake-location",children:"库位"}),(0,K.jsx)("span",{children:"来源"}),(0,K.jsx)("span",{className:"stocktake-number",children:"台账数量"}),(0,K.jsx)("span",{children:"实盘数量"}),(0,K.jsx)("span",{className:"stocktake-number",children:"差异"}),(0,K.jsx)("span",{children:"确认人"}),(0,K.jsx)("span",{className:"stocktake-action-head",children:"操作"})]}),hn.map(N=>(0,K.jsxs)("section",{"aria-label":`${N.name}盘点分组`,children:[(0,K.jsxs)("h3",{className:"stocktake-warehouse-head",children:[(0,K.jsx)("span",{children:N.name}),(0,K.jsxs)("small",{children:["已盘 ",N.confirmed," / ",N.total]})]}),N.lines.map(G=>{let ae=Di.get(G.inventory.recordId);return(0,K.jsx)(IE,{line:G,scope:u,month:l,syncState:(ae==null?void 0:ae[1])===G.version?ae[2]:void 0,syncWorkerEnabled:(Ne==null?void 0:Ne.workerEnabled)!==!1&&!Q,readOnly:!Vr||F.status==="completed"||!!(F.bulkTask&&["queued","running"].includes(F.bulkTask.status))||pe==="submitting",searchPeople:Wr,onSaved:Nt,onPhotoSaved:Wt,onBusy:qn,drafts:v},`${u}:${F.month}:${F.building}:${G.inventory.recordId}:${G.inventory.unit}:${G.lastUndoneAt||""}`)})]},N.name)),!Zt.length&&(0,K.jsx)("div",{className:"stocktake-empty",children:F.lines.length||(ho=F.browseLines)!=null&&ho.length?"当前筛选下没有匹配条目":"本楼本月无盘点条目"}),(0,K.jsxs)("div",{className:"stocktake-footer",children:[(0,K.jsxs)("span",{children:["第 ",tn," / ",mt," 页 · 共 ",Zt.length," 项"]}),(0,K.jsxs)("div",{children:[(0,K.jsx)(qe,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"上一页",disabled:tn<=1||It,onClick:()=>te(tn-1),children:(0,K.jsx)(Dv,{})}),(0,K.jsx)(qe,{size:"icon-sm",variant:"outline",className:"border-blue-100","aria-label":"下一页",disabled:tn>=mt||It,onClick:()=>te(tn+1),children:(0,K.jsx)(Av,{})}),J&&ne&&(0,K.jsx)(qe,{disabled:!Vr||It||F.status==="completed",onClick:()=>void Ni(),children:F.status==="completed"?"已完成":pe==="submitting"?"保存中…":k.length?"完成本专业盘点":"完成本楼盘点"})]})]})]})]})]}),u==="review"&&(F==null?void 0:F.scope)===u&&F.month===l&&F.building===j&&(0,K.jsx)($E,{open:Bt!==null,onOpenChange:N=>{N||ml(null)},sheet:ir||F,pending:Bt??[],currentMatches:Qr,profession:B,search:Aa.search.trim(),drafts:v,searchPeople:Wr,onSubmitting:N=>{kt.current===Pe&&De(N?"submitting":"ready")},onAccepted:N=>{let G={...F,bulkTask:N};ze.current.set(Pe,G),kt.current===Pe&&oe(G)},onSaved:N=>{let G={...N,browseLines:N.browseLines??F.browseLines,browseStatus:N.browseStatus??F.browseStatus};ze.current.set(Pe,G),kt.current===Pe&&(un.current=Date.now()+3e3,oe(G),ue(""))}},Pe),u==="review"&&(F==null?void 0:F.scope)===u&&F.month===l&&F.building===j&&(0,K.jsx)(UE,{open:Si,onOpenChange:lo,sheet:F,onSubmitting:N=>{kt.current===Pe&&De(N?"submitting":"ready")},onSaved:N=>{let G={...N,browseLines:N.browseLines??F.browseLines,browseStatus:N.browseStatus??F.browseStatus},ae=new Set(F.lines.filter(ge=>ge.status==="confirmed").map(ge=>ge.inventory.recordId));G.lines.filter(ge=>ge.status==="draft"&&ae.has(ge.inventory.recordId)).forEach(ge=>v.delete(`review:${l}:${j}:${ge.inventory.recordId}`)),ze.current.set(Pe,G),kt.current===Pe&&(oe(G),ue(""))}},`undo:${Pe}`)]})}var HE=`/*! tailwindcss v4.1.18 | MIT License | https://tailwindcss.com */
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
`,ut=le(ft(),1);function VE(r,o){let l=r==null?void 0:r.principal;if(!(l!=null&&l.accountId)||!l.role||!l.effectiveAuthorization||!Array.isArray(r.allowedBuildings)||r.allowedBuildings.some(f=>!N0.includes(f)))throw new Error("灯塔未返回有效的盘点账号或楼栋范围");let i=[...new Set(r.allowedBuildings)];if(!no(l,"read"))throw new Error("当前账号没有库存盘点查看权限");if(!i.length)throw new Error("当前账号没有可盘点的楼栋");let{mode:u,readOnlyReason:d}=r;return{principal:{...l,stocktakeReadOnly:o||u!=="active"&&u!=="fixture"||d==="unverified-ledger",stocktakeImpersonating:o},allowedBuildings:i,mode:u,readOnlyReason:d,historyMissing:r.historyMissing===!0,historyRestoring:r.historyRestoring===!0,canImportHistory:u==="readonly"&&r.canImportHistory===!0}}function WE({canImport:r,reload:o}){let[l,i]=(0,Xt.useState)(null),[u,d]=(0,Xt.useState)(""),[f,h]=(0,Xt.useState)(!1),b=(0,Xt.useRef)(null);(0,Xt.useEffect)(()=>()=>{var m;return(m=b.current)==null?void 0:m.abort()},[]);async function v(){var y;if(!r||!l||b.current)return;let m=new AbortController;b.current=m,h(!0),d("");try{await $r.post("/api/inventory-management/stocktake/history-snapshot",l,{headers:{"Content-Type":"application/octet-stream"},signal:m.signal,timeout:9e4}),m.signal.aborted||await o(!0)}catch(k){if(m.signal.aborted)return;let B=k==null?void 0:k.response,I=(y=B==null?void 0:B.data)==null?void 0:y.message;d(typeof I=="string"&&I?I:"未能确认上传结果，请刷新状态后重试"),(B==null?void 0:B.status)===403&&await o()}finally{b.current=null,m.signal.aborted||h(!1)}}return(0,ut.jsxs)("section",{className:"space-y-3 rounded-lg border bg-white p-4",children:[(0,ut.jsx)("h2",{className:"font-semibold",children:"盘点历史快照尚未安装"}),r?(0,ut.jsxs)(ut.Fragment,{children:[(0,ut.jsxs)("label",{className:"block space-y-1 text-sm",children:[(0,ut.jsx)("span",{children:"选择未经压缩的原始 JSON 快照（原名 inventory-stocktake-ledger.json）"}),(0,ut.jsx)(al,{type:"file",accept:".json,application/json",disabled:f,onChange:m=>{var y;i(((y=m.currentTarget.files)==null?void 0:y[0])??null),d("")}})]}),(0,ut.jsx)("p",{className:"text-sm text-muted-foreground",children:"仅接受与全景停写时核验结果一致的快照。"})]}):(0,ut.jsx)("p",{className:"text-sm text-muted-foreground",children:"管理员安装后，请刷新查看盘点记录。"}),u&&(0,ut.jsx)("p",{role:"alert",className:"text-sm text-destructive",children:u}),(0,ut.jsxs)("div",{className:"flex flex-wrap gap-2",children:[r&&(0,ut.jsx)(qe,{type:"button",size:"sm",disabled:!l||f,onClick:v,children:f?"正在上传…":"上传历史快照"}),(0,ut.jsx)(qe,{type:"button",size:"sm",variant:"outline",disabled:f,onClick:()=>void o(),children:"刷新状态"})]})]})}function QE({options:r,session:o}){let[l,i]=(0,Xt.useState)(r.readUrl);(0,Xt.useEffect)(()=>{let x=()=>i(r.readUrl());return window.addEventListener("popstate",x),()=>window.removeEventListener("popstate",x)},[r]);let u=(0,Xt.useMemo)(()=>new URL(l,window.location.origin),[l]),d=u.searchParams.get("scope"),f=d==="review"?"review":"sample",h=u.searchParams.get("month"),b=F0(h),v=u.searchParams.get("building"),m=v&&o.allowedBuildings.includes(v)?v:o.allowedBuildings[0],y=u.searchParams.get("filter"),[k]=(0,Xt.useState)(()=>new nr(o.principal,o.principal.stocktakeReadOnly?null:void 0));(0,Xt.useEffect)(()=>{function x(Q){document.documentElement.dataset.clipflowApprovedUnload!=="1"&&[...k.values()].some(D=>D.dirty)&&(Q.preventDefault(),Q.returnValue="")}return window.addEventListener("beforeunload",x),()=>window.removeEventListener("beforeunload",x)},[k]);function B(x,Q=!1){let D=new URL(r.readUrl(),window.location.origin);D.searchParams.set("scope",f==="sample"?"focus":"review"),D.searchParams.set("month",b),D.searchParams.set("building",m),D.searchParams.delete("filter");for(let[j,L]of Object.entries(x))D.searchParams.set(j,L);r.navigate("/stocktake?"+D.searchParams.toString(),Q),i(r.readUrl())}let I=v!==null&&!o.allowedBuildings.includes(v)?"当前账号无权查看链接指定的盘点楼栋":h!==null&&h!==b?"链接指定的盘点月份无效":d!==null&&!["sample","focus","review"].includes(d)?"链接指定的盘点类型无效":"";return I?(0,ut.jsxs)("section",{className:"rounded-lg border bg-white p-4",children:[(0,ut.jsx)("p",{role:"alert",children:I}),(0,ut.jsxs)("button",{type:"button",className:"mt-2 text-blue-700",onClick:()=>B({},!0),children:["打开",b," · ",m,f==="review"?"库存核盘":"重点抽盘"]})]}):(0,ut.jsx)(ff.Provider,{value:o.principal,children:(0,ut.jsx)(qE,{month:b,scope:f,initialBuilding:m,initialFilter:y,allowedBuildings:o.allowedBuildings,drafts:k,onBack:r.onBack,readOnlyReason:o.readOnlyReason,onBuildingChange:x=>B({building:x}),onMonthChange:x=>B({month:x}),onScopeChange:x=>B({scope:x==="sample"?"focus":"review"})})})}function KE({options:r}){let o=!!r.impersonationId,[l,i]=(0,Xt.useState)(null),[u,d]=(0,Xt.useState)(""),f=(0,Xt.useRef)(null),h=(0,Xt.useCallback)(async(v=!1)=>{var y,k;(y=f.current)==null||y.abort();let m=new AbortController;f.current=m,v&&i(null);try{let{data:B}=await $r.get("/api/inventory-management/stocktake/session",{signal:m.signal,timeout:9e4,headers:{"Cache-Control":"no-cache"}});if(m.signal.aborted)return;let I=VE(B,o);i(I),d("")}catch(B){if(m.signal.aborted)return;i(null);let I=(k=B==null?void 0:B.response)==null?void 0:k.status;d(I===401?"请先登录灯塔":I===403?"当前账号没有库存盘点权限":I===409?"页面登录身份已变化，请刷新后重试":B instanceof Error&&!I&&!("isAxiosError"in B)?B.message:"盘点身份读取失败，请重试")}},[o]);if((0,Xt.useEffect)(()=>{h(!0);let v=()=>{document.visibilityState!=="hidden"&&h()},m=y=>{var k;(k=f.current)==null||k.abort(),i(null),d(y.detail===401?"请先登录灯塔":"当前账号无权读取该盘点范围")};return window.addEventListener("focus",v),window.addEventListener("pageshow",v),document.addEventListener("visibilitychange",v),window.addEventListener("lighthouse-stocktake-access",m),()=>{var y;(y=f.current)==null||y.abort(),window.removeEventListener("focus",v),window.removeEventListener("pageshow",v),document.removeEventListener("visibilitychange",v),window.removeEventListener("lighthouse-stocktake-access",m)}},[h]),(0,Xt.useEffect)(()=>{if(!(l!=null&&l.historyRestoring))return;let v=window.setTimeout(()=>void h(),1200);return()=>window.clearTimeout(v)},[l,h]),!l)return(0,ut.jsxs)("div",{className:"rounded-lg border bg-white p-4",role:u?"alert":"status",children:[u||"正在核对盘点权限…"," ",u&&(0,ut.jsx)("button",{type:"button",className:"ml-2 text-blue-700",onClick:()=>void h(!0),children:"重新读取"})]});let b=v2(l.principal)+JSON.stringify([l.allowedBuildings,l.principal.stocktakeReadOnly]);return l.historyRestoring?(0,ut.jsx)("div",{className:"rounded-lg border bg-white p-4",role:"status",children:"正在接入全景盘点历史…"}):l.historyMissing?(0,ut.jsx)(WE,{canImport:l.canImportHistory===!0,reload:h},b+l.canImportHistory):(0,ut.jsx)(QE,{options:r,session:l},b)}function JE(r,o){let l=document.createElement("style");l.textContent=HE;let i=document.createElement("div");i.className="lh-stocktake";let u=document.createElement("div");u.className="lh-stocktake",r.append(l,i),document.body.append(u);let d=$r.interceptors.request.use(h=>(h.headers.set("X-Clipflow-Impersonation",o.impersonationId||""),h)),f=(0,rw.createRoot)(i);return f.render((0,ut.jsx)(pf.Provider,{value:u,children:(0,ut.jsx)(KE,{options:o})})),()=>{f.unmount(),$r.interceptors.request.eject(d),u.remove(),l.remove(),i.remove()}}/*! Bundled license information:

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
*/const g7=Object.freeze(Object.defineProperty({__proto__:null,mountStocktake:JE},Symbol.toStringTag,{value:"Module"}));export{le as I,YE as O,Vy as d,g7 as s,sn as x};
