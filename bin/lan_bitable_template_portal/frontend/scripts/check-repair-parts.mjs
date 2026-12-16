import assert from 'node:assert/strict';
import { readFile, writeFile, mkdtemp } from 'node:fs/promises';
import path from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { build } from 'vite';
import vue from '@vitejs/plugin-vue';
import workspaceNightTheme from './workspace-night-theme.mjs';
import { chromium } from 'playwright';
import { adaptRepairController, controllerBindings } from './workspace-repair-adapter.mjs';
import { compileScript, parse } from '@vue/compiler-sfc';

const lighthouse = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const panorama = process.argv[2] ? path.resolve(process.argv[2]) : '';
const output = await mkdtemp(path.join(tmpdir(), 'repair-parts-'));
const source = (root, file) => readFile(path.join(root,file),'utf8');
const origin = 'http://repair-parts.invalid/';
// Compile the real shortcut slot with an empty ordinary shortcut list, without starting any dashboard readers.
const workbench = await source(lighthouse,'src/workspace-v2/workbench/WorkbenchHome.vue');
const nav = workbench.match(/<template #shortcuts>([\s\S]*?)<\/template>/)[1];
const gate = workbench.match(/^const showRepairParts = .*$/m)[0];
const slot = `<script setup lang="ts">
import {computed} from 'vue';
import RepairPartsEntry from '/src/components/RepairPartsEntry.vue';
const props=defineProps<{user:any}>();
const concreteScopes=computed(()=>[{value:'A'}, {value:'B'}]);
const shortcuts=[],visibleShortcuts=[],selectedScope='A',accessKey='isolate';
${gate}
</script><template>${nav}</template>`;
for (const [kind, legacy, view] of [['management','RepairManagementPage','RepairWorkspace'], ['followup','RepairFollowupPanel','RepairFollowups']]) {
  const original = await source(lighthouse, 'src/components/' + legacy + '.vue');
  const modern = await source(lighthouse, 'src/workspace-v2/' + view + '.vue');
  const adapter = adaptRepairController(original, kind, controllerBindings(modern));
  compileScript(parse(adapter).descriptor, {id:kind});
  assert.match(adapter, /confirmRepairClosure/);
}
if (panorama) {
  for (const file of ['actions.ts','create.ts','board.ts','fields.ts','board.css']) {
    const a = await source(lighthouse,'src/repair-parts/'+file);
    const b = await source(panorama,'client/src/repair-parts/'+file);
    assert.ok(a.replaceAll('\r','') === b.replaceAll('\r',''), file + ' differs between apps');
  }
  const a = await source(lighthouse,'src/repair-parts/contract.ts');
  const b = await source(panorama,'shared/repair-parts.interface.ts');
  const publicPart = text => text.slice(text.indexOf('export const REPAIR_PARTS_SCOPES')).trim().replaceAll('\r','');
  assert.ok(publicPart(a) === publicPart(b), 'Refresh the Lighthouse copy of the shared contract');
}

// Real entry components and dialogs. Only the Panorama session and transport are replaced.
async function bundle(react) {
  const root = react ? panorama : lighthouse;
  const entry = react ? `
    import React from 'react';
    import {createRoot} from 'react-dom/client';
    import {RepairPartsEntry} from '@/repair-parts/RepairPartsEntry';
    createRoot(document.getElementById('app')).render(React.createElement(RepairPartsEntry));
  ` : `
    import {createApp,h} from 'vue';
    import Entry from '/src/components/RepairPartsEntry.vue';
    import Shortcuts from 'isolated-shortcuts.vue';
    import {useRepairClosure} from '/src/repair-parts/lighthouse';
    import Confirmation from '/src/workspace-v2/RepairConfirmation.vue';
    import {applyNightMode} from '/src/workspace-v2/theme';
    import '/src/workspace-v2/night.css';
    document.documentElement.classList.add('workspace-v2');
    window.theme = applyNightMode;
    import {setImpersonationContext} from '/src/api/client';
    const mode = location.search.slice(1);
    if(mode==='impersonating')setImpersonationContext('simulated');
    const work=mode.startsWith('work');
    const user={modules:mode==='work-denied'?[]:['repair_management'],impersonation:mode==='work-as-other'};
    createApp({setup(){
      const closure=useRepairClosure();
      window.checkClose = () => closure.confirmRepairClosure(['A'],'recRepair');
      return ()=>[work?h(Shortcuts,{user}):h(Entry, {
      scopes:['A'],title:'模拟维修单', specialty:'电气',repairId:'recRepair', followupId:mode==='unsaved'?'':'recFollow',
      readOnly:mode==='readonly',
    }), h(Confirmation,{open:!!closure.message,message:closure.message,title:'结案前核对备件',confirmLabel:'仍然保存',onResolve:closure.answer})];
    }}).mount('#app');
  `;
  const mock = {
    '@/access/AccessProvider': "export const useAccess=()=>({accountId:'test-account',role:'inventory_admin',buildings:['A楼','B楼'],purchaseBuilding:'A楼',impersonation:location.search==='?impersonating'})",
    '@lark-apaas/client-toolkit/utils/getAxiosForBackend': `
      export async function axiosForBackend(options) {
        const response=await fetch(options.url,{method:options.method,body:JSON.stringify(options.data),signal:options.signal});
        const data=await response.json();
        if(!response.ok) throw {response:{data,status:response.status}};
        return {data};
      }
    `
  };
  const id=path.join(root,'test-repair-parts-entry.ts').replaceAll('\\','/');
  const slotId=path.join(root,'isolated-shortcuts.vue').replaceAll('\\','/');
  const result = await build({root, mode:'test', publicDir:false, configFile:false, envFile:false, logLevel:'error',
    define:{'process.env.NODE_ENV':'"production"'},
    css:{postcss:{plugins:react?[]:[workspaceNightTheme()]}},
    resolve:{alias:react?{'@':path.join(root,'client/src'),'@shared':path.join(root,'shared')}:{}},
    plugins:[{name:'repair-parts-fixture',enforce:'pre',
      resolveId(name) {
        if(name === id) return id;
        if(name === 'isolated-shortcuts.vue')return slotId;
        if(react && name.replaceAll('\\','/').endsWith('/access/AccessProvider')) return '\0@/access/AccessProvider';
        if(react && Object.hasOwn(mock,name))return '\0'+name;
      },
      load(name){if(name===id)return entry;if(name===slotId)return slot;if(name.startsWith('\0') && Object.hasOwn(mock,name.slice(1)))return mock[name.slice(1)];}
    }, ...(!react?[vue()]:[])],
    build:{write:false,minify:false,cssCodeSplit:false,rollupOptions:{input:id,output:{inlineDynamicImports:true}}},
  });
  return {js:result.output.find(asset=>asset.type==='chunk').code,
    css:result.output.filter(asset=>asset.fileName.endsWith('.css')).map(asset=>asset.source).join('\n')};
}
const vueBundle = await bundle(false);
const reactBundle = panorama ? await bundle(true) : vueBundle;
const browser = await chromium.launch({headless:true});
const errors=[], calls=[], writes=[];
const item = {name:'模拟模块',specification:'测试规格',unit:'只',sku:'SKU-A',specialty:'电气',availableQuantity:8,
  catalogRecordId:'recCatalog',inventoryRecordId:'recStock',primaryCategory:'电气类',secondaryCategory:'模块类',brand:'示例'};
let items=[], rejectWrite=false, deny=false, revision=0, grant=true;
const documents={borrow:'recBorrow',purchase:'recPurchase'};
function fresh(actions,source='stock',line={},part={}) {
  revision++;
  items=[{id:'testpart',scope:'A',repairId:'recRepair',followupId:'recFollow',name:item.name,
    specification:item.specification,unit:item.unit,sku:item.sku,specialty:item.specialty,quantity:2,
    status:'办理中',used:0,version:revision,lines:[{id:'testline',source,quantity:2,used:0,status:'办理中',actions,...line}],...part}];
}
const pageFor = async (react,mode,width) => {
  const page = await browser.newPage({viewport:{width,height:920}});
  page.setDefaultTimeout(5000);
  page.on('pageerror',e=>errors.push(String(e)));
  page.on('dialog',async d=>{errors.push('native confirm'); await d.dismiss()});
  const assets=react ? reactBundle : vueBundle;
  const api=react?'/api/inventory-management/repair-parts':'/api/repair-management/parts';
  await page.route('**/*',async route=>{
    const req=route.request(), url=new URL(req.url()), path=url.pathname;
    const ok=data=>route.fulfill({json:{ok:true,data}});
    const fail=(status,error)=>route.fulfill({status,json:{ok:false,error}});
    if (url.origin+'/'!==origin) { errors.push('external request');return route.abort(); }
    if (path==='/')return route.fulfill({contentType:'text/html',body:'<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width"><style>body{margin:12px;font-family:sans-serif}</style><link rel="stylesheet" href="/style.css"><main id="app"></main><script type="module" src="/entry.js"></script>'});
    if (path==='/style.css')return route.fulfill({contentType:'text/css',body:assets.css});
    if (path==='/entry.js')return route.fulfill({contentType:'application/javascript',body:assets.js});
    if (!react && req.method()==='GET' && url.searchParams.get('scope')==='A') {
      if (path==='/api/repair-management/records' && url.searchParams.get('q')==='循环泵')
        return ok({records:[{title:'循环泵检修',record_id:'recRepair',specialty:'暖通'}]});
      if (path==='/api/repair-management/followups' && url.searchParams.get('summary_record_id')==='recRepair')
        return ok({records:[{created_time:'2026-12-16 09:10',record_id:'recFollow',display_fields:{维修简述:'更换密封件'}}]});
    }
    if (path!==api || req.method()!=='POST'){errors.push('unexpected '+path);return route.abort();}
    const cmd=req.postDataJSON();
    calls.push({api,cmd});
    if (['tableId','nonce','timestamp','recordId','command','actor','scopes'].some(k=>Object.hasOwn(cmd,k))||
      req.headers()['x-lighthouse-signature'])errors.push('browser identity or signature');
    if (deny)return fail(403,'权限已收回');
    if (cmd.action==='list')return ok({revision:String(revision),items:cmd.scope==='A'?items:[],permissions:grant?['stock','borrow','purchase','create']:[]});
    if (cmd.action==='options')return ok({items:[{...item,building:(cmd.sourceScope||cmd.scope)+'楼'}],
      assignees:[{id:'recPerson',name:'模拟接单人'}],locations:[{recordId:'recShelf',name:'库内 05'}]});
    if (cmd.action==='candidates')return ok({items:[{recordId:'recMatch',kind:'outbound',label:'已有出库',availableQuantity:2},
      {recordId:'recSmall',kind:'outbound',label:'不足出库',availableQuantity:1}]});
    if(!['create','act'].includes(cmd.action))return fail(400,'错误命令');
    writes.push(cmd);
    if (rejectWrite){rejectWrite=false;return fail(503,'网络中断');}
    if (cmd.action==='create')fresh(['accept'],'stock',{}, {quantity:cmd.quantity});
    else {
      if (cmd.version!==items[0].version)return fail(409,'版本冲突');
      const used=cmd.op==='confirm-outbound'?2:0;
      fresh([],items[0].lines[0].source,{used},{status:used?'已领用':'已提交',used});
    }
    return ok({item:items[0]});
  });
  await page.goto(origin+'?'+mode);
  return page;
};
const btn=(page,name)=>page.getByRole('button',{name,exact:true});
const field=(page,name)=>page.getByLabel(name,{exact:true});
const see=async(page,text)=>page.getByText(text,{exact:false}).first().waitFor({state:'visible'});
const countWrites=async(n)=>{for(let i=0;i<100&&writes.length<n;i++)await new Promise(r=>setTimeout(r,25));assert.equal(writes.length,n);};
const upload={name:'现场.png',mimeType:'image/png',buffer:Buffer.from('fixture-attachment')};
async function snapshot(page,label){
  assert.equal(await page.locator('.rp-board:visible').evaluate(el=>el.scrollWidth-el.clientWidth<=1 && el.getBoundingClientRect().right<=innerWidth),true,label+' overflow');
  await page.screenshot({path:path.join(output,label+'.png')});
}
try {
  const a=await pageFor(false,'follow',1200);
  const b=await pageFor(!!panorama,'work',1000);
  await btn(a,'办理维修备件').click();
  await btn(b,'维修备件').click();
  await see(a,'当前范围暂无备件需求');
  await see(b,'当前范围暂无备件需求');
  const unsaved=await pageFor(false,'unsaved',820);
  await btn(unsaved,'查看本单备件').click();
  await see(unsaved,'当前范围暂无备件需求');
  assert.equal(await btn(unsaved,'新增需求').count(),0,'a new follow-up must be saved first');
  await unsaved.close();
  const direct=await pageFor(false,'work',820);
  await btn(direct,'维修备件').click();
  await btn(direct,'新增需求').click();
  await field(direct,'维修单记录编号').fill('recRepair');
  await field(direct,'跟进记录编号').fill('recFollow');
  await btn(direct,'核对跟进').click();
  await btn(direct,'确认新增需求').waitFor();
  assert.equal(writes.length,0);
  await direct.close();
  await btn(a,'新增需求').click();
  await field(a,'需求数量').fill('6');
  await btn(a,'查询').click();
  await a.locator('.rp-options button').first().click();
  await field(a,'分拆数量').fill('2');
  await btn(a,'添加来源').click();
  await field(a,'来源').nth(1).selectOption('borrow');
  await field(a,'借出楼栋').filter({visible:true}).selectOption('B');
  await field(a,'分拆数量').nth(1).fill('2');
  await btn(a,'添加来源').click();
  await field(a,'来源').nth(2).selectOption('purchase');
  await field(a,'接单人').nth(2).selectOption('recPerson');
  await field(a,'分拆数量').nth(2).fill('1');
  await btn(a,'确认新增需求').click();
  await see(a,'请核对分拆数量');
  assert.equal(writes.length,0);
  await field(a,'分拆数量').nth(2).fill('2');
  await a.locator('.rp-edit').evaluate(node=>node.closest('dialog').scrollTop=0);
  await snapshot(a,'split-desktop');
  rejectWrite=true;
  await btn(a,'确认新增需求').click();
  await see(a,'网络中断');
  await btn(a,'确认新增需求').click();
  await countWrites(2);
  const start=Date.now();
  await btn(b,'接单').waitFor();
  const delay=Date.now()-start;
  assert.ok(delay<2000,'other page updated after '+delay);
  assert.deepEqual(writes[0],writes[1]);
  assert.equal(writes[0].lines[1].sourceScope,'B');
  assert.equal(writes[0].lines[2].assignee,'recPerson');
  assert.equal(writes[0].lines[0].inventoryRecordId,item.inventoryRecordId);
  assert.equal(writes[0].quantity,6);
  await btn(b,'接单').click();
  await btn(b,'确认接单').click();
  await countWrites(3);
  assert.equal(writes[2].op,'accept');
  assert.equal(writes[2].followupId,'recFollow');
  await see(a,'已提交');
  console.log('split / retry / accept passed, delay',delay,'ms');
  const ops=new Set(['accept']);
  async function act(op, label, edit=async()=>{}, source='stock', extra={}, part={}) {
    fresh([op],source,extra,part);
    const n=writes.length;
    await btn(a,'刷新').click();
    await btn(a,label).click();
    const form=a.locator('.rp-edit');
    await edit(form);
    await form.locator('button[type=submit]').click();
    await countWrites(n+1);
    await form.waitFor({state:'detached'});
    assert.equal(writes[n].op,op);
    assert.equal(writes[n].version,revision-1);
    assert.equal(writes[n].lineId,'testline');
    ops.add(op);
    return writes[n].payload;
  }
  const bind = await act('bind','关联已有单据',async form=>{
    await form.getByText('不足出库',{exact:false}).click();
    await form.locator('[type=submit]').click();
    await see(form,'可分配数量不足');
    await btn(form,'查询').click();
    await form.getByText('已有出库',{exact:false}).click();
  });
  assert.deepEqual(bind,{kind:'outbound',recordId:'recMatch'});
  const chooseItem=async form=>form.locator('.rp-options button').first().click();
  const stock=await act('outbound','申请出库',chooseItem);
  assert.equal(stock.inventoryRecordId,'recStock');
  await act('approve-outbound','批准出库');
  assert.equal(items[0].used,0);
  await act('reject-outbound','驳回出库',form=>field(form,'驳回原因').fill('模拟驳回'));
  await act('confirm-outbound','确认出库');
  await see(a,'已用 2 / 2');
  await see(b,'已用 2 / 2');
  const manual=await act('inbound','手工入库',async form=>{
    await field(form,'入库方式').selectOption('新增物品');
    await field(form,'一级分类').fill('电气');
    await field(form,'二级分类').fill('测试');
    await btn(form,'库内 05').click();
    await field(form,'入库照片').setInputFiles(upload);
  },'stock',{}, {sku:''});
  assert.equal(manual.newItem.locationRecordId,'recShelf');
  assert.equal(manual.inboundPhotos[0].base64,upload.buffer.toString('base64'));
  const loan=await act('borrow','发起借调',async form=>{
    await chooseItem(form);
    await field(form,'归还安排').selectOption('无需归还');
  },'borrow',{sourceScope:'B'});
  assert.equal(loan.requiresReturn,false);
  const loanLine={sourceScope:'B',revision:'original',cancelRevision:'cancel',documents:{borrow:'recBorrow'}};
  await act('outbound','申请出库',chooseItem,'borrow',loanLine);
  const transferOptions=calls.filter(c=>c.cmd.action==='options').at(-1).cmd;
  assert.equal(transferOptions.source,'stock');
  assert.equal(transferOptions.sourceScope,undefined);
  const report=await act('report-return','登记归还',undefined,'borrow',loanLine);
  assert.equal(report.revision,'original');
  await act('extend','延期归还',form=>field(form,'新预计归还时间').fill('2099-10-29T14:30'),'borrow',loanLine);
  await act('confirm-receipt','确认收回',undefined,'borrow',loanLine);
  const cancel=await act('cancel-borrow','撤销借调',undefined,'borrow',loanLine);
  assert.equal(cancel.revision,'cancel');
  const buy=await act('purchase','申请采购',async form=>{
    await chooseItem(form);
    await field(form,'单价（元）').fill('125.50');
    await field(form,'供应商').fill('测试供应商');
    await field(form,'期望交付日期').fill('2099-05-01');
    await field(form,'比价附件').setInputFiles(upload);
    await snapshot(a,'purchase');
  },'purchase');
  assert.equal(buy.item.unitPrice,125.5);
  assert.equal(buy.comparisonAttachments.length,1);
  assert.equal(buy.shared.applicantName,undefined);
  const purchaseLine = {documents:{purchase:'recPurchase'},purchaseQuantity:2};
  await act('approve-purchase','审批通过',undefined,'purchase',purchaseLine);
  await act('reject-purchase','驳回采购',undefined,'purchase',purchaseLine);
  await act('start-purchase','确认库房并启动采购',undefined,'purchase',purchaseLine);
  const order=await act('order','登记下单',async form=>{
    await field(form,'实际金额（元）').fill('250.30');
    await field(form,'付款附件').setInputFiles(upload);
  },'purchase',purchaseLine);
  assert.equal(order.actualAmount,250.3);
  assert.equal(order.paymentAttachments.length,1);
  const receive=await act('receive','到货签收',async form=>{
    const photo=field(form,'签收照片');
    await photo.setInputFiles(Array.from({length:6},(_,i)=>({...upload,name:i+'.png'})));
    await form.locator('[type=submit]').click();
    await see(form,'最多选择 5');
    await photo.setInputFiles(upload);
    await field(form,'发票附件').setInputFiles(upload);
  },'purchase',purchaseLine);
  assert.ok(receive.receiptTime>0);
  assert.equal(receive.receiptPhotos[0].mimeType,'image/png');
  const prepare=await act('prepare-category','生成物品类别号',async form=>{
    await field(form,'一级分类').fill('电气');
    await field(form,'二级分类').fill('模块');
    await btn(form,'库内 05').click();
  },'purchase',purchaseLine,{sku:''});
  assert.equal(prepare.newItem.name,item.name);
  assert.equal(calls.filter(c=>c.cmd.action==='options').at(-1).cmd.source,'stock');
  const inbound=await act('purchase-inbound','采购入库',async form=>{
    await field(form,'入库照片').setInputFiles(upload);
  },'purchase',{...purchaseLine,preparedCatalogRecordId:'recPrepared',generatedSku:'SKU-MADE',responsibilityGeneration:3});
  assert.equal(inbound.responsibilityGeneration,3);
  assert.equal(inbound.preparedCatalogRecordId,'recPrepared');
  assert.equal(ops.size,20);
  assert.ok(writes.every(c=>c.scope==='A' && c.repairId==='recRepair' && c.followupId==='recFollow' && /^[a-f0-9]{32}$/.test(c.mutationId)));
  assert.equal(new Set(writes.map(c=>c.mutationId)).size,writes.length-1);
  console.log(ops.size,'actions passed');
  fresh(['accept']);
  const work=await pageFor(false,'work',393);
  const nav=work.getByRole('navigation',{name:'常用业务'});
  assert.equal(await nav.getByRole('button').count(),1,'repair-only user must have one working shortcut');
  await btn(nav,'维修备件').click();
  await btn(work,'接单').waitFor();
  for(const dark of [false,true]){
    await work.evaluate(dark=>window.theme(dark),dark);
    await snapshot(work,dark?'workbench-dark':'workbench-mobile');
    const colors=await work.locator('dialog[open]').evaluate(d=>{
      const color=sel=>getComputedStyle(d.querySelector(sel)).color;
      const palette=name=>{
        const hex=getComputedStyle(document.documentElement).getPropertyValue('--v2-palette-'+name).trim();
        return 'rgb('+hex.slice(1).match(/../g).map(v=>parseInt(v,16)).join(', ')+')';
      };
      return [color('.rp-card strong')===palette('text'),color('.rp-hint')===palette('muted'),
        color('.rp-button.primary')===palette('on-accent'),getComputedStyle(d).backgroundColor===palette('surface')];
    });
    assert.deepEqual(colors,[true,true,true,true]);
  }
  await btn(work,'接单').click();
  await btn(work,'关闭维修备件').click();
  await btn(work.locator('dialog[open]'),'继续填写').waitFor();
  await snapshot(work,'discard-dark');
  await btn(work,'继续填写').click();
  await btn(work,'确认接单').waitFor();
  await work.keyboard.press('Escape');
  await btn(work,'放弃填写').click();
  await btn(nav,'维修备件').click();
  await field(work,'维修楼栋').selectOption('B');
  await see(work,'当前范围暂无备件需求');
  assert.equal(await btn(work,'接单').count(),0);
  await btn(work,'关闭维修备件').click();
  await work.close();
  for(const mode of ['work-denied','work-as-other','impersonating']){
    const blocked=await pageFor(false,mode,820);
    assert.equal(await blocked.locator('.repair-parts-entry').count(),0,mode);
    await blocked.close();
  }
  if(panorama){
    const blocked=await pageFor(true,'impersonating',820);
    assert.equal(await btn(blocked,'维修备件').count(),0);
    await blocked.close();
  }
  const readOnly=await pageFor(false,'readonly',820);
  await btn(readOnly,'查看本单备件').click();
  await see(readOnly,'已用 0 / 2');
  assert.equal(await btn(readOnly,'接单').count(),0);
  assert.equal(await btn(readOnly,'新增需求').count(),0);
  await snapshot(readOnly,'read-only-tablet');
  await readOnly.close();
  await btn(a,'刷新').click();
  await btn(a,'接单').click();
  fresh([]);
  await see(a,'数据或权限已变化');
  assert.ok(await btn(a,'确认接单').isDisabled());
  await btn(a,'取消').click();
  await btn(a,'关闭维修备件').click();
  const pending=a.evaluate(()=>window.checkClose());
  await see(a,'未结清');
  await btn(a,'继续填写').click();
  assert.equal(await pending,false);
  const returned={id:'back',source:'borrow',status:'双方已确认归还',quantity:2,used:0,actions:[],documents:{borrow:'recBorrow'}};
  const issued={id:'issued',source:'stock',status:'已出库',quantity:1,used:1,actions:[]};
  const rejected={id:'reject',source:'stock',status:'已驳回',quantity:2,used:0,actions:[]};
  const checkWarning=async (text, absent) => {
    const result=a.evaluate(()=>window.checkClose());
    const warning=a.locator('.n-dialog:visible');
    await warning.getByText(text,{exact:false}).first().waitFor();
    if(absent)assert.ok(!(await warning.innerText()).includes(absent));
    await btn(a,'继续填写').click();
    assert.equal(await result,false);
    await warning.waitFor({state:'hidden'});
  };
  fresh([],'borrow',returned);
  assert.equal(await a.evaluate(()=>window.checkClose()),true,'returned loan settles without outbound usage');
  fresh([],'borrow',{}, {quantity:3,used:1,lines:[issued,returned]});
  assert.equal(await a.evaluate(()=>window.checkClose()),true,'returned + issued settles a split request');
  fresh([],'borrow',{...returned,status:'待借出方确认'});
  await checkWarning('待借出方确认','重办');
  fresh([],'borrow',{...returned,status:'无需归还'});
  await checkWarning('未结清','重办');
  fresh([],'stock',rejected);
  await checkWarning('已驳回，还有 2 只未使用，请核对是否重办','未结清');
  fresh([],'purchase',{...rejected,source:'purchase',status:'驳回申请',used:1});
  await checkWarning('还有 1 只未使用，请核对是否重办','未结清');
  fresh([],'stock',{...rejected,status:'驳回同步中'});
  await checkWarning('未结清','重办');
  fresh([],'stock',{}, {quantity:5,used:1,lines:[issued,returned,rejected]});
  await checkWarning('核对是否重办','双方已确认归还');
  await btn(b,'刷新').click();
  await see(b,'0 项未结清 · 1 项待核对重办');
  await field(b,'办理状态').selectOption('open');
  await see(b,'没有匹配的需求');
  await field(b,'办理状态').selectOption('review');
  await see(b,'请核对是否重办');
  await field(b,'办理状态').selectOption('all');
  fresh([],'stock',{}, {quantity:6,used:1,lines:[issued,returned,rejected,{...issued,id:'todo',used:0,status:'待审批'}]});
  await checkWarning('待审批','双方已确认归还');
  console.log('returned loans, split needs, rejection and remaining quantity checks passed');
  for(const target of [b,...(panorama ? [await pageFor(false,'work',820)] : [])]){
    if(target!==b)await btn(target,'维修备件').click();
    const n=writes.length;
    await btn(target,'新增需求').click();
    await field(target,'维修单记录编号').fill('recRepair');
    await field(target,'跟进记录编号').fill('recWrong');
    await btn(target,'核对跟进').click();
    await see(target,'关联不匹配');
    assert.equal(writes.length,n);
    if (target===b && panorama) await field(target,'已有跟进').selectOption('recFollow');
    else {
      await field(target,'查找已保存的维修跟进').fill('循环泵');
      await btn(target,'查维修单').click();
      await target.getByRole('button',{name:/循环泵检修/}).click();
      await target.getByRole('button',{name:/更换密封件/}).click();
      assert.equal(await field(target,'维修单记录编号').inputValue(),'recRepair');
      assert.equal(await field(target,'跟进记录编号').inputValue(),'recFollow');
    }
    await btn(target,'核对跟进').click();
    await field(target,'备件名称').fill('模拟模块');
    await field(target,'单位').fill('只');
    await btn(target,'确认新增需求').click();
    await countWrites(n+1);
    assert.equal(writes[n].repairId,'recRepair');
    assert.equal(writes[n].followupId,'recFollow');
    await btn(target,'接单').waitFor();
    if(target!==b)await target.close();
    console.log(target===b && panorama?'Panorama':'Lighthouse','verified follow-up, create and accept available');
  }
  fresh([],'stock',{used:2},{used:2});
  assert.equal(await a.evaluate(()=>window.checkClose()),true);
  grant=false;
  await btn(a,'办理维修备件').click();
  await btn(a,'刷新').click();
  await btn(a,'新增需求').waitFor({state:'hidden'});
  deny=true;
  await btn(a,'刷新').click();
  await see(a,'权限已收回');
  assert.equal(await a.locator('.rp-card').count(),0);
  console.log('repair-only shortcuts, denied access, scopes, read-only, conflicts and closure checks passed');
  assert.deepEqual(errors,[]);
  console.log('PASS', JSON.stringify({output, calls:calls.length,writes:writes.length, errors}));
} catch(error) {
  console.error({output, errors});
  for (const context of browser.contexts())for(const page of context.pages())console.error((await page.locator('body').innerText()).slice(0,650));
  throw error;
} finally { await browser.close(); }
