import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {createServer} from 'node:http';
import {cp,mkdir,readFile,writeFile} from 'node:fs/promises';
import path from 'node:path';
import {chromium} from 'playwright';
import {auditUrl} from './responsive-audit-pages.mjs';
import {coreFixture} from './responsive-audit-core-fixtures.mjs';
import {collabFixture} from './responsive-audit-collab-fixtures.mjs';
import {accountFixture} from './responsive-audit-account-fixtures.mjs';
import {workspaceExtensionFixture} from './workspace-extension-fixtures.mjs';
import {detailCases} from './workflow-detail-cases.mjs';
import {fixture as stocktakeFixture} from '../stocktake-ui/test/host-ui.mjs';

const [distInput,outputInput,...selected]=process.argv.slice(2);
assert(distInput&&outputInput,'node scripts/check-business-two-seconds.mjs <dist> <new-output-dir> [case …]');
const dist=path.resolve(distInput),output=path.resolve(outputInput),snapshot=path.join(output,'dist');
const entryDir='assets/workspace-v2';
const manifest=JSON.parse(await readFile(path.join(dist,entryDir,'entry.json'),'utf8'));
const main=path.join(entryDir,manifest.entry),hash=async file=>createHash('sha256').update(await readFile(file)).digest('hex');
const digest=await hash(path.join(dist,main));
await mkdir(path.dirname(output),{recursive:true});
await mkdir(output);
await cp(dist,snapshot,{recursive:true});
assert.equal(await hash(path.join(snapshot,main)),digest,'dist changed while taking the snapshot');
assert.equal(await hash(path.join(dist,main)),digest,'dist changed while taking the snapshot');

const modules=['eop_scenarios','daily_inspection','daily','drills','risk_inspection','accounts','signatures','learning','inventory_stocktake','handover','handover_settings','work_handover'];
const scopes=['A','B','D','E','H'].map(value=>({value,label:value+'楼'}));
const actor={logged_in:true,user:{open_id:'ou_responsive_fixture',name:'布局验收管理员',role:'admin',level:'L0',category:'manager',home_scope:'A',
  modules,can_manage_accounts:true,scopes:scopes.map(s=>s.value),login_method:'password'},scope_options:scopes,default_scope:'A'};
const ok=data=>({json:{ok:true,data}});
const stock=stocktakeFixture(),reviewed=[],writes=[],api=[];
let savedEop=null,inspectionValue='210',signatureSaved=false,origin,reviewOrigin;
const types={'.html':'text/html; charset=utf-8','.js':'application/javascript','.mjs':'application/javascript','.css':'text/css','.json':'application/json','.png':'image/png','.webp':'image/webp','.svg':'image/svg+xml','.woff2':'font/woff2'};
function send(res,result){
  res.writeHead(result.status||200,{'Content-Type':result.contentType||(result.json?'application/json; charset=utf-8':'text/plain; charset=utf-8'),'Cache-Control':'no-store'});
  res.end(result.json?JSON.stringify(result.json):result.body||'');
}
const reviewServer=createServer((req,res)=>{
  const scope=req.url?.match(/^\/handover\/review\/([AB])$/)?.[1];
  if(!scope||!['GET','POST'].includes(req.method))return send(res,{status:404});
  if(req.method==='POST')reviewed.push(scope);
  return send(res,{contentType:types['.html'],body:`<!doctype html><meta name="viewport" content="width=device-width"><h1>${scope}楼${req.method==='POST'?'已确认审核':'隔离交接班审核'}</h1><form method="post"><button>确认审核</button></form>`});
});
const server=createServer(async(req,res)=>{
  const url=new URL(req.url,origin),key=url.pathname,method=req.method;
  try{
    if(key.startsWith('/api/inventory-management/stocktake/'))return await stock.handle(req,res);
    if(key==='/assets/connection-guard.js')return send(res,{contentType:types['.js'],body:''});
    if(!key.startsWith('/api/')){
      assert.equal(method,'GET');
      const file=path.resolve(snapshot,'.'+decodeURIComponent(key));
      assert(file.startsWith(snapshot+path.sep));
      try{return send(res,{contentType:types[path.extname(file)]||'application/octet-stream',body:await readFile(file)});}
      catch{return send(res,{status:404,body:'Missing build file'});}
    }
    if(key==='/api/auth/status')return send(res,ok(actor));
    if(key==='/api/health')return send(res,{json:{ok:true,service:'clipflow_backend',instance_id:'isolated-business-timing'}});
    if(key==='/api/handover-links')return send(res,ok({scope_options:scopes,links:{A:reviewOrigin+'/handover/review/A',B:reviewOrigin+'/handover/review/B'}}));
    if(key.startsWith('/api/workspace-layouts/'))return send(res,ok({revision:0,value:null}));
    if(key==='/api/usage/events')return send(res,ok({}));
    const chunks=[];for await(const part of req)chunks.push(part);
    const raw=Buffer.concat(chunks),body=raw.length&&req.headers['content-type']?.includes('application/json')?JSON.parse(raw):null;
    if(method!=='GET')writes.push({method,key,body});
    if(key==='/api/signatures/management/request'&&method==='GET'&&url.searchParams.get('request_id')==='timing-local'){
      assert.equal(req.headers['x-signature-token'],'timing-fixture');
      return send(res,ok({request_id:'timing-local',name:'隔离签名办理人员',building:'A楼',status:signatureSaved?'completed':'ready'}));
    }
    if(key==='/api/signatures/management/submit'&&method==='POST'){
      assert.equal(body.request_id,'timing-local');assert.equal(body.confirmed_self,true);assert.equal(signatureSaved,false);
      assert.match(body.signature_png,/^data:image\/png;base64,/);
      signatureSaved=true;return send(res,ok({status:'completed',name:'隔离签名办理人员'}));
    }
    if(key==='/api/daily-inspection/history-edit'){
      assert.equal(body.id,'recFixture');assert.equal(body.cells[0].value,'211');inspectionValue='211';
      return send(res,ok({id:'recFixture',version:'v2',scope:'D'}));
    }
    if(key==='/api/daily-inspection/day-sheet'){
      const payload=structuredClone(workspaceExtensionFixture({url,method:'POST'}));
      payload.json.data.rounds[0].original_cells[0].value=inspectionValue;
      return send(res,payload);
    }
    if(key==='/api/eop-scenarios/s1'){
      const original=workspaceExtensionFixture({url,method:'GET'}).json.data;
      if(method==='PUT'){
        assert.equal(body.steps[3].side,'field');
        savedEop={...original,revision:'2',steps:body.steps};
        return send(res,ok({saved:true,record:{...savedEop,editable:true}}));
      }
      return send(res,ok({...(savedEop||original),editable:true}));
    }
    if(key==='/api/learning/bootstrap'){
      const result=await collabFixture({url,method,body});
      const data=result.json.data;
      return send(res,ok({...data,daily_duty:{scope:'A',date:data.today,shift:'白',end_at:new Date(Date.now()+3600000).toISOString()}}));
    }
    for(const fixture of [workspaceExtensionFixture,accountFixture,collabFixture,coreFixture]){
      const payload=await fixture({url,method,body});if(payload)return send(res,payload);
    }
    return send(res,{status:404,json:{ok:false,error:'隔离样本未定义此接口'}});
  }catch(error){if(res.headersSent)res.destroy(error);else send(res,{status:500,json:{ok:false,error:error.message}});}
});

async function eop({p,go,measure}){
  const record=p.getByRole('button',{name:/冷却泵切换/}).first();
  await measure('场景列表真实条目',async()=>{await go('/eop-scenarios?scope=D');await record.waitFor();});
  await measure('处置步骤与三张缩略图',async()=>{
    await record.click();await p.locator('.eop-step').nth(3).waitFor();
    assert.equal(await p.locator('.eop-step').count(),4);
    await p.waitForFunction(()=>{const imgs=[...document.querySelectorAll('.scene-step-card img')];return imgs.length===3&&imgs.every(img=>img.naturalWidth>0);});
  });
  await measure('原图放大解码',async()=>{
    await p.getByRole('button',{name:'预览 泵组全景',exact:true}).click();
    await p.waitForFunction(()=>document.querySelector('.scene-lightbox img')?.naturalWidth===320);
    await p.locator('.scene-lightbox img').evaluate(img=>img.decode());
  });
  await p.keyboard.press('Escape');
  await p.getByRole('button',{name:'编辑场景',exact:true}).click();
  await p.getByRole('combobox',{name:'第 4 步执行方',exact:true}).selectOption('field');
  await measure('保存执行方及界面更新',async()=>{
    await p.getByRole('button',{name:'保存修改',exact:true}).click();
    await p.getByText('记录已保存到飞书。',{exact:true}).waitFor();
    assert.equal(await p.locator('.eop-step').nth(3).getAttribute('data-side'),'field');
    assert.equal(savedEop?.steps[3].side,'field');
  });
}

async function inspection({p,go,measure}){
  const book=p.locator('.inspection-workbook'),original=book.getByRole('cell',{name:'B2 210'});
  await measure('已归档工作表和测点读值',async()=>{await go('/daily-inspection?scope=D');await original.waitFor();});
  const editor=book.getByRole('textbox',{name:'编辑 B2'});
  await measure('打开 B2 历史编辑',async()=>{await original.click();await editor.waitFor();assert.equal(await editor.inputValue(),'210');});
  await editor.fill('211');
  await measure('归档编辑保存且 B2 回显 211',async()=>{
    const [saved]=await Promise.all([p.waitForResponse(r=>new URL(r.url()).pathname.endsWith('/daily-inspection/history-edit')),editor.press('Enter')]);
    assert(saved.ok());
    await book.getByRole('cell',{name:'B2 211'}).waitFor();
    assert.equal(writes.filter(row=>row.key==='/api/daily-inspection/history-edit').length,1);
  });
}

async function signature({p,go,measure}){
  const button=p.getByRole('button',{name:'查看签名',exact:true}).first();
  await measure('已登记的目录记录',async()=>{await go('/signature-management');await button.waitFor();});
  await measure('签名预览原图解码',async()=>{
    await button.click();
    await p.waitForFunction(()=>document.querySelector('.preview-area img')?.naturalWidth===200);
    await p.locator('.preview-area img').evaluate(img=>img.decode());
  });
  const canvas=p.getByLabel('手写签名画布',{exact:true});
  await measure('签名链接核验及画布可操作',async()=>{
    await go('/signature?request_id=timing-local#token=timing-fixture');await canvas.waitFor();
  });
  const box=await canvas.boundingBox();assert(box);
  await p.mouse.move(box.x+20,box.y+50);await p.mouse.down();await p.mouse.move(box.x+120,box.y+70,{steps:8});await p.mouse.up();
  await p.getByRole('checkbox',{name:/确认由/}).check();
  await measure('签名保存及本机状态回显',async()=>{
    const [receipt]=await Promise.all([p.waitForResponse(r=>new URL(r.url()).pathname==='/api/signatures/management/submit'),
      p.getByRole('button',{name:'保存签名',exact:true}).click()]);
    assert(receipt.ok());assert(signatureSaved);await p.getByText(/隔离签名办理人员 已保存|签名已完成/).first().waitFor();
  });
}

async function learning({p,go,measure}){
  const reader=p.getByRole('region',{name:'题单与作答'});
  await measure('题单正文和选项',async()=>{
    await go('/learning?view=practice&tab=today&scope=A');await reader.locator('.stem').waitFor();
    await reader.getByText('先确认人员安全、设备状态并按既有流程报告。',{exact:true}).waitFor();
  });
  await reader.getByText('先确认人员安全、设备状态并按既有流程报告。',{exact:true}).click();
  await measure('作答回执和结果回显',async()=>{
    const [receipt]=await Promise.all([p.waitForResponse(r=>new URL(r.url()).pathname.endsWith('/answer')&&r.request().method()==='POST'),
      reader.getByRole('button',{name:'提交并继续',exact:true}).click()]);
    assert(receipt.ok());assert.equal((await receipt.json()).ok,true);
    await reader.getByText('第 2 题',{exact:true}).waitFor();
    await reader.getByText(/已答 1\s*\/\s*15 题/).waitFor();
  });
}

async function stocktake({p,go,measure}){
  const month=new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit'}).format(new Date());
  const name='A楼测试工具',amount=p.getByRole('textbox',{name:name+'实际数量'});
  await measure('重点抽盘清单与可编辑数量',async()=>{
    await go('/stocktake?'+new URLSearchParams({scope:'focus',month,building:'A楼',filter:'pending'}));await amount.waitFor();
    assert(stock.state.reads.some(r=>r.join('|')==='sheet|sample|A楼'));
  });
  await amount.fill('2');await p.getByRole('combobox',{name:name+'确认人'}).fill('核盘');
  await p.getByRole('option',{name:/核盘测试员/}).click();
  await measure('抽盘单条确认及从待盘移除',async()=>{
    await p.getByRole('button',{name:'确认',exact:true}).click();await amount.waitFor({state:'detached'});
    assert.equal(stock.state.writes.filter(w=>w.action==='confirm').length,1);
  });
  await measure('库存核盘切换并读齐',async()=>{
    await p.getByRole('button',{name:'库存核盘',exact:true}).click();await amount.waitFor();
    assert(stock.state.reads.some(r=>r.join('|')==='sheet|review|A楼'));
  });
}

async function handover({p,go,measure}){
  const frame=scope=>p.frameLocator(`iframe[title="${scope}楼交接班审核页"]`);
  await measure('A楼内嵌审核表可办理',async()=>{
    await go('/?view=handover&scope=A');await frame('A').getByRole('button',{name:'确认审核'}).waitFor();
  });
  await measure('切 B 楼内嵌审核表可办理',async()=>{
    await p.getByRole('button',{name:'B楼',exact:true}).click();await frame('B').getByRole('button',{name:'确认审核'}).waitFor();
    assert.equal(await p.locator('iframe[title="A楼交接班审核页"]').count(),0);
  });
  await measure('提交审核后内嵌结果更新',async()=>{
    await frame('B').getByRole('button',{name:'确认审核'}).click();await frame('B').getByRole('heading',{name:'B楼已确认审核'}).waitFor();
    assert.deepEqual(reviewed,['B']);assert.equal(p.context().pages().length,1);
  });
}

const cases={eop,inspection,drill:detailCases.演练办理,risk:detailCases.排查反馈,accounts:detailCases.账号权限审批,signature,learning,stocktake,handover};
const planned={eop:['场景列表真实条目','处置步骤与三张缩略图','原图放大解码','保存执行方及界面更新'],
  inspection:['已归档工作表和测点读值','打开 B2 历史编辑','归档编辑保存且 B2 回显 211'],
  drill:['楼栋演练与已填签名','评估表预览','草稿保存回执','草稿重开期限及内容'],
  risk:['排查台账及任务详情','提交反馈至待审回执','已提交反馈从详情重开'],
  accounts:['审批列表两条读齐','完整权限详情','批准后待审减少','拒绝后列表更新'],signature:['已登记的目录记录','签名预览原图解码','签名链接核验及画布可操作','签名保存及本机状态回显'],
  learning:['题单正文和选项','作答回执和结果回显'],stocktake:['重点抽盘清单与可编辑数量','抽盘单条确认及从待盘移除','库存核盘切换并读齐'],
  handover:['A楼内嵌审核表可办理','切 B 楼内嵌审核表可办理','提交审核后内嵌结果更新']};
for(const name of selected)assert(Object.hasOwn(cases,name),'Unknown case '+name);

await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
origin='http://127.0.0.1:'+server.address().port;
await new Promise(resolve=>reviewServer.listen(0,'127.0.0.1',resolve));
reviewOrigin='http://127.0.0.1:'+reviewServer.address().port;
const browser=await chromium.launch({headless:true});
const results=[];
try{
  for(const [name,run] of Object.entries(cases)){
    if(selected.length&&!selected.includes(name))continue;
    const context=await browser.newContext({viewport:{width:1440,height:900},serviceWorkers:'block',timezoneId:'Asia/Shanghai',reducedMotion:'reduce'});
    const p=await context.newPage(),measurements=[],errors=[],blocked=[],fixtureErrors=[];
    p.setDefaultTimeout(8000);
    await context.route('**/*',route=>{
      const dest=new URL(route.request().url());
      if(dest.origin===origin || name==='handover'&&dest.origin===reviewOrigin)return route.continue();
      blocked.push(dest.origin);return route.abort();
    });
    p.on('pageerror',error=>errors.push(error.message));
    p.on('response',response=>{
      const url=new URL(response.url());
      if(url.pathname.startsWith('/api/')){
        const row={case:name,method:response.request().method(),path:url.pathname,status:response.status()};
        api.push(row);if(row.status>=400)fixtureErrors.push(row);
      }
    });
    const b=(name,container=p)=>container.getByRole('button',{name,exact:typeof name==='string'});
    const click=(name,container)=>b(name,container).click();
    const shot=async(_label,focus)=>focus.first().waitFor();
    const go=async(route,ready)=>{
      await p.goto(auditUrl(origin,'v2',route),{waitUntil:'domcontentloaded',timeout:8000});
      if(ready)await p.locator(ready).first().waitFor();
    };
    const fulfill=(route,data)=>route.fulfill(ok(data));
    const patch=(glob,fn)=>p.route(origin+'/'+glob.replace(/^\*\*\//,''),async route=>{
      const response=await route.fetch({maxRedirects:0}),body=await response.json();
      assert(body.ok,glob);await fulfill(route,fn(body.data,route.request())||body.data);
    });
    async function measure(label,action){
      const started=performance.now(),startAt=new Date().toISOString(),offset=api.length;
      try{
        await action();const elapsed=performance.now()-started;
        measurements.push({label,startAt,ms:Number(elapsed.toFixed(1)),status:elapsed<=2000?'within_2s':'over_2s',requests:api.slice(offset).filter(row=>row.case===name)});
      }catch(error){
        measurements.push({label,startAt,ms:Math.round(performance.now()-started),status:error.name==='TimeoutError'?'timeout':'assertion_failed',error:error.message.slice(0,650),requests:api.slice(offset).filter(row=>row.case===name)});
        throw error;
      }
    }
    let failure='';
    try{await run({p,go,shot,b,click,origin,device:'isolated-timing',patch,ok:fulfill,measure});assert.deepEqual(errors,[]);}
    catch(error){failure=error.message.slice(0,1200);await p.screenshot({path:path.join(output,name+'-failure.png')}).catch(()=>{});}
    finally{
      for(const label of planned[name])if(!measurements.some(row=>row.label===label))measurements.push({label,status:'unmeasured'});
      const evidence={name,measurements,failure,errors,blocked,fixtureErrors};results.push(evidence);
      await writeFile(path.join(output,name+'.json'),JSON.stringify(evidence,null,2));
      console.log(name,measurements.map(row=>`${row.label}=${row.status}${row.ms===undefined?'':`(${row.ms}ms)`}`).join(' | '));
      if(failure)console.log('  '+failure.split('\n')[0]);
      await context.close();
    }
  }
} finally {
  await browser.close();
  await new Promise(resolve=>server.close(resolve));
  await new Promise(resolve=>reviewServer.close(resolve));
  await writeFile(path.join(output,'result.json'),JSON.stringify({manifest,entrySha256:digest,limitMs:2000,results},null,2));
}
if(results.some(group=>group.failure||group.measurements.some(row=>row.status!=='within_2s')))process.exitCode=1;
