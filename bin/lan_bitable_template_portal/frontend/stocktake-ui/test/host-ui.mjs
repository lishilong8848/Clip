import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {createServer} from 'vite';
import vue from '@vitejs/plugin-vue';
import {chromium} from 'playwright';

const frontend=path.resolve(path.dirname(fileURLToPath(import.meta.url)),'../..');
const month=new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Shanghai',year:'numeric',month:'2-digit'}).format(new Date());
const at=new Date().toISOString();
const person={recordId:'fixture-person',openId:'fixture-person',name:'核盘测试员',employeeNo:'QA01',building:'A楼'};
const pixel=Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+cCgoAAAAASUVORK5CYII=','base64');
const launchChannel=process.env.PLAYWRIGHT_CHANNEL || 'chrome';

export function fixture() {
  const state={account:'fixture-1',write:true,buildings:['A楼','B楼','110站'],denied:0,sheetDenied:false,writes:[],reads:[],sheets:new Map()};
  function session(){
    const buildings=state.buildings,actions=['read','export',...(state.write?['create','update','confirm','delete']:[])];
    return {mode:state.unverified||!state.write?'readonly':'fixture',readOnlyReason:state.unverified?'unverified-ledger':undefined,canManage:state.write,allowedBuildings:buildings,principal:{role:'inventory_admin',accountId:state.account,
      displayName:'盘点测试',lighthouseStocktakeBalance:!!state.balance,purchaseBuilding:buildings[0],buildings,effectiveAuthorization:{mode:'independent',baseline:{nativeRole:null,pages:[],
      rules:[{id:'lighthouse-stocktake',effect:'allow',module:'stocktake',actions,buildings,specialties:null}]},overrides:{rules:[],allowPages:[],denyPages:[]}}}};
  }
  function sheet(building,scope,period=month) {
    const key=[building,scope,period].join('/');
    if(!state.sheets.has(key))state.sheets.set(key,{month:period,building,scope,status:'open',version:1,createdAt:at,completedAt:null,historyStartedAt:at,
      seed:'fixture',algorithm:'sha256-rank-v1',inventoryCount:1,randomTarget:1,shortfall:0,excludedRecordIds:[],lines:[{
      inventory:{recordId:'test-'+building,building,sku:'TEST-01',name:building+'测试工具',specification:'T1',brand:'测试',quantity:2,unit:'件',location:building+'-101库房',primaryCategory:'工具',secondaryCategory:'日常工具',specialty:'电气'},
      reasons:['random'],movementIds:[],stockFingerprint:'TEST',version:1,status:'draft',updatedAt:at,confirmedAt:null,operatorFingerprint:null,
      photos:[],actualQuantity:null,confirmer:null,note:''}]});
    return state.sheets.get(key);
  }
  async function handle(req,res) {
    const url=new URL(req.url,'http://localhost');const action=url.pathname.split('/').pop(),q=url.searchParams;
    function send(status,data){res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(data))}
    if(req.method==='GET'){
      state.reads.push([action,q.get('scope'),q.get('building')]);
      if(action==='session')return send(state.denied||200,state.denied?{}:session());
      if(action==='overview')return send(200,{month:q.get('month'),historyStartedAt:at,buildings:state.buildings.map(building=>({
        building,total:1,confirmed:0,differences:0,status:'open',shortfall:0,review:{total:1,confirmed:0,differences:0,status:'open',shortfall:0}}))});
      if(action==='sheet'||action==='export')return state.sheetDenied?send(403,{}):send(200,state.unstarted?null:sheet(q.get('building'),q.get('scope'),q.get('month')));
      if(action==='pending-quantities')return send(200,{unavailable:0,
        sheetVersion:sheet(q.get('building'),q.get('scope'),q.get('month')).version,rows:
        sheet(q.get('building'),q.get('scope'),q.get('month')).lines.filter(line=>line.status==='draft').map(line=>({
          recordId:line.inventory.recordId,stockFingerprint:line.stockFingerprint,
          quantity:state.liveQuantities?.[q.get('scope')] ?? line.inventory.quantity,
        }))});
      if(action==='sync-status')return send(200,state.syncSummary||{pending:0,syncing:0,success:1,error:0,message:'测试同步完成'});
      if(action==='people')return send(200,[person]);
      if(action==='bulk-status' && state.failedBatch?.id===q.get('id'))return send(200,state.failedBatch);
      if(action==='photo'){res.writeHead(200,{'Content-Type':'image/png'});return res.end(pixel);}
    } else {
      const body=Buffer.concat(await Array.fromAsync(req));
      if(action==='photo'){
        const fd=await new Response(body,{headers:{'Content-Type':req.headers['content-type']}}).formData();
        const scope=fd.get('scope')||'sample';
        state.writes.push({action,id:fd.get('clientMutationId'),scope,source:fd.get('source')});
        const photo={id:'fixture-photo-'+scope+'-'+state.writes.length,source:fd.get('source'),uploadedAt:at,uploadedBy:state.account};
        sheet(fd.get('building'),scope,fd.get('month')).lines.find(line=>line.inventory.recordId===fd.get('recordId')).photos.push(photo);
        return send(200,photo);
      }
      const payload=JSON.parse(body.toString());state.writes.push({action,id:payload.clientMutationId,body:payload});
      if(action==='bulk-confirm' && state.balance){
        assert.equal(payload.balance,true);
        state.failedBatch={id:payload.clientMutationId,building:payload.building,scope:payload.scope,
          month:payload.month,status:'error',count:payload.lines.length,error:'盘点记录容量已达上限，请联系管理员归档'};
        return send(202,state.failedBatch);
      }
      if(action==='notify'){
        assert.ok(payload.month===month && payload.buildings.length && payload.buildings.every(b=>state.buildings.includes(b)));
        return send(200,{results:payload.buildings.map(building=>({building,status:'sent',sent:1}))});
      }
      if(action==='generate'){
        state.unstarted=false;
        return send(202,{id:'fixture-generation',month,status:'success',attempts:1,createdAt:at,updatedAt:at,retryAt:null,buildings:[]});
      }
      if(action==='bulk-undo'){
        const result=sheet(payload.building,'review',payload.month),batch=result.latestBulk;
        assert.equal(payload.batchId,batch.id);
        for(const line of result.lines.filter(line=>batch.recordIds.includes(line.inventory.recordId))){
          Object.assign(line,{status:'draft',actualQuantity:null,confirmer:null,lastUndoneAt:at,version:line.version+1});
        }
        batch.status='undone';batch.undoneAt=at;result.version++;
        return send(201,result);
      }
      if(action==='confirm'||action==='draft'){
        const result=sheet(payload.building,payload.scope||'sample',payload.month),line=result.lines[0];
        Object.assign(line,{actualQuantity:payload.actualQuantity,confirmer:payload.confirmer,note:payload.note,
            status:action==='confirm'?'confirmed':'draft',confirmedAt:action==='confirm'?at:null,version:line.version+1});
        await new Promise(resolve=>setTimeout(resolve,80));
        return send(200,{line,sheetVersion:++result.version});
      }
    }
    return send(404,{message:'隔离测试未定义此请求'});
  }
  return {state,handle};
}
async function start(mode,port=0) {
  const {state,handle}=fixture();
  const server=await createServer({configFile:false,root:frontend,appType:'custom',logLevel:'error',server:{host:'127.0.0.1',port,strictPort:port>0},plugins:[
    {name:'stocktake-fixture',enforce:'pre',
      resolveId(source,importer){if(mode==='workspace'&&importer?.includes('InventoryStocktakePage.vue')&&source==='../navigation')
        return path.join(frontend,'src/workspace-v2/navigation.ts');},
      configureServer(s){s.middlewares.use((req,res,next)=>{
        const pathname=new URL(req.url,'http://localhost').pathname;
        if(pathname.startsWith('/api/inventory-management/stocktake/')){handle(req,res).catch(e=>{console.error(e.message);res.statusCode=500;res.end()});return}
        if(pathname.startsWith('/api/')){res.statusCode=404;res.end();return}
        if(pathname==='/stocktake'||pathname==='/assets/workspace-v2/index.html'){
          res.setHeader('Content-Type','text/html; charset=utf-8');
          res.end('<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><style>body{margin:0}</style><div id="app"></div><script type="module" src="/stocktake-ui/test/entry.mjs"></script>');return
        }next();
      })}},vue()]});
  await server.listen();const base='http://127.0.0.1:'+server.httpServer.address().port;
  return {state,server,base};
}
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
const preview=process.argv.includes('--preview');
if(preview){
  const {base}=await start('legacy',Number(process.env.PORT||0));
  console.log(base+'/stocktake?scope=focus&month='+month+'&building=A%E6%A5%BC');
} else {
const browser=await chromium.launch({channel:launchChannel,headless:true});
const output=process.env.STOCKTAKE_TEST_SCREENSHOTS; if(output)await fs.mkdir(output,{recursive:true});
try{
for(const mode of ['legacy','workspace']){
  const {state,base,server}=await start(mode);
  const ctx=await browser.newContext({viewport:{width:1440,height:950},timezoneId:'Asia/Shanghai',acceptDownloads:true});
  const errors=[];const page=await ctx.newPage();page.setDefaultTimeout(9000);
  // Vite may pre-bundle dependencies during the first dev-server navigation.
  page.setDefaultNavigationTimeout(60000);
  page.on('pageerror',e=>errors.push(e.message));
  try{
    const target=(scope,building)=>base+(mode==='legacy'?'/stocktake?':'/assets/workspace-v2/index.html?__page=/stocktake&')+new URLSearchParams({scope,month,building,filter:'pending'});
    state.unstarted=true;
    await page.goto(target('sample','B楼'));await page.getByText(/B楼 · 尚未生成盘点清单/).waitFor();
    await page.getByRole('button',{name:'库存核盘',exact:true}).click();
    await page.waitForFunction(()=>new URL(location.href).searchParams.get('scope')==='review');
    await page.getByText(/B楼 · 尚未生成盘点清单/).waitFor();
    await page.getByRole('button',{name:'生成本月清单'}).click();
    const generated=page.getByText('B楼测试工具',{exact:true});
    await generated.waitFor();
    for(const [scope,label] of [['sample','重点抽盘'],['review','库存核盘']]){
      await page.getByRole('button',{name:label,exact:true}).click();
      await page.waitForFunction(scope=>new URL(location.href).searchParams.get('scope')===scope,scope==='sample'?'focus':scope);
      await generated.waitFor();
      const source=state.sheets.get(['B楼',scope,month].join('/'));
      source.version++;
      source.lines[0].version++;
      Object.assign(source.lines[0].inventory,{unit:'套',quantity:7,name:label+'新名称'});
      await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
      await page.getByText(label+'新名称',{exact:true}).waitFor({timeout:15000});
      await page.getByText('套',{exact:true}).waitFor();
      assert.equal(await page.getByText(/项待核对|单位变更/).count(),0);
      source.version++;
      source.lines[0].version++;
      Object.assign(source.lines[0].inventory,{unit:'件',quantity:2,name:'B楼测试工具'});
      await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
      await generated.waitFor({timeout:15000});
    }
    assert.equal(state.writes.filter(w=>w.action==='confirm'||w.action==='bulk-confirm').length,0);
    const search=page.getByRole('textbox',{name:'查找盘点条目'});
    await search.fill('１０１库房 test-01 电气');
    await page.locator('.stocktake-filter-summary').getByText('筛选结果 1 / 1 项').waitFor();
    await generated.waitFor();
    await search.fill('不存在的型号');
    await page.getByText('当前筛选下没有匹配条目').waitFor();
    await page.getByRole('button',{name:'清除搜索和状态筛选'}).click();
    assert.equal(await search.inputValue(),'');
    await generated.waitFor();
    await page.getByRole('button',{name:'重点抽盘',exact:true}).click();
    await generated.waitFor();
    await page.getByRole('button',{name:'库存核盘',exact:true}).click();
    await generated.waitFor();
    const scopedReview=state.sheets.get(['B楼','review',month].join('/'));
    const savedRows=scopedReview.lines; scopedReview.version++;
    await Promise.all([page.waitForResponse(r=>r.url().includes('/stocktake/sheet?')),page.getByRole('button',{name:'刷新盘点状态'}).click()]);
    scopedReview.lines=[];scopedReview.version--;
    await page.getByRole('button',{name:'刷新盘点状态'}).click();
    await page.getByText('本楼本月无盘点条目',{exact:true}).waitFor();
    assert.equal(await generated.count(),0);
    scopedReview.lines=savedRows;
    await page.reload();
    const counted=page.getByRole('textbox',{name:'B楼测试工具实际数量'});
    const localNote=page.getByRole('textbox',{name:'B楼测试工具差异说明'});
    await counted.fill('9');await localNote.fill('现场备注');
    await search.fill('筛选范围外');
    await page.getByText('当前筛选下没有匹配条目').waitFor();
    await page.getByRole('button',{name:'完成本楼盘点',exact:true}).click();
    await page.getByText('仍有未确认条目',{exact:true}).waitFor();
    assert.equal(await search.inputValue(),'');
    assert.equal(await counted.inputValue(),'9');
    assert.equal(await localNote.inputValue(),'现场备注');
    assert.equal(state.writes.filter(w=>w.action==='complete').length,0);
    scopedReview.lines[0].inventory.unit='箱';scopedReview.lines[0].quantityReviewRequired=true;
    scopedReview.lines[0].version++;scopedReview.version++;
    await page.getByRole('button',{name:'刷新盘点状态'}).click();
    await page.getByText('请按箱填写实盘数量').waitFor();
    assert.equal(await counted.inputValue(),'');assert.equal(await localNote.inputValue(),'现场备注');
    await counted.fill('0');await page.reload();await counted.waitFor();
    assert.equal(await counted.inputValue(),'0');
    await page.goto(target('sample','110站'));await page.getByText('110站测试工具',{exact:true}).waitFor();
    assert(state.reads.some(r=>r.join('|')==='sheet|sample|110站'));
    await page.getByRole('button',{name:/^A楼/}).click();
    const name='A楼测试工具';const amount=page.getByRole('textbox',{name:name+'实际数量'});
    async function checkPhotoPlacement(){
      const controls=page.getByRole('group',{name:name+'核验照片上传'});
      await controls.waitFor();
      await page.evaluate(async()=>{await document.fonts.ready;await new Promise(done=>requestAnimationFrame(()=>requestAnimationFrame(done)))});
      const [input, camera, album]=await Promise.all([
        amount.boundingBox(),controls.getByRole('button',{name:'拍照',exact:true}).boundingBox(),
        controls.getByRole('button',{name:'选择相册',exact:true}).boundingBox(),
      ]);
      assert(input&&camera&&album&&input.width>=30&&input.x+input.width<=camera.x&&camera.x+camera.width<=album.x,
        `${mode} photo inputs follow the quantity in the same row`);
      assert(Math.abs((input.y+input.height)-(camera.y+camera.height))<=2);
    }
    await amount.waitFor();assert.equal(new URL(page.url()).searchParams.get('scope'),'focus');
    assert.equal(new URL(page.url()).searchParams.get('building'),'A楼');
    if(mode==='workspace')assert.equal(new URL(page.url()).searchParams.get('__page'),'/stocktake');
    for (const width of [320,393,820,1440]) {
      await page.setViewportSize({width,height:940});await page.waitForTimeout(70);
      const metrics=await page.evaluate(()=>({client:document.documentElement.clientWidth,width:document.documentElement.scrollWidth}));
      assert(metrics.width<=metrics.client+1,mode+' viewport '+width+': '+JSON.stringify(metrics));
      await checkPhotoPlacement();
      if(output&&mode==='legacy')await page.screenshot({path:path.join(output,'stocktake-'+width+'.png')});
    }
    await amount.fill('7');await page.reload();await amount.waitFor();assert.equal(await amount.inputValue(),'7');
    state.account='fixture-other';await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await page.waitForFunction(()=>document.querySelector('input[aria-label="A楼测试工具实际数量"]')?.value==='');
    await page.getByLabel('选择'+name+'核验照片').setInputFiles({name:'fixture.png',mimeType:'image/png',buffer:pixel});
    await page.getByRole('button',{name:'查看'+name+'第 1 张核验照片'}).click();
    assert(await page.getByRole('dialog').isVisible());await page.keyboard.press('Escape');
    assert.deepEqual(state.writes.filter(w=>w.action==='photo').map(({scope,source})=>[scope,source]),[['sample','album']]);
    await amount.fill('2');await page.getByRole('combobox',{name:name+'确认人'}).fill('核盘');
    await page.getByRole('option',{name:/核盘测试员/}).click();
    const confirm=page.getByRole('button',{name:'确认',exact:true});
    async function interruptLocalReceipt() {
      await page.evaluate(()=>{
        const set=Storage.prototype.setItem;
        Storage.prototype.setItem=function(key,text){
          if(text.includes('"retry":{"signature"')){
            Storage.prototype.setItem=set;
            throw new DOMException('隔离测试：无法持久化请求','QuotaExceededError');
          }
          return set.call(this,key,text);
        };
      });
    }
    await interruptLocalReceipt();
    await confirm.click();
    await page.getByText(/盘点草稿未能安全保存/).first().waitFor();
    assert.equal(state.writes.filter(w=>w.action==='confirm').length,0);
    assert(await amount.isEnabled(),'本地预检失败后仍应能编辑未发出的单条草稿');
    await confirm.evaluate(button=>{button.click();button.click()});
    await page.waitForFunction(()=>!document.querySelector('input[aria-label="A楼测试工具确认人"]'));
    assert.equal(state.writes.filter(w=>w.action==='confirm').length,1);
    assert.match(state.writes.at(-1).id,/^[0-9a-f-]{36}$/i);
    await page.getByRole('button',{name:'库存核盘',exact:true}).click();
    await amount.waitFor();assert(state.reads.some(r=>r.join('|')==='sheet|review|A楼'));
    assert.equal(await page.getByLabel('选择'+name+'核验照片').count(),1);
    const download=page.waitForEvent('download');await page.getByRole('button',{name:/导出A楼全部记录/}).click();
    const file=await download;assert.match(file.suggestedFilename(),/A楼.*库存核盘.*\.xlsx$/);
    assert.equal((await fs.readFile(await file.path())).subarray(0,2).toString(),'PK');
    await page.getByRole('button',{name:'一键确认',exact:true}).click();
    const batchDialog=page.getByRole('dialog');
    const batchEmployee=batchDialog.getByRole('combobox');
    await batchEmployee.fill('核盘');await page.getByRole('option',{name:/核盘测试员/}).click();
    await interruptLocalReceipt();
    await batchDialog.getByRole('button',{name:'确认这 1 项',exact:true}).click();
    await batchDialog.getByRole('alert').waitFor();
    assert(await batchEmployee.isEnabled(),'本地预检失败后仍应能更换未发出批次的确认人');
    assert.equal(state.writes.filter(w=>w.action==='bulk-confirm').length,0);
    await batchDialog.getByRole('button',{name:'取消'}).click();
    // A partial batch can leave unrelated rows pending. Undo must preserve their local edits.
    const review=state.sheets.get(['A楼','review',month].join('/'));
    const reviewLine=review.lines[0];
    await checkPhotoPlacement();
    assert.equal(await page.getByRole('button',{name:'查看'+name+'第 1 张核验照片'}).count(),0);
    await page.getByLabel('拍摄'+name+'核验照片').setInputFiles({name:'fixture.png',mimeType:'image/png',buffer:pixel});
    await page.getByRole('button',{name:'查看'+name+'第 1 张核验照片'}).click();
    assert(await page.getByRole('dialog').isVisible());await page.keyboard.press('Escape');
    assert.deepEqual(state.writes.filter(w=>w.action==='photo').map(({scope,source})=>[scope,source]),[['sample','album'],['review','camera']]);
    const note=page.getByRole('textbox',{name:name+'差异说明'});
    const refresh=page.getByRole('button',{name:'刷新盘点状态'});
    const employee=page.getByRole('combobox',{name:name+'确认人'});
    async function remoteEdit(quantity, text, confirmer) {
      Object.assign(reviewLine,{actualQuantity:quantity,note:text,confirmer,version:reviewLine.version+1});
      review.version++;
      await Promise.all([page.waitForResponse(res=>new URL(res.url()).pathname.endsWith('/sheet')),refresh.click()]);
    }
    await remoteEdit(5,'另一人已暂存',person);
    await page.waitForFunction(()=>document.querySelector('input[aria-label="A楼测试工具实际数量"]')?.value==='5');
    assert.equal(await note.inputValue(),'另一人已暂存');
    assert.equal(await employee.inputValue(),person.name);
    await amount.fill('');
    assert.equal(await note.inputValue(),'另一人已暂存');
    await amount.fill('2');
    await note.fill('我的核对备注');
    await remoteEdit(4,'服务器最新备注',null);
    const useServer=page.getByRole('button',{name:'使用服务器最新数据'});
    await useServer.waitFor();
    assert.equal(await note.inputValue(),'我的核对备注');
    assert(await amount.isDisabled());
    await useServer.click();
    assert.equal(await amount.inputValue(),'4');
    assert.equal(await note.inputValue(),'服务器最新备注');
    assert.equal(await employee.inputValue(),'');
    const member=structuredClone(review.lines[0]);
    Object.assign(member.inventory,{recordId:'fixture-batch-member',name:'已批量确认的工具'});
    Object.assign(member,{photos:[],status:'confirmed',actualQuantity:2,confirmer:person,confirmedAt:at});
    review.lines.push(member);
    review.latestBulk={id:'fixture-partial',recordIds:[member.inventory.recordId],count:1,confirmer:person,confirmedAt:at,status:'confirmed'};
    review.version++;
    await page.getByRole('button',{name:'刷新盘点状态'}).click();
    const undo=page.getByRole('button',{name:'一键撤销'});await undo.waitFor();
    await amount.fill('9');await undo.click();
    const undoDialog=page.getByRole('dialog');
    let firstUndoId;
    await page.route('**/stocktake/bulk-undo',async route=>{
      firstUndoId=route.request().postDataJSON().clientMutationId;
      await route.fulfill({status:503,contentType:'application/json',body:JSON.stringify({message:'模拟回执中断'})});
    },{times:1});
    await undoDialog.getByRole('button',{name:'撤销本批确认'}).click();
    await undoDialog.getByRole('alert').waitFor();
    await undoDialog.getByRole('button',{name:'取消'}).click();
    await undo.click();
    await undoDialog.getByRole('button',{name:'撤销本批确认'}).click();
    await undoDialog.getByRole('button',{name:'关闭'}).click();
    assert.equal(state.writes.find(write=>write.action==='bulk-undo').id,firstUndoId);
    await page.reload();await amount.waitFor();assert.equal(await amount.inputValue(),'9');
    // A negotiated readonly session must hide edits even if this principal still has write grants.
    state.unverified=true;await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await page.getByText('历史盘点只读，尚未核验接管',{exact:true}).waitFor();
    await page.waitForFunction(()=>document.querySelector('input[aria-label="A楼测试工具实际数量"]')?.disabled);
    assert.equal(await amount.inputValue(),'4');
    for(const name of ['暂存','确认','一键确认','一键撤销','完成本楼盘点','生成本月清单']){
      assert.equal(await page.getByRole('button',{name,exact:true}).count(),0);
    }
    assert(await page.getByRole('button',{name:'导出A楼全部记录'}).isEnabled());
    state.unverified=false;await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await page.waitForFunction(()=>document.querySelector('input[aria-label="A楼测试工具实际数量"]')?.value==='9');
    state.write=false;state.buildings=['B楼'];await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
    await page.getByRole('alert').filter({hasText:'当前账号无权查看链接指定的盘点楼栋'}).waitFor();
    await page.getByRole('button',{name:/打开.*B楼库存核盘/}).click();
    await page.getByText('B楼测试工具',{exact:true}).waitFor();
    assert.equal(await page.getByRole('button',{name:/^A楼/}).count(),0);
    assert(await page.getByRole('textbox',{name:'B楼测试工具实际数量'}).isDisabled());
    assert.equal(await page.getByRole('button',{name:'生成本月清单'}).count(),0);
    state.sheetDenied=true;await page.getByRole('button',{name:'刷新盘点状态'}).click(); await page.getByRole('alert').filter({hasText:'当前账号无权读取该盘点范围'}).waitFor();
    const num=state.reads.length;await page.waitForTimeout(300);assert.equal(state.reads.length,num);
    state.sheetDenied=false;state.denied=401;
    await page.getByRole('button',{name:'重新读取'}).click();await page.getByText(/请先登录灯塔/).waitFor();
    state.denied=0;await page.getByRole('button',{name:'重新读取'}).click();await page.getByText('B楼测试工具',{exact:true}).waitFor();
    const storedWrites=state.writes.length;
    for(const [scope,total] of [['sample',55],['review',488]]) {
      await page.goto(target(scope,'B楼'));
      await page.getByText('B楼测试工具',{exact:true}).first().waitFor();
      const saved=state.sheets.get(['B楼',scope,month].join('/'));
      const template=saved.lines[0];
      saved.lines=Array.from({length:total},(_,i)=>({...template, inventory:{...template.inventory,recordId:'seed-'+i},
        sync:{status:'error',version:template.version,error:`timeout of ${scope==='review'&&i>=388?6:1500}ms exceeded`}}));
      const syncReads=state.reads.filter(([action])=>action==='sync-status').length;
      await page.reload();
      await page.getByText(`共 ${total} 项`,{exact:false}).waitFor();
      assert.equal(await page.getByText(/历史同步回执|快照保存时|飞书同步失败|后台同步中/).count(),0);
      assert.equal(state.reads.filter(([action])=>action==='sync-status').length,syncReads);
    }
    state.write=true;
    for(const [scope,total] of [['sample',42],['review',451]]) {
      const saved=state.sheets.get(['B楼',scope,month].join('/'));
      const original=saved.lines;
      const active={...original[0],inventory:{...original[0].inventory,recordId:'active-result'},
        status:'confirmed',confirmedAt:at,actualQuantity:2,
        sync:{status:'pending',version:original[0].version,attempts:0,error:''}};
      const archived=Array.from({length:total},(_,i)=>({...active,inventory:{...active.inventory,recordId:'history-'+i},
        sync:{status:'error',version:active.version,attempts:3,error:'历史回执待核对，未加入灯塔同步队列'}}));
      const route=target(scope,'B楼').replace('filter=pending','filter=all');
      saved.lines=archived;
      state.syncSummary={pending:0,syncing:0,success:0,error:0,historical:total,message:'',workerEnabled:true};
      const statusRead=page.waitForResponse(response=>new URL(response.url()).pathname.endsWith('/sync-status'));
      await page.goto(route);
      await statusRead;
      await page.getByText(`共 ${total} 项`,{exact:false}).waitFor();
      assert.equal(await page.getByText(/历史同步回执|飞书同步失败|飞书已同步/).count(),0);
      saved.lines=[active,...archived];
      state.syncSummary={pending:1,syncing:0,success:0,error:0,historical:total,message:'',workerEnabled:true,
        lineStates:[[active.inventory.recordId,active.version,'pending']]};
      await page.goto(route);
      await page.getByText('已确认 · 后台同步中',{exact:true}).waitFor();
      await page.getByText('飞书同步中 · 已同步 0/1',{exact:true}).waitFor();
      assert.equal(await page.getByText(/历史同步回执|飞书同步失败|已确认 · 结果待核对/).count(),0);
      assert.equal(await page.getByRole('button',{name:'重试同步'}).count(),0);
      const before=state.reads.filter(([name])=>name==='sheet').length;
      const accepted=Date.now();
      state.syncSummary={...state.syncSummary,pending:0,success:1,
        lineStates:[[active.inventory.recordId,active.version,'success']]};
      await page.getByText('已确认 · 后台同步中',{exact:true}).waitFor({state:'hidden',timeout:3000});
      await page.getByText('飞书已同步',{exact:true}).waitFor();
      assert.equal(state.reads.filter(([name])=>name==='sheet').length,before);
      console.log(`${mode}/${scope}: historical receipts isolated; row reflected remote acceptance in ${Date.now()-accepted} ms`);
      saved.lines=original;
    }
    state.syncSummary={pending:0,syncing:0,success:0,error:488,message:'隔离同步错误',workerEnabled:true};
    await page.reload();
    await page.getByText('飞书同步失败 488 项 · 隔离同步错误',{exact:true}).waitFor();
    state.syncSummary.workerEnabled=false;
    await page.getByRole('button',{name:'刷新盘点状态'}).click();
    await page.getByText('飞书结果同步未启用',{exact:true}).waitFor();
    assert.equal(await page.getByRole('button',{name:'重试同步'}).count(),0);
    // A real backlog may take more than two minutes to finish.
    await page.clock.install();
    state.syncSummary={workerEnabled:true,pending:488,syncing:0,success:0,error:0,message:''};
    await page.getByRole('button',{name:'刷新盘点状态'}).click();
    await page.getByText('飞书同步中 · 已同步 0/488',{exact:true}).waitFor();
    await page.clock.setSystemTime(new Date(Date.now()+180000));
    state.syncSummary.pending=1;state.syncSummary.success=487;
    await page.clock.runFor(5100);
    await page.getByText('飞书同步中 · 已同步 487/488',{exact:true}).waitFor();
    state.syncSummary.pending=0;state.syncSummary.success=488;
    await page.clock.runFor(30100);
    await page.getByText('飞书已同步',{exact:true}).waitFor();
    assert.equal(state.writes.length,storedWrites);
    state.balance=true;
    state.account='balance-recovery';
    state.sheets.delete(['B楼','review',month].join('/'));
    await page.goto(target('review','B楼'));
    const balanceButton=page.getByRole('button',{name:'一键盘平',exact:true});
    await balanceButton.click();
    await batchEmployee.fill('核盘');
    await page.getByRole('option',{name:/核盘测试员/}).click();
    await batchDialog.getByRole('button',{name:'确认这 1 项',exact:true}).click();
    await batchDialog.getByText(/盘点记录容量已达上限/).waitFor();
    await batchDialog.getByRole('button',{name:'取消'}).click();
    const revised=state.sheets.get(['B楼','review',month].join('/'));
    revised.lines[0].version++;
    revised.version++;
    await page.reload();
    await page.getByRole('button',{name:'查看处理结果'}).click();
    await batchDialog.getByRole('button',{name:'核对原批量请求'}).click();
    await page.getByText(/原批次未写入，库存清单已更新/).waitFor();
    await balanceButton.waitFor();
    assert.equal(state.writes.filter(w=>w.action==='bulk-confirm').length,1);
    console.log(mode+': obsolete failed balance unlocked without duplicate confirmation');
    assert.deepEqual(errors,[]);console.log(mode+': deep link, navigation, 3 widths, draft recovery/isolation, attachment preview, people, per-row idempotency, xlsx download and read/denial checks passed');
  }catch(err){console.error({mode,body:(await page.locator('body').innerText()).slice(0,2100),errors,reads:state.reads.slice(-5),writes:state.writes.map(w=>w.action)});throw err}
  finally{await ctx.close();await server.close()}
}
}finally{await browser.close()}
}
}
