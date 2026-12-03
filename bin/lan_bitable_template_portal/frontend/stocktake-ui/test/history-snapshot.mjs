import assert from 'node:assert/strict';
import {fileURLToPath} from 'node:url';
import {build} from 'esbuild';
import {chromium} from 'playwright';

// Exercise the source entry point without reading or replacing either shell's release bundle.
const root=fileURLToPath(new URL('../',import.meta.url));
const {outputFiles}=await build({
  absWorkingDir:root,entryPoints:['src/mount.tsx'],bundle:true,write:false,format:'iife',globalName:'Stocktake',
  tsconfig:'tsconfig.json',define:{'process.env.NODE_ENV':'"production"'},
  plugins:[{name:'fixture-style',setup(build){
    build.onResolve({filter:/^stocktake:css$/},()=>({path:'style',namespace:'fixture'}));
    build.onLoad({filter:/.*/,namespace:'fixture'},()=>({loader:'text',contents:''}));
  }}],
});
const origin='https://stocktake.test';
const prefix='/api/inventory-management/stocktake/';
const original=Buffer.from('{\r\n  "fixture": "只读"\r\n}\r\n');
const renamed={name:'inventory-stocktake-ledger (1).json',mimeType:'application/json',buffer:original};
const buildings=['A楼'];
function session(account,flags){
  const rule={id:'fixture',effect:'allow',module:'stocktake',actions:['read'],buildings,specialties:null};
  return {mode:'readonly',...flags,allowedBuildings:buildings,principal:{role:'building_admin',accountId:account,buildings,
    effectiveAuthorization:{mode:'independent',baseline:{rules:[rule],pages:[],nativeRole:null},overrides:{rules:[],allowPages:[],denyPages:[]}}}};
}

const browser=await chromium.launch({channel:process.env.PLAYWRIGHT_CHANNEL||'chrome',headless:true});
try {
  let account='fixture-admin',flags={historyMissing:true,canImportHistory:true},sessionStatus=200;
  let installed=false,afterInstall;
  const reads=[],uploads=[],errors=[],unexpected=[];
  const ctx=await browser.newContext({serviceWorkers:'block'});
  await ctx.addCookies([{url:origin,name:'session',value:'fixture-cookie',httpOnly:true}]);
  const page=await ctx.newPage();
  page.setDefaultTimeout(8000);
  page.on('pageerror',e=>{errors.push(e.message);console.error(e)});
  await ctx.route('**/*',async route=>{
    const request=route.request(),url=new URL(request.url());
    if(url.origin===origin){
      if(url.pathname==='/stocktake')return route.fulfill({contentType:'text/html',body:
        '<meta charset="utf-8"><main></main><script src="/ui.js"></script><script>Stocktake.mountStocktake(document.querySelector("main"),{readUrl:()=>location.href,navigate:url=>history.pushState(null,"",url),onBack:()=>{}})</script>'});
      if(url.pathname==='/ui.js')return route.fulfill({contentType:'text/javascript',body:Buffer.from(outputFiles[0].contents)});
      const action=url.pathname.slice(prefix.length);
      if(url.pathname.startsWith(prefix) && request.method()==='GET'){
        reads.push(action);
        if(action==='session'){
          if(installed)await afterInstall;
          return route.fulfill({status:sessionStatus,json:session(account,installed?{}:flags)});
        }
        if(installed && action==='overview')return route.fulfill({json:{month:'2026-01',buildings:[]}});
        if(installed && action==='sheet'){
          const scope=url.searchParams.get('scope');
          return route.fulfill({json:{month:'2026-01',building:'A楼',scope,status:'open',version:1,
            createdAt:'2026-01-01T00:00:00Z',seed:'fixture',lines:[{version:1,status:'draft',photos:[],note:'',actualQuantity:null,confirmer:null,
              reasons:['random'],inventory:{building:'A楼',recordId:'test-1',name:'隔离历史记录 '+scope,
                quantity:2,unit:'件',location:'测试库房',sku:'TEST-1',specialty:'电气'}}]}});
        }
      }
      if(url.pathname===prefix+'history-snapshot' && request.method()==='POST'){
        const body=request.postDataBuffer();
        uploads.push({body,headers:await request.allHeaders()});
        if(!body.equals(original))return route.fulfill({status:422,json:{message:'快照指纹不匹配'}});
        installed=true;
        return route.fulfill({json:{installed:true}});
      }
    }
    unexpected.push(request.method()+' '+url.pathname);
    return route.abort();
  });
  const standby=page.getByRole('heading',{name:'盘点历史快照尚未安装'});
  const refresh=page.getByRole('button',{name:'刷新状态'});
  const file=page.locator('input[type=file]');
  const confirm=page.getByRole('button',{name:'上传历史快照'});
  const refocus=()=>page.evaluate(()=>window.dispatchEvent(new Event('focus')));
  await page.goto(origin+'/stocktake?scope=review&month=2026-01');
  await standby.waitFor();
  assert(await confirm.isDisabled());
  await file.setInputFiles(renamed);
  assert(await confirm.isEnabled());
  assert.equal(uploads.length,0);

  // Focus refresh preserves selection for the same grant and discards it across accounts or revocation.
  await Promise.all([page.waitForResponse(r=>r.url().endsWith('/session')),refocus()]);
  assert(await confirm.isEnabled());
  account='second-fixture-admin';
  await refocus();await page.waitForFunction(()=>document.querySelector('input[type=file]')?.files.length===0);
  assert(await confirm.isDisabled());
  await file.setInputFiles(renamed);
  flags.canImportHistory=false;
  await refocus();await file.waitFor({state:'detached'});
  assert.equal(await confirm.count(),0);
  assert.equal(uploads.length,0);
  sessionStatus=403;await refresh.click();
  await page.getByRole('alert').filter({hasText:'当前账号没有库存盘点权限'}).waitFor();
  sessionStatus=200;flags.canImportHistory=true;
  await page.getByRole('button',{name:'重新读取'}).click();
  await file.setInputFiles({...renamed,buffer:Buffer.from('{}')});
  await confirm.click();await page.getByRole('alert').filter({hasText:'快照指纹不匹配'}).waitFor();
  assert(await confirm.isEnabled());
  assert(await refresh.isEnabled());
  assert.equal(uploads.length,1);
  await file.setInputFiles(renamed);
  let finishSession;
  afterInstall=new Promise(resolve=>{finishSession=resolve});
  await Promise.all([page.waitForRequest(r=>r.url().endsWith('/session')),
    confirm.evaluate(button=>{button.click();button.click()})]);
  assert.equal(uploads.length,2);
  assert.deepEqual(uploads[1].body,original);
  assert.equal(uploads[1].headers['content-type'],'application/octet-stream');
  assert.match(uploads[1].headers.cookie,/session=fixture-cookie/);
  assert(reads.every(action=>action==='session'));
  finishSession();
  await page.getByText('隔离历史记录 review',{exact:true}).waitFor();
  assert(reads.includes('sheet') && reads.includes('overview'));
  assert.equal(await confirm.count(),0);
  assert.equal(await page.getByRole('button',{name:'生成本月清单'}).count(),0);

  // Someone else installs the snapshot while a reader is on standby.
  installed=false;flags.canImportHistory=false;
  await page.goto(origin+'/stocktake?scope=focus&month=2026-01');
  await standby.waitFor();
  assert.equal(await file.count(),0);
  installed=true;
  await refresh.click();
  await page.getByText('隔离历史记录 sample',{exact:true}).waitFor();

  // A slow private handoff completes in the background without choosing a file or refreshing.
  installed=false;flags={historyMissing:true,historyRestoring:true};
  const beforeAuto=reads.filter(action=>action==='session').length;
  await page.goto(origin+'/stocktake?scope=review&month=2026-01');
  await page.getByText('正在接入全景盘点历史…',{exact:true}).waitFor();
  assert.equal(await file.count(),0);
  installed=true;
  await page.getByText('隔离历史记录 review',{exact:true}).waitFor();
  assert(reads.filter(action=>action==='session').length>=beforeAuto+2);
  assert.equal(uploads.length,2);
  assert.deepEqual(unexpected,[]);
  assert.deepEqual(errors,[]);
  console.log('Passed automatic handoff, standby, grant refresh, raw renamed upload, failed import/retry, single submit, and reader refresh.');
} finally {
  await browser.close();
}
