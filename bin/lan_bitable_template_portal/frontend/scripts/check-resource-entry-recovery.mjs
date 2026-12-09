import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import http from 'node:http';
import {transform} from 'esbuild';
import {chromium} from 'playwright';

const baseline=process.argv.includes('--baseline');
const read=path=>readFile(new URL(path,import.meta.url),'utf8');
const [legacy,workspace,source,guard,style]=await Promise.all([
  read('../index.html'),read('../src/workspace-v2/entry.html'),read('../src/pageResources.ts'),
  read('../public/assets/connection-guard.js'),read('../public/assets/page-navigation.css'),
]);
const {code}=await transform(source,{loader:'ts',format:'esm'});
let mode='empty', requests=[];
const server=http.createServer((request,response)=>{
  const url=new URL(request.url,'http://localhost');
  requests.push(url.href);
  const send=(status,contentType,body)=>{response.writeHead(status,{'Content-Type':contentType,'Cache-Control':'no-store'});response.end(body);};
  if(url.pathname==='/legacy')return send(200,'text/html; charset=utf-8',legacy);
  if(url.pathname.endsWith('/index.html'))return send(200,'text/html; charset=utf-8',workspace);
  if(url.pathname==='/assets/connection-guard.js')return send(200,'text/javascript',guard);
  if(url.pathname==='/assets/page-navigation.css')return send(200,'text/css',style);
  if(url.pathname.endsWith('/entry.json'))return send(200,'application/json','{"entry":"fixture-entry.js","css":[]}');
  if(url.pathname==='/src/main.ts'||url.pathname.endsWith('/fixture-entry.js')){
    return mode==='ready'
      ? send(200,'text/javascript',"document.querySelector('#app').textContent='隔离入口已打开';")
      : send(mode==='empty'?200:503,'text/javascript','');
  }
  if(url.pathname==='/resource-module.js')return send(200,'text/javascript',code);
  if(url.pathname==='/missing-import.js')return send(503,'text/javascript','');
  if(url.pathname==='/draft'&&url.searchParams.has('block')&&url.searchParams.has('__reload'))return send(204,'text/plain','');
  if(url.pathname==='/draft')return send(200,'text/html; charset=utf-8',`<!doctype html><label>隔离表单<input></label>
    <script type="module">
      import {loadResource} from '/resource-module.js';
      window.failImport=()=>loadResource(()=>import('/missing-import.js'),()=>true).catch(()=>{window.importWasRejected=true;});
    </script>`);
  return send(404,'text/plain','');
});
await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
const origin='http://127.0.0.1:'+server.address().port;
const browser=await chromium.launch();
const evidence={};
try {
  for(const [name,entry,retry] of [
    ['legacy','/legacy?frontend=legacy&scope=E#record','#portal-entry-retry'],
    ['workspace','/assets/workspace-v2/index.html?__page=%2Flearning&scope=E#record','#entry-retry'],
  ]){
    const context=await browser.newContext();
    await context.addInitScript(()=>{
      const set=window.setTimeout;
      window.setTimeout=(callback,ms,...args)=>set(callback,ms===8000?130:ms===1800?200:ms,...args);
      Object.defineProperty(navigator,'onLine',{configurable:true,get:()=>sessionStorage.getItem('isolated-online')!=='no'});
    });
    const page=await context.newPage();
    mode='empty';requests=[];
    await page.goto(origin+entry,{waitUntil:'commit'});
    if(baseline){
      await page.waitForTimeout(1500);
      assert.equal(await page.locator(retry).isHidden(),true);
    }else{
      await page.locator(retry).waitFor({timeout:6000});
      assert.equal(await page.getByRole('button',{name:'刷新页面',exact:true}).count(),1);
      assert.equal(requests.filter(url=>new URL(url).pathname===new URL(entry,origin).pathname).length,3,'two bounded automatic retries');
    }
    evidence[name]={emptyEntryReachedRetry:!baseline};
    await page.goto('about:blank');
    await page.goto(origin+'/network-fixture');
    mode='broken';requests=[];
    await page.evaluate(()=>sessionStorage.setItem('isolated-online','no'));
    await page.goto(origin+entry,{waitUntil:'commit'});
    await page.locator(retry).waitFor({timeout:5000});
    mode='ready';
    await page.evaluate(()=>{
      sessionStorage.setItem('isolated-online','yes');
      window.dispatchEvent(new Event('online'));
      window.dispatchEvent(new Event('online'));
    });
    if(baseline){
      await page.waitForTimeout(500);
      assert.equal(await page.getByText('隔离入口已打开',{exact:true}).count(),0);
    }else{
      await page.getByText('隔离入口已打开',{exact:true}).waitFor({timeout:4000});
      assert.equal(await page.evaluate(()=>location.search+location.hash),new URL(entry,origin).search+new URL(entry,origin).hash);
      assert.equal(requests.filter(url=>new URL(url).pathname===new URL(entry,origin).pathname).length,2,'duplicate online events recover once');
    }
    evidence[name].reconnected= !baseline;
    await context.close();

    if(!baseline){
      const updated=await browser.newPage({viewport:{width:390,height:844}});
      let releaseDocument,releaseModule;
      const holdDocument=new Promise(resolve=>{releaseDocument=resolve;});
      let holdModule=new Promise(resolve=>{releaseModule=resolve;});
      try {
        mode='ready';
        await updated.goto(origin+entry);
        await updated.getByText('隔离入口已打开',{exact:true}).waitFor();
        await updated.route(url=>url.searchParams.get('__reload')?.endsWith('-restart')===true,async route=>{
          await holdDocument;
          await route.continue();
        });
        await updated.route(name==='legacy'?'**/src/main.ts':'**/fixture-entry.js',async route=>{
          await holdModule;
          await route.continue();
        });
        await updated.evaluate(()=>{
          window.ClipFlowConnectionGuard.reachable('old');
          window.ClipFlowConnectionGuard.reachable('updated');
        });
        await updated.getByRole('button',{name:'刷新页面',exact:true}).click();
        const progressLayout=({selector,confirm})=>{
          if(confirm) document.querySelector('#clipflow-connection-guard [data-confirm]').click();
          const element=document.querySelector(selector);
          const actions=element.parentElement.querySelectorAll('button');
          return {text:element.textContent,style:getComputedStyle(element).font,rect:element.getBoundingClientRect().toJSON(),
            buttons:Array.from(actions).filter(button=>button.getClientRects().length>0).length};
        };
        const before=await updated.evaluate(progressLayout,{selector:'#clipflow-connection-progress',confirm:true});
        assert(before.rect.width>0,'the old document displays progress as soon as refresh is confirmed');
        assert.equal(before.buttons,0);
        releaseDocument();
        const entryProgress=updated.locator('#app .portal-refresh-progress');
        await entryProgress.waitFor();
        const after=await updated.evaluate(progressLayout,{selector:'#app .portal-refresh-progress',confirm:false});
        assert.deepEqual(after,before,'replacing the document keeps the same visible progress');
        assert.equal(await updated.locator('.portal-entry-preview').isVisible(),false);
        assert.equal(await updated.getByRole('button',{name:/刷新/}).count(),0);
        releaseModule();
        await updated.getByText('隔离入口已打开',{exact:true}).waitFor();
        assert.equal(updated.url(),origin+entry);
        assert.equal(await updated.getByText('正在刷新页面…',{exact:true}).count(),0);
        evidence[name].updateRefreshContinuous=true;

        holdModule=new Promise(resolve=>{releaseModule=resolve;});
        await updated.reload({waitUntil:'commit'});
        await entryProgress.waitFor();
        assert.equal(await updated.locator('.portal-entry-preview').isVisible(),false);
        releaseModule();
        await updated.getByText('隔离入口已打开',{exact:true}).waitFor();
        assert.equal(updated.url(),origin+entry);
        evidence[name].browserRefreshUnified=true;
      }finally{
        releaseDocument();releaseModule();await updated.close();
      }
    }
  }

  const draft=await browser.newPage();
  requests=[];
  await draft.goto(origin+'/draft');
  await draft.getByRole('textbox').fill('用户未提交的填写');
  await draft.evaluate(()=>{void window.failImport();});
  if(baseline){
    await draft.waitForURL('**/draft?__reload=*');
    assert.equal(await draft.getByRole('textbox').inputValue(),'');
  }else{
    await draft.waitForFunction(()=>window.importWasRejected===true);
    assert.equal(await draft.getByRole('textbox').inputValue(),'用户未提交的填写');
    assert.equal(requests.filter(url=>new URL(url).pathname==='/draft').length,1);
  }
  evidence.draft={retained:!baseline};
  if(!baseline){
    const deferred=await browser.newPage();
    await deferred.addInitScript(()=>{
      Object.defineProperty(navigator,'onLine',{configurable:true,get:()=>window.isolatedOnline===true});
    });
    requests=[];
    await deferred.goto(origin+'/draft');
    await deferred.evaluate(async()=>{
      await window.failImport();
      history.pushState({},'','/draft?scope=E');
      dispatchEvent(new PopStateEvent('popstate'));
      window.isolatedOnline=true;
      dispatchEvent(new Event('online'));
    });
    await deferred.waitForTimeout(250);
    assert.equal(requests.filter(url=>new URL(url).pathname==='/draft').length,1,'leaving a failed view removes its queued recovery');
    await deferred.evaluate(async()=>{
      window.isolatedOnline=false;
      await Promise.all([window.failImport(),window.failImport()]);
      window.isolatedOnline=true;
      dispatchEvent(new Event('online'));
      dispatchEvent(new Event('online'));
    });
    await deferred.waitForURL('**/draft?scope=E&__reload=*');
    assert.equal(requests.filter(url=>new URL(url).pathname==='/draft').length,2,'a later failure can cleanly re-arm one recovery');
    evidence.deferred={staleRecoveryCleaned:true,reopenedOnce:true};

    const blocked=await browser.newPage();
    await blocked.addInitScript(()=>{
      const set=window.setTimeout;
      window.setTimeout=(callback,ms,...args)=>set(callback,ms===1800?100:ms,...args);
    });
    await blocked.goto(origin+'/draft?block=1');
    await blocked.evaluate(async()=>{await window.failImport();await window.failImport();});
    assert.equal(requests.filter(url=>new URL(url).searchParams.has('block')&&new URL(url).searchParams.has('__reload')).length,1);
    assert.equal(new URL(blocked.url()).searchParams.has('__reload'),false,'a blocked restart leaves manual recovery in the same document');
    evidence.blockedNavigation={automaticAttempts:1};
  }
  console.log(JSON.stringify(evidence));
}finally{
  await browser.close();
  server.closeAllConnections();
  await new Promise(resolve=>server.close(resolve));
}
