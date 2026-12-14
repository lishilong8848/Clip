import {build} from 'vite';
import vue from '@vitejs/plugin-vue';
import {chromium} from 'playwright';
import assert from 'node:assert/strict';
import path from 'node:path';
const file=path.resolve('src/panel-audit.virtual.js');
const output=await build({configFile:false,logLevel:'error',define:{'process.env.NODE_ENV':'"production"'},plugins:[vue(),{
  name:'isolated-case',
  resolveId(id){if(id===file)return file},
  load(id){if(id===file)return `
    import {h,createApp,reactive} from 'vue';
    import Panel from './workspace-v2/OverviewPanel.vue';
    import {setReadCacheIdentity} from './workspace-v2/client.ts';
    setReadCacheIdentity('fixture');
    const state=window.fixture=reactive({kind:'critical_guard',scope:'ALL',scopes:[...'ABCDE'].map(value=>({value,label:value+'楼'})),user:{open_id:'mock',modules:['critical_guard','drills','cabinet','plan_convergence']},expanded:true});
    createApp({render:()=>h(Panel,{...state,onOpen:url=>window.link=url})}).mount('#app');
  `;}
}],build:{write:false,minify:false,lib:{entry:file,formats:['es']},rollupOptions:{output:{inlineDynamicImports:true}}}});
const body=output[0].output.find(x=>x.type==='chunk'&&x.isEntry).code;
const b=await chromium.launch();
try {
 const p=await b.newPage({reducedMotion:'reduce'});
 p.setDefaultTimeout(5000);
 const errors=[],reads=[];
 p.on('pageerror',err=>errors.push(err.message));
 let inflight=0,max=0,version=1,fail='';
 await p.route('**/*',async r=>{
  const u=new URL(r.request().url()),scope=u.searchParams.get('scope'),key=u.pathname;
  assert.equal(r.request().method(),'GET');
  if(key==='/')return r.fulfill({contentType:'text/html',body:'<div id="app"></div><script type="module" src="/fixture.js"></script>'});
  if(key==='/fixture.js')return r.fulfill({contentType:'text/javascript',body});
  if(!key.startsWith('/api/'))return r.abort();
  reads.push([key,scope]);inflight++;max=Math.max(max,inflight);
  const name=scope+'楼记录'+version;
  const data=key==='/api/critical-guard/tasks'?{tasks:[{task_id:scope,name,complete:false}]}:
     key==='/api/drills'?{items:[{drill_id:scope,name,status:'published'}]}:
     key==='/api/cabinet-power/batches'?{items:[{batch_id:scope,name,is_todo:true}],total:1}:
     key.includes('maintenance-notices')?[{record_id:'n1',name:'维保A',building:'A楼',check_status:'needs_review'},{record_id:'n2',name:'维保E',building:'E楼',check_status:'pending'}]:[];
  await new Promise(done=>setTimeout(done,scope==='A'?160:100));
  inflight--;
  return scope===fail?r.fulfill({status:503,json:{ok:false,error:'隔离模拟读取失败'}}):r.fulfill({json:{ok:true,data}});
 });
 await p.goto('http://fixture.invalid');
 assert.deepEqual(errors,[]);
 const titles=p.locator('.v2-row-title');
 for(const kind of ['critical_guard','drills','cabinet']){
  const start=Date.now();
  await p.evaluate(kind=>window.fixture.kind=kind,kind);
  await titles.nth(4).waitFor();
  assert.deepEqual(await titles.allTextContents(),[...'ABCDE'].map(x=>x+'楼记录1'));
  assert.equal(max,3);
  console.log(kind,Date.now()-start,'ms, stable A-E order, parallel peak',max);
  assert.equal(reads.length,5);
  reads.length=0;max=0;
 }
 version=2;
 await p.getByRole('button',{name:/刷新机柜/}).click();
 await p.getByText('E楼记录2').waitFor();
 assert.equal(reads.length,5);
 fail='B';
 await p.getByRole('button',{name:/刷新机柜/}).click();
 await p.getByText('隔离模拟读取失败').waitFor();
 assert.deepEqual(await titles.allTextContents(),[...'ABCDE'].map(x=>x+'楼记录2'));
 fail='';
 await p.evaluate(()=>Object.assign(window.fixture,{kind:'plan_convergence',scope:'A'}));
 await p.getByText('待人工核对',{exact:true}).waitFor();
 assert.deepEqual(await titles.allTextContents(),['维保A']);
 await titles.first().click();
 assert.equal(await p.evaluate(()=>window.link),'/plan-convergence?tab=maintenance-notices');
 assert.deepEqual(errors,[]);
 console.log('manual refresh + failed refresh retention + maintenance review filter passed');
}finally{await b.close()}
