import assert from 'node:assert/strict';
import {build} from 'esbuild';
import {chromium} from 'playwright';
import {fileURLToPath} from 'node:url';

const root=fileURLToPath(new URL('../',import.meta.url));
const js=await build({absWorkingDir:root,write:false,bundle:true,format:'iife',define:{'process.env.NODE_ENV':'"production"'},
  stdin:{resolveDir:root,contents:`
    import {createApp,computed,ref,h} from 'vue';
    import {requestJson,setReadCacheIdentity} from './src/api/client';
    import {requestLearning} from './src/api/learning';
    import {BUSINESS_COMMITTED,holdNoticePolling,nextNoticeCheck} from './src/api/businessChanges';
    import {useWorkbenchReads} from './src/workspace-v2/workbench/useWorkbenchReads';
    const view=ref('A'), actor=ref('one'), reads=[], commits=[];
    const ids=['notices','notice_plans','engineer_mop','repair_management','learning','accounts','tool_management','tool_external','water'];
    setReadCacheIdentity(actor.value);
    window.addEventListener(BUSINESS_COMMITTED,e=>commits.push(e.detail));
    createApp({setup(){
      const sources=computed(()=>ids.map(id=>({id,url:'/'+id,load:(signal,pages,partial)=>{
        const scope=view.value;
        return new Promise(resolve=>reads.push({id,scope,signal,finish:title=>{
          const data={rows:[{key:id,title,scope}]};partial(data);resolve(data);
        }}));
      }})));
      const desk=useWorkbenchReads(computed(()=>actor.value+':'+view.value),sources,view,()=>['A','B','110']);
      window.fixture={requestJson,requestLearning,reads,commits,view,desk,holdNoticePolling,nextNoticeCheck,load:()=>ids.forEach(id=>desk.load(id)),
        login(id){setReadCacheIdentity(id);actor.value=id;}};
      return ()=>h('div');
    }}).mount('main');
  `},logLevel:'silent'});
const browser=await chromium.launch({channel:process.env.PLAYWRIGHT_CHANNEL||'chrome'});
try {
  const page=await browser.newPage();
  const errors=[];page.on('pageerror',e=>errors.push(e.message));
  const replies=[],polls=[];
  let backgroundPhase='queued';
  await page.route('**/*',async route=>{
    const u=new URL(route.request().url());
    assert.equal(u.origin,'https://desk.test');
    if(u.pathname==='/')return route.fulfill({contentType:'text/html',body:'<main></main><script src="/app.js"></script>'});
    if(u.pathname==='/app.js')return route.fulfill({contentType:'application/javascript',body:js.outputFiles[0].text});
    if(u.pathname==='/api/jobs/batch'){
      const id=u.searchParams.get('ids');
      polls.push({id,at:Date.now()});
      return route.fulfill({json:{ok:true,data:{items:[{job_id:id,phase:backgroundPhase,request:{scope:'110',work_type:'repair'}}],denied:[],missing:[]}}});
    }
    const reply=replies.shift();assert(reply,'unexpected '+u.pathname);
    assert.equal(reply.path,u.pathname+u.search);
    if(reply.wait)await reply.wait;
    return route.fulfill({status:reply.status,json:{ok:reply.status<400,data:reply.data}});
  });
  await page.goto('https://desk.test');
  const send=(path,method,data,body={},status=200,wait)=>{
    replies.push({path,data,status,wait});
    return page.evaluate(async ({path,method,body})=>{
      try{await fixture.requestJson(path,{method,cache:'no-store',...(method==='GET'?{}:{body:JSON.stringify(body)})});}
      catch(e){if(!e.status)throw e;}
    },{path,method,body});
  };
  const count=()=>page.evaluate(()=>fixture.commits.length);
  const last=()=>page.evaluate(()=>fixture.commits.at(-1));
  const reads=()=>page.evaluate(()=>fixture.reads.map(r=>r.id));
  const waitReads=n=>page.waitForFunction(n=>fixture.reads.length>=n,n);
  await page.evaluate(()=>{fixture.load();sessionStorage.setItem('repair-submission:fixture','unsubmitted draft');});
  const base=(await reads()).length;
  await send('/api/workbench/lite-detail','POST',{record_id:'read-only'});
  await send('/api/pre-shift-checks/photo-preview','POST',{completed:true});
  await send('/api/repair-management/draft','PUT',{record_id:'draft'});
  await send('/api/workbench-actions','POST',{job_id:'job1',phase:'success'},{work_type:'repair',scope:'A'},202);
  await send('/api/jobs/job1','GET',{job_id:'job1',phase:'uploading'});
  assert.equal(await count(),0);
  await send('/api/jobs/job1','GET',{job_id:'job1',phase:'success',archive_state:'synced',request:{action:'undo',work_type:'repair',scope:'A'}});
  await send('/api/jobs/job1','GET',{job_id:'job1',phase:'success',request:{work_type:'repair',scope:'A'}});
  await waitReads(base+2);
  assert.deepEqual((await reads()).slice(base).sort(),['notices','repair_management']);
  assert.equal(await count(),1);
  await page.evaluate(()=>{
    const list=fixture.reads.filter(r=>r.id==='notices');
    list.at(-1).finish('new');list[0].finish('late');
  });
  assert.equal(await page.evaluate(()=>fixture.desk.states.value.notices.result.rows[0].title),'new');
  await send('/api/repair-management/records/r1','PUT',{record_id:'r1',remote_written:true,operation_id:'op1'},{scope:'B'});
  assert.deepEqual((await last()).scopes,['B']);
  await page.waitForTimeout(80);
  assert.equal((await reads()).length,base+2);
  await send('/api/repair-management/operations/op2','GET',{operation_id:'op2',scope:'A',status:'processing',record_id:'r1'});
  await send('/api/repair-management/operations/op2','GET',{operation_id:'op2',scope:'A',status:'superseded',result:{record_id:'r1',superseded:true}});
  assert.equal(await count(),2);
  const sync='/api/repair-management/sync-status?summary_record_id=r1&scope=A';
  let release;
  const stale=send(sync,'GET',{summary_record_id:'r1',status:'completed',pending_count:0,failed_count:0},{},200,new Promise(r=>{release=r}));
  await page.waitForRequest(r=>r.url().endsWith(sync));
  await send('/api/repair-management/operations/op2','POST',{operation_id:'op2',scope:'A',status:'sync_pending',remote_written:true,result:{record_id:'r1'}});
  release();await stale;assert.equal(await count(),2);
  await send(sync,'GET',{summary_record_id:'r1',status:'completed',pending_count:0,failed_count:0});
  assert.equal(await count(),3);
  const question='/api/learning/issues/issue-9/question?group=1';
  const learning=async data=>{
    replies.push({path:question,data,status:200});
    await page.evaluate(()=>fixture.requestLearning({},'/issues/issue-9/question?group=1','PUT',{version:4}));
  };
  await learning({resolved:false,question:{id:'q2',version:5}});assert.equal(await count(),3);
  await learning({resolved:true,sync_pending:true,question:{id:'q2',version:5}});
  assert.deepEqual((await last()).sources,['learning']);assert.equal((await last()).questionId,'q2');
  await send('/api/auth/permission-requests/a/reject','POST',{request:{request_id:'a',status:'rejected',requested_scopes:['110']}},{reason:'x'});
  assert.deepEqual((await last()).sources,['accounts']);assert.deepEqual((await last()).scopes,['110']);
  await send('/api/auth/permission-requests/b/reject','POST',{}, {},403);
  await send('/api/auth/permission-requests/bulk-reject','POST',{items:[],failed:[{request_id:'b'}]},{request_ids:['b']});
  assert.equal(await count(),5);
  const item={id:'asset',asset:{scope:'110'},order_revision:8,order_status:'pending',review_status:'rejected'};
  await send('/api/tool-self-check/workspace/s1/review','POST',{id:'s1',items:[item]},{action:'reject',items:[{asset_id:'asset',revision:7}]});
  await send('/api/tool-self-check/workspace/s1/manage','POST',{id:'s1',items:[{...item,order_revision:9,review_status:'withdrawn'}]},
    {action:'withdraw',asset_id:'asset',revision:8});
  assert.equal(await count(),7);assert.deepEqual((await last()).scopes,['110']);
  const pending=send('/api/repair-management/records/r2','PUT',{record_id:'r2',remote_written:true},{scope:'A'},200,new Promise(r=>{release=r}));
  await page.waitForRequest(r=>r.url().endsWith('/records/r2'));
  await page.evaluate(()=>{fixture.login('two');fixture.view.value='110';fixture.load();});
  release();
  await assert.rejects(pending, /AbortError.*登录身份已变化/);
  assert.equal(await count(),7);
  assert.equal(await page.evaluate(()=>sessionStorage.getItem('repair-submission:fixture')),'unsubmitted draft');
  // The mounted desk reads only accepted jobs that the visible editor has released.
  const beforePending=await count();
  await send('/api/workbench-actions','POST',{job_id:'fast',phase:'queued'},{scope:'110',work_type:'repair'},202);
  await page.evaluate(()=>{fixture.closeEditor=fixture.holdNoticePolling('fast');});
  await page.waitForTimeout(1150);
  assert.equal(polls.length,0);
  await send('/api/jobs/fast','GET',{job_id:'fast',phase:'uploading',request:{work_type:'repair',scope:'110'}});
  const closedAt=Date.now(), afterClose=page.waitForResponse(r=>r.url().includes('/jobs/batch?'));
  await page.evaluate(()=>{fixture.closeEditor();});
  await afterClose;
  const closeDelay=polls.at(-1).at-closedAt;
  assert(closeDelay<1800,'editor release delay '+closeDelay);
  assert.equal(await count(),beforePending,'queued status must not publish a commit');
  const first=polls.length;
  await page.waitForResponse(r=>r.url().includes('/jobs/batch?'));
  assert.equal(polls.length,first+1);
  const interval=polls.at(-1).at-polls.at(-2).at;
  assert(interval>=850 && interval<1800,'early interval '+interval);
  await page.evaluate(()=>{fixture.view.value='B';});
  await page.waitForTimeout(1150);
  assert.equal(polls.length,first+1,'another building must not poll');
  await page.evaluate(()=>{
    Object.defineProperty(document,'hidden',{configurable:true,value:true});
    document.dispatchEvent(new Event('visibilitychange'));fixture.view.value='110';
  });
  await page.waitForTimeout(1150);assert.equal(polls.length,first+1);
  const backoff=await page.evaluate(()=>{
    const now=Date.now;Date.now=()=>now()+11000;
    try{const plan=fixture.nextNoticeCheck('110',[]);plan.take();return fixture.nextNoticeCheck('110',[]).delay;}
    finally{Date.now=now;}
  });
  assert(backoff>=4900 && backoff<=5000);
  backgroundPhase='success';
  const resumeAt=Date.now();
  const next=page.waitForResponse(r=>r.url().includes('/jobs/batch?'));
  await page.evaluate(()=>{delete document.hidden;document.dispatchEvent(new Event('visibilitychange'));});
  await next;await page.waitForFunction(n=>fixture.commits.length===n,beforePending+1);
  const resumeDelay=polls.at(-1).at-resumeAt;
  assert(resumeDelay<1800,'resume delay '+resumeDelay);
  await page.waitForTimeout(1150);
  assert.equal(polls.length,first+2,'a completed job cannot keep the timer alive');
  const signature='/api/signatures/management/submit';
  const beforeSignature=await count();
  await send(signature,'POST',{request_id:'fixture-sig',status:'saving'},{request_id:'fixture-sig'});
  assert.equal(await count(),beforeSignature);
  await send(signature,'POST',{request_id:'fixture-sig',status:'completed',saved_at:2},{request_id:'fixture-sig'});
  assert.deepEqual((await last()).sources,['signatures']);
  console.log('Accepted-job checks: editor release '+closeDelay+' ms, early interval '+interval+' ms, resume '+resumeDelay+' ms, later interval '+backoff+' ms.');
  assert.deepEqual(errors,[]);assert.equal(replies.length,0);
  console.log('PASS verified receipts, rejected/withdrawn transitions, scoped coalescing, stale reads, identity switch and drafts');
}finally{await browser.close();}
