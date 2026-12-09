import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';
import { preview } from 'vite';

const root=fileURLToPath(new URL('..',import.meta.url));
const api='/api/notice-timeline';
const typeOptions=[{label:'全部类型',value:'all'},{label:'事件',value:'event'}];
const scopeOptions=['ALL','A','B'].map((value)=>({value,label:value==='ALL'?'全部有权楼栋':value+'楼'}));
const professionOptions=[{label:'暖通',value:'暖通'}];
const baseRow={work_type:'event',profession:'暖通',status:'已结束',start_time:'2026-12-01 09:00',
  end_time:'2026-12-01 11:00',sent_at:'2026-12-01 09:01:03',photo_count:1,
  time_fields:[{name:'检修完成时间',display:'2026-12-01 11:00'}],
  receipts:[{label:'飞书开始',at:'2026-12-01 09:01:03'}]};
const rows=[{...baseRow,record_id:'recEventA',title:'A楼空调恢复',building:'A楼'},
  {...baseRow,record_id:'recEventB',title:'B楼空调恢复',building:'B楼'}];
const user={open_id:'ou_fixture_timeline',name:'台账测试账号',role:'admin',level:'L0',
  modules:['notice_timeline','notice_time_edit','event'],scopes:['ALL','A','B'],home_scope:'A'};
const image=Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+yhighAAAAAElFTkSuQmCC','base64');
let requestId='', submitted=0, continued=0, saved=false, detailUnavailable=false, firstDetailBusy=true, healthCalls=0, liveReads=0;
let firstList=true;
const fixture={name:'isolated-notice-timeline',configurePreviewServer(server){
  server.middlewares.use(async(req,res,next)=>{
    const url=new URL(req.url,'http://127.0.0.1');
    if(!url.pathname.startsWith('/api/'))return next();
    const ok=(data)=>{res.setHeader('Content-Type','application/json');res.end(JSON.stringify({ok:true,data}));};
    if(url.pathname==='/api/health'){
      healthCalls++;
      return ok({service:'clipflow_backend',instance_id:'timeline-test'});
    }
    if(url.pathname==='/api/auth/status')return ok({logged_in:true,user,
      scope_options:scopeOptions,allowed_scopes:user.scopes,default_scope:'A'});
    if(url.pathname===api){
      const scope=url.searchParams.get('scope'), q=url.searchParams.get('q')||'';
      const items=rows.filter(row=>(scope==='ALL'||row.building===scope+'楼')&&row.title.includes(q));
      const refreshing=firstList;
      firstList=false;
      return ok({items,total:items.length,page:1,page_size:20,refreshing,
        warnings:refreshing?['维修项目同步待更新，当前显示上次同步结果。']:[],scope_options:scopeOptions,
        types:typeOptions,profession_options:professionOptions});
    }
    if(url.pathname===api+'/attachment'){
      res.setHeader('Content-Type','image/png');return res.end(image);
    }
    if(url.pathname===api+'/detail'){
      const snapshot=url.searchParams.get('snapshot')==='1';
      if(snapshot)await new Promise(resolve=>setTimeout(resolve,140));
      if(!snapshot)liveReads++;
      if(!snapshot&&(firstDetailBusy||detailUnavailable)){
        firstDetailBusy=false;
        res.statusCode=503;
        res.setHeader('Content-Type','application/json');
        return res.end(JSON.stringify({ok:false,error:'测试详情读取暂忙'}));
      }
      const record=rows.find(row=>row.record_id===url.searchParams.get('record_id'));
      const photo=api+'/attachment?record_id='+record.record_id;
      const value=Date.parse(saved?'2026-12-01T05:00Z':'2026-12-01T03:00Z');
      const display=saved?'2026-12-01 13:00':'2026-12-01 11:00';
      const detail={record,revision:snapshot?'':saved?'revision-2':'revision-1',warnings:[],editable:!snapshot,
        deliveries:[{label:'飞书开始',at:'2026-12-01 09:01:03'}],groups:[{key:'target',label:'事件',
          fields:[{id:'completion',name:'检修完成时间',type:5,value,display,editable:true,reason:'',
            affects:['维修项目 · 维修结束时间（2026）-L'],attachments:[]},
          {id:'photo',name:'事件照片',type:17,attachments:[{name:'测试照片.png',url:photo,preview_url:photo+'&preview=1'}]}]},
        {key:'repair_project',label:'维修项目',fields:[{id:'completion',name:'维修结束时间（2026）-L',type:5,
          value,display,editable:false,reason:'与事件联动',affects:[],attachments:[]}]}]};
      if(snapshot){
        detail.groups.splice(1);
        detail.groups[0].fields[0].editable=false;
      }
      return ok(detail);
    }
    if(url.pathname===api+'/save'){
      const input=[];for await(const chunk of req)input.push(chunk);
      const payload=JSON.parse(Buffer.concat(input));
      requestId=payload.operation_id;
      submitted++;
      if(payload.changes?.target?.completion!=='2026-12-01T13:00'||payload.reason!=='隔离回归'){
        res.statusCode=422;return res.end(JSON.stringify({ok:false,error:'测试时间不匹配'}));
      }
      return ok({operation_id:requestId,status:'pending',message:'关联表等待同步',steps:[
        {label:'事件',status:'completed'},{label:'维修项目',status:'pending'}]});
    }
    if(requestId&&url.pathname===api+'/operations/'+requestId+'/retry'){
      continued++;saved=true;
      return ok({operation_id:requestId,status:'completed',message:'已同步',steps:[]});
    }
    return ok({});
  });
}};
const port=Number(process.env.TIMELINE_PREVIEW_PORT||14879);
const server=await preview({root,configFile:false,plugins:[fixture],build:{outDir:process.env.TIMELINE_BUILD_DIR||'dist'},
  preview:{host:'127.0.0.1',port,strictPort:true},logLevel:'error'});
const url='http://127.0.0.1:'+port+'/assets/workspace-v2/index.html?__page=%2Fnotice-timeline&scope=A';
console.log(url);
if(process.argv.includes('--serve')){
  process.once('SIGINT',()=>server.httpServer.close(()=>process.exit()));
}else{
  const browser=await chromium.launch();
  try{
    const output=process.env.TIMELINE_SCREENSHOTS||'';
    if(output)await mkdir(output,{recursive:true});
    const desktop=await browser.newPage({viewport:{width:1440,height:960}});
    await desktop.goto(url);
    const a=desktop.getByRole('button',{name:/A楼空调恢复/});
    await a.waitFor();
    assert.equal(await desktop.getByRole('button',{name:/B楼空调恢复/}).count(),0);
    const refreshingWarning=desktop.getByText('维修项目同步待更新，当前显示上次同步结果。',{exact:true});
    await refreshingWarning.waitFor();
    if(output)await desktop.screenshot({path:path.join(output,'desktop.png'),animations:'disabled'});
    const clickStarted=performance.now();
    await a.click();
    const previewFields=desktop.getByRole('region',{name:'已同步的时间字段'});
    await previewFields.getByText('检修完成时间',{exact:true}).waitFor();
    await previewFields.getByText('2026-12-01 11:00',{exact:true}).waitFor();
    const photos=desktop.getByRole('button',{name:/查看照片与附件/});
    await photos.waitFor();
    const firstDetailsMs=Math.round(performance.now()-clickStarted);
    assert(firstDetailsMs<1000,'snapshot detail exceeded 1s: '+firstDetailsMs+'ms');
    assert.equal(await desktop.locator('input[type=datetime-local]').count(),0,'preview does not allow editing');
    await desktop.getByText('飞书开始',{exact:true}).waitFor();
    await photos.click();
    await desktop.getByRole('img',{name:'测试照片.png'}).waitFor();
    await desktop.waitForFunction(()=>[...document.images].some(img=>img.alt==='测试照片.png'&&img.naturalWidth>0));
    await refreshingWarning.waitFor({state:'hidden'});
    assert.equal(liveReads,0,'viewing saved detail and attachments requires no live detail request');
    await desktop.getByRole('button',{name:'核对最新记录',exact:true}).click();
    await desktop.locator('input[type=datetime-local]').fill('2026-12-01T13:00');
    await desktop.getByRole('button',{name:'核对修改'}).click();
    await desktop.getByText(/联动 维修项目/).waitFor();
    await desktop.getByLabel('更正原因').fill('隔离回归');
    await desktop.reload();
    await a.click();
    await desktop.locator('input[type=datetime-local]').waitFor();
    assert.equal(await desktop.locator('input[type=datetime-local]').inputValue(),'2026-12-01T13:00');
    await desktop.getByRole('button',{name:'核对修改'}).click();
    assert.equal(await desktop.getByLabel('更正原因').inputValue(),'隔离回归');
    await desktop.getByRole('button',{name:'确认同步'}).click();
    await desktop.getByRole('button',{name:'继续原操作'}).waitFor();
    detailUnavailable=true;
    await desktop.reload();
    await a.click();
    await desktop.getByRole('button',{name:'重新读取详情'}).waitFor();
    await desktop.getByRole('button',{name:'继续原操作'}).click();
    await desktop.getByText('已同步并回读核对。').waitFor();
    assert.equal(await desktop.getByText('正在读取详情…').isVisible(),true);
    assert.equal(submitted,1);
    assert.equal(continued,1);
    await desktop.keyboard.press('Escape');
    detailUnavailable=false;
    const reopenStarted=performance.now();
    await a.click();
    await photos.waitFor();
    const reopenedDetailsMs=Math.round(performance.now()-reopenStarted);
    assert(reopenedDetailsMs<1000,'reopened detail exceeded 1s: '+reopenedDetailsMs+'ms');
    await desktop.keyboard.press('Escape');
    await desktop.locator('.timeline-filters .n-base-selection').first().click();
    await desktop.getByText('B楼',{exact:true}).click();
    await desktop.getByRole('button',{name:'查询',exact:true}).click();
    await desktop.getByRole('button',{name:/B楼空调恢复/}).waitFor();
    assert.equal(await a.count(),0);
    const mobile=await browser.newPage({viewport:{width:390,height:844},isMobile:true,deviceScaleFactor:1,hasTouch:true});
    let releaseDetail;
    const waitForPreview = new Promise(resolve=>{releaseDetail=resolve;});
    await mobile.route(url=>url.pathname===api+'/detail'&&!url.searchParams.has('snapshot'),async route=>{
      await waitForPreview;
      await route.continue();
    });
    await mobile.goto(url);
    const mobileRow=mobile.getByRole('button',{name:/A楼空调恢复/});
    await mobileRow.waitFor();
    const mobileClick=performance.now();
    let mobileDetailsMs;
    try{
      await mobileRow.click();
      await mobile.getByRole('button',{name:'核对最新记录',exact:true}).waitFor();
      mobileDetailsMs=Math.round(performance.now()-mobileClick);
      assert(mobileDetailsMs<1000,'mobile snapshot detail exceeded 1s: '+mobileDetailsMs+'ms');
    }finally{releaseDetail();}
    await mobile.getByRole('button',{name:'核对最新记录',exact:true}).click();
    await mobile.locator('input[type=datetime-local]').waitFor();
    await mobile.getByText('2026-12-01 13:00（北京时间）',{exact:true}).waitFor();
    assert.equal(await mobile.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
    if(output)await mobile.screenshot({path:path.join(output,'mobile-detail.png'),animations:'disabled'});
    await mobile.keyboard.press('Escape');
    await mobile.getByLabel('名称或编号').fill('找不到');
    await mobile.getByRole('button',{name:'查询',exact:true}).click();
    await mobile.getByText('暂无符合条件的记录').waitFor();
    assert.equal(healthCalls,0,'opening or reloading the workspace must not perform a background health check');
    console.log({desktopOpenMs:firstDetailsMs,desktopReopenMs:reopenedDetailsMs,mobileOpenMs:mobileDetailsMs});
  }finally{
    await browser.close();
    server.httpServer.close();
  }
}
