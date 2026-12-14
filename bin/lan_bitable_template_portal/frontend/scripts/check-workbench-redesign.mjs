import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, mkdtemp, writeFile } from 'node:fs/promises';
import {tmpdir} from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { createServer, preview } from 'vite';
import { chromium } from 'playwright';

const root=fileURLToPath(new URL('..',import.meta.url));
// --current covers the two workbench columns and embedded case switch.
// The default suite runs the full workbench flow on the compiled Workspace.
const currentOnly=process.argv.includes('--current');
const drillsOnly=process.argv.includes('--drills-only');
const sealsOnly=process.argv.includes('--seals-only');
const agendaTonesOnly=process.argv.includes('--agenda-tones');
const responsivelyScript=process.env.WORKBENCH_RESPONSIVELY_SCRIPT;
const output=process.env.WORKBENCH_REDESIGN_OUTPUT||await mkdtemp(path.join(tmpdir(),'workbench-redesign-'));
let previewApi;
const sourceMode=process.argv.includes('--source');
const server=sourceMode?await createServer({root,configFile:path.join(root,'vite.workspace-v2.config.ts'),
  base:'/',cacheDir:path.join(output,'vite-cache'),logLevel:'error',server:{host:'127.0.0.1',port:0},
  optimizeDeps:{entries:[],include:['vue','naive-ui','lucide-vue-next','@tanstack/vue-virtual','gridstack']},
}):await preview({root,configFile:false,base:'/assets/workspace-v2/',build:{outDir:process.env.CLIPFLOW_WORKSPACE_BUILD_DIR||'dist/assets/workspace-v2'},logLevel:'error',preview:{host:'127.0.0.1',port:0},
  plugins:[{name:'workbench-fixture-api',configurePreviewServer({middlewares}){
    middlewares.use((request,response,next)=>{
      if(!previewApi||!request.url.startsWith('/api/'))return next();
      previewApi(request,response).catch(next);
    });
  }}]});
if(sourceMode)await server.listen();
const origin='http://127.0.0.1:'+server.httpServer.address().port;
const entry=origin+'/assets/workspace-v2/index.html';
let browser,page;
try {
  browser=await chromium.launch({headless:true});
  await mkdir(output,{recursive:true});
  page=await browser.newPage({serviceWorkers:'block',timezoneId:'Asia/Shanghai',viewport:{width:1440,height:1000},reducedMotion:'reduce'});
  // Keep event timestamps moving while the business date stays deterministic.
  await page.clock.install({time:new Date('2026-11-18T03:00:00Z')});
  page.setDefaultTimeout(10000);
  page.setDefaultNavigationTimeout(60000);
  const errors=[], requests=[], unexpected=[];
  page.on('pageerror',error=>errors.push(error.stack||error.message));
  let failure='', exempt=true, hold=false, release, checkMember='', practiceFinished=false;
  let scopeOptions=[], currentAccount={}, holdAgenda=false, releaseAgenda;
  let dailyDesk=false;
  let aggregateTrial=false, lateForecast=false, missingWeather=false;
  let pausedReads;
  let repairTrial=false, historyClosed=false;
  let eventDelayed=false, riskDenied=false, eventRetryFailures=0;
  let maintenanceRevision=1;
  let embeddedTest=false, inlineRead, drillState='pending';
  let waterTrial=false,waterSaved=false;
  const waterWrites=[];
  const notes=new Map();
  const waterRow=()=>({record_id:'water-home',statistic_date:'2026-11-18',meter:'工作台验收水表',
    frequency:'日',shift:'白',meter_value:waterSaved?1250:null,photo_count:1});
  const periodDates=['2026-11-18','2026-11-17','2026-11-10'];
  const selfPerson={id:'one',name:'隔离学练人员',scopes:['A'],active:true};
  function workbenchFixture(url,scope){
    if(currentAccount.open_id==='mop-period-fixture'){
      const buildings=scopeOptions.map(option=>option.value).filter(code=>/^(?:[A-EH]|110)$/.test(code));
      const floors=scope==='ALL'?buildings:scope==='CAMPUS'?[]:[scope];
      return {scope,source_snapshot_ready:true,records:[],ongoing:floors.map(code=>({
        work_type:'maintenance',active_item_id:'active-'+code,scope:code,building_codes:[code],status:'开始',
        title:code+' 维保通告 '+maintenanceRevision,start_time:'2026-11-18 08:00',end_time:'2026-11-18 18:00',
        planned_start_time:'2026-11-18 08:00',planned_end_time:'2026-11-18 18:00',
        mop_binding:{id:'old-binding'},mop_uploaded:false,
      }))};
    }
    if(currentAccount.open_id==='period-boundaries'&&url.searchParams.get('sections')==='records'){
      const plan=(id,day,progress,extra={})=>({record_id:id,work_type:'maintenance',building_codes:[scope],
        title:scope+'楼-'+id,source_progress:progress,planned_start_time:day+' 08:00',planned_end_time:day+' 17:00',...extra});
      const records=url.searchParams.get('month')!=='11月'?[]:[
        plan('本日完结','2026-11-18','已完成'),plan('本日待办','2026-11-18','未开始'),
        plan('仅有结束时间','2026-11-18','',{work_summary:{ended_at:'2026-11-18 09:45'}}),
        plan('无效结束时间','2026-11-18','',{work_summary:{ended_at:'未取得'}}),
        plan('已撤回时间','2026-11-18','已撤回',{work_summary:{ended_at:'2026-11-18 08:30'}}),
        plan('已取消','2026-11-18','已完成',{status:'已取消'}),plan('仅读取状态','2026-11-18','未读'),
        plan('本周计划','2026-11-22','未开始'),plan('本月计划','2026-11-23','未开始'),
        ...Array.from({length:18},(_,i)=>plan('周期任务'+i,'2026-11-27','进行中',{work_summary:{started_at:'2026-11-16 08:00'}}))];
      return {scope,source_snapshot_ready:true,records,records_pagination:{total:records.length,total_pages:1}};
    }
    const planPage=Number(url.searchParams.get('records_page')||1);
    const type=url.searchParams.get('work_type');
    if(url.searchParams.get('sections')==='records'&&url.searchParams.get('records_page_size')==='0'){
      const row=(building,title,progress)=>({record_id:'plan-'+building+progress,work_type:'maintenance',title,building_codes:[building],
        source_progress:progress,owner_level:'L4',specialty:'电气',planned_start_time:'2026-11-18 08:00',planned_end_time:'2026-11-19 18:00'});
      const records=url.searchParams.get('month')==='11月'?
        [row('A','隔离明日截止维保','未开始'),row('B','B楼待开始维保','未开始'),row('A','隔离已完成计划','已完成')]:[];
      if(aggregateTrial&&url.searchParams.get('month')==='11月')
        records.push({...row('A','次日才开始的通告','未开始'),record_id:'future-plan',planned_start_time:'2026-11-19 08:00'});
      if(currentAccount.open_id==='period-review'&&url.searchParams.get('month')==='11月')
        records.push(
          {...row('A','隔离逾期维保','未开始'),record_id:'plan-overdue',planned_start_time:'2026-11-12 09:00',planned_end_time:'2026-11-13 18:00'},
          {...row('A','跨月未发检修','进行中'),record_id:'repair-unsent',work_type:'repair',planned_start_time:'2026-10-12 09:00',planned_end_time:'2026-10-13 18:00'},
          {...row('A','逾期进行中检修','进行中'),record_id:'repair-late',work_type:'repair',planned_start_time:'2026-10-12 09:00',planned_end_time:'2026-10-13 18:00',repair_notice_linked:true},
          {...row('A','已发检修通告','未开始'),record_id:'repair-sent',work_type:'repair',planned_end_time:'',repair_notice_linked:true});
      return {scope,source_snapshot_ready:true,records:records.filter(row=>scope==='ALL'||row.building_codes.includes(scope))};
    }
    if(aggregateTrial && url.searchParams.get('sections')==='ongoing'){
      const ongoing=[
        {active_item_id:'today-a',title:'A楼今日进行中',start_time:'2026-11-18 08:00',building_codes:['A']},
        {active_item_id:'late-b',title:'B楼前期仍未结束',start_time:'2026-10-29 08:00',end_time:'2026-10-29 09:00',building_codes:['B']},
        {active_item_id:'two-floors',title:'跨楼进行中',start_time:'2026-11-18 08:00',building_codes:['A','B']},
        {active_item_id:'closed',title:'已结束的旧通告',start_time:'2026-11-18 07:00',building_codes:['A'],status:'结束'},
      ].filter(row=>scope==='ALL'||(scope==='CAMPUS'?row.building_codes.length>1:row.building_codes.includes(scope)));
      return {ongoing:ongoing.map(row=>({work_type:'maintenance',status:'开始',...row})),source_snapshot_ready:false};
    }
    if(type!=='all'){
      const title=({change:'变更',repair:'检修',power:'上下电'})[type];
      return {ongoing:[{work_type:type,active_item_id:scope+type,scope,title:scope+'楼隔离'+title,status:'开始',start_time:'2026-11-18 09:30'}],records:[],
        ongoing_pagination:{total_pages:1},records_pagination:{total_pages:1}};
    }
    if(currentAccount.category==='manager'&&!currentAccount.level&&!dailyDesk){
      return {ongoing:Object.entries({change:'变更',repair:'检修',power:'上下电',maintenance:'维保'}).map(([work_type,title])=>({
        work_type,active_item_id:scope+work_type,scope,title:scope+'楼隔离'+title,status:'开始',
      })),ongoing_pagination:{total_pages:1}};
    }
    if(dailyDesk){
      const plan=(id,title,work_type,plan_time,owner_level,created_by_open_id)=>({
        record_id:scope+'-'+id,source_record_id:scope+'-'+id,scope,title,work_type,source_progress:'未开始',
        active_item_id:scope+'-active-'+id,status:'开始',specialty:work_type==='change'?'暖通':'电气',
        start_time:plan_time,planned_start_time:plan_time,
        planned_end_time:plan_time.slice(0,10)+' 17:30',
        owner_level,created_by_open_id,
      });
      return {ongoing_pagination:{total_pages:1},ongoing:[
        ...(agendaTonesOnly?[{...plan('today-due','隔离今日截止维保','maintenance','2026-11-18 00:12','L2','test-person'),
          planned_end_time:'2026-11-18 15:45'}]:[]),
        plan('adjust','隔离设备调整','adjust','2026-11-18 15:30','L4','basic-desk'),
        plan('power','UPS 支路上电确认','power','2026-11-18 15:30','L4','basic-desk'),
        plan('change','冷冻水系统运行参数调整','change','2026-11-18 10:00','L4','basic-desk'),
        plan('maintenance','配电柜保护定值复核','maintenance','2026-11-20 09:30','L2','other-person'),
        {...plan('closed','已结束的通告','maintenance','2026-11-20 11:00','L2','other-person'),status:'结束'},
      ],source_snapshot_ready:false};
    }
    const plan=(id,title,source_progress)=>({record_id:id,source_record_id:id,title,work_type:'maintenance',source_progress});
    return {ongoing:[{...plan('linked','计划和进行中同一条','未开始'),active_item_id:'active-1',status:'开始'}],ongoing_pagination:{total_pages:1},
      records:planPage===1?[plan('linked','计划和进行中同一条','未开始'),plan('first','本月计划通告','未开始'),plan('completed','已结束的计划','已结束')]:[plan('second','下一页计划通告','未开始')],
      records_pagination:{total_pages:2}};
  }
  const mockRoute=async route=>{
    const req=route.request(),url=new URL(req.url()),scope=url.searchParams.get('scope');
    if(url.origin!==origin)return route.abort();

    if(sourceMode && url.pathname==='/assets/workspace-v2/index.html')return route.fulfill({contentType:'text/html',body:'<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><div id="app"></div><script type="module">import {mountWorkspace} from "/src/workspace-v2/main.ts";mountWorkspace()</script>'});
    if(!url.pathname.startsWith('/api/')){
      assert.equal(req.method(),'GET','static preview only serves read requests');
      return route.continue();
    }
    requests.push([req.method(),url.pathname,scope,url.searchParams]);
    const ok=data=>route.fulfill({json:{ok:true,data}});
    if(url.pathname==='/api/workbench/item-note/previews')return ok({notes:req.postDataJSON().flatMap((item,index)=>{
      const text=notes.get(item.key)?.text;
      return text?[{index,text}]:[];
    })});
    if(url.pathname==='/api/workbench/item-note'){
      const key=url.searchParams.get('key');
      const saved=notes.get(key)||{text:'',revision:0,can_edit:true,updated_at:'',updated_by:''};
      if(req.method()==='GET')return ok(saved);
      assert.equal(req.method(),'PUT');
      const update=req.postDataJSON();
      if(saved.revision!==update.revision)return route.fulfill({status:409,json:{ok:false,error:'备注已被修改'}});
      const value={...saved,text:update.text,revision:update.revision+1,updated_at:'2026-11-18T03:00:00Z',updated_by:'隔离账号'};
      notes.set(key,value);
      return ok(value);
    }
    if(url.pathname==='/api/usage/events'&&req.method()==='POST')return ok({});
    if(waterTrial&&url.pathname==='/api/capacity/water/records/water-home'&&req.method()==='PATCH'){
      waterWrites.push(req.postDataJSON());
      if(waterWrites.length===1)return route.fulfill({status:400,json:{ok:false,error:'隔离保存失败'}});
      waterSaved=true;
      return ok({record_id:'water-home',warnings:[]});
    }
    if(req.method()!=='GET') {unexpected.push(req.method()+' '+url.pathname);return route.abort();}
    if(url.pathname==='/api/auth/status')return ok({logged_in:true,user:currentAccount,scope_options:scopeOptions,default_scope:currentAccount.home_scope});
    if(url.pathname==='/api/health')return route.fulfill({json:{ok:true,service:'clipflow_backend',instance_id:'workbench-fixture'}});
    const paused=inlineRead;
    if(paused?.matches(url)){paused.started(url);await paused.until;}
    if(url.pathname==='/api/assistant/icon-weather')return ok({
      available:true,date:'2026-11-18',temperature:16,humidity:62,description:'多云',
      hourly:Array.from({length:12},(_,i)=>({
        time:new Date(Date.parse('2026-11-18T'+(lateForecast?'22':'11')+':00:00+08:00')+i*3600000).toISOString(),
        temp:lateForecast?15-i:15+i,
      })).filter((_,i)=>!missingWeather||i!==4),
      forecast:[{date:'2026-11-18',minimum:9,maximum:19,description:'多云'},
        {date:'2026-11-19',minimum:10,maximum:18,description:'小雨'}],
    });
    if(url.pathname==='/api/personal-calendar'){
      if(holdAgenda&&url.searchParams.get('view')!=='roster')await new Promise(resolve=>releaseAgenda=resolve);
      if(currentAccount.open_id==='mop-period-fixture')return ok({month:url.searchParams.get('month'),unavailable:[],seal_status:'ready',seal_windows:[],
        days:{'2026-11-18':{staff:[],items:[{kind:'维保单',title:'旧维保单验收项',start:'2026-11-18 08:00'},
          {kind:'巡检',title:scope+' 日程核对项',start:'2026-11-18 08:05'}]}}});
      const allowed=building=>scope==='ALL'||scope===building;
      const staff=(building,name,detail={})=>({scope:building,people:[{name,...detail}]});
      const current=[staff('A','验收值班员',{open_id:'ou_fixtureA1',group:'A班',position:'值班员'}),staff('A','白班第二人'),
        staff('A','隔离长白实习生',{open_id:'ou_fixtureIntern',group:'A班',position:'运维实习生',duty_kind:'长白'}),staff('B','B楼当班人员'),
        ...(currentOnly?[staff('D','D楼当班领班'),staff('D','D楼当班成员')]:[])].filter(row=>allowed(row.scope));
      const incoming=[staff('A','夜班验收人'),staff('B','B楼当晚值班员'),
        ...(currentOnly?[staff('D','D楼夜班领班'),staff('D','D楼夜班成员')]:[])].filter(row=>allowed(row.scope));
      const sealing={kind:'封网',title:'隔离封网安排',start:'2026-11-18T10:00:00+08:00',end:'2026-11-19T13:00:00+08:00',scopes:['A']};
      const sealWindows=dailyDesk&&allowed('A')?[sealing]:[];
      const crossesMidnight={...sealing,title:'隔离跨夜封网',start:'2026-11-18T23:59:58+08:00',end:'2026-11-19T00:00:05+08:00'};
      const endedWindow={...sealing,title:'已结束隔离封网',end:'2026-11-18T23:59:51+08:00'};
      const nextWindow={...sealing,title:'未开始隔离封网',start:'2026-11-18T23:59:59+08:00',end:'2026-11-19T01:00:00+08:00'};
      const sealConflicts=[endedWindow,crossesMidnight].map(window=>({...window,conflict:true,text:'与封网 '+window.title+' 冲突'}));
      if(sealsOnly&&allowed('A'))sealWindows.splice(0,sealWindows.length,endedWindow,crossesMidnight,nextWindow);
      if(currentAccount.open_id==='period-boundaries'&&allowed('A'))sealWindows.push(
        {...sealing,title:'已结束封网',start:'2026-11-17 23:00',end:'2026-11-18 11:00'},
        {...sealing,title:'下午封网',start:'2026-11-18 14:00',end:'2026-11-18 18:00'},
        {...sealing,title:'恰在零点结束',start:'2026-11-17 20:00',end:'2026-11-18 00:00'},
        {...sealing,title:'他楼封网',scopes:['B']});
      return ok({
      month:url.searchParams.get('month'),unavailable:scope==='B'?['封网']:[],
      seal_status:scope==='B'?'unconfigured':'ready',seal_windows:sealWindows,
      handover:dailyDesk?{current:{date:'2026-11-18',shift:'白',verified:true,staff:current},
        incoming:{date:'2026-11-18',shift:'夜',verified:true,staff:incoming}}:undefined,
      roster_dates:dailyDesk&&url.searchParams.get('month')==='2026-11'?['2026-11-18']:[],
      days:dailyDesk&&url.searchParams.get('month')==='2026-11'?{'2026-11-18':{
        items:scope==='A'?[...(sealsOnly?[endedWindow,crossesMidnight,nextWindow,{
          kind:'冲突',title:'隔离封网关联变更',scopes:['A'],start:'2026-11-18T09:15:00+08:00',
          notes:sealConflicts.map(note=>note.text),seal_notes:sealConflicts,
        }]:[sealing]),
          ...(currentAccount.open_id==='period-boundaries'||agendaTonesOnly?[
            {kind:'事件',source:'智航',title:'隔离事件处置',start:'2026-11-18T00:10:00+08:00'},
            {kind:'巡检',source:'智航',title:'隔离例行巡检',start:'2026-11-18T00:15:00+08:00'}]:[]),
          ...(agendaTonesOnly?[{kind:'事件',title:'隔离已完成事件',start:'2026-11-18T00:01:00+08:00',finished:true},
            {kind:'截止',title:'隔离单独截止',start:'2026-11-18T16:00:00+08:00'}]:[]),
          {kind:'风险排查',source:'智航',title:'隔离智航风险',start:'2026-11-18T09:30:00+08:00'},
          {kind:'风险排查',source:'智航',title:'隔离智航已完成排查',start:'2026-11-18T09:30:00+08:00',notes:['已完成']},
          {kind:'变更',source:'智航',title:'隔离智航已结束变更',start:'2026-11-18T09:30:00+08:00',notes:['已结束']},
          ...Array.from({length:18},(_,i)=>({kind:'变更',title:'隔离晚间事项 '+(i+1),start:'2026-11-18T19:00:00+08:00'}))]:[],
        staff:scope==='A'||scope==='ALL'?[
          {scope:'A',shift:'白班',names:['验收值班员']},
          {scope:'A',shift:'白',names:['验收值班员','白班第二人']},
          {scope:'A',shift:'night',names:['夜班验收人']},
          {scope:'A',shift:'长白',names:['长白验收人']},
          ...(scope==='ALL'?[{scope:'B',shift:'夜班',names:['B楼当晚值班员']}]:[]),
        ]:[{scope:'B',shift:'夜班',names:['B楼当晚值班员']}],
      },'2026-11-19':{items:sealsOnly&&scope==='A'?[crossesMidnight,nextWindow]:agendaTonesOnly&&scope==='A'?
        [{kind:'截止',title:'隔离次日截止',start:'2026-11-19T08:00:00+08:00'}]:[],staff:[{scope:'A',shift:'白班',names:['明日值班员']}]} }:{},
    });}
    if(url.pathname==='/api/personal-calendar/weather')return ok({
      warning_ready:true,
      alerts:[{id:'yellow',title:'大风预警',guard_level:'三级'}],guard_level:'三级',guard_actions:['关注临时设施'],
    });
    if(url.pathname==='/api/change-confirmations')return ok({can_confirm:true,items:[
      {state:'awaiting_confirmation',target_record_id:'ali-1',title:'本日变更截图待确认',building:'B楼'},
      {state:'confirmed',target_record_id:'ali-2',title:'已确认变更',building:'A楼'},
    ]});
    if(url.pathname==='/api/daily-inspection/status')return ok({
      viewer_on_duty:checkMember===currentAccount.open_id,
      view_scope:url.searchParams.get('view_scope'),duty:{scope:'D',date:'2026-11-18',shift:'白'},
      next_round:2,round_limit:2,opens_at:Date.parse('2026-11-18T16:00:00+08:00'),
    });
    if(url.pathname.startsWith('/api/workspace-layouts/'))return currentAccount.open_id==='mop-period-fixture'
      ?ok({revision:1,value:{version:1,widgets:[{kind:'shortcuts',links:['engineer_mop','notices']},{kind:'tasks',taskKinds:['engineer_mop','notices']}]}})
      :ok({revision:0,value:null});
    if(url.pathname==='/api/events/monthly'){
      if(eventDelayed)return ok({scope,month:'2026-11',snapshot_exists:false,records:[]});
      if(eventRetryFailures>0){eventRetryFailures--;return route.fulfill({status:503,json:{ok:false,error:'隔离临时读取失败'}});}
      const month=url.searchParams.get('month');
      if(url.searchParams.get('date_field')==='occurrence_time'){
        const dates=scope==='B'?[periodDates[0],...periodDates]:periodDates;
        return ok({scope,month,snapshot_exists:true,records:dates.filter(date=>date.startsWith(month)).map((date,i)=>({
          record_id:scope+'-period-'+i,title:scope+'楼周期事件',occurrence_time:date+' 10:00',status:i?'已恢复':'处理中',level:i?'I3':'I2',
        }))});
      }
      if(hold&&scope==='A'&&!url.searchParams.has('date_field'))await new Promise(resolve=>release=resolve);
      if(pausedReads&&scope==='A')await new Promise(resolve=>pausedReads.push(resolve));
      if(failure&&scope==='B'&&!url.searchParams.has('date_field'))return route.fulfill({status:Number(failure),json:{ok:false,error:'fixture'}});
      return ok({scope,month,snapshot_exists:true,records:[
        {id:'event-'+scope,title:scope+'楼隔离事件',specialty:'电气',status:'处理中'},
        ...(dailyDesk?[{id:'hvac-'+scope,title:scope+'楼暖通事件',specialty:'暖通',status:'处理中'}]:[])]});
    }
    if(url.pathname==='/api/history-summary'){
      assert.ok(['maintenance','change','repair','all'].includes(url.searchParams.get('work_type')));
      const month=url.searchParams.get('month'),isB=scope==='B';
      return ok({scope,month,days:periodDates.filter(date=>date.startsWith(month)).map((date,i)=>({
        date,stats:{started:(isB?2:1)+i,updated:0,ended:1},
      }))});
    }
    if(url.pathname==='/api/workbench')return ok(workbenchFixture(url,scope));
    if(url.pathname==='/api/workbench/desk'){
      const section=url.searchParams.get('sections');
      assert(['records','ongoing'].includes(section));
      const scopes=url.searchParams.get('scopes').split(',');
      assert(scopes.every(building=>building==='CAMPUS'||scopeOptions.some(option=>option.value===building)));
      const partitions=Object.fromEntries(scopes.map(building=>{
        const query=new URL(url);
        query.searchParams.set('scope',building);
        query.searchParams.set('work_type','all');
        query.searchParams.set(section+'_page_size','0');
        const data=workbenchFixture(query,building);
        const rows=data[section];
        return [building,{scope:building,status:200,[section]:rows,total:rows.length,source_snapshot_ready:data.source_snapshot_ready!==false}];
      }));
      return ok({partitions});
    }
    if(url.pathname==='/api/repair-management/status'){
      const records=[{record_id:'repair-'+scope,title:scope+'楼隔离维修',building:scope,workflow:'维修中',specialty:'电气',repair_start_time:'2026-10-26 09:29'}];
      if(repairTrial&&scope==='A'){
        assert.equal(url.searchParams.get('period'),'all');
        assert.equal(url.searchParams.get('state'),'all');
        for(let i=1;i<=21;i++)records.push({record_id:'new-'+i,title:'今日测试维修'+i,building:'A',state:'in_progress',
          repair_start_time:String(Date.parse('2026-11-18T09:30:00+08:00')),workflow:'维修中',specialty:'电气'});
        records.push({record_id:'old-repair',title:'跨月待跟进项目',building:'A',state:historyClosed?'completed':'in_progress',
          repair_start_time:'2026-10-26 09:29',latest_followup_time:'2026-11-18 12:20',workflow:'维修完成待回访',specialty:'电气'});
      }
      return ok({total:records.length,records});
    }
    if(url.pathname.startsWith('/api/repair-management/records/')){
      const record_id=url.pathname.split('/').at(-1);
      const title=record_id==='old-repair'?'跨月待跟进项目':scope+'楼隔离维修';
      return ok({record:{record_id,title,building:scope,workflow:'维修中',fields:{'维修名称':title}},fields:[]});
    }
    if(url.pathname==='/api/critical-guard/tasks')return ok({tasks:scope==='A'
      ? [{task_id:'guard-live',title:'本楼重保任务',complete:false,status:'published'},{task_id:'guard-done',title:'已完成重保',complete:true,status:'published'}] : []});
    if(url.pathname==='/api/risk-inspections'){
      if(pausedReads&&scope==='A')await new Promise(resolve=>pausedReads.push(resolve));
      return riskDenied || scope==='CAMPUS'
        ? route.fulfill({status:403,json:{ok:false,error:'隔离权限校验'}})
        : ok({total:1,page:1,is_manager:true,items:[{id:'risk-1',name:'隔离专项排查',total:2,approved:1,submitted:1,status:'active'}]});
    }
    if(url.pathname==='/api/risk-inspections/risk-1')return ok({id:'risk-1',name:'隔离专项排查',fields:[],people:[]});
    if(url.pathname==='/api/cabinet-power/batches')return ok({total:2,items:[{batch_id:'cab-live',title:'机柜待确认',is_todo:true},{batch_id:'cab-done',title:'机柜已确认',is_todo:false}]});
    if(url.pathname==='/api/capacity/water/records')return ok({total:waterTrial?1:0,records:waterTrial?[waterRow()]:[],snapshot:{exists:true}});
    if(url.pathname==='/api/capacity/water/bootstrap')return ok({
      scope:'A',options:{meters:['工作台验收水表'],frequencies:['日'],shifts:['白']},
      snapshot:{exists:true},permissions:{can_create:false},
    });
    if(url.pathname==='/api/capacity/water/records/water-home')return ok({...waterRow(),version:'isolated-version',
      photos:[{image_id:'photo-home',name:'验收附件.png'}],edit_policy:{can_edit:true,remaining_edits:2},
    });
    if(url.pathname.startsWith('/api/capacity/water/images/'))return route.fulfill({status:404,body:''});
    if(url.pathname==='/api/drills/workbench')return drillState==='failed'
      ? route.fulfill({status:503,json:{ok:false,error:'隔离演练读取失败'}})
      : ok({scope,date:'2026-11-18',month:drillState==='prior'?'2026-10':'2026-11',shift:'白',
      valid_until:'2026-11-18T18:00:00+08:00',partial:false,
      items:['completed','missing'].includes(drillState)?[]:[{id:'zhihang-plan-1',title:'待完成演练甲',groups:['A班'],
        start:'2026-11-18T11:00:00+08:00',deadline:'2026-11-18T17:30:00+08:00',specialty:'电气'}],
    });
    if(url.pathname==='/api/drills/bootstrap')return ok({scope,items:[],people:[]});
    if(url.pathname==='/api/drills')return ok({scope,items:[]});
    if(url.pathname==='/api/engineer/mop/bootstrap')return ok({notices:[{notice_key:'old-mop',title:'旧维保单验收项',status:'开始'}]});
    if(url.pathname==='/api/workbench-events')return ok({items:[{event_id:'event-active',state:'active',metadata:{summary:'进行中事件通告甲'}},{event_id:'event-ended',state:'ended'}]});
    if(url.pathname==='/api/learning/issues/workbench-questions')return ok({total:0,items:[]});
    if(url.pathname==='/api/learning/workbench-summary')return ok({scopes:scope==='ALL'?['A','B']:[scope],
      summary:{已完成:4,待答:2,答题中:1,逾期:0,待核对:0,未到时:0}});
    if(url.pathname==='/api/auth/permission-requests/admin')return ok({items:[{request_id:'perm-1',name:'权限待审核人',status:'pending'}]});
    if(url.pathname==='/api/tool-self-check/workspace/history'&&currentAccount.open_id==='mop-period-fixture')
      return ok({sessions:[],due_inspections:url.searchParams.get('kind')==='external'?[
        {id:'due-today',name:'今日送检',scope:'D',due:'2026-11-18'}, {id:'due-week',name:'本周送检',scope:'D',due:'2026-11-20'},
        {id:'due-month',name:'本月送检',scope:'D',due:'2026-11-27'},
      ]:[]});
    if(url.pathname==='/api/tool-self-check/workspace/history')return ok({due_inspections:[],sessions:[{id:'tool-session',kind:'self',history_items:[
      {id:'asset-A',asset_name:'工具待审核',scope:'A',order_status:'review_pending'},
      {id:'asset-B',asset_name:'工具已归档',scope:'A',order_status:'submitted',archive_status:'archived'}]}]});
    if(url.pathname==='/api/pre-shift-checks'){
      const item={id:'check-1',text:'隔离检查项目'},server_time='2026-11-18T10:00:00+08:00';
      return ok({scope,scopes:['A'],can_manage:false,roster_ready:!!checkMember,server_time,
        viewer_on_roster:checkMember===currentAccount.open_id,viewer_active_shift:checkMember===currentAccount.open_id?'白':'',
        definition:{items:checkMember?[{...item,frequency:{kind:'shift'}}]:[],version:1},
        tasks:checkMember?[{id:'check',scope,shift:'白',day:'2026-11-18',definition_version:1,
          due:Date.parse(server_time)/1000,deadline:Date.parse('2026-11-18T18:00:00+08:00')/1000,
          items:[item],people:[{open_id:checkMember,name:'隔离值班人员'}],duty_names:['隔离值班人员'],can_submit:true,can_upload_handover:false,submitted:''}]:[]});
    }
    if(url.pathname==='/api/learning/bootstrap')return ok({self_scope:'A',self_person:selfPerson,can_answer:true,today:periodDates[0],...(exempt?{daily_exemption:{status:'exempt',resume_date:'2026-12-17'}}:{})});
    if(url.pathname==='/api/learning/papers')return ok({total:3,page_size:20,items:[
      {person_id:'one',id:'required',mode:'daily',status:'pending',scope:'A',stats:{total:15,answered:0}},
      {person_id:'one',id:'practice',mode:'practice',status:practiceFinished?'completed':'pending',scope:'A',stats:{total:1,answered:Number(practiceFinished)}},
      {person_id:'one',id:'flagged',mode:'daily',daily_exempt:true,status:'pending',scope:'A',stats:{total:15,answered:0}},
    ]});
    if(url.pathname==='/api/learning/profile'){
      assert.equal(scope,'A');
      assert.equal(url.searchParams.get('person_id'),'one');
      const from=url.searchParams.get('from'),to=url.searchParams.get('to');
      assert.ok(periodDates[0]===to && ['2026-11-18','2026-11-16','2026-11-01'].includes(from));
      return ok({today_summary:{assigned:15,task_answered:4},summary:{assigned:from==='2026-11-16'?30:60,task_answered:from==='2026-11-16'?9:23}});
    }
    if(url.pathname==='/api/signatures/management/account')return ok({person:{is_self:true,building:'A楼',signature_status:'signed'}});
    if(url.pathname==='/api/daily-tasks')return ok({scope,date:url.searchParams.get('date'),stats:{total:5,completed:3,ongoing:1,attention:1}});
    if(!embeddedTest&&!paused?.matches(url))unexpected.push(url.pathname);
    return route.fulfill({status:404,json:{ok:false,error:'No fixture'}});
  };
  await page.route('**/*',mockRoute);
  const account=(id,category,modules=['event','repair_management','learning'])=>({open_id:id,name:id,category,modules,role:'building',home_scope:'A',enabled:true,
    ...(category==='engineer'?{specialties:['电气']}:{}),
  });
  const options=ids=>ids.map(value=>({value,label:value+'楼'}));
  const set=async(actor,ids,explicit=true)=>{
    currentAccount=actor;
    scopeOptions=options(ids);
    await page.goto(entry+(explicit?'?scope='+ids[0]:''));
    await page.locator('.wb-home').waitFor();
  };
  const full=['event','repair_management','learning','maintenance','change','repair','adjust','power','risk_inspection','critical_guard','cabinet','drills','engineer_mop','daily','water','accounts','signatures','pre_shift','daily_inspection','tool_management'];
  const todo=page.getByRole('region',{name:'待办办理',exact:true});
  const tiles=todo.locator('.wb-task-tile');
  const tile=key=>todo.locator('.wb-task-tile[data-group="'+key+'"]');
  const pop=page.getByRole('dialog',{name:'模块待办条目',exact:true});
  const task=name=>pop.getByRole('button',{name:'办理 '+name,exact:true});
  const drillTask=()=>task('待完成演练甲');
  async function verifyDrillDestination(scope){
    await page.waitForURL(url=>(url.searchParams.get('__page')||url.pathname)==='/drill-management');
    const params=new URL(page.url()).searchParams;
    assert.equal(params.get('scope'),scope);
    assert.equal(params.get('month'),'2026-11');
    await page.getByText(scope+'楼演练',{exact:true}).waitFor();
  }
  async function openQueue(){
    const summary=page.locator('.work-queue-drawer > summary').filter({hasText:'按模块办理'});
    await summary.waitFor();
    if(!await summary.evaluate(node=>node.parentElement.open))await summary.click();
    await todo.waitFor();
  }
  async function reveal(key){
    await openQueue();
    const control=tile(key);
    await control.waitFor();
    if(await control.getAttribute('aria-expanded')!=='true')await control.click();
    await pop.waitFor();
  }
  async function settleQueue(){
    await page.waitForFunction(()=>document.querySelector('.queue-panel')?.getAttribute('aria-busy')==='false');
  }
  async function absent(key,name){
    await settleQueue();
    if(!await tile(key).count())return;
    await reveal(key);
    assert.equal(await pop.getByText(name,{exact:true}).count(),0,name+' is not available in '+key);
  }
  const dialog=title=>page.getByRole('region',{name:'办理 '+title,exact:true});
  async function closeTask(title){
    const close=dialog(title).getByRole('button',{name:'关闭待办办理'});
    await close.click();
    try{await dialog(title).waitFor({state:'hidden',timeout:4000});}
    catch(error){console.error({title,errors,visible:await dialog(title).innerText(),panels:await page.getByRole('dialog').allTextContents()});throw error;}
    embeddedTest=false;
  }
  async function verifyCaseSwitch(viewport){
    embeddedTest=true;
    await reveal('notices:维保');
    const title=dailyDesk?'配电柜保护定值复核':'计划和进行中同一条';
    await pop.getByRole('button',{name:'更新／结束 '+title,exact:true}).click();
    const noticePanel=dialog(title);
    const switchTask=noticePanel.getByRole('button',{name:'切换待办',exact:true});
    const choices=noticePanel.getByRole('region',{name:'选择另一条待办'});
    const search=choices.getByRole('searchbox',{name:'搜索可切换待办'});
    const option=choices.getByRole('button',{name:/待完成演练甲/});
    await switchTask.click();
    await search.fill('待完成演练甲');
    await option.waitFor();
    assert.equal(await choices.getByRole('listitem').count(),1);
    const geometry=await choices.evaluate(list=>{
      const panel=list.closest('.case-panel');
      const editor=panel.querySelector('.case-body');
      const form=editor.getBoundingClientRect();
      const rect=list.getBoundingClientRect();
      const bounds=panel.getBoundingClientRect();
      const search=list.querySelector('input').getBoundingClientRect();
      const hit=document.elementFromPoint(search.x+search.width/2,search.y+search.height/2);
      return {position:getComputedStyle(list).position,editorInert:editor.inert,
        overlapsForm:rect.bottom>form.top&&rect.top<form.bottom,searchReachable:list.contains(hit),
        inside:rect.left>=0&&rect.right<=innerWidth&&rect.bottom<=Math.min(innerHeight,bounds.bottom)+1,
        width:Math.round(rect.width)};
    });
    assert.equal(geometry.position,'absolute');
    assert(geometry.editorInert&&geometry.overlapsForm&&geometry.searchReachable&&geometry.inside,JSON.stringify(geometry));
    await page.screenshot({path:path.join(output,'case-switch-'+viewport+'.png'),animations:'disabled'});
    await search.press('Escape');
    await choices.waitFor({state:'hidden'});
    await noticePanel.waitFor();
    await switchTask.click();
    await search.fill('待完成演练甲');
    await option.click();
    await verifyDrillDestination('D');
    await page.goBack();
    await page.getByRole('heading',{name:'个人工作台',exact:true}).waitFor();
    embeddedTest=false;
    assert.equal(new URL(page.url()).searchParams.get('__page')||'/','/');
    return geometry;
  }
  async function verifyColumnLayout(width){
    const grid=page.locator('.overview-first.working-grid');
    await grid.locator('.desk-overview').getByRole('heading',{name:'工作状态',exact:true}).waitFor();
    await grid.getByRole('complementary',{name:'我的日程'}).getByRole('button',{name:'排班详情'}).waitFor();
    await page.evaluate(()=>document.fonts.ready);
    const geometry=await grid.evaluate(element=>{
      const left=element.querySelector('.period-surface');
      const overview=element.querySelector('.desk-overview');
      const right=element.querySelector('.day-planner');
      const rect=node=>{const {top,right,bottom,left}=node.getBoundingClientRect();return {top,right,bottom,left};};
      const rail=getComputedStyle(right);
      return {overview:rect(overview),left:rect(left),right:rect(right),
        shortcuts:rect(element.querySelector('.desk-shortcuts')),roster:rect(right.querySelector('.roster-module')),
        rosterAction:rect(right.querySelector('.roster-head .roster-all')),
        divider:rail.borderInlineStartWidth,dividerStyle:rail.borderInlineStartStyle,railPadding:rail.paddingInlineStart,
        cardBorders:[...right.querySelectorAll('.rail-module')].map(node=>getComputedStyle(node).borderInlineStartWidth),
        pageOverflow:document.documentElement.scrollWidth-innerWidth};
    });
    assert(geometry.pageOverflow<=0,JSON.stringify(geometry));
    assert.deepEqual(geometry.cardBorders,['1px','1px','1px']);
    if(width>=980){
      assert(geometry.right.left>geometry.left.right&&Math.abs(geometry.right.top-geometry.left.top)<=1
        &&Math.abs(geometry.roster.bottom-geometry.left.bottom)<=1&&geometry.shortcuts.top>=geometry.roster.bottom,JSON.stringify(geometry));
      assert(geometry.rosterAction.top>=geometry.roster.top&&geometry.rosterAction.bottom<=geometry.roster.bottom,JSON.stringify(geometry));
    }else{
      assert.equal(geometry.divider,'0px');
      assert.equal(geometry.dividerStyle,'none');
      assert.equal(geometry.railPadding,'0px');
      assert(geometry.overview.bottom<=geometry.right.top,JSON.stringify(geometry));
      assert(Math.abs(geometry.overview.left-geometry.right.left)<=1&&Math.abs(geometry.overview.right-geometry.right.right)<=1,JSON.stringify(geometry));
    }
    await page.screenshot({path:path.join(output,'workbench-columns-'+width+'.png'),fullPage:true,animations:'disabled'});
    return geometry;
  }
  if(process.argv.includes('--mop-period')){
    const floors=['A','B','C','D','E','H','110'];
    const manager={...account('mop-period-fixture','manager',['engineer_mop','maintenance']),level:'L1',role:'admin',home_scope:'D'};
    const region=page.getByRole('region',{name:'工作状态',exact:true}),home=page.locator('.wb-home');
    const chip=region.locator('[data-category="notices:维保"]'),metric=region.locator('[data-metric=today]');
    const mopReads=()=>requests.filter(([,path])=>path.startsWith('/api/engineer/mop/')).length;
    const checked=[];
    for(const scope of [...floors,'ALL','CAMPUS']){
      const aggregate=['ALL','CAMPUS'].includes(scope);
      await set(manager,aggregate?[scope,...floors]:[scope]);
      const count=aggregate?floors.length:1;
      for(const period of ['今日','本周','本月']){
        await region.getByRole('button',{name:period,exact:true}).click();
        await chip.getByText(String(count),{exact:true}).waitFor();
        assert.match(await chip.innerText(),/维保通告/);
        assert.equal(Number(await metric.locator('strong').innerText()),count);
        assert.equal(Number(await region.locator('[data-metric=running] strong').innerText()),count);
        for(const view of ['卡片显示','表单显示']){
          await region.getByRole('button',{name:view,exact:true}).click();
          const rows=region.locator(view==='卡片显示'?'.period-grid .period-entry':'.desk-record-list .period-entry');
          await rows.first().waitFor();
          assert.equal(await rows.count(),count,scope+period+view);
          assert.equal(await home.locator('[data-category=engineer_mop],[data-group=engineer_mop]').count(),0);
          assert(!/维保单办理|待处理维保单|旧维保单验收项/.test(await home.innerText()));
        }
        checked.push({scope,period,count,views:2});
      }
      await openQueue();await settleQueue();
      assert.equal(await tile('notices:维保').getAttribute('data-count'),String(count));
      const agendaCell=home.locator('.day-cell[aria-pressed=true]');
      await page.waitForFunction(n=>document.querySelector('.day-cell[aria-pressed=true]')?.getAttribute('aria-label')?.includes(' '+n+' 项日程'),count+1);
      const picker=page.locator('.wb-shortcuts');
      assert.equal(await picker.getByRole('button',{name:/维保单/}).count(),0);
      assert.equal(mopReads(),0);
    }
    // Keep the ongoing notice across all periods. Each wider range adds a distinct due tool.
    await set({...manager,tool_management_enabled:true,modules:[...manager.modules,'tool_management']},['D','E']);
    await settleQueue();
    for(const [period,expected] of [['今日',['今日送检']],['本周',['今日送检','本周送检']],['本月',['今日送检','本周送检','本月送检']]]){
      await region.getByRole('button',{name:period,exact:true}).click();
      const titles=await region.locator('.desk-record .record-title').allTextContents();
      assert.deepEqual(titles.sort(),['D 维保通告 1',...expected].sort(),period+' · 截止期与进行中明细');
      assert.equal(Number(await metric.locator('strong').innerText()),titles.length);
      assert.equal(await region.locator('[data-metric=running] strong').innerText(),'1');
      assert.equal(await region.locator('[data-category=tool_external] b').innerText(),String(expected.length));
    }
    await set(manager,['D','E']);
    const scopePicker=page.getByLabel('工作台楼栋',{exact:true});
    await chip.getByText('1',{exact:true}).waitFor();
    await scopePicker.selectOption('E');
    await region.getByText('E 维保通告 1',{exact:true}).waitFor();
    holdAgenda=true;
    await scopePicker.selectOption('D');
    await page.waitForFunction(()=>document.querySelector('.day-cell[aria-pressed=true]')?.getAttribute('aria-label')?.includes(' 2 项日程'));
    assert(!(await home.innerText()).includes('旧维保单验收项'),'restored calendar excludes cached orders');
    holdAgenda=false;releaseAgenda?.();
    maintenanceRevision++;
    await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
    await region.getByText('D 维保通告 2',{exact:true}).waitFor();
    await reveal('notices:维保');
    const detail=page.waitForRequest(request=>new URL(request.url()).pathname==='/api/workbench/lite-detail');
    embeddedTest=true;await task('D 维保通告 2').click();
    const params=new URL((await detail).url()).searchParams;
    assert.equal(params.get('active_item_id'),'active-D');assert.equal(params.get('work_type'),'maintenance');
    assert.equal(mopReads(),0);assert.deepEqual(errors,[]);assert.deepEqual(unexpected,[]);
    await writeFile(path.join(output,'maintenance-notices.json'),JSON.stringify({checked,mopReads:mopReads(),opened:params.get('active_item_id')},null,2));
    console.log('PASS 9 个范围 × 3 个周期 × 2 种视图，维保通告计数、日程缓存、增量刷新、原记录入口和零维保单请求');
  }else if(drillsOnly){
    const drillReads=()=>requests.filter(([,url])=>url==='/api/drills/workbench').map(([, , ,params])=>params.get('scope'));
    for(const [level,category] of [['L3','supervisor'],['L2','engineer'],['L4','operator'],['L4','duty']]){
      await set({...account('drill-'+level+category,category,['drills']),level,home_scope:'D'},['D']);
      await reveal('drills');
      await drillTask().click();
      await verifyDrillDestination('D');
    }
    const duty={...account('drill-completion','duty',['drills','event']),level:'L4',home_scope:'D'};
    await set(duty,['D']);
    await reveal('drills');
    drillState='completed';
    await page.clock.setSystemTime(new Date('2026-11-18T03:03:00Z'));
    const checked=page.waitForResponse(response=>response.url().includes('/api/drills/workbench'));
    await page.clock.runFor(61000);
    await checked;
    await tile('drills').waitFor({state:'hidden'});
    const drillRetry=todo.locator('button[aria-label="重试待完成演练"]');
    const otherRetry=todo.locator('button[aria-label="重试处理中事件"]');
    assert.equal(await drillRetry.count(),0);
    eventDelayed=true;
    for(const state of ['missing','prior','failed']){
      drillState=state;
      await set({...duty,open_id:'drill-'+state},['D']);
      await openQueue();
      await settleQueue();
      assert.equal(await tile('drills').count(),0);
      assert.equal(await drillRetry.count(),Number(state==='failed'));
      assert.equal(await otherRetry.count(),1);
    }
    await todo.locator('.queue-health > summary').click();
    await todo.getByText('待完成演练 · 读取失败',{exact:true}).waitFor();
    drillState='pending';
    await drillRetry.click();
    await tile('drills').waitFor();
    await drillRetry.waitFor({state:'detached'});
    assert.equal(await otherRetry.count(),1);
    eventDelayed=false;
    const after=drillReads().length;
    drillState='pending';
    await set({...account('drill-park','manager',['drills']),level:'L1',role:'admin'},['ALL','D','E','H','110'],false);
    await reveal('drills');
    await drillTask().first().waitFor();
    await page.waitForFunction(()=>document.querySelectorAll('.tile-popover [data-wb-state]').length>=2);
    assert.deepEqual([...new Set(drillReads().slice(after))].sort(),['D','E']);
    const authorized=drillReads().length;
    await set({...account('drill-no-grant','duty',[]),level:'L4',home_scope:'D'},['D']);
    await openQueue();
    await settleQueue();
    assert.equal(await tile('drills').count(),0);
    assert.equal(drillReads().length,authorized);
    assert.ok(!requests.some(([method,url])=>url.startsWith('/api/drills')&&method!=='GET'));
    assert.deepEqual(unexpected,[]);
    assert.deepEqual(errors,[]);
    await writeFile(path.join(output,'workbench-drills.json'),JSON.stringify({
      drillReads:drillReads(),completedDisappears:true,missingAndPriorHidden:true,real503Retried:true,
      otherFailurePreserved:true,authorizedNavigation:true,unauthorizedSourceSkipped:true,errors,
    },null,2));
    console.log('隔离演练待办、授权跳转、完成与缺失隐藏、503、其他模块失败及楼栋过滤通过');
  }else if(process.argv.includes('--seal-note-previews')){
    dailyDesk=true;
    const key='notice:maintenance:active:A-active-maintenance';
    const longNote='已与现场确认，交接时请复核记录并补充照片。'.repeat(8);
    notes.set(key,{text:longNote,revision:0,can_edit:true});
    await set({...account('seal-notes','manager',['maintenance','event']),level:'L1'},['A','B']);
    const overview=page.getByRole('region',{name:'工作状态'});
    const note=overview.getByRole('button',{name:'查看备注 配电柜保护定值复核',exact:true});
    const seal=overview.locator('[data-category=seal]');
    const calendar=page.getByRole('complementary',{name:'我的日程'});
    const sealPanel=calendar.getByRole('region',{name:'当前封网',exact:true});
    await overview.getByRole('button',{name:'今日',exact:true}).click();
    await note.locator('.note-preview').waitFor();
    await sealPanel.getByText('隔离封网安排',{exact:true}).waitFor();
    await sealPanel.getByText('A楼',{exact:true}).waitFor();
    assert.match(await sealPanel.locator('.seal-range').innerText(),/10:00.+13:00/);
    assert.equal(await calendar.getByRole('region',{name:'所选日期日程'}).getByText('隔离封网安排',{exact:true}).count(),0);
    for(const width of [1440,820,390,320]){
      await page.setViewportSize({width,height:900});
      const fit=await overview.locator('.period-tools').evaluate(bar=>{
        const heading=bar.querySelector('h2'),period=bar.querySelector('.period-switch');
        return heading.scrollWidth<=heading.clientWidth+1
          && heading.getBoundingClientRect().right<=period.getBoundingClientRect().left
          && [...bar.querySelectorAll('button')].every(button=>button.scrollWidth<=button.clientWidth+1);
      });
      assert(fit,'work status title, totals and switches fit at '+width+'px');
      assert(await note.evaluate(button=>{
        const task=button.closest('.desk-record-row').querySelector('button.desk-record');
        return task.getBoundingClientRect().right<=button.getBoundingClientRect().left;
      }),'task and note buttons do not overlap at '+width+'px');
      assert(await note.locator('.note-preview').evaluate(el=>el.scrollWidth>el.clientWidth&&getComputedStyle(el).textOverflow==='ellipsis'));
      await note.scrollIntoViewIfNeeded();
      await page.screenshot({path:path.join(output,`notes-${width}.png`),animations:'disabled'});
      await seal.scrollIntoViewIfNeeded();
      const bounds=await sealPanel.boundingBox();
      assert(bounds.height<=112&&bounds.x+bounds.width<=width+1,JSON.stringify(bounds));
      await seal.click();
      assert(await sealPanel.evaluate(el=>document.activeElement===el));
      assert.equal((await sealPanel.boundingBox()).height,bounds.height);
      await page.screenshot({path:path.join(output,`seal-${width}.png`),animations:'disabled'});
    }
    await note.click();
    const editor=page.getByRole('textbox',{name:'共享办理备注'});
    await editor.waitFor();
    assert.equal(await editor.inputValue(),longNote);
    await editor.fill('保存后立即可见');
    await page.getByRole('button',{name:'保存备注',exact:true}).click();
    await note.getByText('保存后立即可见',{exact:true}).waitFor();
    await note.click();
    await editor.fill('');
    await page.getByRole('button',{name:'清空备注',exact:true}).click();
    const emptyNote=overview.getByRole('button',{name:'添加备注 配电柜保护定值复核',exact:true});
    await emptyNote.waitFor();
    assert.equal(await emptyNote.locator('.note-preview').count(),0);
    await emptyNote.click();
    assert.equal(await editor.inputValue(),'');
    await editor.fill('保存后立即可见');
    await page.getByRole('button',{name:'保存备注',exact:true}).click();
    await note.getByText('保存后立即可见',{exact:true}).waitFor();
    await page.getByLabel('工作台楼栋',{exact:true}).selectOption('B');
    await seal.waitFor({state:'detached'});
    await sealPanel.waitFor({state:'detached'});
    assert.equal(await note.locator('.note-preview').count(),0);
    assert.deepEqual(errors,[]);
    if(responsivelyScript){
      await page.getByLabel('工作台楼栋',{exact:true}).selectOption('A');
      previewApi=async(request,response)=>{
        if(request.method!=='GET'&&request.url!=='/api/workbench/item-note/previews')return response.writeHead(204).end();
        let payload='';for await(const chunk of request)payload+=chunk;
        return mockRoute({request:()=>({url:()=>origin+request.url,method:()=>request.method,postDataJSON:()=>JSON.parse(payload)}),
          fulfill:({status=200,json,body})=>response.writeHead(status,{'Content-Type':'application/json'}).end(json?JSON.stringify(json):body)});
      };
      const capture=await promisify(execFile)(process.execPath,[responsivelyScript,entry+'?scope=A',path.join(output,'responsively')],{timeout:55000});
      console.log(capture.stdout.trim());
    }
    console.log('封网直接显示、位置跳转、备注截断保存、楼栋隔离及四种视口通过');
  }else if(sealsOnly){
    dailyDesk=true;
    await page.clock.pauseAt(new Date('2026-11-18T15:59:54+00:00'));
    await set({...account('active-seals','manager',['maintenance','event']),level:'L1'},['A','B']);
    const region=page.getByRole('region',{name:'工作状态'});
    const calendar=page.getByRole('complementary',{name:'我的日程'});
    const agenda=calendar.getByRole('region',{name:'所选日期日程'});
    const sealPanel=page.getByRole('region',{name:'当前封网',exact:true});
    const chips=region.locator('[data-category=seal]');
    const day=calendar.getByRole('button',{name:/^2026-11-18，已载入/});
    const allAgenda=page.getByRole('dialog',{name:'当天全部日程'});
    await agenda.getByRole('button',{name:/^查看全部/}).click();
    assert(await allAgenda.locator('li').evaluateAll(rows=>{
      const firstFinished=rows.findIndex(row=>row.dataset.finished==='true');
      return firstFinished<0||rows.slice(firstFinished).every(row=>row.dataset.finished==='true');
    }));
    const change=allAgenda.locator('li').filter({hasText:'隔离封网关联变更'});
    await change.getByText('变更',{exact:true}).waitFor();
    await change.locator('summary').click();
    const dayBefore=await day.getAttribute('aria-label');
    assert.equal(await chips.count(),0);
    assert.equal(await sealPanel.count(),0);
    assert.equal(await allAgenda.getByText(/隔离跨夜封网|已结束隔离封网|未开始隔离封网/).count(),0);
    assert.equal(await agenda.getByText(/当日无封网|重试封网/).count(),0);

    await page.clock.runFor(3_999);
    assert.equal(await chips.count(),0);
    await page.clock.runFor(1);
    await chips.waitFor();
    assert.equal(await chips.getAttribute('data-alert'),'true');
    await allAgenda.getByText('隔离跨夜封网',{exact:true}).waitFor();
    await change.getByText('冲突',{exact:true}).waitFor();
    assert.equal(await change.getByText(/与封网 隔离跨夜封网 冲突/).count(),1);
    assert.equal(await change.getByText(/已结束隔离封网/).count(),0);
    assert.notEqual(await day.getAttribute('aria-label'),dayBefore);

    await page.keyboard.press('Escape');
    await page.clock.runFor(500);
    await allAgenda.waitFor({state:'hidden'});
    await sealPanel.getByText('隔离跨夜封网',{exact:true}).waitFor();
    await page.clock.runFor(1_500); // Midnight Beijing time.
    assert.equal(await sealPanel.getByText('隔离跨夜封网',{exact:true}).count(),1);
    assert.equal(await sealPanel.getByText('未开始隔离封网',{exact:true}).count(),1);
    await page.clock.runFor(4_999);
    assert.equal(await sealPanel.getByText('隔离跨夜封网',{exact:true}).count(),1);
    await page.clock.runFor(1); // Exact end, while the second window remains active.
    await sealPanel.getByText('隔离跨夜封网',{exact:true}).waitFor({state:'detached'});
    assert.equal(await sealPanel.getByText('未开始隔离封网',{exact:true}).count(),1);
    await calendar.getByRole('button',{name:/^2026-11-18，已载入/}).click();
    await agenda.getByRole('button',{name:/^查看全部/}).click();
    await change.getByText('变更',{exact:true}).waitFor();
    assert.equal(await allAgenda.getByText('隔离跨夜封网',{exact:true}).count(),0);
    await page.keyboard.press('Escape');
    await page.clock.runFor(500);
    await page.getByLabel('工作台楼栋',{exact:true}).selectOption('B');
    await chips.waitFor({state:'detached'});
    await sealPanel.waitFor({state:'detached'});
    assert.equal(await agenda.getByText(/隔离封网|隔离跨夜封网|当日无封网|重试封网/).count(),0);
    assert.deepEqual(unexpected,[]);
    assert.deepEqual(errors,[]);
    console.log('封网隐藏、秒级起止、跨午夜、日历计数、关联变更及楼栋过滤通过');
  }else if(agendaTonesOnly){
    dailyDesk=true;
    await set({...account('agenda-tones','manager',['maintenance','event']),level:'L1'},['A']);
    const agenda=page.getByRole('region',{name:'所选日期日程'});
    const titleStyle=el=>({weight:Number(getComputedStyle(el).fontWeight),color:getComputedStyle(el).color});
    const check=async(view,name,selector)=>{
      const row=view.locator('.wb-agenda-entry'+selector).filter({hasText:name});
      await row.getByText(name,{exact:true}).waitFor();
      return row.getByText(name,{exact:true}).evaluate(titleStyle);
    };
    const event=await check(agenda,'隔离事件处置','[data-tone=event]');
    const due=await check(agenda,'隔离今日截止维保','[data-due-today=true]');
    assert(event.weight>=700&&due.weight>=700&&event.color!==due.color);
    await agenda.locator('.wb-agenda-entry').filter({hasText:'隔离今日截止维保'}).getByText('今日截止',{exact:true}).waitFor();
    await page.getByRole('button',{name:/2026-11-18，已载入/}).hover();
    const hover=page.getByRole('region',{name:'2026-11-18 日程预览'});
    assert.deepEqual(await check(hover,'隔离事件处置','[data-tone=event]'),event);
    assert.deepEqual(await check(hover,'隔离今日截止维保','[data-due-today=true]'),due);
    const sealTone=await check(hover,'隔离封网安排','[data-tone=seal]');
    assert(sealTone.color!==event.color&&sealTone.color!==due.color);
    await page.mouse.move(0,0);
    await agenda.getByRole('button',{name:/查看全部/}).click();
    const all=page.getByRole('dialog',{name:'当天全部日程'});
    assert.deepEqual(await check(all,'隔离封网安排','[data-tone=seal]'),sealTone);
    assert.equal(await all.locator('[data-tone=seal] .agenda-range').evaluate(el=>getComputedStyle(el).color),sealTone.color);
    assert.deepEqual(await check(all,'隔离单独截止','[data-due-today=true]'),due);
    const routine=await check(all,'隔离例行巡检','[data-tone=routine]');
    assert(routine.weight<=500&&routine.color!==event.color);
    const finished=await check(all,'隔离已完成事件','[data-finished=true]');
    assert(finished.weight<=500&&finished.color!==event.color);
    assert.equal(await all.locator('.wb-agenda-entry').last().getAttribute('data-finished'),'true');
    await all.getByRole('button',{name:'卡片显示'}).click();
    assert.deepEqual(await check(all,'隔离事件处置','[data-tone=event]'),event);
    assert.deepEqual(await check(all,'隔离今日截止维保','[data-due-today=true]'),due);
    await page.screenshot({path:path.join(output,'agenda-tones-desktop.png')});
    await page.setViewportSize({width:390,height:844});
    assert(await all.evaluate(el=>el.getBoundingClientRect().right<=innerWidth+1));
    await page.screenshot({path:path.join(output,'agenda-tones-mobile.png')});
    await page.keyboard.press('Escape');
    await page.getByRole('button',{name:/2026-11-19，已载入/}).click();
    await agenda.getByText('隔离次日截止',{exact:true}).waitFor();
    assert.equal(await agenda.locator('[data-due-today=true]').count(),0);
    assert.deepEqual(errors,[]);
    console.log('日程截止、事件、封网及已完成样式在紧凑、悬浮、卡片和表单中通过');
    if(responsivelyScript){
      previewApi=async(request,response)=>{
        if(request.method!=='GET')return response.writeHead(204).end();
        return mockRoute({request:()=>({url:()=>origin+request.url,method:()=>request.method}),
          fulfill:({status=200,json,body})=>response.writeHead(status,{'Content-Type':'application/json'}).end(json?JSON.stringify(json):body)});
      };
      const capture=await promisify(execFile)(process.execPath,[responsivelyScript,entry+'?scope=A',path.join(output,'responsively')],{timeout:55000});
      console.log(capture.stdout.trim());
    }
  }else if(process.argv.includes('--period')){
    dailyDesk=true;
    await set({...account('period-boundaries','manager',['maintenance','event']),level:'L1'},['A','B']);
    const region=page.getByRole('region',{name:'工作状态'});
    const categories=region.getByRole('group',{name:'事项类别'});
    const metric=page.locator('[data-metric=today]');
    const detail=page.locator('.work-queue-drawer .plan-details');
    const switchPeriod=name=>region.getByRole('button',{name,exact:true}).click();
    const list=region.locator('.desk-record-list');
    const longNote='已有隔离备注，需要在下次交接时核对设备运行读数及现场附件。'.repeat(5);
    notes.set('notice:maintenance:plan:周期任务1',{text:longNote,revision:0,can_edit:true});
    assert.equal(await region.getByRole('group',{name:'工作状态筛选'}).count(),0);
    await switchPeriod('今日');
    await list.getByText('A楼-周期任务1',{exact:true}).waitFor();
    const agenda=page.getByRole('region',{name:'所选日期日程'});
    const renderedTone=el=>({weight:getComputedStyle(el).fontWeight,color:getComputedStyle(el).color});
    const eventStyle=await agenda.getByText('隔离事件处置',{exact:true}).evaluate(renderedTone);
    const routineStyle=await agenda.getByText('隔离例行巡检',{exact:true}).evaluate(renderedTone);
    assert(Number(eventStyle.weight)>=700&&Number(routineStyle.weight)<=500&&eventStyle.color!==routineStyle.color);
    await page.getByRole('button',{name:/2026-11-18，已载入/}).hover();
    const hoverDay=page.getByRole('region',{name:'2026-11-18 日程预览'});
    await hoverDay.locator('[data-tone=event]').getByText('隔离事件处置').waitFor();
    await hoverDay.locator('[data-tone=routine]').getByText('隔离例行巡检').waitFor();
    await page.mouse.move(0,0);
    assert.equal(await list.getByText('A楼-本日待办',{exact:true}).count(),0);
    const noteButton=list.getByRole('button',{name:'查看备注 A楼-周期任务1',exact:true});
    const noteText=page.getByRole('textbox',{name:'共享办理备注'});
    const noteKey='notice:maintenance:plan:周期任务1';
    await noteButton.locator('.note-preview').waitFor();
    assert(await noteButton.locator('.note-preview').evaluate(el=>getComputedStyle(el).textOverflow==='ellipsis'&&el.scrollWidth>el.clientWidth));
    assert(await noteButton.evaluate(el=>el.getBoundingClientRect().right<=el.parentElement.querySelector('.record-kind').getBoundingClientRect().left));
    await noteButton.click();
    assert.equal(await noteText.inputValue(),longNote);
    await noteText.fill('隔离备注');
    await page.getByRole('button',{name:'保存备注',exact:true}).click();
    await noteText.waitFor({state:'hidden'});
    assert.equal(await noteButton.innerText(),'隔离备注');
    await noteButton.click();
    assert.equal(await noteText.inputValue(),'隔离备注');
    const current=notes.get(noteKey);
    assert(current);
    notes.set(noteKey,{...current,revision:2,text:'同事的修改'});
    await noteText.fill('我的补充');
    await page.getByRole('button',{name:'保存备注',exact:true}).click();
    await page.getByText('最新备注：同事的修改',{exact:true}).waitFor();
    assert.equal(await noteText.inputValue(),'我的补充');
    await page.getByRole('button',{name:'保存我的修改',exact:true}).click();
    await noteText.waitFor({state:'hidden'});
    assert.equal(notes.get(noteKey).text,'我的补充');
    await openQueue();
    await detail.locator('summary').click();
    const seals=page.getByRole('region',{name:'当前封网',exact:true});
    const sealButton=region.locator('[data-category=seal]');
    await seals.locator('.seal-row').filter({hasText:'隔离封网安排'}).waitFor();
    assert.equal(await seals.getByText(/下午封网|已结束封网|恰在零点结束|他楼封网/).count(),0);
    for(const [tab,count] of [['应完成',5],['已完成',2],['未完成',1]]){
      await detail.getByRole('button',{name:tab+' '+count,exact:true}).click();
      const rows=detail.locator('li');
      assert.equal(await rows.count(),count);
      assert.equal(await detail.getByText('A楼-已取消',{exact:true}).count(),0);
      assert.equal(await detail.getByText('A楼-已撤回时间',{exact:true}).count(),0);
      if(tab==='已完成')await rows.getByText('A楼-本日完结',{exact:true}).waitFor();
      if(tab==='已完成')await rows.getByText('A楼-仅有结束时间',{exact:true}).waitFor();
      if(tab==='未完成')await rows.getByText('A楼-本日待办',{exact:true}).waitFor();
      if(tab==='应完成')await rows.filter({hasText:'A楼-仅读取状态'}).getByText(/待核对/).waitFor();
    }
    await detail.getByRole('button',{name:'应完成 5',exact:true}).click();
    await detail.screenshot({path:path.join(output,'completion-details.png'),animations:'disabled'});
    await detail.locator('summary').click();
    await metric.click();
    assert.equal(await sealButton.count(),1,'task metrics keep the active seal advisory');
    await switchPeriod('本周');
    assert.equal(await metric.getAttribute('aria-pressed'),'false');
    assert.equal(await list.getByText('A楼-本周计划',{exact:true}).count(),0);
    assert.equal(await list.getByText('A楼-本月计划',{exact:true}).count(),0);
    await metric.click();
    await categories.getByRole('button',{name:/维保/}).click();
    await list.getByText('A楼-周期任务1',{exact:true}).waitFor();
    assert.equal(await list.getByText('A楼-本日待办',{exact:true}).count(),0);
    assert.equal(await list.getByText('A楼-本周计划',{exact:true}).count(),0);
    assert.equal(await metric.getAttribute('aria-pressed'),'true');
    assert.equal(await seals.count(),1);
    await categories.getByRole('button',{name:/维保/}).click();
    await switchPeriod('本月');
    assert.equal(await list.getByText('A楼-本月计划',{exact:true}).count(),0);
    while(await list.locator('.record-more').count())await list.locator('.record-more').click();
    await list.getByText('A楼-周期任务17',{exact:true}).scrollIntoViewIfNeeded();
    const last=list.locator('button.desk-record').last();
    const scrollBody=region.getByRole('region',{name:'事项列表',exact:true});
    assert(await scrollBody.evaluate(el=>el.scrollHeight>el.clientHeight),'a long list scrolls within its card');
    await scrollBody.evaluate(el=>{el.scrollTop=0;});
    await scrollBody.focus();
    await page.keyboard.press('End');
    await page.waitForFunction(()=>{
      const el=document.querySelector('.period-body');
      return el&&el.scrollTop+el.clientHeight>=el.scrollHeight-2;
    });
    assert(await last.evaluate(el=>el.getBoundingClientRect().bottom<=el.closest('.period-body').getBoundingClientRect().bottom+1));
    assert.equal(await region.getByText('显示更多',{exact:true}).count(),0);
    for(const view of ['卡片显示','表单显示']){
      await switchPeriod(view);
      assert.equal(await categories.getByRole('button').first().getAttribute('data-category'),'seal');
      const warning=seals;
      await warning.getByText('隔离封网安排',{exact:true}).waitFor();
      assert(await region.evaluate(el=>{
        const banner=el.querySelector('[data-category=seal]'), content=el.querySelector('.desk-record-list,.period-grid,.plan-details');
        return banner&&content&&(banner.compareDocumentPosition(content)&Node.DOCUMENT_POSITION_FOLLOWING);
      }));
      assert(await categories.getByRole('button').first().evaluate(el=>getComputedStyle(el).backgroundColor!==getComputedStyle(el.nextElementSibling).backgroundColor));
    }
    await page.screenshot({path:path.join(output,'workbench-period.png'),animations:'disabled'});
    for(const width of [390,820]){
      await page.setViewportSize({width,height:900});
      await last.scrollIntoViewIfNeeded();
      assert(await last.evaluate(el=>el.getBoundingClientRect().bottom<=innerHeight+1
        &&document.documentElement.scrollWidth<=innerWidth));
      await categories.scrollIntoViewIfNeeded();
      await page.screenshot({path:path.join(output,'workbench-period-'+width+'.png'),animations:'disabled'});
    }
    await page.setViewportSize({width:1440,height:1000});
    await page.clock.setSystemTime(new Date('2026-11-19T07:00:00Z'));
    await page.clock.runFor(61000);
    await switchPeriod('今日');
    await seals.waitFor({state:'detached'});
    assert.equal(await categories.locator('[data-category=seal]').count(),0);
    await page.clock.setSystemTime(new Date('2026-11-18T03:00:00Z'));
    await page.clock.runFor(61000);
    await page.getByLabel('工作台楼栋',{exact:true}).selectOption('B');
    await switchPeriod('今日');
    await list.getByText('B楼-周期任务0',{exact:true}).waitFor();
    assert.equal(await categories.locator('[data-category=seal]').count(),0);
    assert.equal(await region.getByText('A楼-本日待办',{exact:true}).count(),0);
    assert.deepEqual(unexpected,[]);assert.deepEqual(errors,[]);
    console.log('Period and category interactions, seal priority and keyboard scrolling within the complete list passed.');
  }else if(currentOnly){
    dailyDesk=true;
    const viewports=[];
    for(const [width,height] of [[1440,1000],[320,800],[390,844]]){
      await page.setViewportSize({width,height});
      await set({...account('desk-current-'+width,'duty',full),home_scope:'D'},['D']);
      const columns=await verifyColumnLayout(width);
      const picker=await verifyCaseSwitch(width);
      viewports.push({width,height,columns,picker});
      console.log(width+'px：工作状态与日程边界、待办列表中的演练入口通过');
    }
    const writes=requests.filter(([method,url])=>method!=='GET'&&!['/api/usage/events','/api/workbench/item-note/previews'].includes(url)).map(([method,url])=>[method,url]);
    assert.deepEqual(writes,[]);
    assert.deepEqual(unexpected,[]);
    assert.deepEqual(errors,[]);
    await writeFile(path.join(output,'workbench-layout-and-switch.json'),JSON.stringify({viewports,writes,unexpected,errors},null,2));
    if(responsivelyScript){
      previewApi=async(request,response)=>{
        // Responsively reaches the same fixture through loopback; it can only read.
        if(request.method!=='GET')return response.writeHead(204).end();
        return mockRoute({
          request:()=>({url:()=>origin+request.url,method:()=>request.method}),
          fulfill:({status=200,json,body})=>response.writeHead(status,{'Content-Type':'application/json'}).end(json?JSON.stringify(json):body),
        });
      };
      const capture=await promisify(execFile)(process.execPath,[responsivelyScript,entry+'?scope=D',path.join(output,'responsively')],{timeout:55000});
      console.log(capture.stdout.trim());
    }
  }else{
  await page.addInitScript(()=>{
    localStorage.setItem('clipflow:workspace-layout:v1:engineer',JSON.stringify({version:1,widgets:[
      {id:'main',kind:'shortcuts',links:['learning','accounts','learning'],x:0,y:0},
      {id:'tasks',kind:'tasks',taskKinds:['learning'],x:0,y:1},
    ]}));
  });
  await set(account('engineer','other'),['A']);
  await openQueue();
  await page.waitForFunction(()=>document.querySelector('.wb-shortcut')?.textContent.includes('画像学练'));
  assert.equal(await page.locator('.wb-shortcuts').getByText('账号与权限').count(),0);
  assert.equal(await page.locator('.wb-shortcuts').getByText('画像学练').count(),1);
  const scopeSelect=page.getByLabel('工作台楼栋',{exact:true});
  assert.equal(await scopeSelect.count(),0);
  async function closeWhileReading(source,title,matches,notice=false){
    embeddedTest=true;
    let started,release;
    const reading=new Promise(resolve=>started=resolve);
    inlineRead={matches,started,until:new Promise(resolve=>release=resolve)};
    try{
      await reveal(source);
      await (notice?pop.getByRole('button',{name:'更新／结束 '+title,exact:true}):task(title)).click();
      const panel=notice?page.locator('.v2-notice-editor'):dialog(title);
      await panel.waitFor({timeout:5000});
      const url=await Promise.race([reading,panel.waitFor({state:'hidden',timeout:5000}).then(()=>null)]);
      assert(url,title+' must start reading before it is closed');
      await closeTask(title);
      return url;
    }finally{inlineRead=undefined;release();}
  }
  await reveal('learning');
  await task('自主练习').waitFor();
  await reveal('repair_management');
  await task('A楼隔离维修').waitFor();
  assert.equal(await page.getByText('每日学练',{exact:true}).count(),0);
  await page.setViewportSize({width:390,height:844});
  embeddedTest=true;
  await reveal('learning');
  await task('自主练习').click();
  await dialog('自主练习').locator('[data-module-widget=learning]').waitFor();
  assert.equal(new URL(page.url()).searchParams.get('__page')||'/','/');
  await closeTask('自主练习');
  await reveal('learning');
  assert.equal(await task('自主练习').count(),1,'opening a todo does not complete it');
  practiceFinished=true;
  await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
  await task('自主练习').waitFor({state:'hidden'});
  await page.setViewportSize({width:1440,height:1000});
  exempt=false;
  await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
  await reveal('learning');
  await pop.getByText('每日学练',{exact:true}).waitFor();
  assert.equal(await page.getByText('每日学练',{exact:true}).count(),1,'per-paper daily_exempt still excludes the task');

  const period=page.getByRole('region',{name:'工作状态'});
  await set(account('period-review','other',['daily','event','maintenance','repair','learning']),['A','B']);
  const personalCard=period.locator('.period-card[data-card=personal]');
  await period.getByRole('button',{name:'今日',exact:true}).click();
  await personalCard.getByText(/已答.*4 \/ 15/).waitFor();
  const metrics=page.getByRole('region',{name:'待办概览'});
  const metricFilter=key=>metrics.locator('[data-metric="'+key+'"]').click();
  async function verifyTeamTotals(){
    await period.getByRole('button',{name:'卡片显示',exact:true}).click();
    await period.getByRole('article',{name:/画像学练情况汇总/}).getByText(/已完成.*4 \/ 7/).waitFor();
    await period.getByRole('button',{name:'表单显示',exact:true}).click();
  }
  const workList=period.locator('.desk-record-list');
  const statusRow=title=>workList.locator('.desk-record-row').filter({has:page.locator('button.desk-record').filter({hasText:title})});
  await period.getByRole('button',{name:'表单显示',exact:true}).click();
  await statusRow('隔离明日截止维保').waitFor(); // Starts today and ends tomorrow.
  await metricFilter('running');
  await statusRow('已发检修通告').locator('.record-status[data-tone=running]').getByText('进行中',{exact:true}).waitFor();
  await period.getByRole('button',{name:'本周',exact:true}).click();
  await period.getByRole('button',{name:'卡片显示',exact:true}).click();
  const plannedCard=period.locator('[data-card=building][data-module=planned]');
  const fold=plannedCard.getByRole('button',{name:/未开始通告/});
  assert.equal(await fold.getAttribute('aria-expanded'),'false');
  await fold.click();
  await plannedCard.getByRole('button',{name:/隔离明日截止维保/}).waitFor();
  assert.equal(await period.getByText('隔离已完成计划',{exact:true}).count(),0);
  await period.getByRole('button',{name:'表单显示'}).click();
  assert.equal(await period.locator('.period-grid').getAttribute('data-view'),'table');
  await metricFilter('late');
  await statusRow('逾期进行中检修').locator('.record-status[data-tone=late]').waitFor();
  assert.equal(await statusRow('跨月未发检修').count(),0);
  assert.equal(await statusRow('隔离逾期维保').count(),0);
  await metricFilter('soon');
  assert.equal(await statusRow('隔离明日截止维保').count(),0,'明日截止不能计入今日截止');
  await period.getByRole('button',{name:'本周',exact:true}).click();
  await period.locator('[data-category="notices:维保"]').click();
  await statusRow('隔离明日截止维保').locator('.record-status[data-tone=planned]').waitFor();
  for(const excluded of ['跨月未发检修','隔离逾期维保','已发检修通告'])
    assert.equal(await statusRow(excluded).count(),0);
  await reveal('notices:维保');
  await task('计划和进行中同一条').waitFor();
  assert.equal(await task('计划和进行中同一条').count(),1);
  await absent('notices:维保','已结束的计划');
  await absent('notices:维保','本月计划通告');
  await pop.press('Escape');
  await pop.waitFor({state:'hidden'});
  await period.locator('[data-category="notices:维保"]').click();
  await metricFilter('running');
  embeddedTest=true;
  const statusNotice=statusRow('计划和进行中同一条');
  await statusNotice.waitFor({timeout:5000});
  await statusNotice.locator('.record-status[data-tone=running]').waitFor();
  assert.match(await statusNotice.locator('button.desk-record').getAttribute('aria-label'),/办理/);
  const [noticeDetail]=await Promise.all([
    page.waitForRequest(req=>new URL(req.url()).pathname==='/api/workbench/lite-detail'&&new URL(req.url()).searchParams.get('active_item_id')==='active-1',{timeout:20000}),
    statusNotice.locator('button.desk-record').click({timeout:6000}),
  ]);
  assert.equal(new URL(noticeDetail.url()).searchParams.get('scope'),'A');
  assert.equal(new URL(page.url()).searchParams.get('__page')||'/','/');
  await closeTask('计划和进行中同一条');
  await reveal('notices:维保');
  await task('计划和进行中同一条').waitFor();
  assert.equal(await todo.getByRole('button',{name:'读取更多待办'}).count(),0);
  await pop.press('Escape');
  await pop.waitFor({state:'hidden'});
  await period.getByRole('button',{name:'本周',exact:true}).click();
  await personalCard.getByText(/已答.*9 \/ 30/).waitFor();
  await period.getByRole('button',{name:'本月',exact:true}).click();
  await personalCard.getByText(/已答.*23 \/ 60/).waitFor();
  await statusRow('隔离明日截止维保').waitFor();
  await statusRow('隔离逾期维保').waitFor();
  await scopeSelect.selectOption('B');
  await personalCard.getByRole('button',{name:'打开画像学练'}).waitFor({state:'detached'});
  await period.getByRole('button',{name:'本月',exact:true}).click();
  await statusRow('B楼待开始维保').waitFor();
  assert.equal(await statusRow('隔离明日截止维保').count(),0);
  await metricFilter('late');
  await period.getByText('本周期暂无此类事项',{exact:true}).waitFor();
  assert.ok(requests.some(([,url,scope,query])=>url==='/api/workbench'&&scope==='B'&&query.get('sections')==='records'));

  hold=true;
  await set(account('manager','manager'),['A','B']);
  await openQueue();
  const until=Date.now()+5000;
  while(!release&&Date.now()<until)await new Promise(resolve=>setTimeout(resolve,25));
  assert.ok(release,'A request was held to exercise stale responses');
  await scopeSelect.selectOption('B');
  hold=false;release();
  await reveal('events');
  const eventRow=pop.getByText('B楼隔离事件',{exact:true});
  await eventRow.waitFor();
  assert.equal(await page.getByText('A楼隔离事件',{exact:true}).count(),0);
  failure='500';await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
  await todo.locator('.queue-health summary').waitFor();
  await eventRow.waitFor();
  failure='403';await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
  await eventRow.waitFor({state:'hidden'});
  assert.equal(await todo.getByText(/当前无权查看/).count(),0);
  assert.equal(await page.getByText('B楼隔离事件',{exact:true}).count(),0);
  failure='';

  checkMember='operator';
  const hRosterRead=page.waitForResponse(response=>response.url().includes('/api/pre-shift-checks?')&&new URL(response.url()).searchParams.get('scope')==='H');
  await set({...account('h-off','operator',['maintenance','pre_shift']),home_scope:'H',level:'L4'},['H']);
  await hRosterRead;
  assert.equal(await page.locator('[data-case=pre_shift]').count(),0,'an off-duty H operator has no pre-shift card');
  assert.equal(await statusRow('班前检查').count(),0);
  await set(account('operator','operator',['learning','water','pre_shift']),['A']);
  await page.getByRole('complementary',{name:'我的日程'}).getByText('白班班前检查',{exact:true}).waitFor();
  await page.setViewportSize({width:393,height:852});
  const shiftArea=dialog('白班班前检查');
  await statusRow('白班班前检查').getByText('A楼',{exact:true}).waitFor();
  await statusRow('白班班前检查').click();
  await shiftArea.getByRole('button',{name:'提交检查'}).waitFor();
  await personalCard.getByRole('button',{name:'打开画像学练'}).waitFor();
  assert.equal(await shiftArea.getByLabel('当班人员').innerText(),'隔离值班人员');
  assert(await shiftArea.evaluate(area=>area.getBoundingClientRect().width>=innerWidth-40 &&
    area.querySelector('.v2-check-form').getBoundingClientRect().width>=innerWidth-80),
    'Mobile shift checks and form body use the available width');
  await shiftArea.getByText('无异常',{exact:true}).click();
  const previous=page.url();
  await shiftArea.getByRole('button',{name:'关闭待办办理'}).click();
  await page.getByText('检查尚未提交',{exact:true}).waitFor();
  await page.getByRole('button',{name:'继续填写'}).click();
  assert.equal(page.url(),previous);
  await shiftArea.locator('[data-v2-layout-protected=true]').waitFor();
  await shiftArea.getByRole('button',{name:'关闭待办办理'}).click();
  await page.getByRole('button',{name:'放弃并离开'}).click();
  await shiftArea.waitFor({state:'hidden'});
  assert.equal(await page.locator('[data-v2-layout-protected=true]').count(),0);
  await page.setViewportSize({width:1440,height:1000});
  const constrained=page.locator('.wb-home');
  await constrained.evaluate(area=>{area.style.maxWidth='480px';});
  const bounds=await constrained.evaluate(area=>{
    const main=area.querySelector('.overview-scroll').getBoundingClientRect(), aside=area.querySelector('.day-planner').getBoundingClientRect();
    return {taskWidth:main.width,asideTop:aside.top,taskBottom:main.bottom,left:main.left,railLeft:aside.left,width:aside.width};
  });
  assert(bounds.taskWidth>=475 && bounds.asideTop>=bounds.taskBottom && bounds.left===bounds.railLeft && bounds.width===bounds.taskWidth,
    'The workbench switches to one column when its container is narrow: '+JSON.stringify(bounds));
  await constrained.evaluate(area=>{area.style.removeProperty('max-width');});
  checkMember='';

  await set(account('campus-dashboard','manager',full),['A','B'],false);
  await reveal('repair_management');
  await task('B楼隔离维修').waitFor();
  await reveal('repair_management');
  await task('A楼隔离维修').waitFor();
  await verifyTeamTotals();
  await reveal('notices:变更');
  await pop.getByText('A楼隔离变更',{exact:true}).waitFor();
  await reveal('notices:上下电');
  await pop.getByText('B楼隔离上下电',{exact:true}).waitFor();
  for(const key of ['notices:变更','notices:上下电']){
    await reveal(key);assert.equal(await pop.getByRole('button',{name:/办理 /}).count(),0);
  }
  await reveal('notices:变更');
  await pop.getByRole('button',{name:'查看 A楼隔离变更'}).click();
  const readOnlyNotice=page.getByRole('region',{name:'查看 A楼隔离变更',exact:true});
  await readOnlyNotice.getByText('开始时间',{exact:true}).waitFor();
  await readOnlyNotice.getByRole('button',{name:'关闭只读详情'}).click();
  await readOnlyNotice.waitFor({state:'hidden'});
  await absent('notices:维保','本月计划通告');
  await absent('critical_guard','已完成重保');
  await reveal('critical_guard');
  await pop.getByText('本楼重保任务',{exact:true}).waitFor();
  assert.equal(await page.getByText('冷源运行状态',{exact:true}).count(),0);
  assert.equal(await page.locator('.wb-shortcuts').getByText('通告办理').count(),0);
  await scopeSelect.selectOption('B');
  await reveal('notices:变更');
  await pop.getByText('B楼隔离变更',{exact:true}).waitFor();
  await absent('notices:变更','A楼隔离变更');
  await absent('critical_guard','本楼重保任务');

  await set(account('building-dashboard','supervisor',full),['A','B']);
  await reveal('cabinet');
  await task('机柜待确认').waitFor();
  await verifyTeamTotals();
  assert.equal(await scopeSelect.count(),0);
  await absent('cabinet','机柜已确认');
  await absent('repair_management','B楼隔离维修');
  embeddedTest=true;
  await reveal('cabinet');
  await task('机柜待确认').click();
  await dialog('机柜待确认').locator('[data-module-widget=cabinet]').waitFor();
  await closeTask('机柜待确认');
  await closeWhileReading('critical_guard','本楼重保任务',url=>url.pathname==='/api/critical-guard/bootstrap');
  await closeWhileReading('risk_inspection','隔离专项排查',url=>url.pathname==='/api/risk-inspections/risk-1');

  await set(account('engineer-dashboard','engineer',full),['A']);
  await reveal('risk_inspection');
  await task('隔离专项排查').waitFor();
  await reveal('repair_management');
  await task('A楼隔离维修').waitFor();
  await reveal('events');await task('A楼隔离事件').waitFor();

  const dutyReadStart=requests.length;
  await set({...account('shared-desk','duty',full),home_scope:'D'},['D']);
  await reveal('notices:维保');
  await pop.getByRole('button',{name:'更新／结束 计划和进行中同一条',exact:true}).waitFor();
  await reveal('events');
  await pop.getByText('进行中事件通告甲',{exact:true}).waitFor();
  await reveal('notices:维保');
  assert.equal(await pop.getByText('计划和进行中同一条',{exact:true}).count(),1);
  await reveal('drills');
  await drillTask().waitFor();
  assert.equal(await tile('engineer_mop').count(),0);
  assert.equal(await tiles.last().getAttribute('data-source'),'drills');
  assert(!requests.slice(dutyReadStart).some(([,url])=>url.startsWith('/api/engineer/mop/')));
  await absent('drills','已完成演练甲');
  assert.equal(await personalCard.getByRole('button',{name:'打开画像学练'}).count(),0);
  assert.ok(!requests.slice(dutyReadStart).some(([,url])=>url==='/api/learning/papers'));
  await closeWhileReading('notices:维保','计划和进行中同一条',url=>url.pathname==='/api/workbench/lite-detail',true);

  const drillReads=requests.length;
  assert.ok(requests.slice(dutyReadStart).some(([,url,,params])=>url==='/api/drills/workbench'&&params.get('scope')==='D'));
  await verifyCaseSwitch(page.viewportSize().width);
  assert.ok(!requests.slice(drillReads).some(([method,url])=>url.startsWith('/api/drills/')&&method!=='GET'));

  await set({...account('admin-dashboard','administrator',full),tool_management_enabled:true,can_manage_accounts:true},['A']);
  await reveal('tool_management');
  await task('工具待审核').waitFor();
  await reveal('accounts');
  await task('权限待审核人').waitFor();
  await absent('tool_management','工具已归档');

  for(const [profile,category,scopes] of [
    ['manager','manager',['A','B']],['supervisor','supervisor',['A']],
    ['engineer','engineer',['A']],['duty','duty',['A']],
    ['specialist','engineer',['A','B']],['administrator','administrator',['A','B']],
  ]){
    await set(account(profile,category),scopes);
    for(const width of [1440,1024,800,390]){
      await page.setViewportSize({width,height:1000});
      await page.waitForFunction(()=>document.querySelector('.wb-home'));
      const overflow=await page.evaluate(()=>{
        if(document.documentElement.scrollWidth<=innerWidth)return [];
        return [...document.querySelectorAll('body *')].filter(el=>el.getBoundingClientRect().right>innerWidth+1)
          .slice(0,8).map(el=>el.tagName+'.'+el.getAttribute('class')+': '+Math.round(el.getBoundingClientRect().right));
      });
      assert.deepEqual(overflow,[],profile+' overflow at '+width);
      if([1440,800,390].includes(width)){
        await page.evaluate(()=>window.scrollTo(0,0));
        await page.screenshot({path:path.join(output,profile+'-'+width+'.png'),animations:'disabled'});
      }
    }
  }
  dailyDesk=true;
  holdAgenda=true;
  eventDelayed=true; riskDenied=true;
  await page.setViewportSize({width:1440,height:1000});
  await set({...account('global-desk','manager',full),name:'陈晨',level:'L0',can_manage_accounts:true},['A','B','D'],false);
  await page.getByRole('region',{name:'交接班人员'}).getByRole('rowheader',{name:'B楼'}).waitFor();
  holdAgenda=false;
  releaseAgenda?.();
  await openQueue();
  const health=todo.locator('.desk-queue-health');
  await health.getByText(/类待办待更新/).waitFor();
  assert.equal(await health.getAttribute('open'),null);
  assert.equal(await todo.getByText(/明细尚未读全|当前无权查看|数据待更新/).count(),0);
  await health.locator('summary').click();
  await health.getByRole('button',{name:'重试处理中事件'}).waitFor();
  assert.equal(await health.getByText('专项排查待办',{exact:true}).count(),0);
  eventDelayed=false; riskDenied=false; eventRetryFailures=1;
  await health.getByRole('button',{name:'重试处理中事件'}).click();
  await reveal('events');
  await task('A楼隔离事件').first().waitFor();
  assert.equal(eventRetryFailures,0);
  const overview=page.getByRole('region',{name:'工作状态',exact:true});
  await overview.getByRole('button',{name:'画像学练情况汇总',exact:true}).waitFor();
  await verifyTeamTotals();
  await settleQueue();
  await reveal('notices:设备调整');
  await pop.getByText('隔离设备调整',{exact:true}).first().waitFor();
  await pop.press('Escape');await pop.waitFor({state:'hidden'});
  assert(await tile('notices:设备调整').evaluate(el=>document.activeElement===el));
  assert.equal(await page.getByText('全域待办总数',{exact:true}).count(),0);
  assert.equal(await page.locator('[data-case=pre_shift]').count(),0);
  const agenda=page.getByRole('complementary',{name:'我的日程'});
  await reveal('notices:变更');
  await pop.getByText('冷冻水系统运行参数调整',{exact:true}).first().waitFor();
  assert.equal(await page.getByRole('searchbox',{name:'全局搜索'}).count(),0);
  const weatherKey=page.getByRole('button',{name:'查看今日天气和未来10小时气温'});
  await weatherKey.click();
  const weather=page.getByRole('dialog',{name:'今日天气和未来10小时气温'});
  await weather.getByText('16°C',{exact:true}).waitFor();
  const trend=weather.getByRole('group',{name:/未来 10 小时气温趋势/});
  await trend.waitFor();
  assert.equal(await trend.locator('.weather-point').count(),10,'each of the coming ten hours has exactly one point');
  const firstPoint=await trend.locator('.weather-point').first().boundingBox();
  await page.mouse.move(firstPoint.x+firstPoint.width/2,firstPoint.y+firstPoint.height/2);
  await trend.getByText('12:00 · 16°C',{exact:true}).waitFor();
  await trend.focus();
  await trend.press('ArrowRight');
  await trend.getByText('13:00 · 17°C',{exact:true}).waitFor();
  await trend.press('Escape');
  await trend.locator('output').waitFor({state:'detached'});
  assert.equal(await page.getByRole('button',{name:'天气详情'}).count(),0);
  const roster=agenda.getByRole('region',{name:'交接班人员'});
  await roster.getByRole('rowheader',{name:'A楼'}).waitFor();
  await roster.getByRole('rowheader',{name:'B楼'}).waitFor();
  const intern=roster.getByRole('button',{name:/查看隔离长白实习生的基本信息.*长白实习生/});
  assert.equal(await intern.count(),0,'实习生只在排班详情中显示');
  await roster.getByRole('button',{name:'排班详情'}).click();
  const fullRoster=page.locator('.wb-roster-dialog');
  await fullRoster.getByRole('button',{name:'卡片显示',exact:true}).click();
  await fullRoster.locator('[data-view=cards]').getByText('接班人员',{exact:true}).first().waitFor();
  const internDetail=fullRoster.getByRole('button',{name:/查看隔离长白实习生的基本信息/});
  assert(await internDetail.evaluate(el=>el.classList.contains('is-intern')));
  await internDetail.click();
  const internDialog=page.getByRole('dialog',{name:'隔离长白实习生的基本信息'});
  await internDialog.getByText('长白实习生',{exact:true}).waitFor();
  assert.equal(await internDialog.getByRole('link',{name:'飞书对话'}).getAttribute('href'),'https://applink.feishu.cn/client/chat/open?openId=ou_fixtureIntern');
  await fullRoster.getByRole('button',{name:/查看隔离长白实习生的基本信息/}).click();
  await internDialog.waitFor({state:'hidden'});
  await fullRoster.getByRole('button',{name:'表单显示',exact:true}).click();
  assert.equal(await fullRoster.getByRole('columnheader').count(),3);
  await fullRoster.getByRole('button',{name:/查看验收值班员的基本信息/}).click();
  const person=page.getByRole('dialog',{name:'验收值班员的基本信息'});
  await person.getByText('A班',{exact:true}).waitFor();
  assert.equal(await person.getByRole('link',{name:'飞书对话'}).getAttribute('href'),'https://applink.feishu.cn/client/chat/open?openId=ou_fixtureA1');
  await fullRoster.locator('.n-card-header__close').click();
  await fullRoster.waitFor({state:'hidden'});
  await reveal('notices:变更');
  await pop.getByRole('region',{name:'A楼待办'}).waitFor();
  await pop.getByRole('region',{name:'B楼待办'}).waitFor();
  await pop.getByRole('button',{name:'卡片显示'}).click();
  assert.equal(await pop.locator('.queue-list').getAttribute('data-view'),'cards');
  await pop.press('Escape');
  const beforeReturn=requests.length;
  await page.getByRole('button',{name:'账户菜单：陈晨'}).click();
  await page.getByRole('menuitem',{name:'个人信息'}).click();
  await todo.waitFor({state:'detached'});
  await page.goBack();
  await openQueue();
  await roster.getByRole('rowheader',{name:'B楼'}).waitFor();
  assert.equal(requests.slice(beforeReturn).filter(([,url])=>['/api/workbench','/api/events/monthly','/api/repair-management/status','/api/personal-calendar'].includes(url)).length,0,'returning to the workbench reuses loaded data within the freshness window');
  await page.getByLabel('工作台楼栋').selectOption('B');
  await agenda.getByRole('button',{name:/2026-11-18.*项日程/}).waitFor();
  await roster.getByText('B楼当晚值班员',{exact:true}).waitFor();
  await page.getByLabel('工作台楼栋').selectOption('A');
  const futureDate=agenda.getByRole('button',{name:/^2026-11-20/});
  await futureDate.hover();
  const preview=page.getByRole('region',{name:'2026-11-20 日程预览'});
  await preview.getByText('配电柜保护定值复核',{exact:true}).waitFor();
  assert.equal(await preview.getByText('已结束的通告').count(),0);
  assert.equal(await preview.getByText(/B楼/).count(),0);
  assert.equal(await futureDate.getAttribute('aria-pressed'),'false');
  await agenda.getByRole('button',{name:/^2026-11-19/}).click();
  await agenda.getByRole('heading',{name:'11月19日 日程',exact:true}).waitFor();
  assert.equal(await agenda.getByLabel('选中日期天气').count(),0);
  const aRoster=roster.getByRole('row').filter({has:page.getByRole('rowheader',{name:'A楼',exact:true})});
  await aRoster.getByRole('cell').nth(0).getByText('验收值班员',{exact:true}).waitFor();
  assert.equal(await aRoster.getByText('验收值班员',{exact:true}).count(),1);
  await aRoster.getByRole('cell').nth(1).getByText('夜班验收人',{exact:true}).waitFor();
  assert.equal(await roster.getByText(/明日值班员|B楼当晚值班员/).count(),0);
  await agenda.getByRole('button',{name:'展开月历',exact:true}).click();
  await agenda.getByRole('button',{name:'上个月',exact:true}).click();
  await agenda.getByRole('button',{name:/^2026-10-01/}).waitFor();
  await aRoster.getByText('验收值班员',{exact:true}).waitFor();
  await page.getByLabel('工作台楼栋').selectOption('B');
  await roster.getByText('B楼当晚值班员',{exact:true}).waitFor();
  assert.equal(await roster.getByText('验收值班员',{exact:true}).count(),0);
  await page.getByLabel('工作台楼栋').selectOption('A');
  await agenda.getByRole('button',{name:'今天',exact:true}).click();
  const sealFilter=overview.getByRole('button',{name:'封网中 1',exact:true});
  await sealFilter.click();
  const sealList=page.getByRole('region',{name:'当前封网',exact:true});
  await sealList.getByText('隔离封网安排',{exact:true}).waitFor();
  assert.equal(await sealList.getByRole('button').count(),0,'freeze windows are informational');
  assert.equal(await sealList.getByText('隔离封网安排',{exact:true}).count(),1);
  await sealFilter.click();
  const openAgenda=agenda.getByRole('region',{name:'所选日期日程'}).getByRole('button',{name:/^查看全部 \d+ 项$/});
  const railHeight=(await agenda.boundingBox()).height;
  const agendaDialog=page.getByRole('dialog',{name:'当天全部日程'});
  await openAgenda.click();
  await agendaDialog.waitFor();
  await agendaDialog.getByText('隔离封网安排',{exact:true}).waitFor();
  await agendaDialog.getByText('隔离智航风险',{exact:true}).waitFor();
  await agendaDialog.getByText('隔离晚间事项 18',{exact:true}).waitFor();
  assert.equal(await agenda.getByRole('region',{name:'所选日期日程'}).locator('.timeline li').count(),2);
  assert(await agendaDialog.locator('.agenda-scroll').evaluate(el=>el.scrollHeight>el.clientHeight&&getComputedStyle(el).overflowY==='auto'));
  assert.ok(Math.abs((await agenda.boundingBox()).height-railHeight)<3,'the full agenda does not extend the calendar rail');
  await page.setViewportSize({width:390,height:844});
  const agendaBounds=await agendaDialog.boundingBox();
  await page.screenshot({path:path.join(output,'agenda-mobile.png'),animations:'disabled'});
  assert(agendaBounds.x>=8&&agendaBounds.x+agendaBounds.width<=382&&agendaBounds.height<844,'the agenda dialog fits a phone '+JSON.stringify(agendaBounds));
  await agendaDialog.press('Escape');
  await agendaDialog.waitFor({state:'hidden'});
  await page.setViewportSize({width:1440,height:1000});
  embeddedTest=true;
  await openAgenda.click();
  const scheduledDetail=page.waitForRequest(request=>new URL(request.url()).pathname==='/api/workbench/lite-detail');
  await agendaDialog.getByRole('button',{name:'冷冻水系统运行参数调整',exact:true}).click();
  const detailQuery=new URL((await scheduledDetail).url()).searchParams;
  assert.equal(detailQuery.get('active_item_id'),'A-active-change');
  assert.equal(detailQuery.get('scope'),'A');
  await closeTask('冷冻水系统运行参数调整');
  await agenda.getByText('验收值班员',{exact:true}).waitFor();
  assert.equal(await agenda.getByText(/未来 12 小时气温/).count(),0);
  assert.equal(await agenda.getByText('16°C',{exact:true}).count(),0,'temperature is only shown in the masthead');
  await agenda.getByText('大风预警',{exact:true}).waitFor();
  await agenda.getByText('戒备等级 三级',{exact:true}).waitFor();
  await page.getByLabel('工作台楼栋').selectOption('ALL');
  await roster.getByRole('rowheader',{name:'B楼'}).waitFor();
  await page.setViewportSize({width:390,height:844});
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'workbench fits a phone viewport');
  const badge=await page.locator('.notice-count').boundingBox(), bell=await page.locator('.notice-count').locator('..').boundingBox();
  assert(badge&&bell&&badge.x+badge.width<=bell.x+bell.width+1&&badge.x+badge.width<=390,'unread badge stays inside the bell and the 390px viewport');
  await page.mouse.move(0,0);
  await page.screenshot({path:path.join(output,'daily-mobile.png'),animations:'disabled',fullPage:true});
  await page.setViewportSize({width:1440,height:1320});
  await page.mouse.move(5,5);
  await preview.waitFor({state:'hidden'});
  await page.evaluate(()=>{
    document.activeElement?.blur();
    window.scrollTo(0,0);
  });
  await page.screenshot({path:path.join(output,'daily-desktop.png'),animations:'disabled'});
  await page.setViewportSize({width:1440,height:1000});
  await page.getByLabel('工作台楼栋').selectOption('A');
  await scopeSelect.selectOption('B');
  await roster.getByText('B楼当晚值班员',{exact:true}).waitFor();
  await agenda.getByText('B楼待开始维保',{exact:true}).waitFor();
  assert.equal(await overview.getByRole('button',{name:/^封网 \d+/}).count(),0,'B 楼未配置封网时不显示封网记录筛选');
  assert.equal(await agenda.getByText('隔离封网安排',{exact:true}).count(),0,'switching the workbench building changes the calendar');
  await page.getByRole('navigation',{name:'常用业务'}).getByRole('button',{name:'维修跟进',exact:true}).click();
  await page.waitForURL(url=>url.searchParams.get('__page')==='/repair-management');
  assert.equal(new URL(page.url()).searchParams.get('scope'),'B');
  await page.goBack();
  await absent('repair_management','A楼隔离维修');
  await reveal('repair_management');
  await task('B楼隔离维修').waitFor();
  await scopeSelect.selectOption('A');
  await page.getByRole('button',{name:/消息通知/}).click();
  await page.getByRole('button',{name:'打开未读清单'}).click();
  assert.equal(await todo.getByRole('button',{name:/^未读/}).getAttribute('aria-pressed'),'true');
  await closeWhileReading('repair_management','A楼隔离维修',url=>url.pathname==='/api/repair-management/records/repair-A'&&url.searchParams.get('scope')==='A');
  assert.equal(new URL(page.url()).searchParams.get('__page')||'/','/');
  await absent('repair_management','A楼隔离维修');
  await todo.getByRole('button',{name:'全部',exact:true}).click();
  await reveal('repair_management');
  await task('A楼隔离维修').waitFor();

  await set({...account('basic-desk','other',['maintenance','change','power','repair_management']),level:'L4'},['A','B']);
  await reveal('notices:变更');
  await pop.getByText('冷冻水系统运行参数调整',{exact:true}).waitFor();
  await absent('notices:维保','配电柜保护定值复核');
  assert.equal(await scopeSelect.count(),0);
  assert.equal(await todo.getByRole('button',{name:'删除单据'}).count(),0);
  await set({...account('engineer-desk','engineer',full),level:'L2'},['A','B'],false);
  await reveal('notices:维保');
  await pop.getByText('配电柜保护定值复核',{exact:true}).waitFor();
  await absent('notices:变更','冷冻水系统运行参数调整');
  await reveal('events');await task('A楼隔离事件').waitFor();
  await absent('events','A楼暖通事件');
  await set({...account('hvac-engineer','engineer',full),level:'L2',specialties:['暖通']},['A','B'],false);
  await reveal('notices:变更');
  await pop.getByText('冷冻水系统运行参数调整',{exact:true}).waitFor();
  await absent('notices:维保','配电柜保护定值复核');
  await reveal('events');await task('A楼暖通事件').waitFor();
  await absent('events','A楼隔离事件');
  await set({...account('supervisor-desk','supervisor',full),level:'L3'},['A','B'],false);
  await reveal('notices:变更');
  await pop.getByText('冷冻水系统运行参数调整',{exact:true}).waitFor();
  assert.equal(await scopeSelect.count(),0);
  await reveal('notices:维保');await task('配电柜保护定值复核').waitFor();
  await absent('repair_management','B楼隔离维修');
  await set({...account('manager-desk','manager',full),level:'L1',can_manage_accounts:true},['A','B'],false);
  await overview.getByRole('button',{name:'画像学练情况汇总'}).waitFor();
  assert.equal(await page.getByRole('heading',{name:/交接待审|账号权限待审批/}).count(),0);
  await set({...account('h-duty','duty',full),home_scope:'H',level:'L4'},['H']);
  await reveal('ali_confirmation');
  await pop.getByRole('button',{name:'确认截图 本日变更截图待确认'}).waitFor();
  await absent('ali_confirmation','已确认变更');
  await set({...account('h-duty-admin','duty',full),home_scope:'H',role:'admin',level:'L1'},['A','H'],false);
  await overview.getByRole('button',{name:'画像学练情况汇总'}).waitFor();
  assert.equal(await personalCard.getByRole('button',{name:'打开画像学练'}).count(),0);
  checkMember='d-duty';
  await set({...account('d-duty','duty',full),home_scope:'D',level:'L4'},['D','E']);
  await reveal('inspection');
  await pop.getByText('D楼白班第 2 轮巡检',{exact:true}).waitFor();
  await personalCard.getByRole('button',{name:/D楼白班第 2 轮巡检/}).waitFor();
  await statusRow('班前检查').waitFor();
  assert.equal(await personalCard.getByRole('button',{name:'打开画像学练'}).count(),0);
  assert.equal(await scopeSelect.count(),0);
  checkMember='d-operator';
  await set({...account(checkMember,'operator',full),home_scope:'D',level:'L4'},['D']);
  await personalCard.getByRole('button',{name:/D楼白班第 2 轮巡检/}).waitFor();
  const offDutyRead=page.waitForResponse(response=>response.url().includes('/api/pre-shift-checks?')&&new URL(response.url()).searchParams.get('scope')==='D');
  await set({...account('d-off','operator',full),home_scope:'D',level:'L4'},['D']);
  await offDutyRead;
  assert.equal(await personalCard.getByRole('button',{name:/班前检查|轮巡检/}).count(),0);
  checkMember='';
  waterTrial=true;
  await set({...account('water-desk','other',['water']),level:'L4'},['A']);
  await reveal('water');
  const recentQuery=requests.find(([_,url,scope,q])=>url==='/api/capacity/water/records'&&scope==='A'&&q.get('latest_only')==='1')?.[3];
  assert.equal(recentQuery?.get('start_date'),'2026-10-20');
  assert.equal(recentQuery?.get('end_date'),'2026-11-18');
  await closeWhileReading('water','工作台验收水表',url=>url.pathname==='/api/capacity/water/records/water-home');
  await reveal('water');
  await task('工作台验收水表').click();
  const input=dialog('工作台验收水表').getByLabel('本次水表读数',{exact:true});
  await input.fill('1250');
  await input.press('Enter');
  await dialog('工作台验收水表').getByText('隔离保存失败',{exact:false}).waitFor();
  assert.equal(await input.inputValue(),'1250');
  await input.press('Enter');
  await dialog('工作台验收水表').locator('.water-notice').filter({hasText:'已保存'}).waitFor();
  assert.equal(waterWrites.length,2);
  assert.equal(waterWrites[1].meter_value,1250);
  await closeTask('工作台验收水表');
  await tile('water').waitFor({state:'detached'});
  waterTrial=false;
  repairTrial=true;
  await page.setViewportSize({width:1440,height:900});
  await set(account('repair-desk','engineer',['repair_management']),['A']);
  await openQueue();
  const list=pop.getByRole('region',{name:'待办清单',exact:true});
  await tile('repair_management').waitFor();
  await settleQueue();
  const documentHeight=()=>page.evaluate(()=>document.documentElement.scrollHeight);
  const heightBeforeList=await documentHeight();
  await reveal('repair_management');
  await task('跨月待跟进项目').waitFor();
  assert(await list.evaluate(el=>el.scrollHeight>el.clientHeight),'a long group scrolls inside the popover');
  assert.equal(await documentHeight(),heightBeforeList,'a long group must not extend the document');
  await pop.press('Escape');
  await pop.waitFor({state:'hidden'});
  await todo.getByRole('button',{name:'今日',exact:true}).click();
  await reveal('repair_management');
  await task('今日测试维修21').waitFor();
  assert.equal(await list.getByRole('button',{name:/办理 今日测试维修/}).count(),21,'today view includes all loaded repair tasks');
  await absent('repair_management','跨月待跟进项目');
  await pop.press('Escape');
  await pop.waitFor({state:'hidden'});
  await todo.getByRole('button',{name:/^历史未完维修/}).click();
  await absent('repair_management','今日测试维修1');
  embeddedTest=true;
  const oldProjectRequest=page.waitForRequest(request=>{
    const url=new URL(request.url());
    return url.pathname==='/api/repair-management/records/old-repair'&&url.searchParams.get('scope')==='A';
  });
  await reveal('repair_management');
  await task('跨月待跟进项目').click();
  assert.equal(new URL((await oldProjectRequest).url()).searchParams.get('scope'),'A');
  historyClosed=true;
  await closeTask('跨月待跟进项目');
  // The completion happened in the fixture backend. Notify the desk just as a
  // verified write or server refresh would, with the case already closed.
  const refreshedRepairs=page.waitForResponse(response=>new URL(response.url()).pathname==='/api/repair-management/status');
  await page.evaluate(()=>window.dispatchEvent(new Event('clipflow-business-changed')));
  await refreshedRepairs;
  await todo.locator('.wb-task-tile[data-group="repair_management"][data-count="1"]').waitFor();
  await absent('repair_management','跨月待跟进项目');
  repairTrial=false;

  aggregateTrial=true;
  const scopePicker=page.getByLabel('工作台楼栋',{exact:true});
  const todayButton=todo.getByRole('button',{name:'今日',exact:true});
  await set({...account('both-aggregate','administrator',['maintenance']),level:'L0'},['CAMPUS','A','B','ALL']);
  await openQueue();
  for(const scope of ['CAMPUS','ALL','A']){
    await scopePicker.selectOption(scope);
    await todayButton.click();
    await reveal('notices:维保');
    await task('A楼今日进行中').waitFor();
    await task('跨楼进行中').waitFor();
    assert.equal(await task('B楼前期仍未结束').count(),scope==='A'?0:1);
    assert.equal(await task('已结束的旧通告').count(),0);
    assert.equal(await task('次日才开始的通告').count(),0);
  }
  await pop.press('Escape');
  await pop.waitFor({state:'hidden'});
  await period.getByRole('button',{name:'本周',exact:true}).click();
  await statusRow('次日才开始的通告').locator('.record-status[data-tone=planned]').waitFor();
  await set({...account('scoped-aggregate','manager',['maintenance']),level:'L1'},['CAMPUS','A','D']);
  await openQueue();
  await todayButton.click();
  await reveal('notices:维保');
  await task('A楼今日进行中').waitFor();
  await task('跨楼进行中').waitFor();
  await absent('notices:维保','B楼前期仍未结束');
  pausedReads=[];
  try {
    await set({...account('slow-sources','supervisor',['maintenance','event','risk_inspection']),level:'L3'},['A']);
    await reveal('notices:维保');
    await task('A楼今日进行中').waitFor({timeout:4000});
    assert(pausedReads.length>=2,'a slower event and risk request are still in flight when notices appear');
  } finally {
    const reads=pausedReads;
    pausedReads=undefined;
    reads.forEach(resolve=>resolve());
  }
  aggregateTrial=false;
  lateForecast=true;
  await page.clock.setSystemTime(new Date('2026-11-18T14:30:00Z'));
  await page.evaluate(()=>localStorage.setItem('clipflow:workspace-night-mode:visual-check','dark'));
  await set(account('visual-check','manager'),['A','B']);
  await page.setViewportSize({width:390,height:844});
  assert.equal(await page.locator('html').getAttribute('data-v2-theme'),'dark');
  await weatherKey.click();
  await trend.waitFor();
  await page.waitForFunction(()=>{
    const panel=document.querySelector('.workbench-forecast');
    const rect=panel?.getBoundingClientRect();
    return rect&&rect.left>=7&&rect.right<=innerWidth-7;
  });
  assert.equal(await trend.locator('.weather-point').count(),10,'the hourly window crosses midnight');
  const midnight=await trend.locator('.weather-point').nth(1).boundingBox();
  await trend.dispatchEvent('pointerdown',{pointerType:'touch',clientX:midnight.x+midnight.width/2,clientY:midnight.y+midnight.height/2});
  await trend.getByText('次日 00:00 · 13°C',{exact:true}).waitFor();
  missingWeather=true;
  await set(account('weather-gap','manager'),['A','B']);
  await weather.waitFor({state:'hidden'});
  await weatherKey.click();
  await page.waitForFunction(()=>document.querySelectorAll('.weather-plot .weather-point').length===9);
  assert.equal(await trend.locator('.weather-point').count(),9,'missing hours are not estimated');
  assert.equal(await trend.locator('polyline').count(),2,'a missing hour leaves a gap in the line');
  assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
  await openQueue();
  assert.ok(await tiles.first().evaluate(element=>element.getBoundingClientRect().height>=44));
  assert.deepEqual(requests.filter(([method,url])=>method!=='GET'&&!['/api/usage/events','/api/workbench/item-note/previews'].includes(url)).map(([method,url])=>[method,url]),[
    ['PATCH','/api/capacity/water/records/water-home'],['PATCH','/api/capacity/water/records/water-home'],
  ]);
  assert.deepEqual(unexpected,[]);
  assert.deepEqual(errors,[]);
  console.log('Workbench roles, responsive layouts, todo filters and pagination, exact record dispatch and completion refresh passed.');
  }
} catch(error){console.error((await page?.locator('main').innerText({timeout:1500}).catch(()=>''))?.slice(-3500));throw error;} finally { await browser?.close(); if(sourceMode)await server.close();else await new Promise(resolve=>server.httpServer.close(resolve)); }
