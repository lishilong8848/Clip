import {preview} from 'vite';
import {fileURLToPath} from 'node:url';
import {appendFile,mkdir,readFile} from 'node:fs/promises';
import path from 'node:path';
import {coreFixture} from './responsive-audit-core-fixtures.mjs';
import {collabFixture} from './responsive-audit-collab-fixtures.mjs';
import {accountFixture} from './responsive-audit-account-fixtures.mjs';
import {workspaceExtensionFixture} from './workspace-extension-fixtures.mjs';
import {toolFixture} from './responsive-audit-tool-fixture.mjs';
import {fixture as createStocktakeFixture} from '../stocktake-ui/test/host-ui.mjs';

// Development-only preview: every API is local fixture data, never a production proxy.
const root=fileURLToPath(new URL('..',import.meta.url));
const output=path.resolve(root,'../../../output/responsive-audit');
await mkdir(output,{recursive:true});
const modules=['event','maintenance','change','repair','polling','adjust','power','engineer_mop','repair_management','critical_guard','risk_inspection','tool_management','sops','pre_shift','daily_inspection','cold_source','eop_scenarios','documents','zhihang_data','notice_history','daily','cabinet','water','plan_convergence','drills','learning','knowledge','links','life_guide','signatures','handover','work_handover','assistant','accounts'];
const scopes=[{value:'ALL',label:'全部授权楼栋'},...['A','B','C','D','E','H','110'].map(value=>({value,label:value==='110'?'110站':value+'楼'}))];
modules.push('backend_status','handover_settings','mop_settings','feishu_settings','dingtalk_settings','release_journal','backend_diagnostics');
const user={open_id:'ou_responsive_fixture',name:'演示管理员',tool_management_enabled:true,level:'L0',category:'manager',category_label:'经理',role:'admin',can_manage_accounts:true,can_delete_business:true,modules,home_scope:'A',scopes:scopes.map(s=>s.value),login_method:'password'};
const layouts=new Map();
modules.push('notice_timeline','notice_time_edit','dingtalk_sync','usage_statistics','alarm_scan_status');
modules.push('inventory_stocktake','inventory_stocktake_manage');
const stocktake = createStocktakeFixture();
const panorama = process.env.RESPONSIVE_TODO_FIXTURE
  ? JSON.parse(await readFile(process.env.RESPONSIVE_TODO_FIXTURE,'utf8')) : null;
let server;
const api={name:'isolated-responsive-fixtures',configurePreviewServer(host){host.middlewares.use(async(req,res,next)=>{
  const url=new URL(req.url,'http://127.0.0.1');
  const ref=new URL(req.headers.referer||'http://127.0.0.1');
  const reply=payload=>{res.statusCode=payload.status||200;res.setHeader('Cache-Control','no-store');res.setHeader('Content-Type',payload.json?'application/json; charset=utf-8':payload.contentType||'text/plain; charset=utf-8');res.end(payload.json?JSON.stringify(payload.json):payload.body||'');};
  const ok=data=>reply({json:{ok:true,data}});
  if(url.pathname==='/__audit/stop'){ok({stopped:true});setTimeout(()=>server.httpServer.close(()=>process.exit()),20);return;}
  if(url.pathname.startsWith('/polling-work-order') && req.headers.accept?.includes('text/html'))return next();
  if(!url.pathname.startsWith('/api/')&&url.pathname!=='/workbench-lite'&&!url.pathname.startsWith('/polling-work-order'))return next();
  try{
    if (req.method==='GET' && url.pathname.startsWith('/api/inventory-management/stocktake/'))
      return await stocktake.handle(req,res);
    const chunks=[];for await(const chunk of req){chunks.push(chunk);if(chunks.reduce((n,c)=>n+c.length,0)>1024*1024)throw new Error('Fixture request exceeds 1 MiB');}
    const text=Buffer.concat(chunks).toString();
    const body=text&&req.headers['content-type']?.includes('application/json')?JSON.parse(text):{};
    if(url.pathname==='/api/usage/events' && req.method==='POST' && Array.isArray(body.events))return ok({accepted:body.events.length});
    if(process.env.RESPONSIVE_EXTERNAL_USER==='1'&&url.pathname==='/api/auth/status'){
      return ok({logged_in:true,user:{open_id:'ou_external_fixture',name:'外部演示账号',role:'building',level:'L4',
        enabled:true,login_method:'feishu',feishu_external:true,modules:[],scope_rules:[]},scope_options:[]});
    }
    if(url.pathname==='/api/personal-calendar'&&url.searchParams.get('view')==='shifts'){
      const month=url.searchParams.get('month');
      const day=new Date(Date.now()+8*3600000).toISOString().slice(0,10);
      const shifts={'白':{teams:['甲班'],count:4},'夜':{teams:['乙班'],count:3}};
      const byFloor=Object.fromEntries(['A','B','C','D','E','H','110'].map(code=>[code,shifts]));
      return ok({month,status:'ready',days:month===day.slice(0,7)?{[day]:byFloor}:{}});
    }
    if(url.pathname==='/api/workbench/item-note/previews' && req.method==='POST' && Array.isArray(body))return ok({notes:[]});
    if(url.pathname==='/api/usage/summary')return ok({start:'2026-12-01',end:'2026-12-07',rows:[]});
    if(url.pathname==='/api/notice-timeline')return ok({items:[],total:0,page:1,page_size:20,scope_options:scopes,profession_options:[],types:[],warnings:[]});
    if(url.pathname==='/api/dingtalk-sync')return ok({can_automate:false,preview:null,source:'',target:''});
    if(url.pathname.startsWith('/api/dingtalk-messages/')){
      const action=url.pathname.split('/').pop();
      const people=[{id:'fixture1',name:'演示值班员',org:'南通数据中心'},{id:'fixture2',name:'演示主管',org:'南通数据中心'}];
      const groups=['IDC 运维通告群','暖通设备维护','变更与检修协作','交接班工作群','园区巡检'].map((name,i)=>({id:'cid'+i,name,count:45-i*3}));
      const config={profiles:people,profile:body?.profile||'fixture1',rules:body?.rules||{cid0:{publishers:[],approvers:[]}},groups,revision:1,status:{cid0:{at:Date.now()/1000}}};
      if(action==='settings'||action==='groups'||action==='configure')return ok(config);
      if(action==='login'||action==='login-status')return ok({id:'fixture',state:'waiting',url:'https://example.invalid/fixture-only'});
      if(action==='login-cancel')return ok({state:'cancelled'});
      if(action==='members')return ok({members:people.map(p=>({...p,bot:false}))});
      if(action==='history'){
        const messages=['【设备轮巡】状态：开始\n【标题】B 楼辅助区域精密空调轮巡\n【内容】核对机组运行状态及回风温湿度。','可以操作。','收到，已通知现场值班人员。','【维保通告】状态：开始\n【名称】空调系统点检维护\n【进度】准备工作已完成，人员已就位。','现场检查中，预计 11:30 完成。'].map((text,i)=>({
          text,messageId:'m'+i,createTime:url.searchParams.get('day')+' '+['09:10:31','09:15:08','09:15:23','09:34:12','10:25:09'][i],
          sender:['B 楼值班员','设施工程师','演示值班员','A 楼值班员','演示值班员'][i],edits:i===4?[{text:'现场检查中',detected:'10:26:11'}]:[],mine:i===2||i===4,images:0}));
        messages[0].archivedField='实际开始时间';
        messages[1].quotedMessage=messages[0];return ok({messages,status:config.status});
      }
      return ok({});
    }
    if(url.pathname==='/api/admin/alarm-scan/status' && req.method==='GET')return ok({
      ready:true,reason:'隔离预览',signing_key_configured:true,feishu_configured:true,feishu_send_enabled:false,
      records_status:'available',sent_total:0,pending_total:0,recent_sent:[],recent_pending:[]});
    if(req.method==='GET'&&url.searchParams.has('desk_scopes')&&[
      '/api/drills/workbench','/api/capacity/water/records','/api/cabinet-power/batches','/api/critical-guard/tasks'
    ].includes(url.pathname)){
      const partitions={};
      for(const scope of url.searchParams.get('desk_scopes').split(',')){
        const one=new URL(url);
        one.searchParams.delete('desk_scopes');one.searchParams.set('scope',scope);
        const data=await (await fetch('http://127.0.0.1:'+req.socket.localPort+one.pathname+one.search)).json();
        partitions[scope]=data.ok?{scope,status:200,data:data.data}:{status:503};
      }
      return ok({partitions});
    }
    if(url.pathname==='/api/drills/workbench'){
      const date=new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Shanghai'}).format(new Date());
      return ok({scope:url.searchParams.get('scope'),date,month:date.slice(0,7),shift:'白',valid_until:new Date(Date.now()+3600000).toISOString(),items:[]});
    }
    if(url.pathname==='/api/personal-calendar' && url.searchParams.get('view')==='roster'){
      const scope=url.searchParams.get('scope'),date=new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Shanghai'}).format(new Date());
      const buildings=['H','A','B','C','D','E','110'].filter(code=>['ALL','CAMPUS',code].includes(scope));
      const shift=(name,first,second)=>({verified:true,date,shift:name,end:new Date(Date.now()+3600000).toISOString(),
        staff:buildings.map(scope=>({scope,people:[{name:first},{name:second}]}))});
      return ok({month:url.searchParams.get('month'),days:{},unavailable:[],handover:{
        current:shift('白','林晨','顾明远'),incoming:shift('夜','程晓月','周宇')}});
    }
    if(url.pathname==='/api/health')return reply({json:{ok:true,service:'clipflow_backend',instance_id:'responsive-isolated-preview'}});
    if(url.pathname==='/api/signatures/management/request' && req.method==='GET' && req.headers['x-signature-token']==='fixture-sign-token')
      return ok({request_id:'fixture-request',name:'隔离签名人员',building:'A楼',status:'sent'});
    if(url.pathname==='/api/polling-work-orders/session' && req.method==='GET' && url.searchParams.get('token')==='fixture_token')
      return ok({title:'隔离轮巡工单',role:'operator',role_label:'操作人',state:'active',version:1,current_run_index:1,
        assigned_person:{name:'值班人员'},work_orders:[{run_index:1,label:'核验仪表',state:'active',step_count:1,completed_steps:0,selectable:true}],
        steps:[{run_index:1,step_index:1,step_key:'demo',position:'current',operator_required:true,content:'核对现场仪表',photos:[]}]});
    if(panorama&&url.pathname==='/api/personal-todos/panorama'){
      return ok(panorama[url.searchParams.get('scope')]||{items:[],partial:false});
    }
    if(panorama&&url.pathname==='/api/signatures/management/account')
      return ok({person:{is_self:true,building:'南通A楼',signature_status:'resign'}});
    if(panorama&&url.pathname==='/api/auth/status'){
      const selected=scopes.filter(s=>['ALL','A','B'].includes(s.value));
      return ok({logged_in:true,user:{...user,open_id:'ou_Todo',name:'工作台验收',category:'manager',level:'L1',role:'building',
        modules:['signatures'],home_scope:'A',can_manage_accounts:false,tool_management_enabled:false,panorama_todos_enabled:true},
        scope_options:selected,allowed_scopes:selected.map(s=>s.value),default_scope:'ALL'});
    }
    if(url.pathname==='/api/auth/status'){
      const login=ref.searchParams.get('__audit')==='login',guest=ref.searchParams.get('__audit')==='guest';
      const visibleScopes=login?[]:guest?scopes.filter(s=>s.value==='A'):scopes;
      const visitor={open_id:'fixture-guest',name:'访客',role:'guest',modules:['cabinet'],home_scope:'A',scopes:['A']};
      return ok({logged_in:!login,user:login?{}:guest?visitor:user,scope_options:visibleScopes,allowed_scopes:visibleScopes.map(s=>s.value),default_scope:'A',login_url:'/api/auth/login'});
    }
    if(url.pathname.startsWith('/api/workspace-layouts/')){
      const saved=layouts.get(url.pathname)||{revision:0,value:null};
      if(req.method==='GET')return ok(saved);
      const following={revision:saved.revision+1,value:body.value};layouts.set(url.pathname,following);return ok(following);
    }
    for(const fixture of [toolFixture,workspaceExtensionFixture,accountFixture,coreFixture,collabFixture]){
      const result=await fixture({url,method:req.method,body});if(result)return reply(result);
    }
    await appendFile(path.join(output,'unhandled.jsonl'),JSON.stringify({path:url.pathname,query:url.search,method:req.method,page:ref.pathname+ref.search})+'\n');
    return reply({status:503,json:{ok:false,error:'隔离预览尚未配置此接口：'+url.pathname}});
  }catch(error){console.error(url.pathname,error);return reply({status:500,json:{ok:false,error:'隔离预览数据错误：'+error.message}});}
});}};
server=await preview({root,configFile:false,plugins:[api],logLevel:'error',build:{outDir:process.env.RESPONSIVE_BUILD_DIR||'dist'},preview:{host:'127.0.0.1',port:Number(process.env.RESPONSIVE_PORT||14536),strictPort:true}});
console.log('ISOLATED_PREVIEW http://127.0.0.1:'+server.httpServer.address().port);
process.on('SIGINT',()=>server.httpServer.close(()=>process.exit()));
