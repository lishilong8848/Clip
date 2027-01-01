import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';
import { createServer } from 'vite';

const root = fileURLToPath(new URL('..', import.meta.url));
// Vite dev bypasses the entry HTML. Keep its native navigation guards for the legacy-to-V2 redirect.
const navigationGuard = (await readFile(root+'index.html','utf8')).match(/<script>[^]*?<\/script>/)[0];
const eventId = 'web_' + 'a'.repeat(32);
const otherId = 'web_' + 'b'.repeat(32);
const time = 1797000000;
const point = '测试区/模拟测点';
const body = '【事件通告】状态：新增\n【标题】{楼栋}楼{事件等级}级事件通报\n【来源】{来源}\n【时间】{时间}\n【概述】{告警内容}\n【影响】待核实\n【进展】待核查';
function sample(scope, i) {
  return { key:scope+i, id:'fixture-'+i, point, content:'隔离告警'+i, time:time+i,
    level:2, is_recover:i===9, trigger_value:0, state:'试运行', reason:'不发送',
    ...(i===9 ? {recover_time:time+35} : {}),
    ...(scope==='B' && i===10 ? {event_id:eventId, text:'【事件通告】状态：新增\n【标题】B楼I2级事件通报\n【概述】原始告警'} : {}) };
}
function fixture() {
  return {
    revision:8, enabled:false, auto_send:true, auto_feishu:false, bridge_ready:true, routes:{}, rules:[],
    scopes:['A','B','110'], specialties:['电气','暖通'], levels:['I3','I2'], sources:['动环','现场'],
    robots:[{id:'bot-a',name:'甲组',scopes:['A']},{id:'bot-b',name:'乙组',scopes:['B']},{id:'bot-all',name:'通用组',scopes:[]}],
    templates:[{id:'test_tpl',name:'初始模板',body}],
    samples:['A','B'].map(scope=>({scope,sampled_at:Math.floor(Date.now()/1000)-(scope==='A'?90:0),rows:Array.from({length:11},(_,i)=>sample(scope,i))})),
    history:[{...sample('B',10),scope:'B',delivery:'部分发送失败',count:3,sync_state:'retry',target_record_id:'recFixture'}],
  };
}
const button = (root,name) => root.getByRole('button',{name,exact:true});
const field = (root,name) => root.getByLabel(name,{exact:true});
async function run(v2, browser) {
  const shell = v2?'workspace-v2':'legacy';
  const entry = v2 ? "import { mountWorkspace } from '/src/workspace-v2/main.ts';mountWorkspace();" : "import '/src/main.ts';";
  const html = '<!doctype html><html lang="zh"><head><meta charset="utf-8">'+navigationGuard+'</head><body><div id="app"></div><script type="module">'+entry+'</script></body></html>';
  const server = await createServer({
    root, configFile:root+(v2?'vite.workspace-v2.config.ts':'vite.config.ts'), base:'/', envFile:false, publicDir:false,
    logLevel:'error', cacheDir:'node_modules/.vite-alarm-auto-'+shell,
    server:{host:'127.0.0.1',port:0,hmr:false,proxy:{}},
    optimizeDeps:{noDiscovery:true,include:['vue','naive-ui','lucide-vue-next','@tanstack/vue-virtual','dompurify','marked','gridstack']},
    plugins:[{name:'isolated-alarm-auto',configureServer(vite){
      vite.middlewares.use(async (req,res,next)=>{
        const path=new URL(req.url,'http://localhost').pathname;
        if(path.startsWith('/api/')){res.writeHead(403);res.end();return;}
        if(!['/assets/workspace-v2/index.html','/admin/settings','/workbench-lite'].includes(path))return next();
        res.setHeader('Content-Type','text/html; charset=utf-8');
        const entryHtml = v2 && path==='/workbench-lite' ? html.replace(entry,"import '/src/main.ts';") : html;
        res.end(await vite.transformIndexHtml(path,entryHtml));
      });
    }}],
  });
  const page = await browser.newPage({viewport:{width:1440,height:960},serviceWorkers:'block',reducedMotion:'reduce'});
  const errors=[], writes=[], reads=[], unexpected=[];
  page.on('pageerror',error=>errors.push(error.message));
  page.setDefaultTimeout(12000);
  let status=fixture(), role='admin', grants=['alarm_scan_status','event'], reject=false;
  const devices=[{fingerprint:'0123456789ABCDEF',address:'192.0.2.8'},{fingerprint:'FEDCBA9876543210',address:'192.0.2.9'}];
  let waitPair, rejectPair=false;
  const original={event_id:eventId,auto_alarm:true,auto_count:3,auto_delivery:'部分发送失败',state:'active',
    text:'模拟原单正文',metadata:{summary:'目标事件',building:'B',specialty:'暖通',level:'I3'},sync_state:'retry',
    delivery:{operation_id:'op-test',state:'failed',action:'start',targets:[{channel:'dingtalk',state:'failed',name:'乙组'}]}};
  const other={event_id:otherId,state:'active',text:'非目标事件正文',metadata:{summary:'另一张事件',building:'B'}};
  const scopes=status.scopes.map(value=>({value,label:value==='110'?'110站':value+'楼'}));
  try {
    await server.listen();
    const origin='http://127.0.0.1:'+server.httpServer.address().port;
    function address(path) {
      const url=new URL(path,origin);
      if(v2){url.searchParams.set('__page',url.pathname);url.pathname='/assets/workspace-v2/index.html';}
      else url.searchParams.set('frontend','legacy');
      return url.href;
    }
    await page.route('**/*',async route=>{
      const req=route.request(), url=new URL(req.url()), path=url.pathname;
      if(url.origin!==origin)return route.abort();
      if(!path.startsWith('/api/'))return route.continue();
      const ok=data=>route.fulfill({json:{ok:true,data}});
      const fail=error=>route.fulfill({json:{ok:false,error}});
      if(path==='/api/usage/events')return ok({accepted:1});
      if(req.method()==='GET'){
        reads.push(url);
        if(path==='/api/auth/status')return ok({logged_in:true,default_scope:'B',scope_options:scopes,
          user:{name:'模拟管理员',open_id:'ou_fixture',role,level:role==='admin'?'L0':'L4',category:'manager',home_scope:'B',scope_rules:status.scopes,modules:grants}});
        if(path==='/api/alarm-auto/status')return ok(status);
        if(path==='/api/alarm-auto/firsts'){
          assert.equal(url.searchParams.get('scope'),'A');
          return ok({items:[{scope:'A',channel:'Qt',time,body,title:'A楼试验设备',source:'动环',
            summary:'一号输送机温度高',impact:'原影响记录',progress:'上次进展'}]});
        }
        if(path==='/api/health')return route.fulfill({json:{ok:true,service:'clipflow_backend',instance_id:'fixture'}});
        if(path==='/api/personal-calendar')return ok({day:new Date(Date.now()+8*3600000).toISOString().slice(0,10),seal_status:'ready',seal_windows:[]});
        if(path==='/api/workbench-events')return ok({user_id:'fixture',scopes:status.scopes,levels:status.levels,sources:status.sources,
          specialties:status.specialties,robots:[],items:[other,original],can_delete:false,imported:0});
        if(path.startsWith('/api/alarm-auto/'))unexpected.push(path);
        return ok({items:[],records:[],stats:{},scope_options:scopes,scope:'B',total:0});
      }
      if(req.method()!=='POST'||!['/api/alarm-auto/pair','/api/alarm-auto/preview','/api/alarm-auto/replay','/api/alarm-auto/settings','/api/alarm-auto/switch','/api/alarm-auto/manual','/api/workbench-events/retry','/api/workbench-events/send'].includes(path)){
        unexpected.push(req.method()+' '+path);return route.abort();
      }
      const payload=req.postDataJSON();
      writes.push({path,payload});
      if(path==='/api/alarm-auto/pair'){
        await waitPair;
        if(rejectPair)return fail('fixture-internal-detail');
        const approve=payload.action==='approve';
        const paired=devices.find(device=>device.fingerprint===payload.fingerprint);
        if(!paired||(!approve&&status.enabled))return fail('设备状态无效');
        const data={pairing:approve?{mode:'auto',paired}:{mode:'auto',pending:[]},bridge_ready:approve};
        Object.assign(status,data);
        return ok(data);
      }
      if(path==='/api/alarm-auto/preview')return ok({matched:true,reason:'命中样本',text:'模拟文本 <script>离线</script>'});
      if(path==='/api/alarm-auto/replay')return ok({revision:status.revision,rows:Array.from({length:13},(_,i)=>
        ({...sample('B',i),scope:'B',matched:i!==0,reason:i===0?'命中排除词':i===1?'同优先级规则冲突':''}))});
      if(path==='/api/alarm-auto/switch'){
        assert.equal(payload.revision,status.revision);
        const {confirm_auto,...changes}=payload;
        status={...status,...changes,revision:status.revision+1};
        return ok(status);
      }
      if(path==='/api/alarm-auto/manual'){
        assert.equal(payload.key,'B8');
        assert.equal(payload.send_feishu,true);
        assert.deepEqual(payload.details,{level:'I2',specialty:'暖通',event_source:'动环'});
        if(payload.preview)return ok({status:'preview',text:'隔离首报预览',dingtalk:['乙组'],feishu:'隔离事件群',confirmation:'fixture-preview'});
        assert.equal(payload.confirmation,'fixture-preview');
        return ok({status:'accepted',event_id:eventId});
      }
      if(path==='/api/alarm-auto/settings'){
        if(reject)return fail('版本不匹配');
        const {confirm_auto,...cfg}=payload;
        status={...status,...cfg,revision:status.revision+1};
        return ok(status);
      }
      if(path.endsWith('retry'))original.delivery.state='sent';
      if(path.endsWith('send')){original.text=payload.text;if(payload.action==='end')original.state='ended';}
      return ok(original);
    });
    const admin='/admin/settings?tab=alarm-auto';
    const go=path=>page.goto(address(path),{waitUntil:'commit',timeout:45000});
    const section=page.locator('.alarm-auto');
    const click=name=>button(section,name).click();
    const confirm=name=>button(page.getByRole('dialog'),name).click();
    const pending=()=>writes.filter(row=>row.path.endsWith('settings'));
    await page.addInitScript(()=>{
      Object.defineProperty(navigator,'clipboard',{value:{writeText:async text=>{window.__notice=text}}});
    });
    await go(admin);
    await section.locator('.aa-record').first().waitFor({timeout:45000});
    assert.equal(await section.locator('.aa-record').count(),20);
    assert.equal(await section.getByText('触发值 0',{exact:true}).count(),20);
    await section.getByText('暂未收到采样').waitFor();
    assert.equal(await section.getByText(/采集超时/).count(),1);
    assert.equal(await section.getByText(/恢复 .*22:40:35/).count(),2);
    if (v2) {
      const branch = page.locator('#nav-panel-administration .topnav-branch').filter({hasText:'消息推送'});
      const keys = await branch.locator('[data-nav-entry]').evaluateAll(nodes=>nodes.map(n=>n.dataset.navEntry));
      assert(keys.includes('settings:alarm-scan') && keys.indexOf('settings:alarm-auto')===keys.indexOf('settings:alarm-scan')+1);
      assert(await branch.locator('[data-nav-entry="settings:alarm-auto"]').isEnabled());
    } else await button(page.locator('#admin-other-settings'),'告警自动通报').waitFor();
    await click('B楼');
    assert.equal(await section.getByText(/采集超时/).count(),0);
    assert.equal(await section.locator('.aa-record').count(),10);
    assert.equal(await section.getByText('隔离告警0',{exact:true}).count(),0);
    const alarmSearch=field(section,'搜索告警');
    const copiesBefore=writes.length;
    await alarmSearch.fill('fixture-8');
    const only=section.locator('.aa-record');
    await button(only,'预览草稿').click();
    const preview=await only.locator('pre').innerText();
    assert.match(preview,/【标题】EA118机房B楼I3级事件通报[\s\S]*【时间】2026年12月11日 22:40[\s\S]*【概述】模拟测点 隔离告警8/);
    await button(only,'复制通告').click();
    assert.equal(await page.evaluate(()=>window.__notice),preview);
    await alarmSearch.fill('');
    await field(section,'恢复状态').selectOption('recovered');
    assert.equal(await only.count(),1);
    await field(section,'恢复状态').selectOption('');
    await click('处理记录');
    await button(only,'复制通告').click();
    assert.equal(await page.evaluate(()=>window.__notice),status.history[0].text);
    await click('实时告警');
    assert.equal(writes.length,copiesBefore);
    const master=section.getByRole('switch',{name:'自动通报总开关'});
    await master.click(); await confirm('取消');
    assert.equal(await master.getAttribute('aria-checked'),'false');
    assert.equal(writes.length,0);
    console.log(shell+' admin entry, samples, master cancel passed');
    await click('规则管理');
    await section.locator('details.aa-routes summary').click();
    const group=section.getByRole('group',{name:'B楼投递群'});
    assert.equal(await field(group,'甲组').count(),0);
    await field(group,'乙组').check();
    await click('新增规则');
    const recovery=name=>section.getByRole('radio',{name,exact:true});
    assert(await recovery('仅未恢复').isChecked());
    assert.equal(await button(section,'试运行').getAttribute('aria-pressed'),'true');
    await click('保存设置');await section.getByText('请填写规则名称。').waitFor();
    await field(section,'规则名称').fill('模拟规则');
    assert.equal(await section.getByText('请填写规则名称。').count(),0);
    for (const key of ['专业','事件等级','事件来源']) assert.equal(await field(section,key).inputValue(),'');
    await field(section.getByRole('group',{name:'匹配楼栋'}),'B楼').check();
    await field(section,'严重').check();
    await field(section,'测点').fill(point);
    await field(section,'测点匹配方式').selectOption('exact');
    await field(section,'告警内容').fill('隔离');
    await field(section,'专业').selectOption('暖通');
    await field(section,'事件等级').selectOption('I2');
    await field(section,'事件来源').selectOption('现场');
    await section.getByLabel('优先级').fill('12');
    await section.getByLabel('排除关键词').fill('维护\n\n屏蔽 ');
    await field(section,'告警样本').selectOption('B10');
    await click('模拟预览');
    await section.getByText('模拟文本 <script>离线</script>',{exact:true}).waitFor();
    await section.getByText('预计发送群 · B楼 → 乙组',{exact:true}).waitFor();
    assert.deepEqual(writes.map(v=>v.path),['/api/alarm-auto/preview']);
    const payload=writes[0].payload;
    assert.deepEqual(Object.keys(payload).sort(),['key','rule','template']);
    assert.equal(payload.key,'B10');assert.deepEqual(payload.template,status.templates[0]);
    assert.match(payload.rule.id,/^[a-zA-Z0-9_-]{8,64}$/);
    assert.deepEqual(payload.rule,{id:payload.rule.id,name:'模拟规则',mode:'trial',recover_mode:'active',priority:12,point,point_mode:'exact',
      content:'隔离',content_mode:'contains',scopes:['B'],exclude:['维护','屏蔽'],alarm_levels:[2],specialty:'暖通',
      level:'I2',event_source:'现场',template_id:'test_tpl'});
    await field(section,'告警样本').selectOption('B9');
    for(const [label,value] of [['仅已恢复','recovered'],['全部','all']]){
      await recovery(label).check();
      assert(await button(section,'自动').isDisabled());
      await click('模拟预览');
      await section.getByText(/预计发送群 · 无（告警已恢复/).waitFor();
      assert.equal(writes.at(-1).payload.rule.recover_mode,value);
    }
    assert.equal(pending().length,0);
    await recovery('仅未恢复').check();
    await field(section,'告警样本').selectOption('B10');
    await click('模拟预览');await section.getByText('预计发送群 · B楼 → 乙组',{exact:true}).waitFor();
    await click('保存设置');await section.getByText('设置已保存').waitFor();
    assert.deepEqual(pending()[0].payload,{revision:8,enabled:false,auto_send:true,auto_feishu:false,routes:{B:['bot-b']},rules:[payload.rule],templates:[payload.template],confirm_auto:false});
    await click('自动');await page.getByRole('dialog').getByText(/请先模拟命中并核对首报/).waitFor();await confirm('取消');
    assert.equal(await button(section,'试运行').getAttribute('aria-pressed'),'true');
    await click('自动');await confirm('确认设为自动');
    await master.click();await page.getByRole('dialog').getByText(/当前编辑仍保留/).waitFor();await confirm('确认开启');
    await section.getByText('告警接收已开启').waitFor();
    assert.equal(writes.at(-1).path,'/api/alarm-auto/switch');
    assert.equal(await master.getAttribute('aria-checked'),'true');
    assert.equal(pending().length,1);
    assert.equal(await button(section,'自动').getAttribute('aria-pressed'),'true');
    await master.click();
    await section.getByText('已停止接收和识别外网端告警',{exact:true}).last().waitFor();
    assert.equal(await master.getAttribute('aria-checked'),'false');
    assert.equal(pending().length,1);
    await master.click();await confirm('确认开启');
    await section.getByText('告警接收已开启').waitFor();
    await click('保存设置');await confirm('确认并保存');await section.getByText('设置已保存').waitFor();
    assert.equal(pending()[1].payload.enabled,true);assert.equal(pending()[1].payload.confirm_auto,true);
    assert.equal(pending()[1].payload.rules[0].mode,'auto');
    assert(await recovery('仅已恢复').isDisabled());assert(await recovery('全部').isDisabled());
    await field(group,'乙组').uncheck();
    await click('保存设置');
    await section.getByText(/B楼需配置可用的钉钉投递群/).waitFor();
    await field(group,'通用组').check();
    await click('保存设置');
    await page.getByRole('dialog').getByText(/B楼 → 通用组/).waitFor();
    await confirm('取消');
    assert.equal(pending().length,2);
    await field(group,'通用组').uncheck();await field(group,'乙组').check();
    await click('模板');
    assert(await button(section,'删除模板').isDisabled());
    const editor=field(section,'模板正文');
    const format=field(section,'首报样本格式'), writesBeforeFormat=writes.length;
    assert.match(await format.innerText(),/【标题】B楼I2级事件通报/);
    await editor.fill(body+'\n{错误字段}');
    await click('保存设置');assert.equal(pending().length,2);
    await editor.fill(body+' ');
    await button(section,'{触发值}').click();
    assert.equal(await editor.inputValue(),body+' {触发值}');
    assert.match(await format.innerText(),/【进展】待核查 0/);
    await field(section,'模板告警样本').selectOption('A10');
    assert.match(await format.innerText(),/【标题】A楼I2级事件通报/);
    assert.equal(writes.length,writesBeforeFormat);
    await field(section,'模板告警样本').selectOption('B10');
    await click('保存设置');await confirm('取消');
    assert.equal(pending().length,2);
    await click('保存设置');await confirm('确认并保存');await section.getByText('设置已保存').waitFor();
    assert.equal(pending().at(-1).payload.confirm_auto,true);
    assert.equal(pending().at(-1).payload.templates[0].body,body+' {触发值}');
    await click('新增模板');await field(section,'模板名称').fill('临时模板');
    await click('删除模板');await confirm('删除');
    await click('规则管理');
    const name=field(section,'规则名称');
    await name.fill('保留我的草稿');
    await click('处理记录');await click('打开原单');await confirm('取消');
    await click('规则管理');assert.equal(await name.inputValue(),'保留我的草稿');
    reject=true;await click('保存设置');await confirm('确认并保存');
    await section.getByText('版本不匹配').waitFor();
    assert.equal(await name.inputValue(),'保留我的草稿');
    reject=false;
    await click('处理记录');
    status.revision++;
    await page.evaluate(()=>document.dispatchEvent(new Event('visibilitychange')));
    await section.getByText(/其他管理员已更新配置/).waitFor();
    assert(await button(section,'保存设置').isDisabled());
    await click('规则管理');
    assert.equal(await name.inputValue(),'保留我的草稿');
    await click('刷新');await confirm('放弃修改并刷新');
    await section.getByText('有未保存的修改').waitFor({state:'hidden'});
    assert.equal(await name.inputValue(),'模拟规则');
    await click('处理记录');
    await section.getByText('部分发送失败 · 多维资料待重试').waitFor();
    await click('选作样本');assert.equal(await field(section,'告警样本').inputValue(),'B10');
    await click('处理记录');await click('打开原单');
    console.log(shell+' rule, template, simulation, confirmations and conflict checks passed');
    const card=page.locator('.raw-event-card:visible');
    await card.getByText('模拟原单正文',{exact:true}).waitFor();
    assert.equal(await card.count(),1);
    assert.equal(await page.getByText('非目标事件正文',{exact:true}).count(),0);
    assert.equal(new URL(page.url()).searchParams.get('alarm_event_id'),eventId);
    await card.getByText(/告警自动通报 · 3 次 · 部分发送失败 · 多维资料待重试/).waitFor();
    assert(reads.some(u=>u.pathname==='/api/workbench-events'&&u.searchParams.get('event_id')===eventId&&u.searchParams.get('scope')==='B'));
    await button(page,'返回事件列表').click();
    if(v2)await page.locator('.evt-index-rows').getByText('目标事件').click();
    if(v2)await page.locator('.evt-index-rows').getByText(/告警自动通报 · 3 次 · 部分发送失败/).waitFor();
    await button(page,'打开原单').click();
    await button(page,'返回事件列表').waitFor();
    const retry=button(card,'重试未送达的群');
    await retry.click();await retry.waitFor({state:'hidden'});
    assert.deepEqual(writes.at(-1),{path:'/api/workbench-events/retry',payload:{scope:'B',event_id:eventId,operation_id:'op-test',confirm_uncertain:false}});
    for (const [action,label] of [['update','更新'],['end','结束']]) {
      await button(card,label).click();
      await card.locator('textarea').first().fill('模拟'+label);
      await button(card,'发送'+label).click();
      await card.getByText('模拟'+label,{exact:true}).waitFor();
      const submission=writes.at(-1);
      assert.equal(submission.path,'/api/workbench-events/send');
      assert.equal(submission.payload.action,action);assert.equal(submission.payload.event_id,eventId);
    }
    const direct='/workbench-lite?work_type=event&scope=B&alarm_event_id=';
    await go(direct+'web_'+'c'.repeat(32));
    await page.getByText('当前范围内找不到这条事件通告。').waitFor();
    assert.equal(await card.count(),0);
    await go(direct+'bad-id');
    await page.getByText('事件编号无效，请核对原单链接。').waitFor();
    assert.equal(await card.count(),0);
    await page.goto(v2 ? origin+direct+eventId : address(direct+eventId),{waitUntil:'domcontentloaded'});
    await card.getByText('模拟结束',{exact:true}).waitFor();
    assert.equal(new URL(page.url()).searchParams.get('alarm_event_id'),eventId);
    assert.equal(await button(card,'更新').count(),0);
    const panel=section.locator('.aa-devices');
    const pairWrites=()=>writes.filter(w=>w.path==='/api/alarm-auto/pair').map(w=>w.payload);
    status={...fixture(),pairing:{mode:'manual'}};
    await go(admin);await section.getByText('沿用原配置，无需配对').waitFor();
    assert.equal(await panel.count(),0);
    status.pairing={mode:'invalid'};status.bridge_ready=false;
    await click('刷新');await section.getByText(/接入配置异常/).waitFor();
    assert(await master.isDisabled());assert.equal(await panel.count(),0);
    status.pairing={mode:'auto'};
    await click('刷新');await panel.getByText(/等待外网端/).waitFor();
    assert(await button(panel,'确认设备').isDisabled());
    assert(await button(panel,'刷新申请').isEnabled());
    status.pairing.pending=[...devices,{fingerprint:'malformed',address:'fixture-invalid'}];
    await click('刷新');await panel.getByText(devices[1].fingerprint).waitFor();
    await panel.getByText(/外网端系统日志/).waitFor();
    assert.equal(await panel.locator('input,textarea').count(),0);
    assert.equal(await button(panel,'确认设备').count(),2);
    assert.equal(await panel.getByText('malformed').count(),0);
    await page.setViewportSize({width:375,height:812});
    const fits=()=>panel.evaluate(el=>el.scrollWidth<=el.clientWidth+1 && [...el.querySelectorAll('button,code')].every(node=>{
      const r=node.getBoundingClientRect();return r.width>0&&r.left>=0&&r.right<=innerWidth+1;
    }));
    await page.waitForFunction(()=>innerWidth===375);
    assert(await fits(),'phone device codes and buttons must fit');
    const chosen=panel.getByRole('group',{name:'设备 '+devices[1].fingerprint});
    const approve=button(chosen,'确认设备');
    await approve.click();
    await page.getByRole('dialog').getByText(/FEDCBA9876543210/).waitFor();
    await page.getByRole('dialog').getByText(/192\.0\.2\.9/).waitFor();
    await confirm('取消');assert.equal(pairWrites().length,0);
    await page.setViewportSize({width:1440,height:960});
    await click('规则管理');await click('新增规则');await name.fill('配对期间保留此草稿');
    assert(await button(section,'自动').isDisabled());
    const settingsBefore=pending().length;
    rejectPair=true;await approve.click();await confirm('确认接入');
    await panel.getByText(/设备状态待核对/).waitFor();
    assert(await approve.isDisabled());assert.equal(await section.getByText(/fixture-internal-detail/).count(),0);
    rejectPair=false;await click('刷新设备状态');
    let finishPair;
    waitPair=new Promise(resolve=>{finishPair=resolve;});
    await approve.click();
    const sent=page.waitForRequest(r=>r.url().endsWith('/api/alarm-auto/pair'));
    await button(page.getByRole('dialog'),'确认接入').evaluate(el=>{el.click();el.click();});
    await sent;
    assert(await approve.isDisabled());assert(await button(section,'保存设置').isDisabled());
    finishPair();await panel.getByText('已配对',{exact:true}).waitFor();
    assert.deepEqual(pairWrites(),Array(2).fill({action:'approve',fingerprint:devices[1].fingerprint}));
    assert.equal(await name.inputValue(),'配对期间保留此草稿');
    assert.equal(await master.getAttribute('aria-checked'),'false');
    assert.equal(await button(section,'试运行').getAttribute('aria-pressed'),'true');
    const revoke=button(panel,'撤销配对');
    await revoke.click();await confirm('取消');assert.equal(pairWrites().length,2);
    await revoke.click();await confirm('确认撤销');
    await panel.getByText(/等待外网端/).waitFor();
    assert.deepEqual(pairWrites().at(-1),{action:'revoke',fingerprint:devices[1].fingerprint});
    assert.equal(await name.inputValue(),'配对期间保留此草稿');
    assert.equal(pending().length,settingsBefore);
    assert(await master.isDisabled());await section.getByText('请先核实告警联动设备').waitFor();
    Object.assign(status,{enabled:true,bridge_ready:true,pairing:{mode:'auto',paired:devices[0]}});
    await click('刷新');await confirm('放弃修改并刷新');await revoke.waitFor();
    assert(await revoke.isDisabled());
    await master.click();await section.getByText('告警接收已关闭',{exact:true}).waitFor();
    assert(await revoke.isEnabled());assert.equal(pairWrites().length,3);
    assert.deepEqual(Object.keys(writes.at(-1).payload).sort(),['confirm_auto','enabled','revision']);
    Object.assign(status,{enabled:false,bridge_ready:false,pairing:{mode:'auto',paired:devices[0],host_changed:true}});
    await click('刷新');await panel.getByText('原配对已失效').waitFor();
    assert(await master.isDisabled());assert(await revoke.isEnabled());
    Object.assign(status,{enabled:true,pairing:{mode:'auto',pending:[devices[0]]}});
    await click('刷新');await panel.getByText(/接入前请关闭/).waitFor();
    assert(await button(panel,'确认设备').isDisabled());
    assert.equal(pairWrites().length,3);
    console.log(shell+' device confirmation, duplicate prevention, saved switch, draft and phone checks passed');
    status=fixture();
    status.routes={A:['bot-a'],B:['bot-b']};
    for(const group of status.samples)for(const r of group.rows) r.point=group.scope+'区/输送机'+r.id.slice(8);
    await go(admin);
    await section.locator('.aa-record').first().waitFor();
    await click('B楼');
    await button(section,'用此告警建规则').first().click();
    await section.getByText(/已按样本生成试运行草稿/).waitFor();
    assert.equal(await field(section,'测点').inputValue(),'B区/输送机10');
    assert.equal(await field(section,'告警内容').inputValue(),'隔离告警10');
    assert.equal(await field(section,'测点匹配方式').inputValue(),'exact');
    assert(await field(section,'严重').isChecked());
    await field(section,'专业').selectOption('暖通');
    await field(section,'事件等级').selectOption('I3');
    await field(section,'事件来源').selectOption('动环');
    await field(section,'告警内容匹配方式').selectOption('all');
    await field(section,'告警内容').fill('隔离\n告警');
    await field(section,'测点匹配方式').selectOption('list');
    const search=field(section,'搜索测点');
    await search.fill('输送机1');
    await click('全选筛选结果（2）');
    await search.fill('输送机3');
    await click('全选筛选结果（1）');
    assert.equal(await field(section,'已选测点').inputValue(),'B区/输送机10\nB区/输送机1\nB区/输送机3');
    const beforeReplay=writes.length;
    await click('回放历史告警');
    await click('命中待核对 1');
    await section.getByText('同优先级规则冲突',{exact:true}).waitFor();
    await click('命中 12');
    await click('下一页');
    assert.equal(await section.locator('.aa-result').count(),2);
    assert.deepEqual(writes.slice(beforeReplay).map(w=>w.path),['/api/alarm-auto/replay']);
    await field(section,'目标楼栋').selectOption('A');
    await click('复制为试运行规则');
    assert.equal(await field(section,'已选测点').inputValue(),'');
    assert.equal(await button(section,'试运行').getAttribute('aria-pressed'),'true');
    await section.getByText('投递群 · A楼 → 甲组',{exact:true}).waitFor();
    await click('保存设置');
    await section.getByText('请至少选择或填写一个完整测点。',{exact:true}).waitFor();
    await section.getByRole('group',{name:'按楼栋管理'}).getByRole('button',{name:'A楼'}).click();
    await field(section,'A区/输送机10').check();
    await click('保存设置');
    await section.getByText('设置已保存').waitFor();
    const savedParts=pending().at(-1).payload;
    const [src,dst]=savedParts.rules;
    assert.notEqual(src.template_id,dst.template_id);
    assert.deepEqual(dst.scopes,['A']);
    assert.equal(src.point.split('\n').length,3);
    assert.equal(dst.point,'A区/输送机10');
    assert.equal(dst.mode,'trial');
    assert.deepEqual(savedParts.routes,{A:['bot-a'],B:['bot-b']});
    await click('模板');
    await click('从历史首报提取');
    await section.getByText('一号输送机温度高',{exact:true}).click();
    await click('生成独立模板');
    assert.equal(await editor.inputValue(),body);
    await field(section,'行业范例').selectOption('仓储冷链');
    await click('使用范例');
    assert.match(await editor.inputValue(),/库区监测.*\{触发值\}/);
    await click('保存设置');
    await section.getByText('设置已保存').waitFor();
    assert.deepEqual(status.templates.at(-1).scopes,['A']);
    await section.getByRole('group',{name:'按楼栋管理'}).getByRole('button',{name:'B楼'}).click();
    assert.equal(await section.locator('.aa-list>button').count(),1);
    assert.equal(status.templates[0].body,body);
    console.log(shell+' 样本建规则、按楼筛选、批量选择、关键词、跨楼复制、只读回放、历史提取及行业范例通过');
    status={...fixture(),enabled:true,routes:{B:['bot-b']}};
    await go(admin);await click('B楼');
    const auto=section.getByRole('switch',{name:'自动发送',exact:true});
    const autoFeishu=section.getByRole('switch',{name:'自动发送飞书群',exact:true});
    await autoFeishu.click();await confirm('确认开启');
    await section.getByText('自动发送飞书群已开启',{exact:true}).waitFor();
    await auto.click();await section.getByText('自动发送已关闭',{exact:true}).waitFor();
    assert.equal(await master.getAttribute('aria-checked'),'true');
    const selected=section.locator('.aa-record').filter({hasText:'隔离告警8'});
    status.samples[1].collection_issue='month_pending';
    await click('刷新');
    await section.getByText(/本月告警表尚未就绪/).waitFor();
    assert.equal(await button(selected,'手动发送').count(),0);
    delete status.samples[1].collection_issue;
    await click('刷新');
    await button(selected,'手动发送').click();
    const form=section.getByRole('form',{name:'手动首报'});
    await field(form,'事件等级').selectOption('I2');
    await field(form,'专业').selectOption('暖通');
    await field(form,'来源').selectOption('动环');
    assert.equal(await field(form,'本次同时发送飞书群').isChecked(),false);
    await field(form,'本次同时发送飞书群').check();
    await button(form,'预览首报').click();
    await form.getByText('隔离首报预览',{exact:true}).waitFor();
    const beforeCopy=writes.length;
    await button(form,'复制通告').click();
    assert.equal(await page.evaluate(()=>window.__notice),'隔离首报预览');
    assert.equal(writes.length,beforeCopy);
    await form.getByText(/钉钉 · 乙组.*飞书 · 隔离事件群/).waitFor();
    for(const width of [1440,768,375]){
      await page.setViewportSize({width,height:900});
      assert(await form.evaluate(el=>el.scrollWidth<=el.clientWidth+1 && el.getBoundingClientRect().right<=innerWidth+1));
    }
    await button(form,'确认发送').click();
    await page.waitForURL(url=>url.searchParams.get('alarm_event_id')===eventId);
    await page.getByText(original.text,{exact:true}).first().waitFor();
    console.log(shell+' 接收与发送独立、单次飞书选择、三种宽度、首报受理后跳转到事件通过');
    await page.setViewportSize({width:1440,height:960});
    const before=reads.filter(u=>u.pathname.startsWith('/api/alarm-auto/')).length;
    for(const adminRole of [false,true]){
      role=adminRole?'admin':'building';grants=adminRole?['event']:['alarm_scan_status','event'];
      await go(admin);
      await page.locator(v2?'.n-result':'.module-denied').waitFor();
      assert.equal(await section.count(),0);
    }
    assert.equal(reads.filter(u=>u.pathname.startsWith('/api/alarm-auto/')).length,before);
    assert.equal(writes.filter(v=>v.path.startsWith('/api/workbench-events/')).length,3);
    assert.deepEqual(unexpected,[]);
    assert.deepEqual(errors,[]);
    console.log(shell+' isolated alarm checks passed');
  } catch (cause) {
    console.error(shell, errors, unexpected, await page.locator('body').innerText().then(text=>text.slice(-650)).catch(()=>''));
    throw cause;
  } finally { await page.close();await server.close(); }
}
const browser=await chromium.launch({headless:true});
try { for(const v2 of [true,false])await run(v2,browser); }
finally { await browser.close(); }
