import assert from 'node:assert/strict';
import {mkdir} from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {chromium} from 'playwright';
import {createServer} from 'vite';

// Exercise both EOP timelines with the same isolated records.
const root=path.resolve(path.dirname(fileURLToPath(import.meta.url)),'..');
const workspace=process.env.EOP_WORKSPACE==='1',previewOnly=process.env.EOP_PREVIEW_ONLY==='1';
const output=path.resolve(root,'../../../build_output/eop-step-cards');await mkdir(output,{recursive:true});
const svg=label=>'<svg xmlns="http://www.w3.org/2000/svg" width="320" height="240"><rect width="320" height="240" fill="#dfe8f5"/><text x="16" y="128" font-size="24" fill="#22384f">'+label+'</text></svg>';
const detail={id:'s1',fields:{'场景名称':'冷却泵切换','场景编号':'EOP-001','专业':'暖通','系统/设备':'冷冻水','原优先级':'P0'},
 revision:'1',editable:true,options:{},readonly_fields:[],
 steps:[
  {key:'a',side:'field',text:'现场：确认冷冻泵运行状态与出口压力。\n1. 记录读数\n2、核对现场',images:['t1','t2']},
  {key:'b',side:'ecc',text:'H楼：观察电流回落。',images:['t3']},
  {key:'c',side:'field',text:'现场：恢复阀门开度并记录读数。',images:[]},
  {key:'d',side:'unassigned',text:'通知值班主管确认切换结果。',images:[]}],
 images:[{token:'t1',name:'泵组全景',url:'/img/pump'},{token:'t2',name:'压力表',url:'/img/gauge'},{token:'t3',name:'控制柜',url:'/img/panel'}]};
const deliveries=[];
const refreshes=[];
const cardOptions=[{id:'h-duty',name:'H楼值班账号',detail:''},{id:'original',name:'李世龙',detail:''},{id:'new',name:'隔离接收人',detail:'E楼'},
 ...Array.from({length:20},(_,i)=>({id:'person-'+i,name:'测试人员'+(i+1),detail:'D楼'}))];
let cardDefault=['h-duty','original'];
const server=await createServer({root,configFile:workspace?path.join(root,'vite.workspace-v2.config.ts'):undefined,
 cacheDir:path.join(root,'node_modules',workspace?'.vite-eop-v2':'.vite-eop-legacy'),
 ...(workspace?{optimizeDeps:{noDiscovery:true,include:['vue','naive-ui','lucide-vue-next']}}:{}),
 server:{host:'127.0.0.1',port:0},plugins:[{
 name:'eop-fixture',
 configureServer(s){
 s.middlewares.use('/api/',async(req,res)=>{
  const pathname=String(req.url||'').split('?')[0],ok=data=>{
   res.setHeader('Content-Type','application/json');res.end(JSON.stringify({ok:true,data}));
  };
  if(pathname==='/auth/status')return ok({logged_in:true,user:{open_id:'fixture-eop',name:'核对人员',role:'admin',level:'L0',modules:['eop_scenarios']},allowed_scopes:['D']});
  if(pathname==='/health')return ok({service:'clipflow_backend',instance_id:'eop-fixture'});
  if((pathname==='/eop-scenarios'||pathname==='/eop-scenarios/s1')&&String(req.url).includes('refresh=1'))refreshes.push(pathname);
  if(pathname==='/eop-scenarios/card-recipients'){
   if(req.method==='PUT'){
    let input='';for await(const chunk of req) input+=chunk;
    cardDefault=JSON.parse(input).recipient_ids;
   }
   return ok({options:cardOptions,recipient_ids:cardDefault,unavailable_count:0});
  }
  if(pathname==='/eop-scenarios')return ok({items:[{id:'s1',fields:detail.fields,has_steps:true,has_images:true}],updated_at:1});
  if(pathname==='/eop-scenarios/s1'){
   if(req.method==='PUT'){
    let input='';for await(const chunk of req) input+=chunk;
    const record={...detail,revision:'2',steps:JSON.parse(input).steps};
    return ok({saved:true,record});
   }
   return ok(detail);
  }
  if(pathname==='/eop-scenarios/s1/send-card'){
   let input='';for await(const chunk of req) input+=chunk;
   const request=JSON.parse(input);
   deliveries.push(request);
   return ok({recipients:request.recipient_ids.map(id=>{
    const {name}=cardOptions.find(person=>person.id===id);
    const failed=deliveries.length===1&&id==='original';
    return {id,name,sent:!failed,...(failed?{error:'模拟暂未发送'}:{})};
   })});
  }
  return ok({});
 });
 s.middlewares.use('/img/',(req,res)=>{res.setHeader('Content-Type','image/svg+xml');res.end(svg(decodeURIComponent((req.url||'').slice(1).split('?')[0])));});
 s.middlewares.use('/__eop_fixture',async(_req,res)=>{res.setHeader('Content-Type','text/html');res.end(await s.transformIndexHtml('/__eop_fixture',`<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"></head><body><div id="app"></div><script type="module">
 import {createApp,h} from 'vue'; import Page from '/src/components/EopScenarioPage.vue';
 ${workspace?"import '/src/workspace-v2/theme.ts'; import '/src/global.css'; import '/src/workspace-v2/workspace.css'; import '/src/workspace-v2/softInterface.css'; import '/src/workspace-v2/businessLayout.css'; document.documentElement.classList.add('workspace-v2');":''}
 createApp({setup(){return ()=>h('main',[h(Page)]);}}).mount('#app');
 if(new URLSearchParams(location.search).has('detail')) {
   const showCard=new URLSearchParams(location.search).has('card');
   function openWhenAvailable(find, then){
     const observer=new MutationObserver(()=>{
       const button=find();if(!button)return;
       observer.disconnect();button.dispatchEvent(new MouseEvent('click'));then?.();
     });
     observer.observe(document.getElementById('app'),{childList:true,subtree:true,attributes:true});
   }
   openWhenAvailable(()=>document.querySelector('.eop-list-row'),()=>{
     if(showCard)openWhenAvailable(()=>[...document.querySelectorAll('button')].find(button=>button.textContent.trim()==='发送飞书卡片'&&!button.disabled));
   });
 }
 </script></body></html>`));});
}}]});
await server.listen();
const url='http://127.0.0.1:'+server.httpServer.address().port+'/__eop_fixture';
if(previewOnly){
 console.log(url+'?detail=1&card=1');
 await new Promise(resolve=>server.httpServer.once('close',resolve));
 process.exit(0);
}
const browser=await chromium.launch({headless:true});
try{
 const page=await browser.newPage({viewport:workspace?{width:390,height:844}:{width:1440,height:900}});
 const errors=[];page.on('pageerror',e=>errors.push(e.message));
 await page.goto(url,{waitUntil:'domcontentloaded',timeout:90000});
 await page.locator('.eop-list-row').first().click({timeout:60000}).catch(async error=>{
   console.error((await page.locator('body').innerText()).slice(0,800),errors);
   throw error;
 });
 const steps=page.locator('.eop-step');
 await steps.first().waitFor({timeout:20000});
 assert.equal(await steps.count(),4);
 const send=page.getByRole('button',{name:'发送飞书卡片'});
 await send.click();
 const dialog=page.locator('.eop-card-dialog');
 const confirm=dialog.getByRole('button',{name:'确认发送',exact:true});
 await dialog.getByText('已选 2 / 23 人', {exact:false}).waitFor();
 assert.equal(deliveries.length,0,'打开接收人弹窗不会发送');
 await confirm.click();
 await page.getByText(/已送达 H楼值班账号.*李世龙.*模拟暂未发送/).waitFor();
 await confirm.click();
 await page.getByText(/飞书卡片已发送给 H楼值班账号、李世龙/).waitFor();
 assert.match(deliveries[0].delivery_id,/^[0-9a-f]{32}$/);
 assert.equal(deliveries[0].revision,detail.revision);
 assert.deepEqual(deliveries[1],deliveries[0]);
 await send.click();
 const people=dialog.locator('.n-select');
 await dialog.getByText('已选 2 / 23 人',{exact:false}).waitFor();
 await dialog.getByRole('button',{name:'清空',exact:true}).click();
 assert.equal(await confirm.isDisabled(),true);
 await people.click();
 await page.getByText('隔离接收人 · E楼',{exact:true}).last().click();
 await page.keyboard.press('Escape');
 await dialog.getByRole('button',{name:'保存为默认',exact:true}).click();
 await dialog.getByText('默认接收人已保存。',{exact:true}).waitFor();
 assert.equal(deliveries.length,2,'保存默认接收人不会发送');
 await dialog.getByRole('button',{name:'取消',exact:true}).click();
 await send.click();
 await dialog.getByText('已选 1 / 23 人',{exact:false}).waitFor();
 await dialog.screenshot({path:path.join(output,workspace?'recipients-workspace.png':'recipients-legacy.png')});
 await confirm.click();
 await page.getByText('飞书卡片已发送给 隔离接收人。',{exact:true}).waitFor();
 assert.deepEqual(deliveries[2].recipient_ids,['new']);
 await send.click();
 await dialog.getByRole('button',{name:'全选',exact:true}).click();
 await dialog.getByText('已选 23 / 23 人',{exact:false}).waitFor();
 await confirm.click();
 await page.getByText('飞书卡片已发送给 23 位接收人。',{exact:true}).waitFor();
 assert.deepEqual(deliveries.slice(3).flatMap(item=>item.recipient_ids),cardOptions.map(person=>person.id));
 assert.equal(deliveries[3].delivery_id,deliveries[4].delivery_id);
 const timeline=page.locator('.scene-timeline');
 assert.deepEqual(await steps.evaluateAll(items=>items.map(item=>item.dataset.side)),['field','ecc','field','unassigned']);
 assert.equal(await page.locator('.scene-step-card img').count(),3);
 for(const width of [320,390,1440]){
  await page.setViewportSize({width,height:900});
  const geometry=await timeline.evaluate(root=>{
   const track=root.querySelector('.scene-timeline-track');
   const bounds=track.getBoundingClientRect();
   const axis=getComputedStyle(track,'::before');
   const center=bounds.left+bounds.width/2;
   const rows=Array.from(track.children,row=>{
    const card=row.querySelector('.scene-step-card').getBoundingClientRect();
    const marker=row.querySelector('h3').getBoundingClientRect();
    return {
     side:card.right<marker.left?'left':card.left>marker.right?'right':'overlap',
     y:marker.top,
     centered:Math.abs((marker.left+marker.right)/2-center)<1,
     overflow:row.querySelector('.scene-step-card').scrollWidth>card.width+1,
    };
   });
   return {line:axis.width==='2px'&&Math.abs(parseFloat(axis.left)-bounds.width/2)<1,
           rows,scroll:document.documentElement.scrollWidth>innerWidth+1};
  });
  assert(geometry.line,`${width}px 连续中线居中`);
  assert.deepEqual(geometry.rows.map(row=>row.side),['left','right','left','right']);
  assert(geometry.rows.every((row,i,rows)=>row.centered&&!row.overflow&&(!i||row.y>rows[i-1].y)),`${width}px 步骤顺序及卡片宽度 ${JSON.stringify(geometry)}`);
  if(workspace&&width===390){
   const firstPhotos=await steps.first().locator('.scene-gallery figure').evaluateAll(cards=>cards.map(card=>card.getBoundingClientRect().top));
   assert.deepEqual(firstPhotos,[firstPhotos[0],firstPhotos[0]],'手机端两张缩略图在卡片内紧凑并排');
  }
  if(geometry.scroll){
   const outside=await page.locator('main *').evaluateAll(elements=>elements.filter(element=>{
    const box=element.getBoundingClientRect();
    return box.width&&box.right>innerWidth+1;
   }).slice(0,8).map(element=>[element.tagName,element.getAttribute('class'),Math.round(element.getBoundingClientRect().right)]));
   assert.fail(`${width}px 页面存在横向溢出 ${JSON.stringify(outside)}`);
  }
  if(workspace&&width!==320)await timeline.screenshot({path:path.join(output,width===390?'workspace-phone.png':'workspace-desktop.png')});
 }
 if(workspace){
  assert.equal(await page.locator('.scene-desk').count(),1,'实际使用新版模板');
  await Promise.all([
   page.waitForResponse(response=>response.url().includes('/eop-scenarios/s1?refresh=1')),
   page.getByRole('button',{name:'刷新',exact:true}).click(),
  ]);
  assert.deepEqual(refreshes,['/eop-scenarios/s1'],'刷新详情不重拉列表');
  await page.getByRole('button',{name:'预览 泵组全景',exact:true}).click();
  const original=page.locator('.scene-lightbox img');
  await original.waitFor();
  assert.equal(await original.getAttribute('src'),'/img/pump?original=1');
  await page.keyboard.press('Escape');
  await original.waitFor({state:'hidden'});
  await page.getByRole('button',{name:'编辑场景'}).click();
  await page.setViewportSize({width:320,height:760});
  await page.getByRole('combobox',{name:'第 4 步执行方',exact:true}).selectOption('field');
  assert.equal(await timeline.locator('.scene-step-card').evaluateAll(cards=>cards.every(card=>card.scrollWidth<=card.clientWidth+1)),true,'窄屏编辑按钮不溢出卡片');
  await page.getByRole('button',{name:'保存修改'}).click();
  await page.getByText('记录已保存到飞书。',{exact:true}).waitFor();
  assert.equal(await steps.nth(3).getAttribute('data-side'),'field');
  assert.deepEqual(errors,[]);
  console.log('EOP 详情单条刷新、手机时间线、桌面分栏、归属保存及卡片重试：OK');
 }else{

 // Photos are visible immediately: no disclosure to open, all three thumbnails on screen.
 assert.equal(await page.locator('.eop-step details').count(),0,'步骤图片不再折叠在 details 里');
 const figures=page.locator('.eop-step .eop-gallery figure');
 assert.equal(await figures.count(),3);
 for(let i=0;i<3;i++)assert(await figures.nth(i).isVisible(),'第 '+(i+1)+' 张缩略图直接可见');
 assert.match(await page.locator('.eop-step-media').first().innerText(),/对应图片/);

 // Hover zooms the thumbnail slightly in place.
 const thumb=page.locator('.eop-step .eop-thumb img').first();
 await thumb.hover();
 await page.waitForTimeout(300);
 const transform=await thumb.evaluate(el=>getComputedStyle(el).transform);
 assert.match(transform,/^matrix\(1\.0[0-9]/,'悬停应轻微放大：'+transform);

 // Click opens the enlarged preview.
 await page.locator('.eop-step .eop-thumb').first().click();
 const preview=page.locator('.eop-preview');
 await preview.waitFor();
 await preview.locator('.eop-original').waitFor();
 assert.match(await preview.locator('.eop-original').getAttribute('src')||'',/\/img\/pump/);
 await page.screenshot({path:path.join(output,'preview.png')});
 await page.keyboard.press('Escape');
 await preview.waitFor({state:'hidden'});
 await page.screenshot({path:path.join(output,'cards-1440.png'),fullPage:true});
 assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1),true,'无横向溢出');
 assert.deepEqual(errors,[]);
 console.log('EOP 步骤卡片、图片常显、悬停微放大与点击预览：OK');
 }
}finally{await browser.close();await server.close();}
