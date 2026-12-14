import { strict as assert } from 'node:assert';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';
import { workspaceAuditPages, auditUrl } from './responsive-audit-pages.mjs';

// Usage: node scripts/check-card-alignment.mjs PORT OUT [1440,820,393] [route IDs...]
// Never follow an audit route outside the local synthetic data server.
const [port, dir, sizes = '1440,820,393', ...only] = process.argv.slice(2);
assert(/^\d+$/.test(port));
const origin = 'http://127.0.0.1:' + port;
const health = await (await fetch(origin + '/api/health', {redirect:'error'})).json();
assert.equal(health.instance_id,'responsive-isolated-preview');
const pages = workspaceAuditPages.filter(([id]) => !only.length || only.includes(id));
assert(pages.length);
await mkdir(dir,{recursive:true});
const browser = await chromium.launch();
function inspect() {
  const main=document.querySelector('.v2-main') || document.querySelector('main') || document.body;
  const rect=el=>el.getBoundingClientRect();
  const label=el=>el.tagName.toLowerCase()+'.'+[...el.classList].slice(0,3).join('.');
  const box=el=>{const b=rect(el);return [label(el),...[b.x,b.y,b.width,b.height].map(Math.round)]};
  const visible=e=>{const b=rect(e);return b.width>0 && b.height>0 && getComputedStyle(e).visibility!=='hidden'};
  const panels=[],blank=[],pairs=[],cropped=[];
  for(const el of main.querySelectorAll('div,section,aside,article,header,ul,nav,form,fieldset,button')) {
    if(el.closest('[role=dialog],table,.v2-breadcrumb,.v2-watermark') || !visible(el))continue;
    const b=rect(el);
    if(b.width<95 || b.height<26 || b.y>3500)continue;
    const s=getComputedStyle(el);
    const children=[...el.children].filter(c=>visible(c)&&!['absolute','fixed'].includes(getComputedStyle(c).position));
    if((s.display==='grid'||s.display==='flex')&&children.length>=2&&children.length<65){
      const rows=new Map();
      for(const c of children){
        const r=rect(c);
        if(r.height<65 || r.width<112)continue;
        const k=Math.round(r.top);
        if(!rows.has(k))rows.set(k,[]);
        rows.get(k).push(c);
      }
      for(const row of rows.values()){
        if(row.length<2)continue;
        const heights=row.map(c=>rect(c).height);
        const delta=Math.round(Math.max(...heights)-Math.min(...heights));
        if(delta>4)pairs.push([label(el),delta,row.map(box)]);
      }
    }
    if(b.width>=170 && b.height>=45 && (parseFloat(s.borderTopWidth)>0||s.boxShadow!=='none'||parseFloat(s.borderRadius)>=5&&s.backgroundColor!=='rgba(0, 0, 0, 0)')){
      panels.push(box(el));
      if(children.length) {
        const bottom=Math.round(b.bottom-Math.max(...children.map(c=>rect(c).bottom)));
        if(bottom>48)blank.push([...box(el),bottom]);
      }
    }
    if(b.x< -2 || b.right>innerWidth+2){
      let parent=el.parentElement;
      while(parent && parent!==main && getComputedStyle(parent).overflowX==='visible')parent=parent.parentElement;
      if(parent===main)cropped.push(box(el));
    }
  }
  const text=main.innerText.trim().replace(/内部资料[^ \n]* · .+? · [\d-]+/g,'');
  return {title:document.title,text:text.slice(0,170),root:[...main.children].filter(visible).slice(0,10).map(box),
    overflow:Math.max(document.documentElement.scrollWidth-innerWidth,main.scrollWidth-main.clientWidth),
    panels:panels.slice(0,42),pairs:pairs.slice(0,12),blank:blank.slice(0,12),cropped:cropped.slice(0,8)};
}
async function scan(profile) {
  const width=parseInt(profile,10), height=width<600?852:width<1100?1080:900;
  const context=await browser.newContext({viewport:{width,height},hasTouch:width<1100,isMobile:width<600,reducedMotion:'reduce'});
  await context.route(url=>url.origin!==origin,route=>route.abort());
  await context.addInitScript(dark=>{
    if(window.top!==window)return;
    window.print=()=>{};
    if(dark)for(const id of ['ou_responsive_fixture','fixture-guest','visitor'])localStorage.setItem('clipflow:workspace-night-mode:'+id,'dark');
  },profile.endsWith('dark'));
  const page=await context.newPage();
  const output=path.join(dir,profile);
  await mkdir(output,{recursive:true});
  const rows=[];
  let errors=[],unavailable=[];
  page.on('pageerror',e=>errors.push(e.message.slice(0,160)));
  page.on('response',r=>{if(r.status()>=400)unavailable.push(new URL(r.url()).pathname)});
  try{
    for(const [id,name,logical] of pages) {
      errors=[];unavailable=[];
      let result;
      try{
        const version=profile.endsWith('legacy')?'legacy':'v2';
        await page.goto(auditUrl(origin,version,logical),{waitUntil:'domcontentloaded',timeout:22000});
        await page.waitForFunction(()=>!!document.querySelector('body') && [...document.querySelectorAll('.v2-main > *,main:not(.v2-main)>*,.ins-workbook.full-height,.print-sheet')].some(el=>
          !el.matches('.v2-breadcrumb,.portal-loading-lines,.v2-duty-tabs,.v2-workbench-return,.v2-alert,.async-page-state,.v2-library-switch') &&
          el.getBoundingClientRect().height>0 && (el.innerText?.trim().length>5||el.querySelector('iframe,canvas'))),null,{timeout:4800}).catch(()=>{});
        if(version==='v2'){
          // The app shell paints before the asynchronous desk has mounted.
          const ready={daily:'.ops-metrics',plan:'.sp-record-list',water:'.water-overview .building-entry',guard:'.gd-index button',
            guest:'.cab-metrics button',cabinet:'.cab-metrics button', 'pre-shift':'.ps-evidence',
            sample:'.stocktake-page input',review:'.stocktake-page input',notices:'.desk-records li',
            inspection:'.book-scroll', 'morning-print':'table','drill-print':'.print-sheet'}[id];
          if(ready)await page.locator(ready).first().waitFor({state:'attached',timeout:10000});
          if(id==='home'||id==='park'){
            // Wait for the fixture's notices as well as its faster events/repairs.
            await page.waitForFunction(()=>document.querySelector('.period-surface')?.innerText.includes('维保通告'),null,{timeout:12000});
          }
          await page.waitForFunction(()=>!document.querySelector('.v2-main')?.innerText.match(/正在核对盘点权限|正在读取任务台账|正在读取核对工作区/),null,{timeout:10000});
        }else if(id==='accounts' || id.startsWith('settings-')){
          await page.locator('.admin-settings-layout').first().waitFor({state:'attached',timeout:8500});
        }
        await page.waitForTimeout(350);
        if(process.env.CARD_LAYOUT_CSS)await page.addStyleTag({path:process.env.CARD_LAYOUT_CSS});
        await page.evaluate(()=>document.fonts.ready.then(()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve(true))))));
        result=await page.evaluate(inspect);
        if(version==='v2' && id==='pre-shift' && width>=1100){
          const docked=await page.evaluate(()=>{
            const area=document.querySelector('.has-check-rail');
            if(!area)return false;
            const bounds=selector=>area.querySelector(selector).getBoundingClientRect();
            const rail=bounds('.v2-check-shifts'),form=bounds('.v2-check-form'),files=bounds('.ps-evidence');
            return files.top>=rail.bottom && files.right<=form.left && Math.abs(files.left-rail.left)<1;
          });
          if(!docked)errors.push('班前检查附件与表单未正确分栏');
        }
        if(version==='v2' && id==='notices' && width>=820){
          const lanes=await page.locator('.v2-flow-grid .desk-lane').evaluateAll(nodes=>nodes.map(el=>{
            const list=el.querySelector('.desk-records');
            return {bottom:el.getBoundingClientRect().bottom,count:list?.children.length,scrollable:list?.scrollHeight>list?.clientHeight};
          }));
          if(lanes.length!==2 || lanes.some(l=>!l.scrollable || !l.count || Math.abs(l.bottom-lanes[0].bottom)>1))
            errors.push('通告列表未对齐或不可滚动');
        }
        await page.screenshot({path:path.join(output,id+'.jpg'),quality:82,animations:'disabled',timeout:12000});
      }catch(e){errors.push(e.message.slice(0,180))}
      rows.push({id,name,logical,errors,unavailable,...result});
      await writeFile(path.join(output,'report.json'),JSON.stringify(rows));
      if(rows.length%10===0)console.log(profile,rows.length,id);
    }
  }finally{await context.close()}
  const failures=rows.filter(r=>r.errors.length||r.unavailable.length||r.overflow>2||!r.text||/没有该功能权限|页面加载失败|没有找到此页面/.test(r.text));
  console.log(profile,rows.length,'checks;',failures.length,'to verify:',failures.map(r=>r.id).join(','));
  if(failures.length)process.exitCode=1;
}
try {
  const profiles=sizes.split(',');
  for(let i=0;i<profiles.length;i+=3)await Promise.all(profiles.slice(i,i+3).map(scan));
} finally {await browser.close()}
