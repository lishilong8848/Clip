import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {chromium} from 'playwright';

const html=execFileSync('python',['-X','utf8','-c',`
from lan_bitable_template_portal.workbench_lite import render_workbench_lite
print(render_workbench_lite(payload={}, session={'user': {'open_id': 'fixture'}},
    scope='A', work_type='change', manual=True, parsed_draft={'title':'风机检查'}))
`],{cwd:fileURLToPath(new URL('../../../',import.meta.url)),encoding:'utf8',env:{...process.env,PYTHONIOENCODING:'utf-8'}});
const browser=await chromium.launch();
try {
  const page=await browser.newPage();
  const errors=[], submissions=[];
  page.on('pageerror',error=>errors.push(error.message));
  await page.route('**/*',route=>{
    const path=new URL(route.request().url()).pathname;
    if(path==='/workbench-lite')return route.fulfill({contentType:'text/html',body:html});
    if(route.request().resourceType()==='script')return route.fulfill({contentType:'text/javascript',body:''});
    if(path==='/api/workbench-actions')submissions.push(path);
    return route.fulfill({json:{ok:true,data:{}}});
  });
  await page.goto('http://fixture.test/workbench-lite');
  const form=page.locator('#lite-notice-form');
  const title=form.locator('[name=title]');
  const code=value=>form.locator('[name=building_codes][value="'+value+'"]');
  const prefix='EA118_C01机房';
  assert.equal(await title.inputValue(),prefix+'A楼风机检查');
  // Programmatic clicks also work while the start-choice drawer is displayed.
  await code('B').evaluate(input=>input.click());
  assert.equal(await title.inputValue(),prefix+'风机检查');
  await code('A').evaluate(input=>input.click());
  assert.equal(await title.inputValue(),prefix+'B楼风机检查');
  await code('C').evaluate(input=>input.click());
  const pumpChange='B楼1#冷却泵漏水电机异响，C楼5#冷却泵漏水维修变更';
  for(const site of ['EA118南通机房',prefix+'EA118南通机房',prefix]){
    await title.evaluate((input,value)=>{
      input.value=value;
      input.dispatchEvent(new FocusEvent('focusout',{bubbles:true}));
    },site+pumpChange);
    assert.equal(await title.inputValue(),prefix+pumpChange);
  }
  await code('C').evaluate(input=>input.click());
  for(const site of ['EA118-数据中心','EA118_C01-机房','EA118－C01—数据中心']){
    await title.evaluate((input,site)=>{
      input.value=site+'B栋UPS-01检查';
      input.dispatchEvent(new FocusEvent('focusout',{bubbles:true}));
    },site);
    assert.equal(await title.inputValue(),prefix+'B楼UPS-01检查');
  }
  await title.evaluate((input,prefix)=>{
    input.value=prefix+'H楼风机检查';
    input.dispatchEvent(new Event('input',{bubbles:true}));
    input.dispatchEvent(new FocusEvent('focusout',{bubbles:true}));
  },prefix);
  assert.equal(await title.inputValue(),prefix+'H楼风机检查');
  assert.match(await form.locator('#lite-action-reason').innerText(),/与所选楼栋不符.*机房B楼/);
  assert.equal(await form.locator('button[name=submit_action]:enabled').count(),0);
  await title.evaluate((input,prefix)=>{
    input.value=prefix+'B楼、A楼联调';
    input.dispatchEvent(new Event('input',{bubbles:true}));
  },prefix);
  assert.match(await form.locator('#lite-action-reason').innerText(),/多个楼栋.*B楼/);
  await code('110').evaluate(input=>input.click());
  await code('B').evaluate(input=>input.click());
  assert.equal(await title.inputValue(),prefix+'B楼、A楼联调');
  assert.deepEqual(submissions,[]);
  assert.deepEqual(errors,[]);
  console.log('PASS lite title autofill, building changes, mismatch and 110 scope');
} finally {
  await browser.close();
}
