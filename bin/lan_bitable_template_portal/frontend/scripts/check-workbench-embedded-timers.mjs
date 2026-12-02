import assert from 'node:assert/strict';
import {registerHooks} from 'node:module';
import {createHash} from 'node:crypto';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import path from 'node:path';

const [dist,directory]=process.argv.slice(2);
assert(dist&&directory,'node scripts/check-workbench-embedded-timers.mjs <dist> <new-output-dir>');
const output=path.resolve(directory);
await mkdir(output,{recursive:true});
const assetDirectory=path.resolve(dist,'assets/workspace-v2');
const manifest=JSON.parse(await readFile(path.join(assetDirectory,'entry.json'),'utf8'));
const entrySha256=createHash('sha256').update(await readFile(path.join(assetDirectory,manifest.entry))).digest('hex');
const target=new URL('./check-workbench-status-processing.mjs',import.meta.url);
const samples=[];
let pending;
globalThis.embeddedTiming={
  start(label,scope,width){pending={label,scope,width,startAt:new Date().toISOString(),start:performance.now()};},
  finish(witness){
    const {start,...row}=pending,ms=performance.now()-start;
    samples.push({...row,ms:Number(ms.toFixed(1)),status:ms<=2000?'within_2s':'over_2s',witness});
    pending=undefined;
  },
};
const hooks=registerHooks({load(url,context,next){
  const entry=next(url,context);
  if(url!==target.href)return entry;
  let code=String(entry.source);
  function replace(needle,value){assert.equal(code.split(needle).length,2,'Existing fixture changed near '+needle);code=code.replace(needle,value);}
  replace("const output=path.resolve(process.env.CLIPFLOW_NOTICE_TEST_OUTPUT||path.resolve(root,'../../../output/workbench-processing-review/screens'));",'const output=path.resolve(process.argv[3]);\nconst timing=globalThis.embeddedTiming;');
  replace('    await tap(entry(row.title));\n    const editor=panel(row.title);\n    const endAction',
    "    timing.start('工作台内通告表单',row.scope,page.viewportSize().width);\n    await tap(entry(row.title));\n    const editor=panel(row.title);\n    const endAction");
  replace("    await endButton.waitFor({state:'visible'});","    await endButton.waitFor({state:'visible'});\n    timing.finish('结束按钮可见，可点按');");
  replace('    await tap(send);',"    timing.start('确认发送结束',row.scope,page.viewportSize().width);\n    await tap(send);");
  replace('      await retry.waitFor();',"      await retry.waitFor();\n      timing.finish('故障注入后显示重试原任务');");
  replace('      await tap(retry);',"      timing.start('通告重试原任务',row.scope,page.viewportSize().width);\n      await tap(retry);");
  replace("    await editor.getByRole('status',{name:'通告办理完成',exact:true}).waitFor();",
    "    await editor.getByRole('status',{name:'通告办理完成',exact:true}).waitFor();\n    timing.finish('通告办理完成状态可见');");
  replace('    await tap(entry(row.title));\n    const editor=panel(row.title);\n    const description',
    "    timing.start('工作台内维修表单',row.scope,page.viewportSize().width);\n    await tap(entry(row.title));\n    const editor=panel(row.title);\n    const description");
  replace("    await description.waitFor({state:'visible'});","    await description.waitFor({state:'visible'});\n    timing.finish('维修进展编辑框可见');");
  replace('    await tap(save);',"    timing.start('保存维修跟进',row.scope,page.viewportSize().width);\n    await tap(save);");
  replace("      await editor.getByText('隔离保存响应中断，请核验原任务',{exact:false}).waitFor();",
    "      await editor.getByText('隔离保存响应中断，请核验原任务',{exact:false}).waitFor();\n      timing.finish('故障注入后提示核验');");
  replace("      await tap(editor.getByRole('button',{name:'核验原任务',exact:true}));",
    "      timing.start('核验维修原任务',row.scope,page.viewportSize().width);\n      await tap(editor.getByRole('button',{name:'核验原任务',exact:true}));");
  replace("    await close(row.title);\n  }\n\n  await counts(2,2);","    timing.finish('维修跟进已保存');\n    await close(row.title);\n  }\n\n  await counts(2,2);");
  return {...entry,source:code};
}});
let failure='';
try{await import(target.href);}
catch(error){failure=error.message;if(pending){const {start,...row}=pending;samples.push({...row,ms:Math.round(performance.now()-start),status:error.name==='TimeoutError'?'timeout':'assertion_failed'});}}
finally{hooks.deregister();delete globalThis.embeddedTiming;}
const expectedSamples=12;
const unmeasured=Math.max(0,expectedSamples-samples.length);
await writeFile(path.join(output,'timing.json'),JSON.stringify({dist:path.resolve(dist),manifest,entrySha256,limitMs:2000,samples,unmeasured,failure},null,2));
for(const row of samples)console.log(row.label,row.scope,row.width,row.status,row.ms+'ms',row.witness||'');
if(failure){console.error(failure);process.exitCode=1;}
else if(samples.length!==expectedSamples||samples.some(row=>row.status!=='within_2s'))process.exitCode=1;
