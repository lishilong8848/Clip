import assert from 'node:assert/strict';
import { build } from 'esbuild';
import { chromium } from 'playwright';
import { fileURLToPath } from 'node:url';

const root=fileURLToPath(new URL('../',import.meta.url));
const js=await build({absWorkingDir:root,write:false,bundle:true,format:'iife',globalName:'desk',
  define:{'process.env.NODE_ENV':'"production"'},
  entryPoints:['src/workspace-v2/workbench/sources.ts']});
const browser=await chromium.launch();
try{
  const page=await browser.newPage();
  await page.route('**/*',route=>route.abort());
  await page.addScriptTag({content:js.outputFiles[0].text});
  for(const mode of ['batch','older','denied','timeout','mismatch']){
    const result=await page.evaluate(async mode=>{
      const scopes=['A','B','C'].map(value=>({value,label:value+'楼'}));
      const ctx={scope:'ALL',scopes,role:'manager',pending:['cabinet'],user:{modules:['cabinet']}};
      const calls=[];
      function data(code,n){
        return {total:31,items:Array.from({length:n===1?30:1},(_,i)=>({
          batch_id:code+'-'+n+'-'+i,is_todo:true,title:code+'-'+n+'-'+i
        }))};
      }
      const get=async path=>{
        const q=new URL(path,'http://localhost').searchParams;
        const scope=q.get('scope'),n=Number(q.get('page')),codes=q.get('desk_scopes');
        calls.push({scope,n,codes});
        if(!codes||mode==='older')return data(scope,n);
        const partitions=Object.fromEntries(codes.split(',').map(c=>[c,{scope:c,status:200,data:data(c,n)}]));
        if(mode==='denied')partitions.B={status:403};
        if(mode==='timeout')partitions.B={status:503};
        if(mode==='mismatch')partitions.B=partitions.A;
        return {partitions};
      };
      const source=desk.workbenchSources(ctx,get).find(x=>x.id==='cabinet');
      const result=await source.load(new AbortController().signal,2);
      return {calls,keys:result.rows.map(x=>x.key),restricted:result.restricted,more:result.more};
    },mode);
    const scopes=mode==='denied'?['A','C']:['A','B','C'];
    assert.deepEqual(result.keys,scopes.flatMap(c=>Array.from({length:31},(_,i)=>
      'cabinet:'+c+':'+c+'-'+(i<30?1:2)+'-'+i%30)),mode);
    assert.equal(result.more,false);
    assert.equal(result.restricted,mode==='denied');
    assert.equal(result.calls.filter(x=>x.codes).length,1);
    assert.equal(result.calls.filter(x=>x.n===2).length,scopes.length);
    assert.equal(result.calls.length,{batch:4,older:6,denied:3,timeout:5,mismatch:5}[mode]);
  }
  console.log('Campus desk pagination, older host, denial, partial failure and scope mismatch passed.');
} finally { await browser.close(); }
