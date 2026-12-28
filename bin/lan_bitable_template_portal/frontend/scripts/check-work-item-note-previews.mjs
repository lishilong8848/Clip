import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';
import ts from 'typescript';
import * as vue from 'vue';

const calls = [], timers = new Set();
let generation = 0;
const modules = {
  vue,
  '../../api/readCache': {readCacheGeneration: () => generation},
  '../client': {
    requestJson(path, {body,signal}) {
      assert.equal(path, '/api/workbench/item-note/previews');
      const items = JSON.parse(body);
      assert(items.length > 0 && items.length <= 120);
      return new Promise((resolve,reject) => calls.push({items,signal,resolve,reject}));
    },
  },
};
const source=readFileSync(new URL('../src/workspace-v2/workbench/workItemNotes.ts',import.meta.url),'utf8');
const exports={};
runInNewContext(ts.transpile(source,{target:ts.ScriptTarget.ES2022,module:ts.ModuleKind.CommonJS}),{
  exports,require: id=>modules[id],URL,AbortController,location:{origin:'http://localhost'},
  window:{setTimeout: fn=>{timers.add(fn);return fn;}},clearTimeout:fn=>timers.delete(fn),
});
const item=(key,scope='D')=>({kind:'inspection',key,url:'/?scope='+scope});
const rows=vue.ref([item('a')]), identity=vue.ref('one'), scope=vue.effectScope();
const {previews,updatePreview}=scope.run(()=>exports.useWorkItemNotePreviews(rows,identity));
async function flush(){
  await vue.nextTick();
  for(const run of [...timers]){timers.delete(run);run();}
  await new Promise(resolve=>setImmediate(resolve));
}
await flush();
rows.value.push(item('b'),item('a'));
await flush();
assert.deepEqual(calls.map(call=>call.items.map(it=>it.key)),[['a'],['b']]);
assert(!calls[0].signal.aborted,'appending a partition must not restart another read');
updatePreview('a','刚保存');
calls[1].resolve({notes:[{index:0,text:'其他备注'}]});
calls[0].resolve({notes:[{index:0,text:'旧备注'}]});
await flush();
assert.equal(previews.value.a,'刚保存');
assert.equal(previews.value.b,'其他备注');
rows.value=[item('b'),item('a','E')];
await flush();
assert.equal(previews.value.a,undefined);
assert.equal(previews.value.b,'其他备注');
assert.deepEqual(calls[2].items.map(it=>it.scope),['E']);
identity.value='two';
assert(calls[2].signal.aborted);
assert.deepEqual(Object.keys(previews.value),[]);
calls[2].resolve({notes:[{index:0,text:'上一账号'}]});
rows.value=Array.from({length:245},(_,i)=>item('task'+i));
await flush();
assert.deepEqual(calls.slice(3).map(c=>c.items.length),[120,120]);
calls[3].resolve({notes:[{index:0,text:'本账号'}]});
await flush();
assert.equal(previews.value.task0,'本账号');
assert.equal(calls[5].items.length,5);
calls[4].reject({status:403});
await flush();
assert(calls[5].signal.aborted);
assert.deepEqual(Object.keys(previews.value),[]);
calls[5].resolve({notes:[{index:0,text:'迟到的备注'}]});
await flush();
assert.deepEqual(Object.keys(previews.value),[]);
rows.value=[item('last')];
await flush();
generation++;
calls.at(-1).resolve({notes:[{index:0,text:'缓存已失效'}]});
await flush();
assert.deepEqual(Object.keys(previews.value),[]);
scope.stop();
assert(calls.at(-1).signal.aborted);
console.log('Work item previews passed: partition reuse, saved edits, scope, identity, revocation and bounded reads.');
