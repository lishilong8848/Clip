import fs from 'node:fs/promises';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {build} from 'esbuild';
import postcss from 'postcss';
import tailwind from '@tailwindcss/postcss';

const root=path.dirname(fileURLToPath(import.meta.url));
const stylesheet=path.join(root,'src/styles.css');
const result=await postcss([tailwind({base:root, optimize:false})]).process(await fs.readFile(stylesheet,'utf8'),{from:stylesheet});
const css=result.root;
const rootClass='.lh-stocktake';
css.walkAtRules('layer',rule=>{if(rule.nodes) rule.replaceWith(...rule.nodes);else rule.remove();});
css.walkRules(rule=>{
  for(let parent=rule.parent;parent;parent=parent.parent) {
    if(parent.type==='atrule' && /keyframes$/.test(parent.name) || parent.type==='rule') return;
  }
  rule.selectors=rule.selectors.map(selector=>{
    if (/^(?::root|:host|html|body)(?=$|[ .:>\[])/.test(selector)) return selector.replace(/^(?::root|:host|html|body)/,rootClass);
    return rootClass+' '+selector;
  });
});
const keyframes=new Set();
css.walkAtRules(/keyframes$/,rule=>{keyframes.add(rule.params);rule.params='lh-stocktake-'+rule.params});
css.walkDecls(decl=>{
  if(decl.prop.includes('animation')||decl.prop.startsWith('--animate-'))
    decl.value=decl.value.replace(/[a-zA-Z_-][\w-]*/g,name=>keyframes.has(name)?'lh-stocktake-'+name:name);
});
const style=css.toString().replaceAll('--tw-','--lh-st-');
if(/@import\s+(?:url|["'])/.test(style)) throw Error('库存样式含未打包的依赖');
await build({absWorkingDir:root,entryPoints:{stocktake:'src/mount.tsx'},bundle:true,splitting:true,format:'esm',
  target:'es2021',minify:true,jsx:'automatic',outdir:'bundle',outExtension:{'.js':'.mjs'},chunkNames:'chunks/[name]-[hash]',
  tsconfig:'tsconfig.json',define:{'process.env.NODE_ENV':'"production"'},
  plugins:[{name:'stocktake-scoped-css',setup(b){
    b.onResolve({filter:/^stocktake:css$/},()=>({path:'embedded',namespace:'stocktake-css'}));
    b.onLoad({filter:/.*/,namespace:'stocktake-css'},()=>({contents:style,loader:'text'}));
  }}],logLevel:'info'});

