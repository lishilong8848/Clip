import { defineConfig } from 'vite';
import {parse as parseComponent} from '@vue/compiler-sfc';
// @ts-ignore V2-only presentation adapters are exercised in the browser build.
import {adaptWorkspaceLibraryDesign} from './scripts/workspace-library-design.mjs';
// @ts-ignore V2-only tool management templates share the existing controllers.
import workspaceToolDesign from './scripts/workspace-tool-design.mjs';
// @ts-ignore Builds the week/shift UI around the existing editable worksheet.
import workspaceInspectionDesign from './scripts/workspace-inspection-design.mjs';
// @ts-ignore V2 procedure forms reuse their original business controllers.
import {adaptProcedureDesign} from './scripts/workspace-procedure-design.mjs';
import vue from '@vitejs/plugin-vue';
import { fileURLToPath, URL } from 'node:url';
import { existsSync, readFileSync, readdirSync, unlinkSync, writeFileSync } from 'node:fs';
import { resolve, join } from 'node:path';
import { brotliCompressSync, constants, gzipSync } from 'node:zlib';
import { buildSync } from 'esbuild';
// @ts-ignore build helper is plain ESM, separately covered by the route contract test.
import { adaptBrowserReferences } from './scripts/workspace-build-adapter.mjs';
// @ts-ignore isolated SFC adaptation is validated by the workspace event tests.
import { adaptEventPeriodPage } from './scripts/workspace-event-adapter.mjs';
// @ts-ignore V2-only presentation adapter, covered by browser tests.
import { adaptCabinetBatchPage, adaptCabinetPage } from './scripts/workspace-cabinet-adapter.mjs';
import { adaptAssistantLayout } from './scripts/workspace-assistant-layout-adapter.mjs';
// @ts-ignore marks binary settings only, never selection groups.
import { markBinaryControls, adaptPasswordLogin, fuseLearningCharts, portalFloatingControls, adaptMotionControls } from './scripts/workspace-controls-adapter.mjs';
// @ts-ignore V2-only response adaptation; the legacy client source stays unchanged.
import { adaptNoticeParserClient,adaptNoticeSopControls } from './scripts/workspace-notice-adapter.mjs';
// @ts-ignore V2-only alert metadata; source components and business states stay unchanged.
import { markFeedbackAlerts } from './scripts/workspace-feedback-adapter.mjs';
// @ts-ignore build-only controller reuse is checked with compiler and browser fixtures.
import { adaptRepairController, controllerBindings } from './scripts/workspace-repair-adapter.mjs';
// @ts-ignore V2-only learning presentation; API and grading stay in the existing controller.
import { adaptLearningPage } from './scripts/workspace-learning-adapter.mjs';
// @ts-ignore V2-only sharing layout, retaining the existing data controller.
import { adaptLearningSharing } from './scripts/workspace-sharing-adapter.mjs';
// @ts-ignore build-only admin navigation presentation, original permissions are preserved.
import { adaptAccounts, adaptAdminAccountLoading, adaptModuleAdminEntry } from './scripts/workspace-admin-adapter.mjs';
// @ts-ignore V2-only filter placement; original form bindings and legacy views stay intact.
import { adaptPageFilters } from './scripts/workspace-filters-adapter.mjs';
// @ts-ignore V2-only native single-select bridge keeps original form handlers.
import { adaptSingleSelects } from './scripts/workspace-select-adapter.mjs';
// @ts-ignore reader presentation retains existing document/version APIs.
import { adaptKnowledgeReader, adaptKnowledgeFolders } from './scripts/workspace-knowledge-adapter.mjs';
// @ts-ignore isolated presentation adapters are compiler and browser checked.
import { adaptCompactWorkspaces } from './scripts/workspace-compact-adapter.mjs';
// @ts-ignore account grouping does not extend the existing permissions.
import { adaptAccountPresentation } from './scripts/workspace-account-presentation-adapter.mjs';
// @ts-ignore V2-only browser location presentation.
import { adaptBrowserWeather } from './scripts/workspace-weather-adapter.mjs';
// @ts-ignore V2-only layout slots preserve the existing business controllers.
import { adaptPageLayouts } from './scripts/workspace-page-layout-adapter.mjs';
// @ts-ignore V2-only drill and guide presentation, covered by isolated browser checks.
import { adaptDrillPresentation } from './scripts/workspace-drill-adapter.mjs';
// @ts-ignore scopes reused module navigation when mounted as a dashboard component.
import { adaptEmbeddedNavigation } from './scripts/workspace-embedded-adapter.mjs';
// @ts-ignore V2-only history import view retains the original scan/save controller.
import { adaptHistoryMemory } from './scripts/workspace-history-adapter.mjs';
// @ts-ignore compile-time night palette leaves the legacy build untouched.
import workspaceNightTheme from './scripts/workspace-night-theme.mjs';
const root = fileURLToPath(new URL('.', import.meta.url)).replace(/\\/g, '/');
const outputDir=process.env.CLIPFLOW_WORKSPACE_BUILD_DIR?resolve(root,process.env.CLIPFLOW_WORKSPACE_BUILD_DIR):resolve(root,'dist/assets/workspace-v2');
if(process.env.CLIPFLOW_WORKSPACE_BUILD_DIR&&!outputDir.startsWith(resolve(root,'../../../output')+'/')&&!outputDir.startsWith(resolve(root,'../../../output')+'\\'))throw new Error('Workspace preview output must stay in project output');
let generated=new Set<string>();
let entryAssets=new Set<string>();
const pageStyles: Record<string, string[]> = {
  'CabinetPowerPage.vue': ['cabinetDesk'],
  'CabinetPowerBatchPage.vue': ['cabinetBatch','cabinetDesk'],
  'DailyTaskChecklistPage.vue': ['operationsDesk'],
  'CriticalGuardPage.vue': ['criticalGuardDesk'],
  'EventManagementPage.vue': ['events','operationsDesk'],
  'WorkHandoverPage.vue': ['handover'],
  'DrillManagementPage.vue': ['drillRiskDesk'],
  'RiskInspectionPage.vue': ['drillRiskDesk'],
};
export default defineConfig({
  // PageCanvas imports the form controls on demand. Prebundle this entry with
  // Vue so opening an embedded page cannot create a second Vue runtime in dev.
  optimizeDeps: { include: ['naive-ui/es/form'] },
  root, publicDir:false, base: '/assets/workspace-v2/',
  css:{postcss:{plugins:[workspaceNightTheme()]}},
  preview: { proxy: { '/api': 'http://127.0.0.1:18766', '/workbench-lite': 'http://127.0.0.1:18766', '/sop-work-order': 'http://127.0.0.1:18766' } },
  plugins: [workspaceToolDesign(),workspaceInspectionDesign(), {
    name: 'workspace-business-imports', enforce: 'pre',
    resolveId(source, importer) {
      if(importer?.replace(/\\/g,'/').startsWith(root+'src/')&&source.endsWith('/VnetSelect.vue')&&!importer.includes('/workspace-v2/SingleSelect.vue'))return root+'src/workspace-v2/SingleSelect.vue';
      if (importer?.replace(/\\/g, '/').startsWith(root + 'src/') && source.endsWith('/VnetBackButton.vue')) return root + 'src/workspace-v2/ModuleBackButton.vue';
      if (importer?.replace(/\\/g, '/').startsWith(root + 'src/') && source.endsWith('/AdminWorkspaceChrome.vue')) return root + 'src/workspace-v2/AdminSettingsPicker.vue';
      if (importer?.replace(/\\/g, '/').startsWith(root + 'src/') && source.endsWith('/WaterManagementPage.vue')) return root + 'src/workspace-v2/WaterWorkspace.vue';
      if (/^\/assets\/[\w.-]+\.(?:png|svg|webp|jpg|gif)$/.test(source) && existsSync(join(root,'public',source))) return '\0workspace-public:' + source;
      if (importer?.replace(/\\/g, '/').startsWith(root + 'src/') && source.endsWith('/LighthouseReply.vue') && !importer.includes('/workspace-v2/')) return root + 'src/workspace-v2/AnimatedReply.vue';
      if (importer?.replace(/\\/g, '/').startsWith(root + 'src/') && source.endsWith('/LighthouseBot.vue') && !importer.includes('/workspace-v2/')) return root + 'src/workspace-v2/CompactBot.vue';
      if (importer?.replace(/\\/g, '/').startsWith(root + 'src/') && /(?:^|\/)navigation(?:\.ts)?$/.test(source) && !importer.includes('/workspace-v2/')) return root + 'src/workspace-v2/navigation.ts';
      if (importer?.replace(/\\/g, '/').startsWith(root + 'src/') && /(?:^|\/)api\/client(?:\.ts)?$/.test(source) && !importer.includes('/workspace-v2/client.ts')) return root + 'src/workspace-v2/client.ts';
    },
    load(id){if(id.startsWith('\0workspace-public:'))return 'export default '+JSON.stringify(id.slice('\0workspace-public:'.length));},
    transform(code,id){
      const path=id.replace(/\\/g,'/');
      if(path===root+'src/api/client.ts')return {code:adaptNoticeParserClient(code),map:null};
      if(!path.startsWith(root+'src/')||!path.endsWith('.vue'))return;
      const library=adaptWorkspaceLibraryDesign(code,path,(file:string)=>this.addWatchFile(file));
      if(library!==null)return {code:adaptEmbeddedNavigation(library,path),map:null};
      let result=code;
      if(path===root+'src/components/LighthouseAssistant.vue')result=adaptAssistantLayout(result);
      if(path===root+'src/components/RiskInspectionPage.vue')result=result.replace('aria-label="风险排查"','aria-label="专项排查"').replace("'发布风险排查'", "'发布专项排查'").replace("detail?.name||'风险排查'", "detail?.name||'专项排查'");
      if(path===root+'src/components/HistoryMemoryPage.vue')result=adaptHistoryMemory(result,readFileSync(join(root,'src/workspace-v2/HistoryMemoryWorkspace.vue'),'utf8'));
      if(path===root+'src/components/LearningPage.vue')result=adaptLearningPage(result);
      if(path===root+'src/components/LearningPage.vue')result=result.replace('<VnetBackButton :to="undefined"', '<VnetBackButton :within-module="viewMode === \'overview\' && !!learner" :to="undefined"');
      if(path===root+'src/components/EventManagementPage.vue')result=result.replace('<VnetBackButton v-if="showingDetails"', '<VnetBackButton within-module v-if="showingDetails"');
      if(['MopPreviewHeader.vue','RepairStatusPage.vue','AuthPanels.vue'].some(name=>path===root+'src/components/'+name))result=result.replaceAll('<VnetBackButton ', '<VnetBackButton within-module ');
      if(path===root+'src/components/AuthPanels.vue')result=result.replace('title="返回首页"', 'title="返回个人页面"');
      if(path===root+'src/components/AdminTools.vue')result=result.replace('<button type="button" class="btn ghost" @click="$emit(\'close\')"><ArrowLeft :size="17" />返回首页</button>', '');
      if(path===root+'src/components/LearningSharing.vue')result=adaptLearningSharing(result);
      result=adaptModuleAdminEntry(result,path);
      result=adaptDrillPresentation(result,path);
      result=adaptKnowledgeReader(result,path);
      result=adaptKnowledgeFolders(result,path);
      result=adaptBrowserWeather(result,path)||result;
      if(path===root+'src/components/AdminAccounts.vue')result=adaptAccounts(result);
      if(path===root+'src/components/AdminTools.vue')result=adaptAdminAccountLoading(result);
      if(path===root+'src/components/RepairManagementPage.vue')result=adaptRepairController(result,'management',controllerBindings(readFileSync(join(root,'src/workspace-v2/RepairWorkspace.vue'),'utf8')));
      if(path===root+'src/components/RepairFollowupPanel.vue')result=adaptRepairController(result,'followup',controllerBindings(['RepairFollowups.vue','RepairHistoryPicker.vue'].map(name=>readFileSync(join(root,'src/workspace-v2',name),'utf8')).join('\n')));
      if(path===root+'src/components/EventManagementPage.vue')result=adaptEventPeriodPage(result);
      if(path===root+'src/components/CabinetPowerBatchPage.vue')result=adaptCabinetBatchPage(result);
      if(path===root+'src/components/CabinetPowerPage.vue')result=adaptCabinetPage(result);
      if(path===root+'src/components/PersonnelPasswordLogin.vue')result=adaptPasswordLogin(result);
      if(path===root+'src/components/LearningDashboard.vue')result=fuseLearningCharts(result);
      if(path===root+'src/components/LighthouseNoticeSop.vue')result=adaptNoticeSopControls(result);
      result=adaptCompactWorkspaces(result,path);
      result=adaptPageFilters(result,path);
      result=adaptPageLayouts(result,path);
      result=adaptAccountPresentation(result,path);
      result=adaptEmbeddedNavigation(result,path);
      result=markBinaryControls(result);
      result=adaptMotionControls(result);
      result=markFeedbackAlerts(result);
      result=portalFloatingControls(result);
      result=adaptProcedureDesign(result,path,(file:string)=>this.addWatchFile(file));
      result=adaptSingleSelects(result,path);
      const styles = path.startsWith(root+'src/components/') ? pageStyles[path.split('/').pop()!] : undefined;
      if (styles) {
        const styleImports = styles.map(name => `import '../workspace-v2/${name}.css';`).join('\n');
        result = result.replace('<script setup lang="ts">', '<script setup lang="ts">\n'+styleImports+'\n');
      }
      // An independent V2 template consumes the same controller contract as its
      // legacy counterpart. Only this build resolves these presentations.
      const viewPath=join(root,'src/workspace-v2/views',path.split('/').pop()!.replace(/\.vue$/,'.html'));
      if(path.startsWith(root+'src/components/') && existsSync(viewPath)){
        this.addWatchFile(viewPath);
        const {script,scriptSetup:controller}=parseComponent(result).descriptor;
        if(!controller)throw new Error('Missing controller for '+viewPath);
        const moduleScript=script?'<script lang="ts">'+script.content+'</script>\n':'';
        const imports=path.endsWith('/CriticalGuardPage.vue')?'import {NModal} from "naive-ui";\n':
          path.endsWith('/WorkHandoverPage.vue')?'import {todoTimeLabel} from "../workspace-v2/todoTime";\n':
          path.endsWith('/AdminStatusPane.vue')?'import {canUseModule} from "../api/modulePermissions";\n':
          path.endsWith('/DingTalkNoticeSettings.vue')?'import ConfirmDialog from "./ConfirmDialog.vue";\n':'';
        result=moduleScript+'<template>\n'+readFileSync(viewPath,'utf8')+'\n</template>\n<script setup lang="ts">\n'+imports+controller.content+'\n</script>';
      }
      if(result!==code)return {code:result,map:null};
    },
  }, vue(), {
    name: 'workspace-readonly-business-adapter', enforce: 'post',
    transform(code, id) {
      const path = id.replace(/\\/g, '/');
      if (!path.startsWith(root + 'src/') || path.includes('/workspace-v2/') || path.includes('type=style') || !/\.(?:vue|ts)(?:\?|$)/.test(path)) return null;
      const result = adaptBrowserReferences(code, id, root + 'src/workspace-v2/browser.ts');
      return result ? { code: result, map: null } : null;
    },
    generateBundle(_options, bundle) {
      const entry = Object.values(bundle).find(item => item.type === 'chunk' && item.isEntry);
      if (!entry || entry.type !== 'chunk') throw new Error('Workspace entry is missing');
      const css = new Set<string>();
      const visited = new Set<string>();
      const pending = [entry.fileName];
      for (const name of pending) {
        if (visited.has(name)) continue;
        visited.add(name);
        const asset = bundle[name];
        if (asset?.type !== 'chunk') continue;
        for (const style of asset.viteMetadata?.importedCss ?? []) css.add(style);
        pending.push(...asset.imports);
      }
      const imports = [...visited].filter(name => name !== entry.fileName);
      entryAssets=new Set([...visited,...css]);
      function pageAssets(suffix:string, critical=true) {
        const page = Object.values(bundle).find(item =>
          item.type === 'chunk' && item.moduleIds.some(id => id.replace(/\\/g, '/').endsWith(suffix)));
        const scripts = new Set<string>(), styles = new Set<string>();
        const pending = page ? [page.fileName] : [];
        for (const name of pending) {
          if (visited.has(name) || scripts.has(name)) continue;
          const asset = bundle[name];
          if (asset?.type !== 'chunk') continue;
          scripts.add(name);
          for (const style of asset.viteMetadata?.importedCss ?? []) if (!css.has(style)) styles.add(style);
          pending.push(...asset.imports);
        }
        if(critical)for (const name of [...scripts,...styles]) entryAssets.add(name);
        return {imports:[...scripts],css:[...styles]};
      }
      const notice=pageAssets('/workspace-v2/NoticeWorkspace.vue');
      // Resolve the real hashed files. Only the active route gets low-priority hints.
      const modules:Record<string,string>={
        '/engineer/mop':'MopWorkspace', '/notice-timeline':'NoticeTimeline',
        '/repair-management':'RepairWorkspace', '/repair-status':'RepairWorkspace',
        '/daily-inspection':'DailyInspectionPage', '/daily-tasks':'DailyTaskChecklistPage',
        '/drill-management':'DrillManagementPage', '/critical-guard':'CriticalGuardPage',
        '/cabinet-power':'CabinetPowerPage', '/cabinet-power/batches':'CabinetPowerBatchPage',
        '/water-management':'WaterWorkspace', '/cold-source-monitor':'ColdSourceDesk',
        '/plan-convergence':'PlanConvergencePage', '/work-handover':'WorkHandoverPage',
        '/eop-scenarios':'EopScenarioPage', '/risk-inspections':'RiskInspectionPage',
        '/knowledge-base':'KnowledgeBasePage', '/document-library':'DocumentLibraryPage',
        '/signature-management':'SignatureManagementPage','/admin/settings':'AdminTools',
        '/zhihang-data':'ZhihangDataPage','/dingtalk-sync':'DingtalkSyncPage',
        '/admin/history-memory':'HistoryMemoryPage', '/link-directory':'LinkDirectoryPage', '/life-guide':'LifeGuidePage',
        'tool-self-check':'ToolSelfCheckPage', 'events':'EventManagementPage',
        'usage_statistics':'UsageStatistics','my':'AccountHome','handover':'HandoverReviewPanel',
      };
      const routes=Object.fromEntries(Object.entries(modules).map(([path,file])=>[path,pageAssets('/'+file+'.vue',false)]));
      routes['/stocktake']=pageAssets('/stocktake-ui/bundle/stocktake.mjs',false);
      const manifest = JSON.stringify({entry:entry.fileName, imports, css:[...css],routes,
        noticeImports:notice.imports, noticeCss:notice.css,
        home:pageAssets('/workspace-v2/workbench/WorkbenchHome.vue'), learning:pageAssets('/components/LearningPage.vue')});
      const template = readFileSync(new URL('./src/workspace-v2/entry.html', import.meta.url), 'utf8');
      const noticeStartup=buildSync({
        entryPoints:[join(root,'src/workspace-v2/noticeListStartup.ts')],bundle:true,minify:true,write:false,
        format:'iife',target:'es2020',globalName:'WorkspaceNoticeStartup',
      }).outputFiles[0]!.text;
      const assetBase = '/assets/workspace-v2/';
      const preload = [
        ...[entry.fileName, ...imports].map(name => `<link rel="modulepreload" href="${assetBase}${name}">`),
        ...[...css].map(name => `<link rel="preload" as="style" href="${assetBase}${name}">`),
      ].join('');
      this.emitFile({ type: 'asset', fileName: 'entry.json', source: manifest });
      this.emitFile({ type: 'asset', fileName: 'index.html', source: template
        .replace('<!-- workspace preload -->', preload).replace('null /* workspace asset manifest */', manifest)
        .replace('/* workspace notice startup */', () => noticeStartup) });
      generated=new Set(Object.keys(bundle));
    },
    writeBundle(options){
      const expected=outputDir;
      if(resolve(options.dir||'')!==expected)throw new Error('Unexpected workspace output directory');
      // Other Vite plugins can still adjust chunks after generateBundle.
      for (const name of [...generated]) {
        if (!/^(?:app-v2|part-v2|res-v2)-[\w-]+\.(?:js|css)$/.test(name)) continue;
        const raw = readFileSync(join(expected,name));
        if (raw.length < 1024) continue;
        const packed = brotliCompressSync(raw, {params:{[constants.BROTLI_PARAM_QUALITY]:entryAssets.has(name)?11:8}});
        if (packed.length + 128 < gzipSync(raw, {level:5}).length) {
          writeFileSync(join(expected,name+'.br'),packed);
          generated.add(name+'.br');
        }
      }
      for(const name of readdirSync(expected))if(/^(?:app|part|res)-[\w-]+\.(?:js|css)(?:\.br)?$/.test(name)&&!generated.has(name))unlinkSync(join(expected,name));
    },
  }],
  build: { outDir: outputDir, emptyOutDir: true, cssCodeSplit: true,
    // Fresh names prevent older installers from pruning this generation on their first upgrade.
    rollupOptions: { input: root + 'src/workspace-v2/main.ts', preserveEntrySignatures: 'exports-only', output: {
      entryFileNames: 'app-v2-[hash].js', chunkFileNames: 'part-v2-[hash].js', assetFileNames: 'res-v2-[hash][extname]',
      // Merge small shared chunks without putting every business page in the shell.
      experimentalMinChunkSize: 16_000,
    } } },
});
