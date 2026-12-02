import { createHash } from 'node:crypto';
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawnSync } from 'node:child_process';
import ts from 'typescript';

const here = dirname(fileURLToPath(import.meta.url));
const configPath = join(here, 'tsconfig.json');
const config = ts.readConfigFile(configPath, ts.sys.readFile);
if (config.error) throw new Error(ts.flattenDiagnosticMessageText(config.error.messageText, '\n'));
const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, here);
const [outputArgument, bundleArgument] = process.argv.slice(2);
if (!outputArgument) throw new Error('Pass a new output directory and optionally a ZIP path');
const output = resolve(outputArgument);
if (existsSync(output)) throw new Error('Use a new output directory');
const program = ts.createProgram(parsed.fileNames, parsed.options);
const diagnostics = ts.getPreEmitDiagnostics(program);
if (diagnostics.length) {
  process.stderr.write(ts.formatDiagnosticsWithColorAndContext(diagnostics, {
    getCurrentDirectory: () => here, getCanonicalFileName: path => path, getNewLine: () => '\n',
  }));
  process.exit(1);
}
const emit = program.emit();
if (emit.emitSkipped) throw new Error('Inventory stocktake TypeScript emit was skipped');

const compiled = parsed.options.outDir;
for (const item of readdirSync(compiled, { recursive: true, withFileTypes: true })) {
  if (!item.isFile() || !item.name.endsWith('.js')) continue;
  const file = join(item.parentPath || item.path, item.name);
  const source = readFileSync(file, 'utf8');
  const emitted = source.replace(/require\((["'])(@(server|shared)\/[^"']+)\1\)/g, (_, quote, alias) => {
    const target = join(compiled, alias.substring(1));
    if (!existsSync(target) && !existsSync(target + '.js')) throw new Error('Unresolved build alias ' + alias);
    let specifier = relative(dirname(file), target).replace(/\\/g, '/');
    if (!specifier.startsWith('.')) specifier = './' + specifier;
    return 'require(' + quote + specifier + quote + ')';
  });
  if (emitted !== source) writeFileSync(file, emitted, 'utf8');
}

const pin = createHash('sha256');
// TypeScript normalizes slashes even on Windows. Use the project's parsed input list.
const files = parsed.fileNames.map(file => resolve(file)).sort();
if (!files.length) throw new Error('No stocktake source files in the build');
for (const file of [...files, configPath, join(here, 'package-lock.json')])
  pin.update(relative(here, file).replace(/\\/g, '/') + '\0').update(readFileSync(file));
const fingerprint = pin.digest('hex');
const python = process.env.STOCKTAKE_BUILD_PYTHON || 'python';
const args = [
  join(here, '..', 'build_runtime.py'), '--source-dist', compiled, '--build-fingerprint', fingerprint,
  '--node-modules', join(here, 'node_modules'), '--output', output,
];
if (process.platform === 'win32') args.push('--node-exe', process.execPath);
if (bundleArgument) args.push('--bundle', resolve(bundleArgument));
const completion = spawnSync(python, args, { cwd: here, stdio: 'inherit', windowsHide: true });
if (completion.error) throw completion.error;
process.exitCode = completion.status ?? 1;
