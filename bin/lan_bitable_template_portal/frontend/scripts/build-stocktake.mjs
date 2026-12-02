import { existsSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const cwd = fileURLToPath(new URL('../stocktake-ui/', import.meta.url));
const npm = process.env.npm_execpath;
if (!npm) throw new Error('请通过 npm run build 构建灯塔前端');
function run(args) {
  const result = spawnSync(process.execPath, [npm, ...args], { cwd, stdio: 'inherit' });
  if (result.error) throw result.error;
  if (result.status !== 0) process.exit(result.status ?? 1);
}
if (!existsSync(new URL('../stocktake-ui/node_modules/.package-lock.json', import.meta.url))) {
  run(['ci', '--no-fund', '--no-audit']);
}
run(['run', 'build']);
