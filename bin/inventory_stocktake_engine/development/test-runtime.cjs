'use strict';

const { execFileSync } = require('node:child_process');
const { readFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join, resolve } = require('node:path');

// Use the same verified archive as the portable host unless testing a candidate build.
const engine = resolve(__dirname, '..');
const runtime = process.env.STOCKTAKE_ENGINE_RUNTIME;
if (runtime) module.exports = resolve(runtime);
else {
  const proof = JSON.parse(readFileSync(join(engine, 'runtime-bundle-proof.json'), 'utf8'));
  module.exports = execFileSync(process.env.STOCKTAKE_BUILD_PYTHON || 'python', [
    '-X', 'utf8', join(engine, 'unpack_runtime.py'), join(engine, 'engine-runtime-win64.zip'),
    proof.sha256, join(tmpdir(), 'lighthouse-stocktake-test-runtime'),
  ], { encoding: 'utf8', windowsHide: true }).trim();
}
