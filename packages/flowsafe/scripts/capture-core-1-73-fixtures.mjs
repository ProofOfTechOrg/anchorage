// SPDX-License-Identifier: Apache-2.0

import { spawnSync } from 'node:child_process';
import { closeSync, openSync } from 'node:fs';
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const { values } = parseArgs({
  options: {
    core: { type: 'string', default: '1.73.0' },
    d1: { type: 'string', default: '1.4.0' },
    output: {
      type: 'string',
    },
    'build-log': { type: 'string' },
  },
});
if (!values['build-log']) throw new Error('--build-log is required');
const require = createRequire(import.meta.url);
const manifest = async (name) =>
  JSON.parse(await readFile(require.resolve(`${name}/package.json`), 'utf8'));
const [core, d1, flowsafe, breakwater] = await Promise.all([
  manifest('@mastra/core'),
  manifest('@mastra/cloudflare-d1'),
  JSON.parse(
    await readFile(new URL('../package.json', import.meta.url), 'utf8'),
  ),
  manifest('@proofoftech/breakwater'),
]);
if (core.version !== values.core || d1.version !== values.d1)
  throw new Error('installed versions do not match --core and --d1');
await Promise.all([
  rm(new URL('../dist/', import.meta.url), { recursive: true, force: true }),
  rm(new URL('../../breakwater/dist/', import.meta.url), {
    recursive: true,
    force: true,
  }),
]);
const log = openSync(values['build-log'], 'a');
try {
  // Build before importing dist: a stale output cannot become capture evidence.
  const built = spawnSync(
    'pnpm',
    ['--filter', '@proofoftech/flowsafe', 'build'],
    {
      cwd: new URL('../../..', import.meta.url),
      stdio: ['ignore', log, log],
    },
  );
  console.log(
    `pnpm --filter @proofoftech/flowsafe build (includes Breakwater prebuild): ${built.status}`,
  );
  if (built.error) throw built.error;
  if (built.status !== 0)
    throw new Error('capture build failed; see --build-log');
} finally {
  closeSync(log);
}
const output =
  values.output ??
  `../src/do-runner/__fixtures__/core-${core.version.split('.').slice(0, 2).join('-')}/`;
const directory = new URL(
  output.endsWith('/') ? output : `${output}/`,
  import.meta.url,
);
const writer = {
  core: core.version,
  d1: d1.version,
  flowsafe: flowsafe.version,
  breakwater: breakwater.version,
};
const { captureFixtures } = await import('./capture-core-fixtures.mjs');
await mkdir(directory, { recursive: true });
const outputFiles = [];
await captureFixtures(async (shape, value) => {
  await writeFile(
    new URL(`${shape}.json`, directory),
    `${JSON.stringify({ formatVersion: 2, writer, ...value }, null, 2)}\n`,
  );
  outputFiles.push(fileURLToPath(new URL(`${shape}.json`, directory)));
  console.log(`Captured ${shape}`);
});

const formatted = spawnSync(
  'pnpm',
  ['exec', 'biome', 'format', '--write', ...outputFiles],
  {
    cwd: new URL('../../..', import.meta.url),
    stdio: 'inherit',
  },
);
if (formatted.error) throw formatted.error;
if (formatted.status !== 0) throw new Error('fixture formatting failed');
