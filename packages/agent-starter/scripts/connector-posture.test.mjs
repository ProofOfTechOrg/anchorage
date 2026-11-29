// SPDX-License-Identifier: Apache-2.0

import { spawnSync } from 'node:child_process';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';

const scriptPath = fileURLToPath(
  new URL('../../breakwater/scripts/connector-posture.mjs', import.meta.url),
);
const fixturePath = fileURLToPath(
  new URL('./connector-posture.fixture.mjs', import.meta.url),
);

it('exits nonzero for the starter connector’s existing posture failures', () => {
  const { status, stdout, stderr } = spawnSync(
    process.execPath,
    ['--experimental-strip-types', scriptPath, fixturePath],
    { encoding: 'utf8' },
  );

  expect(status, stderr).toBe(1);
  expect(JSON.parse(stdout).failures).toEqual([
    { connectorId: 'starter_recordAction', code: 'MISSING_IDEMPOTENCY_STORE' },
    { connectorId: 'starter_recordAction', code: 'EMPTY_EGRESS' },
  ]);
});
