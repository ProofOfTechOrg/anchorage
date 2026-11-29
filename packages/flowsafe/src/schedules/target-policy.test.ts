// SPDX-License-Identifier: Apache-2.0

import { expect, it } from 'vitest';
import { createScheduleTargetPolicy } from './target-policy.js';

it('refuses an unknown target kind even when its agent id is catalogued', () => {
  const policy = createScheduleTargetPolicy({
    workflows: [],
    agents: [{ id: 'a1' }],
  });

  expect(
    policy.authorize({ type: 'webhook', agentId: 'a1' } as never, 'operator'),
  ).toEqual({ allowed: false, status: 400, reason: 'unknown-target-kind' });
});
