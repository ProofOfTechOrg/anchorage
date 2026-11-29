// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';

import { publicRunSummary } from './do-response.js';

describe('publicRunSummary suspension kinds', () => {
  const runId = 'run-1';

  it('projects the suspension kinds and legacy timer list', () => {
    expect(
      publicRunSummary(
        {
          runId,
          status: 'suspended',
          suspended: [['sleep'], ['ask'], ['collect']],
          suspensionKinds: {
            sleep: 'timer',
            ask: 'question',
            collect: 'children',
          },
          suspensionTimers: ['sleep'],
        },
        runId,
      ),
    ).toMatchObject({
      suspensionKinds: { sleep: 'timer', ask: 'question', collect: 'children' },
      suspensionTimers: ['sleep'],
    });
  });

  it.each([
    { label: 'array', value: ['timer'] },
    { label: 'null', value: null },
    { label: 'unknown kind', value: { ask: 'approval' } },
  ])('rejects a suspension kind map with $label', ({ value }) => {
    expect(() =>
      publicRunSummary(
        { runId, status: 'suspended', suspensionKinds: value },
        runId,
      ),
    ).toThrow(expect.objectContaining({ status: 503 }));
  });
});
