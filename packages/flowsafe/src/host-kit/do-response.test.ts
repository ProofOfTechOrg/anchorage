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

describe('publicRunSummary close settlement', () => {
  const runId = 'run-1';
  const held = {
    invocationId: 'invocation-1',
    permitGeneration: 2,
    dispatchEpoch: 1,
    deadlineAt: 9_000,
    expired: false,
  };
  const closePending = {
    status: 'cancelled',
    requestedAt: 1_000,
    runDeadlineAt: 8_000,
    invocations: [held],
  };

  it('copies only the public members of a pending close', () => {
    expect(
      publicRunSummary(
        {
          runId,
          status: 'suspended',
          closePending: {
            ...closePending,
            internal: 'not public',
            invocations: [{ ...held, internal: 'not public' }],
          },
        },
        runId,
      ).closePending,
    ).toEqual(closePending);
  });

  it.each([
    { label: 'no object', value: null },
    { label: 'another status', value: { ...closePending, status: 'success' } },
    { label: 'no request time', value: { ...closePending, requestedAt: '1' } },
    {
      label: 'a malformed run deadline',
      value: { ...closePending, runDeadlineAt: null },
    },
    { label: 'no invocation', value: { ...closePending, invocations: [] } },
    ...Object.entries({
      invocationId: '../other',
      permitGeneration: 0,
      dispatchEpoch: 4,
      deadlineAt: -1,
      expired: 'false',
    }).map(([field, malformed]) => ({
      label: `a malformed ${field}`,
      value: {
        ...closePending,
        invocations: [{ ...held, [field]: malformed }],
      },
    })),
  ])('rejects a pending close with $label', ({ value }) => {
    expect(() =>
      publicRunSummary(
        { runId, status: 'suspended', closePending: value },
        runId,
      ),
    ).toThrow(expect.objectContaining({ status: 503 }));
  });

  it('carries a settlement digest and rejects a malformed one', () => {
    const summary = (closeSettlementDigest: unknown) =>
      publicRunSummary(
        { runId, status: 'cancelled', closeSettlementDigest },
        runId,
      );

    expect(summary('a'.repeat(64)).closeSettlementDigest).toBe('a'.repeat(64));
    for (const malformed of ['a'.repeat(63), 'A'.repeat(64), null])
      expect(() => summary(malformed)).toThrow(
        expect.objectContaining({ status: 503 }),
      );
  });
});
