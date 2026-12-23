// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';
import {
  closeSettlementRefusal,
  heldCloseInvocation,
  type RemoteStepHoldOutcome,
  type RemoteStepSettlingOutcome,
} from './remote-step-control.js';

const REQUESTED_AT = 1_000;

function listed(status: 'cancelled' | 'timed_out', deadlineAt: number) {
  return heldCloseInvocation(
    {
      invocationId: 'invocation-1',
      permitGeneration: 4,
      dispatchEpoch: 2,
      deadlineAt,
      stepPath: ['step'],
      externallyHeld: false,
    },
    { transitionIntent: { status, requestedAt: REQUESTED_AT } },
  );
}

const CLOSES = {
  'cancelled, not expired': listed('cancelled', REQUESTED_AT + 1),
  'cancelled, expired': listed('cancelled', REQUESTED_AT - 1),
  timed_out: listed('timed_out', REQUESTED_AT + 1),
};
type Close = keyof typeof CLOSES;
type Hold = 'none' | 'unresolved' | RemoteStepHoldOutcome;

const HELD = 'REMOTE_STEP_HELD';
const MISMATCH = 'RUN_CLOSE_SETTLEMENT_MISMATCH';
type Answer = 'legal' | typeof HELD | typeof MISMATCH;

function holdOf(hold: Hold) {
  if (hold === 'none') return undefined;
  if (hold === 'unresolved') return {};
  return {
    resolution: { outcome: hold, digest: 'a'.repeat(64), resolvedAt: 1 },
  };
}

// Answers in the order: cancel, expire-no-effect, expire-settled-effect.
const TABLE: [Hold, Close, Answer, Answer, Answer][] = [
  ['none', 'cancelled, not expired', 'legal', 'legal', 'legal'],
  ['none', 'cancelled, expired', MISMATCH, 'legal', 'legal'],
  ['none', 'timed_out', MISMATCH, 'legal', 'legal'],
  ['unresolved', 'cancelled, not expired', HELD, HELD, HELD],
  ['unresolved', 'cancelled, expired', HELD, HELD, HELD],
  ['unresolved', 'timed_out', HELD, HELD, HELD],
  ['finalize', 'cancelled, not expired', 'legal', 'legal', 'legal'],
  ['finalize', 'cancelled, expired', MISMATCH, 'legal', 'legal'],
  ['finalize', 'timed_out', MISMATCH, 'legal', 'legal'],
  ['expire-no-effect', 'cancelled, not expired', MISMATCH, 'legal', MISMATCH],
  ['expire-no-effect', 'cancelled, expired', MISMATCH, 'legal', MISMATCH],
  ['expire-no-effect', 'timed_out', MISMATCH, 'legal', MISMATCH],
  [
    'expire-settled-effect',
    'cancelled, not expired',
    MISMATCH,
    MISMATCH,
    'legal',
  ],
  ['expire-settled-effect', 'cancelled, expired', MISMATCH, MISMATCH, 'legal'],
  ['expire-settled-effect', 'timed_out', MISMATCH, MISMATCH, 'legal'],
  ['cancel', 'cancelled, not expired', 'legal', MISMATCH, MISMATCH],
  ['cancel', 'cancelled, expired', 'legal', MISMATCH, MISMATCH],
  ['cancel', 'timed_out', 'legal', MISMATCH, MISMATCH],
];

describe('closeSettlementRefusal', () => {
  it.each(TABLE)(
    'hold %s under a %s close answers cancel %s, no-effect %s, settled-effect %s',
    (hold, close, cancel, noEffect, settledEffect) => {
      const answer = (outcome: RemoteStepSettlingOutcome) =>
        closeSettlementRefusal(CLOSES[close], holdOf(hold), outcome) ?? 'legal';
      expect([
        answer('cancel'),
        answer('expire-no-effect'),
        answer('expire-settled-effect'),
      ]).toEqual([cancel, noEffect, settledEffect]);
    },
  );
});

describe('heldCloseInvocation', () => {
  it('stores the invocation without its step path or hold flag', () => {
    expect(listed('cancelled', REQUESTED_AT + 1)).toEqual({
      invocationId: 'invocation-1',
      permitGeneration: 4,
      dispatchEpoch: 2,
      deadlineAt: REQUESTED_AT + 1,
      expired: false,
    });
  });

  it('counts a deadline at the accepted cancel as expired', () => {
    expect(listed('cancelled', REQUESTED_AT).expired).toBe(true);
  });

  it('refuses a lifecycle without an intent', () => {
    expect(() =>
      heldCloseInvocation(
        {
          invocationId: 'invocation-1',
          permitGeneration: 1,
          dispatchEpoch: 1,
          deadlineAt: 1,
          stepPath: ['step'],
          externallyHeld: false,
        },
        {},
      ),
    ).toThrow();
  });
});
