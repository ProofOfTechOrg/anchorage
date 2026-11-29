// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';

import {
  SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY,
  SUSPENSION_QUESTION_PAYLOAD_KEY,
  SUSPENSION_TIMER_PAYLOAD_KEY,
} from './constants.js';
import { suspensionKindsOf } from './suspension-kinds.js';

describe('suspensionKindsOf', () => {
  it('classifies run-object-owned suspensions by their dot-joined step paths', () => {
    expect(
      suspensionKindsOf(
        {
          runId: 'run-1',
          status: 'suspended',
          suspended: [['ask'], ['parallel', 'collect'], ['sleep'], ['gate']],
          suspendPayload: {
            ask: {
              [SUSPENSION_QUESTION_PAYLOAD_KEY]: { questionId: 'details' },
            },
            'parallel.collect': {
              [SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY]: { keys: ['child'] },
            },
            gate: { reason: 'approve' },
            finished: { [SUSPENSION_QUESTION_PAYLOAD_KEY]: {} },
          },
        },
        ['sleep'],
      ),
    ).toEqual({
      ask: 'question',
      'parallel.collect': 'children',
      sleep: 'timer',
    });
  });

  it('omits the map when a timer marker has no verified wake', () => {
    expect(
      suspensionKindsOf(
        {
          runId: 'run-1',
          status: 'suspended',
          suspended: [['sleep']],
          suspendPayload: { sleep: { [SUSPENSION_TIMER_PAYLOAD_KEY]: true } },
        },
        [],
      ),
    ).toBeUndefined();
  });
});
