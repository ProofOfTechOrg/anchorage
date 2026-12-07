// SPDX-License-Identifier: Apache-2.0

import { readFile } from 'node:fs/promises';
import { describe, expect, it } from 'vitest';
import {
  observeAgentScheduleTermination,
  observeApproval,
  observeQuestion,
  observeWorkflowSchedule,
} from '../../scripts/capture-core-fixtures.mjs';

function comparableContinuation(observed) {
  const value = structuredClone(observed);
  if (value.answeredQuestion) delete value.answeredQuestion.updatedAt;
  if (value.terminalCleanup)
    delete value.terminalCleanup.response.summary.updatedAt;
  if (value.threadRowsAfterResume)
    value.threadRowsAfterResume = value.threadRowsAfterResume.map((row) => {
      const content = JSON.parse(row.content);
      if (row.role === 'assistant')
        for (const part of content.parts) {
          delete part.createdAt;
          delete part.updatedAt;
        }
      return { ...row, content };
    });
  return value;
}

describe('core 1.73 snapshot continuation under core 1.86', () => {
  it.each([
    ['tool-approval', observeApproval],
    ['question-wait', observeQuestion],
    ['schedule-started', observeWorkflowSchedule],
    ['schedule-agent-started', observeApproval],
  ])('preserves the recorded %s continuation in fresh storage', async (shape, observe) => {
    const fixture = JSON.parse(
      await readFile(
        new URL(`./__fixtures__/core-1-73/${shape}.json`, import.meta.url),
        'utf8',
      ),
    );
    const observed = await observe(fixture);
    if (fixture.observedContinuation.terminalCleanup)
      observed.terminalCleanup = await observeAgentScheduleTermination(fixture);
    expect(comparableContinuation(observed)).toEqual(
      comparableContinuation(fixture.observedContinuation),
    );
  });
});
