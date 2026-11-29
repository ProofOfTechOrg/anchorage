// SPDX-License-Identifier: Apache-2.0

import { expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  deploymentIdentityDatabase,
  TEST_DEPLOYMENT_IDENTITY_SECRET,
} from '../../test-support/deployment-identity.js';
import { durableKeyValueStorageFixture } from '../../test-support/durable-key-value-storage.js';
import type { ExecutionPrincipal } from '../approval-api/principal.js';
import { D1ResourceOwnershipStore } from '../approval-api/resource-ownership.js';
import type { AnswerSchema } from '../approval-api/types.js';
import { createDoRunTopology } from '../host-kit/do-run-topology.js';
import { DurableObjectRunner } from './durable-object.js';
import { init } from './init.js';
import { DeploymentInventory } from './inventory.js';
import {
  isQuestionAnswerResumeData,
  QUESTION_ANSWER_RESUME_KEY,
  questionSuspendPayload,
} from './questions.js';

const schema: AnswerSchema = {
  version: 1,
  fields: [
    {
      id: 'priority',
      label: 'Priority',
      required: true,
      kind: 'choice',
      multiple: false,
      options: [
        { id: 'normal', label: 'Normal' },
        { id: 'urgent', label: 'Urgent' },
      ],
    },
    { id: 'note', label: 'Note', required: false, kind: 'text', maxLength: 8 },
    { id: 'count', label: 'Count', required: false, kind: 'number', max: 3 },
  ],
};
const principal = {
  id: 'operator',
  kind: 'human',
  role: 'operator',
} satisfies ExecutionPrincipal;
const validAnswers = { priority: 'normal' };

async function fixture({ reask = false } = {}) {
  const deployment = 'test-deployment';
  const db = deploymentIdentityDatabase(deployment);
  const { createStep, createWorkflow, runtime } = init({ DB: db });
  const resumed = vi.fn();
  const inputSchema = z.object({});
  const outputSchema = z.object({ priority: z.string() });
  createWorkflow({ id: 'workflow', inputSchema, outputSchema })
    .then(
      createStep({
        id: 'review.priority',
        inputSchema,
        outputSchema,
        suspendSchema: z.record(z.string(), z.unknown()),
        resumeSchema: z.record(z.string(), z.unknown()),
        execute: async ({ resumeData, suspend, requestContext }) => {
          if (!resumeData)
            return suspend(
              questionSuspendPayload({ questionId: 'priority', schema }),
            );
          if (!isQuestionAnswerResumeData(resumeData))
            throw new Error('missing question answer');
          const envelope = resumeData[QUESTION_ANSWER_RESUME_KEY];
          resumed(envelope, requestContext.get(QUESTION_ANSWER_RESUME_KEY));
          if (reask && envelope.answers.priority === 'normal')
            return suspend(
              questionSuspendPayload({ questionId: 'priority', schema }),
            );
          return { priority: String(envelope.answers.priority) };
        },
      }),
    )
    .commit();

  const runner = new (class extends DurableObjectRunner<{
    DB: typeof db;
    DEPLOYMENT_TENANT: string;
    DEPLOYMENT_IDENTITY_SECRET: string;
  }> {
    protected build() {
      return runtime;
    }
    protected runOwnership() {
      return new D1ResourceOwnershipStore({
        prepare: (query) => db.prepare(query),
        batch: db.batch,
      });
    }
  })(durableKeyValueStorageFixture().state, {
    DB: db,
    DEPLOYMENT_TENANT: deployment,
    DEPLOYMENT_IDENTITY_SECRET: TEST_DEPLOYMENT_IDENTITY_SECRET,
  });
  const topology = createDoRunTopology(
    {
      idFromName: (name) => name,
      get: () => ({
        fetch: (url, initRequest) =>
          runner.fetch(new Request(url, initRequest)),
      }),
    },
    TEST_DEPLOYMENT_IDENTITY_SECRET,
  );
  const start = await topology.start({
    workflowId: 'workflow',
    runId: 'run',
    inputData: {},
    principal,
  });
  expect(start.status).toBe('suspended');
  const question = await topology.questions.get('workflow', 'run', 'priority');
  if (!question) throw new Error('question record is missing');
  const answer = (answers: unknown, idempotencyKey = 'submit-1') =>
    topology.questions.answer(question, principal, { answers, idempotencyKey });

  return { answer, db, resumed, runtime, topology };
}

it('resumes the question with validated answers in resume data', async () => {
  const { answer, resumed, topology } = await fixture();
  await expect(answer(validAnswers)).resolves.toMatchObject({
    state: 'answered',
    answers: { priority: 'normal' },
    answeredBy: { id: 'operator', kind: 'human' },
  });
  expect(resumed).toHaveBeenCalledExactlyOnceWith(
    {
      questionId: 'priority',
      answered: true,
      answers: { priority: 'normal' },
      answeredBy: { id: 'operator', kind: 'human' },
    },
    undefined,
  );
  await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
    status: 'success',
    result: { priority: 'normal' },
  });
});

it.each([
  [{}, ['priority']],
  [{ priority: 'unknown' }, ['priority']],
  [
    { priority: 'normal', note: 'too long a note', count: 4 },
    ['note', 'count'],
  ],
])('rejects invalid or partial answers %j and leaves the question open', async (answers, fieldIds) => {
  const { answer, resumed, topology } = await fixture();
  await expect(answer(answers)).rejects.toMatchObject({
    status: 400,
    reason: { code: 'ANSWERS_INVALID', fieldIds },
  });
  await expect(
    topology.questions.list('workflow', 'run'),
  ).resolves.toMatchObject([{ questionId: 'priority', state: 'open' }]);
  expect(resumed).not.toHaveBeenCalled();
});

it('conflicts on a competing answer and replays the accepted submission without resuming again', async () => {
  const { answer, resumed } = await fixture();
  const submissions = [
    { answers: validAnswers, key: 'submit-1' },
    { answers: { priority: 'urgent' }, key: 'submit-2' },
  ];
  const outcomes = await Promise.allSettled(
    submissions.map((submission) => answer(submission.answers, submission.key)),
  );
  const accepted =
    submissions[
      outcomes.findIndex((outcome) => outcome.status === 'fulfilled')
    ];
  if (!accepted) throw new Error('no answer was accepted');
  expect(outcomes).toEqual(
    expect.arrayContaining([
      expect.objectContaining({
        status: 'fulfilled',
        value: expect.objectContaining({
          state: 'answered',
          answers: accepted.answers,
        }),
      }),
      expect.objectContaining({
        status: 'rejected',
        reason: expect.objectContaining({
          status: 409,
          reason: { code: 'already_answered' },
        }),
      }),
    ]),
  );
  await expect(answer(accepted.answers, accepted.key)).resolves.toMatchObject({
    state: 'answered',
    answers: accepted.answers,
  });
  expect(resumed).toHaveBeenCalledOnce();
});

it('replays and conflicts on the answered suspension after the question is re-asked', async () => {
  const { answer, resumed, topology } = await fixture({ reask: true });
  const first = await answer(validAnswers);
  const next = await topology.questions.get('workflow', 'run', 'priority');
  expect(next).toMatchObject({ state: 'open', resumeCount: 1 });
  if (!next) throw new Error('re-asked question is missing');

  await expect(answer(validAnswers)).resolves.toEqual(first);
  await expect(
    answer({ priority: 'urgent' }, 'submit-2'),
  ).rejects.toMatchObject({
    status: 409,
    reason: { code: 'already_answered' },
  });
  expect(resumed).toHaveBeenCalledOnce();

  await expect(
    topology.questions.answer(next, principal, {
      answers: { priority: 'urgent' },
      idempotencyKey: 'submit-3',
    }),
  ).resolves.toMatchObject({ state: 'answered', resumeCount: 1 });
  await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
    status: 'success',
    result: { priority: 'urgent' },
  });
});

it('resumes an answered suspension when the same submission is retried after a resume failure', async () => {
  const { answer, resumed, runtime, topology } = await fixture();
  vi.spyOn(runtime, 'resume').mockRejectedValueOnce(new Error('resume failed'));

  await expect(answer(validAnswers)).rejects.toMatchObject({ status: 500 });
  await expect(
    topology.questions.get('workflow', 'run', 'priority'),
  ).resolves.toMatchObject({ state: 'answered', answers: validAnswers });
  await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
    status: 'suspended',
  });

  await expect(answer(validAnswers)).resolves.toMatchObject({
    state: 'answered',
    answers: validAnswers,
  });
  expect(resumed).toHaveBeenCalledOnce();
  await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
    status: 'success',
    result: { priority: 'normal' },
  });
});

it('leaves human notification inventory empty when a question opens without a drain', async () => {
  const { db, topology } = await fixture();
  await expect(
    topology.questions.get('workflow', 'run', 'priority'),
  ).resolves.toMatchObject({ state: 'open' });
  await expect(
    new DeploymentInventory(db).read('pending-human-notifications'),
  ).resolves.toMatchObject({ entries: [] });
});
