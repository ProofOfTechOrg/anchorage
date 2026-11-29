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
import {
  type DurableObjectRunLifecycleHooks,
  DurableObjectRunner,
} from './durable-object.js';
import { init } from './init.js';
import { DeploymentInventory } from './inventory.js';
import {
  isQuestionAnswerResumeData,
  QUESTION_ANSWER_RESUME_KEY,
  questionSuspendPayload,
  readEarlyAnswer,
} from './questions.js';
import { QUESTION_EARLY_ANSWERS_TABLE } from './run-storage-tables.js';
import { MIN_SUSPENSION_DEADLINE_MS } from './suspension-deadline.js';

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

async function questionHarness({
  reask = false,
  deadlineMs,
  beforeAsk,
  rejectResume = false,
  authorizeAnswer = () => true,
  audit,
}: {
  reask?: boolean;
  deadlineMs?: number;
  beforeAsk?: () => Promise<void>;
  rejectResume?: boolean;
  authorizeAnswer?: DurableObjectRunLifecycleHooks['authorizeAnswer'];
  audit?: DurableObjectRunLifecycleHooks['audit'];
} = {}) {
  const deployment = 'test-deployment';
  const db = deploymentIdentityDatabase(deployment);
  const { createStep, createWorkflow, runtime } = init({ DB: db });
  const resumed = vi.fn();
  const inputSchema = z.object({});
  const outputSchema = z.object({ priority: z.string() });
  createWorkflow({ id: 'workflow', inputSchema, outputSchema })
    .then(
      createStep({
        id: 'prepare',
        inputSchema,
        outputSchema: inputSchema,
        execute: async () => ({}),
      }),
    )
    .then(
      createStep({
        id: 'review.priority',
        inputSchema,
        outputSchema,
        suspendSchema: z.record(z.string(), z.unknown()),
        resumeSchema: z
          .record(z.string(), z.unknown())
          .refine(() => !rejectResume),
        execute: async ({ resumeData, suspend, requestContext }) => {
          if (!resumeData) {
            await beforeAsk?.();
            return suspend(
              questionSuspendPayload({
                questionId: 'priority',
                schema,
                deadlineMs,
              }),
            );
          }
          if (!isQuestionAnswerResumeData(resumeData))
            throw new Error('missing question answer');
          const envelope = resumeData[QUESTION_ANSWER_RESUME_KEY];
          resumed(envelope, requestContext.get(QUESTION_ANSWER_RESUME_KEY));
          if (!envelope.answered) return { priority: envelope.reason };
          if (reask && envelope.answers.priority === 'normal')
            return suspend(
              questionSuspendPayload({ questionId: 'priority', schema }),
            );
          return { priority: String(envelope.answers.priority) };
        },
      }),
    )
    .commit();

  const journal = durableKeyValueStorageFixture();
  class QuestionRunner extends DurableObjectRunner<{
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
    protected runLifecycle(): DurableObjectRunLifecycleHooks {
      return {
        authorizeAnswer,
        audit,
        abandonApprovals: async () => undefined,
      };
    }
  }
  const env = {
    DB: db,
    DEPLOYMENT_TENANT: deployment,
    DEPLOYMENT_IDENTITY_SECRET: TEST_DEPLOYMENT_IDENTITY_SECRET,
  };
  let runner = new QuestionRunner(journal.state, env);
  const restartRunner = () => {
    runner = new QuestionRunner(journal.state, env);
    return runner;
  };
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
  const start = () =>
    topology.start({
      workflowId: 'workflow',
      runId: 'run',
      inputData: {},
      principal,
    });
  const earlyAnswer = (answers: unknown, questionId = 'priority') =>
    topology.questions.answerEarly(
      { workflowId: 'workflow', runId: 'run', questionId, state: 'not-open' },
      principal,
      { answers, idempotencyKey: 'early-1' },
    );
  return {
    db,
    earlyAnswer,
    journal,
    restartRunner,
    resumed,
    runtime,
    runner,
    start,
    topology,
  };
}

async function fixture(options?: Parameters<typeof questionHarness>[0]) {
  const harness = await questionHarness(options);
  const { topology } = harness;
  expect((await harness.start()).status).toBe('suspended');
  const question = await topology.questions.get('workflow', 'run', 'priority');
  if (!question) throw new Error('question record is missing');
  const answer = (answers: unknown, idempotencyKey = 'submit-1') =>
    topology.questions.answer(question, principal, { answers, idempotencyKey });

  return { ...harness, answer };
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

it('resumes an answered suspension on a status read after a resume failure', async () => {
  const { answer, resumed, runtime, topology } = await fixture();
  const firstAttemptAt = Date.now();
  const now = vi.spyOn(Date, 'now').mockReturnValue(firstAttemptAt);
  vi.spyOn(runtime, 'resume').mockRejectedValueOnce(new Error('resume failed'));

  try {
    await expect(answer(validAnswers)).rejects.toMatchObject({ status: 500 });
    await expect(
      topology.questions.get('workflow', 'run', 'priority'),
    ).resolves.toMatchObject({ state: 'answered', answers: validAnswers });
    now.mockReturnValue(firstAttemptAt + 60_000);
    await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
      status: 'success',
      result: { priority: 'normal' },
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
  } finally {
    now.mockRestore();
  }
});

it.each([
  'answered',
  'expired',
] as const)('fails the run after five attempts when resumeSchema rejects the %s envelope', async (state) => {
  const { answer, journal, restartRunner, resumed, runner, runtime, topology } =
    await fixture({
      rejectResume: true,
      deadlineMs: state === 'expired' ? MIN_SUSPENSION_DEADLINE_MS : undefined,
    });
  const resume = vi.spyOn(runtime, 'resume');
  const dueAt = await journal.storage.getAlarm?.();
  if (state === 'expired' && dueAt == null)
    throw new Error('question deadline was not armed');
  let time = dueAt ?? Date.now();
  const now = vi.spyOn(Date, 'now').mockReturnValue(time);
  try {
    if (state === 'answered') {
      await expect(answer(validAnswers)).rejects.toMatchObject({
        status: 400,
      });
    } else {
      await runner.alarm();
    }
    await expect(
      topology.questions.get('workflow', 'run', 'priority'),
    ).resolves.toMatchObject({ state });
    const restarted = restartRunner();
    const retryDelays = [60_000, 120_000, 240_000, 480_000];
    for (const [index, delay] of retryDelays.entries()) {
      await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
        status: 'suspended',
      });
      expect(resume).toHaveBeenCalledTimes(index + 1);
      time += delay;
      now.mockReturnValue(time);
      await restarted.alarm();
    }
    await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
      status: 'failed',
      errorEnvelope: { code: 'QUESTION_RESUME_FAILED' },
    });
    expect(resume).toHaveBeenCalledTimes(5);
    expect(resumed).not.toHaveBeenCalled();
    await expect(journal.storage.getAlarm?.()).resolves.toBeNull();
  } finally {
    now.mockRestore();
    resume.mockRestore();
  }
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

async function beforeQuestion(options?: Parameters<typeof questionHarness>[0]) {
  let entered = () => {};
  let release = () => {};
  const ready = new Promise<void>((resolve) => {
    entered = resolve;
  });
  const proceed = new Promise<void>((resolve) => {
    release = resolve;
  });
  const harness = await questionHarness({
    ...options,
    beforeAsk: () => {
      entered();
      return proceed;
    },
  });
  const started = harness.start();
  await Promise.race([
    ready,
    started.then(() => {
      throw new Error('workflow finished before the question step');
    }),
  ]);
  return { ...harness, release, started };
}

it('retains an early answer and authorizes it against the first suspension before resuming', async () => {
  const authorizeAnswer = vi.fn(() => true);
  const { earlyAnswer, release, resumed, started, topology } =
    await beforeQuestion({ authorizeAnswer, reask: true });
  try {
    await expect(earlyAnswer(validAnswers)).resolves.toEqual({
      workflowId: 'workflow',
      runId: 'run',
      questionId: 'priority',
      state: 'not-open',
    });
    expect(authorizeAnswer).not.toHaveBeenCalled();
  } finally {
    release();
  }
  await started;
  await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
    status: 'suspended',
    resumeCount: { 'review.priority': 1 },
  });
  expect(authorizeAnswer).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({
      questionId: 'priority',
      stepKey: 'review.priority',
      resumeCount: 0,
    }),
    principal,
    { storedSubmission: true },
  );
  expect(resumed).toHaveBeenCalledOnce();
  await expect(earlyAnswer(validAnswers)).rejects.toMatchObject({
    status: 409,
    reason: { code: 'QUESTION_NOT_OPEN' },
  });
});

it.each([
  { allowed: true, answers: { priority: 'unknown' }, fieldIds: ['priority'] },
  { allowed: false, answers: validAnswers, fieldIds: [] },
])('discards an invalid or unauthorized early answer ($allowed)', async ({
  allowed,
  answers,
  fieldIds,
}) => {
  const audit = vi.fn();
  const { earlyAnswer, release, resumed, started, topology } =
    await beforeQuestion({ authorizeAnswer: () => allowed, audit });
  try {
    await expect(earlyAnswer(answers)).resolves.toMatchObject({
      state: 'not-open',
    });
  } finally {
    release();
  }
  await started;
  const question = await topology.questions.get('workflow', 'run', 'priority');
  expect(question).toMatchObject({ state: 'open' });
  expect(audit).toHaveBeenCalledExactlyOnceWith({
    action: 'question.early-answer',
    actor: { id: 'operator', role: 'operator' },
    resource: 'question:workflow:run:priority',
    decision: 'denied',
    reason: allowed ? 'invalid answers' : 'forbidden',
    detail: { fieldIds },
  });
  expect(resumed).not.toHaveBeenCalled();
});

it('discards a retained answer when authorization throws and accepts a live answer', async () => {
  const audit = vi.fn();
  const { db, earlyAnswer, journal, release, started, topology } =
    await beforeQuestion({
      audit,
      authorizeAnswer: () => {
        throw new Error('directory lookup failed');
      },
    });
  try {
    await earlyAnswer(validAnswers);
  } finally {
    release();
    await started;
  }
  expect(journal.values.has('flowsafe:run-leg:v1')).toBe(false);
  await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
    status: 'suspended',
  });
  const question = await topology.questions.get('workflow', 'run', 'priority');
  if (!question) throw new Error('question record is missing');
  await expect(readEarlyAnswer(db, question)).resolves.toBeNull();
  await expect(
    topology.questions.answer(question, principal, {
      answers: { priority: 'urgent' },
      idempotencyKey: 'live-1',
    }),
  ).resolves.toMatchObject({
    state: 'answered',
    answers: { priority: 'urgent' },
  });
  expect(audit).toHaveBeenCalledExactlyOnceWith({
    action: 'question.early-answer',
    actor: { id: 'operator', role: 'operator' },
    resource: 'question:workflow:run:priority',
    decision: 'error',
    reason: 'authorization failed',
    detail: { fieldIds: [] },
  });
});

it('discards a retained answer with an unreadable principal and expires the question', async () => {
  const audit = vi.fn();
  const { db, earlyAnswer, journal, release, runner, started, topology } =
    await beforeQuestion({ audit, deadlineMs: MIN_SUSPENSION_DEADLINE_MS });
  try {
    await earlyAnswer(validAnswers);
    await db
      .prepare(
        `UPDATE ${QUESTION_EARLY_ANSWERS_TABLE} SET answered_by_context = ?`,
      )
      .bind('{')
      .run();
  } finally {
    release();
    await started;
  }
  await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
    status: 'suspended',
  });
  const dueAt = await journal.storage.getAlarm?.();
  if (dueAt == null) throw new Error('question deadline was not armed');
  const now = vi.spyOn(Date, 'now').mockReturnValue(dueAt);
  try {
    await runner.alarm();
    await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
      status: 'success',
      result: { priority: 'expired' },
    });
    expect(audit).toHaveBeenCalledExactlyOnceWith({
      action: 'question.early-answer',
      actor: null,
      resource: 'question:workflow:run:priority',
      decision: 'error',
      reason: 'invalid stored submission',
      detail: { fieldIds: [] },
    });
  } finally {
    now.mockRestore();
  }
});

it('lets the host deny a retained answer using the submitter’s current role', async () => {
  const roles = new Map([['operator', 'operator']]);
  const { earlyAnswer, release, started, topology } = await beforeQuestion({
    authorizeAnswer: (_question, submitter, context) =>
      submitter.kind === 'human' &&
      (context?.storedSubmission ? roles.get(submitter.id) : submitter.role) ===
        'operator',
  });
  try {
    await earlyAnswer(validAnswers);
    roles.set('operator', 'viewer');
  } finally {
    release();
    await started;
  }
  await expect(topology.status('workflow', 'run')).resolves.toMatchObject({
    status: 'suspended',
  });
  await expect(
    topology.questions.get('workflow', 'run', 'priority'),
  ).resolves.toMatchObject({ state: 'open' });
});

it('caps pending early answers at 32 per run', async () => {
  const { earlyAnswer, release, started } = await beforeQuestion();
  try {
    const outcomes = await Promise.allSettled(
      Array.from({ length: 33 }, (_, index) =>
        earlyAnswer(validAnswers, `question-${index}`),
      ),
    );
    expect(
      outcomes.filter(({ status }) => status === 'fulfilled'),
    ).toHaveLength(32);
    expect(outcomes.filter(({ status }) => status === 'rejected')).toEqual([
      expect.objectContaining({
        reason: expect.objectContaining({
          status: 409,
          reason: { code: 'EARLY_ANSWER_LIMIT' },
        }),
      }),
    ]);
  } finally {
    release();
    await started;
  }
});

it.each([
  'not%2Fpath-safe',
  'a'.repeat(129),
])('rejects an early answer for an unsupported question ID %s', async (questionId) => {
  const { earlyAnswer } = await questionHarness();
  await expect(earlyAnswer(validAnswers, questionId)).rejects.toMatchObject({
    status: 404,
  });
});

it('delivers the stored answer when it wins before a due deadline can resume', async () => {
  const { answer, journal, resumed, runner, runtime, topology } = await fixture(
    { deadlineMs: MIN_SUSPENSION_DEADLINE_MS },
  );
  const dueAt = await journal.storage.getAlarm?.();
  if (dueAt == null) throw new Error('question deadline was not armed');
  const now = vi.spyOn(Date, 'now').mockReturnValue(dueAt);
  try {
    vi.spyOn(runtime, 'resume').mockRejectedValueOnce(
      new Error('resume interrupted'),
    );
    const submission = answer(validAnswers);
    await expect(submission).rejects.toMatchObject({ status: 500 });
    now.mockReturnValue(dueAt + 60_000);
    await runner.alarm();
    await expect(
      topology.questions.get('workflow', 'run', 'priority'),
    ).resolves.toMatchObject({
      state: 'answered',
      answers: validAnswers,
    });
    expect(resumed).toHaveBeenCalledExactlyOnceWith(
      {
        questionId: 'priority',
        answered: true,
        answers: validAnswers,
        answeredBy: { id: 'operator', kind: 'human' },
      },
      undefined,
    );
  } finally {
    now.mockRestore();
  }
});

it('rejects an answer submitted while the expiry resume is in flight', async () => {
  const { answer, journal, resumed, runner, runtime, topology } = await fixture(
    { deadlineMs: MIN_SUSPENSION_DEADLINE_MS },
  );
  const dueAt = await journal.storage.getAlarm?.();
  if (dueAt == null) throw new Error('question deadline was not armed');
  const now = vi.spyOn(Date, 'now').mockReturnValue(dueAt);
  const resume = runtime.resume.bind(runtime);
  let entered = () => {};
  let release = () => {};
  const enteredResume = new Promise<void>((resolve) => {
    entered = resolve;
  });
  const releaseResume = new Promise<void>((resolve) => {
    release = resolve;
  });
  vi.spyOn(runtime, 'resume').mockImplementationOnce(async (...args) => {
    entered();
    await releaseResume;
    return resume(...args);
  });
  const alarm = runner.alarm();
  try {
    await Promise.race([
      enteredResume,
      alarm.then(() => {
        throw new Error('deadline wake finished before attempting the resume');
      }),
    ]);
    await expect(
      topology.questions.get('workflow', 'run', 'priority'),
    ).resolves.toMatchObject({
      state: 'expired',
    });
    const submitted = answer(validAnswers);
    release();
    await expect(submitted).rejects.toMatchObject({
      status: 409,
      reason: { code: 'QUESTION_NOT_OPEN' },
    });
    expect(resumed).toHaveBeenCalledExactlyOnceWith(
      { questionId: 'priority', answered: false, reason: 'expired' },
      undefined,
    );
  } finally {
    release();
    await alarm;
    now.mockRestore();
  }
});
