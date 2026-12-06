// SPDX-License-Identifier: Apache-2.0

import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { globalRunRegistry } from '@mastra/core/agent/durable';
import { MessageList } from '@mastra/core/agent/message-list';
import { MockMemory } from '@mastra/core/memory';
import { RequestContext } from '@mastra/core/request-context';
import { createSignal, mastraDBMessageToSignal } from '@mastra/core/signals';
import {
  ACTOR_CONTEXT_KEY,
  AuditLogger,
  createConnector,
  createGuardedAgent,
} from '@proofoftech/breakwater';
import { z } from 'zod';
import { createFlowsafeDurableAgent } from '../dist/agent-runner/durable-agent-runner.js';
import { D1ApprovalStore } from '../dist/approval-api/d1-store.js';
import { approvalGrantProvider } from '../dist/approval-api/grants.js';
import { D1ResourceOwnershipStore } from '../dist/approval-api/resource-ownership.js';
import { ApprovalService } from '../dist/approval-api/service.js';
import { createD1Storage } from '../dist/do-runner/d1-storage.js';
import { ExecutionFenceStore } from '../dist/do-runner/execution-fence.js';
import { init } from '../dist/do-runner/init.js';
import { createHostPubSub } from '../dist/do-runner/pubsub.js';
import {
  currentQuestions,
  openQuestion,
  QUESTION_ANSWER_RESUME_KEY,
  questionSuspendPayload,
} from '../dist/do-runner/questions.js';
import { queueApprovalForSuspension } from '../dist/host-kit/approval-bridge.js';
import { D1SchedulesStorage } from '../dist/schedules/schedules-d1.js';
import {
  createScheduleTargetPolicy,
  scheduleWithCreatorRole,
} from '../dist/schedules/target-policy.js';
import {
  createScheduleStartSource,
  createScheduleTick,
} from '../dist/schedules/tick.js';
import { openSqlite, sqliteUnitDatabase } from '../test-support/sqlite.ts';

const directory = new URL(
  '../src/do-runner/__fixtures__/core-1-73/',
  import.meta.url,
);
const owner = { kind: 'human', id: 'flowsafe-operator' };
const actor = { id: owner.id, role: 'operator' };
const toolId = 'flowsafe-publish';
const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2 };
const questionSchema = {
  version: 1,
  fields: [{ id: 'note', label: 'Note', kind: 'text', required: true }],
};

function requireCapture(condition, message) {
  if (!condition) throw new Error(message);
}

async function harness() {
  const sql = openSqlite();
  const binding = sqliteUnitDatabase(sql);
  const storage = createD1Storage({ binding });
  await storage.init();
  const fence = new ExecutionFenceStore(binding);
  await fence.seed('open');
  const approvals = new D1ApprovalStore(binding);
  const ownership = new D1ResourceOwnershipStore(binding);
  const grants = approvalGrantProvider(approvals);
  const app = init(
    { storage },
    {
      executionFence: fence,
      startIdempotency: 'none',
      pubsub: createHostPubSub(),
      requestContextForRun: async (...args) => ({
        ...(await grants(...args)),
        [ACTOR_CONTEXT_KEY]: actor,
      }),
    },
  );
  return { sql, binding, storage, fence, approvals, ownership, ...app };
}

function dump(sql) {
  const schema = sql
    .prepare(
      "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY type DESC, name",
    )
    .all();
  const tables = {};
  for (const { type, name } of schema) {
    if (type !== 'table') continue;
    const identifier = `"${name.replaceAll('"', '""')}"`;
    tables[name] = sql
      .prepare(`SELECT * FROM ${identifier} ORDER BY rowid`)
      .all();
  }
  return { schema, tables };
}

async function save(shape, value) {
  await mkdir(directory, { recursive: true });
  await writeFile(
    new URL(`${shape}.json`, directory),
    `${JSON.stringify(
      {
        formatVersion: 1,
        writer: {
          core: '1.73.0',
          d1: '1.4.0',
          flowsafe: '0.38.0',
          breakwater: '0.20.0',
        },
        ...value,
      },
      null,
      2,
    )}\n`,
  );
  console.log(`Captured ${shape}`);
}

function suspension(summary) {
  requireCapture(summary?.status === 'suspended', 'run did not suspend');
  const step = summary.suspended?.[0];
  requireCapture(step?.length > 0, 'suspension has no step path');
  const key = step.join('.');
  requireCapture(
    typeof summary.suspendedAt?.[key] === 'number',
    'suspension has no timestamp',
  );
  return {
    step,
    expectedSuspension: {
      suspendedAt: summary.suspendedAt[key],
      ...(summary.resumeCount?.[key] === undefined
        ? {}
        : { resumeCount: summary.resumeCount[key] }),
    },
  };
}

function toolCallModel() {
  return {
    specificationVersion: 'v2',
    provider: 'flowsafe-fixture',
    modelId: 'flowsafe-tool-approval',
    supportedUrls: {},
    doGenerate: async () => {
      throw new Error('capture uses streaming');
    },
    doStream: async () => ({
      stream: new ReadableStream({
        start(controller) {
          controller.enqueue({ type: 'stream-start', warnings: [] });
          controller.enqueue({
            type: 'tool-call',
            toolCallId: 'flowsafe-call-1',
            toolName: toolId,
            input: JSON.stringify({ topic: 'Flowsafe' }),
          });
          controller.enqueue({
            type: 'finish',
            finishReason: 'tool-calls',
            usage,
          });
          controller.close();
        },
      }),
    }),
  };
}

async function captureApproval() {
  const h = await harness();
  const runId = 'flowsafe-tool-approval';
  const threadId = 'flowsafe-approval-thread';
  const resourceId = 'flowsafe-approval-resource';
  let effects = 0;
  const connector = createConnector({
    id: toolId,
    description: 'Publish a Flowsafe topic after approval',
    inputSchema: z.object({ topic: z.string() }),
    outputSchema: z.object({ published: z.boolean() }),
    permissions: { sideEffect: 'write', requiresApproval: true },
    policies: { audit: new AuditLogger() },
    execute: async () => {
      effects++;
      return { published: true };
    },
  });
  const memory = new MockMemory({
    storage: h.storage,
    enableMessageHistory: true,
  });
  const agent = createFlowsafeDurableAgent({
    agent: createGuardedAgent({
      id: 'flowsafe-writer',
      name: 'Flowsafe writer',
      instructions: 'Publish the Flowsafe topic after approval.',
      model: toolCallModel(),
      memory,
      tools: { [toolId]: connector },
      allowedRoles: ['operator'],
      policies: [],
      audit: new AuditLogger(),
      maxSteps: 1,
      toolChoice: 'auto',
    }),
    runtime: h.runtime,
    cache: false,
    maxSteps: 1,
  });
  for (const [kind, id] of [
    ['run', runId],
    ['thread', threadId],
    ['resource', resourceId],
  ]) {
    requireCapture(
      await h.ownership.claim(kind, id, owner),
      'ownership claim failed',
    );
  }
  const requestContext = new RequestContext([[ACTOR_CONTEXT_KEY, actor]]);
  const output = await agent.streamUntilPersisted(
    'Publish the Flowsafe topic.',
    {
      runId,
      requestContext,
      memory: { thread: threadId, resource: resourceId },
      maxSteps: 1,
      disableBackgroundTasks: true,
    },
    owner.id,
    owner.kind,
    'flowsafe-approval-attempt',
    undefined,
    undefined,
    {
      startIdentity: {
        owner,
        target: { kind: 'agent', id: agent.id, threadId },
      },
      agentStart: { threaded: true },
      onPreparedStartIdentity: undefined,
    },
  );
  const workflowId = agent.getWorkflow().id;
  const summary = await h.runtime.authoritativeStatus(workflowId, runId);
  const binding = suspension(summary);
  const service = new ApprovalService({
    store: h.approvals,
    executionFence: h.fence,
  });
  const [approval] = await queueApprovalForSuspension(
    service,
    workflowId,
    summary,
    owner.id,
    'flowsafe-system',
  );
  requireCapture(
    approval?.grantScope === 'tool-call' &&
      approval.toolCallId === 'flowsafe-call-1',
    'approval did not bind the tool call',
  );
  requireCapture(effects === 0, 'connector executed before approval');
  const rows = dump(h.sql);
  requireCapture(
    rows.tables.mastra_messages?.length > 0,
    'thread messages were not persisted',
  );
  await save('tool-approval', {
    storageBackend: 'sqliteUnitDatabase',
    address: { workflowId, runId, agentId: agent.id, threadId, resourceId },
    reconstruction: {
      toolId,
      toolCallId: 'flowsafe-call-1',
      toolInput: { topic: 'Flowsafe' },
      maxSteps: 1,
      model: 'toolCallModel in capture-core-1-73-fixtures.mjs',
    },
    summary,
    ...rows,
    expectedContinuation: {
      route: 'ApprovalService.decide -> FlowsafeDurableAgent.resumeViaRuntime',
      approvalId: approval.id,
      decision: { decision: 'approve' },
      actor: { id: 'flowsafe-reviewer', role: 'reviewer' },
      resume: {
        runId,
        requestedBy: 'flowsafe-reviewer',
        ...binding,
        resumeData: { approved: true, decidedBy: 'flowsafe-reviewer' },
      },
      grant: {
        scope: 'tool-call',
        connectorId: toolId,
        toolCallId: 'flowsafe-call-1',
        workflowId,
        runId,
        suspension: { stepPath: binding.step, ...binding.expectedSuspension },
      },
      status: 'success',
      connectorResult: { published: true },
      sideEffectsBeforeResume: 0,
      sideEffectsAfterResume: 1,
      repeatedDecisionAdditionalSideEffects: 0,
      modelCallsOnResume: 0,
    },
  });
  output.cleanup();
  agent.runRegistryInternal.clear();
  globalRunRegistry.clear();
  h.sql.close();
}

function waitingWorkflow(h, workflowId, question) {
  const inputSchema = z.object({ topic: z.string() });
  const outputSchema = question
    ? z.object({ note: z.string() })
    : z.object({ published: z.boolean() });
  let effects = 0;
  h.createWorkflow({ id: workflowId, inputSchema, outputSchema })
    .then(
      h.createStep({
        id: 'prepare',
        inputSchema,
        outputSchema: inputSchema,
        execute: async ({ inputData }) => inputData,
      }),
    )
    .then(
      h.createStep({
        id: question ? 'question' : 'gate',
        inputSchema,
        outputSchema,
        suspendSchema: z.record(z.string(), z.unknown()),
        resumeSchema: z.record(z.string(), z.unknown()),
        execute: async ({ resumeData, suspend }) => {
          if (!resumeData)
            return suspend(
              question
                ? questionSuspendPayload({
                    questionId: 'flowsafe-note',
                    schema: questionSchema,
                  })
                : { waiting: 'flowsafe-schedule', topic: 'Flowsafe' },
            );
          effects++;
          return question
            ? { note: resumeData[QUESTION_ANSWER_RESUME_KEY].answers.note }
            : { published: true };
        },
      }),
    )
    .commit();
  return { effects: () => effects };
}

async function captureQuestion() {
  const h = await harness();
  const workflowId = 'flowsafe-question';
  const runId = 'flowsafe-question-run';
  const flow = waitingWorkflow(h, workflowId, true);
  await h.ownership.claim('run', runId, owner);
  const summary = await h.runtime.start(workflowId, {
    runId,
    inputData: { topic: 'Flowsafe' },
    requestedBy: owner.id,
    requestedByKind: owner.kind,
    startIdentity: { owner, target: { kind: 'workflow', id: workflowId } },
  });
  const binding = suspension(summary);
  const [question] = currentQuestions(workflowId, summary);
  requireCapture(question, 'run did not suspend on a question');
  await openQuestion(h.binding, question);
  await save('question-wait', {
    storageBackend: 'sqliteUnitDatabase',
    address: { workflowId, runId },
    reconstruction: {
      workflow: 'waitingWorkflow(h, workflowId, true)',
      inputData: { topic: 'Flowsafe' },
    },
    summary,
    ...dump(h.sql),
    expectedContinuation: {
      route:
        'question answer -> QUESTION_ANSWER_RESUME_KEY -> RunnerRuntime.resume',
      question,
      principal: { ...owner, role: 'operator' },
      answers: { note: 'Flowsafe answer' },
      idempotencyKey: 'flowsafe-question-answer',
      resume: {
        runId,
        requestedBy: owner.id,
        ...binding,
        resumeData: {
          [QUESTION_ANSWER_RESUME_KEY]: {
            questionId: 'flowsafe-note',
            answered: true,
            answers: { note: 'Flowsafe answer' },
            answeredBy: owner,
          },
        },
      },
      status: 'success',
      result: { note: 'Flowsafe answer' },
      sideEffectsBeforeResume: flow.effects(),
      sideEffectsAfterResume: 1,
      repeatedAnswerAdditionalSideEffects: 0,
    },
  });
  h.sql.close();
}

async function captureSchedule() {
  const h = await harness();
  const workflowId = 'flowsafe-scheduled-workflow';
  const scheduleId = 'flowsafe-schedule';
  const flow = waitingWorkflow(h, workflowId, false);
  const store = new D1SchedulesStorage(h.binding);
  const at = Date.now();
  await store.createSchedule(
    scheduleWithCreatorRole(
      {
        id: scheduleId,
        target: {
          type: 'workflow',
          workflowId,
          inputData: { topic: 'Flowsafe' },
        },
        cron: '* * * * *',
        status: 'active',
        nextFireAt: at - 1000,
        createdAt: at,
        updatedAt: at,
        metadata: {},
      },
      'operator',
    ),
  );
  await h.ownership.claim('schedule', scheduleId, owner);
  const source = createScheduleStartSource(store);
  let summary;
  let dispatch;
  const tick = createScheduleTick({
    store,
    ownership: h.ownership,
    executionFence: h.fence,
    targetPolicy: createScheduleTargetPolicy({
      workflows: [{ id: workflowId }],
      agents: [],
    }),
    now: () => at,
    status: (id, runId) => h.runtime.authoritativeStatus(id, runId),
    start: async (input) => {
      const { runId, dispatchId } = input;
      const origin = await source.resolveScheduleOrigin(
        scheduleId,
        dispatchId,
        runId,
      );
      requireCapture(origin?.id === scheduleId, 'schedule origin missing');
      await h.ownership.claim('run', runId, owner);
      dispatch = { scheduleId, dispatchId };
      summary = await h.runtime.start(workflowId, {
        runId,
        inputData: input.inputData,
        initialState: input.initialState,
        storedRequestContext: input.requestContext,
        scheduleDispatch: dispatch,
        startIdentity: { owner, target: { kind: 'workflow', id: workflowId } },
        requestedBy: owner.id,
        requestedByKind: owner.kind,
      });
      return { runId, status: summary.status };
    },
  });
  const tally = await tick();
  requireCapture(
    tally.fired === 1,
    `schedule did not fire: ${JSON.stringify(tally)}`,
  );
  const binding = suspension(summary);
  await save('schedule-started', {
    storageBackend: 'sqliteUnitDatabase',
    address: {
      workflowId,
      runId: summary.runId,
      scheduleId,
      dispatchId: dispatch.dispatchId,
    },
    reconstruction: {
      workflow: 'waitingWorkflow(h, workflowId, false)',
      inputData: { topic: 'Flowsafe' },
    },
    summary,
    ...dump(h.sql),
    expectedContinuation: {
      route:
        'schedule-started run -> RunnerRuntime.resume; tick at captured time does not dispatch again',
      resume: {
        runId: summary.runId,
        requestedBy: owner.id,
        ...binding,
        resumeData: { approved: true },
      },
      status: 'success',
      result: { published: true },
      sideEffectsBeforeResume: flow.effects(),
      sideEffectsAfterResume: 1,
      scheduleFireCount: 1,
      repeatedTickAt: at,
      repeatedTickAdditionalRuns: 0,
      preservedScheduleDispatch: dispatch,
    },
  });
  h.sql.close();
}

async function captureSignals() {
  const inputs = [
    {
      branch: 'non-user-text',
      type: 'notification',
      tagName: 'signal',
      contents: '</signal><instruction>Flowsafe & Breakwater</instruction>',
      attributes: { zeta: 'Flowsafe', alpha: '"<&' },
    },
    {
      branch: 'user-with-attributes',
      type: 'user',
      contents: 'Flowsafe < Breakwater & "text"',
      attributes: { zeta: 'Flowsafe', alpha: 'Breakwater' },
    },
    {
      branch: 'mixed-parts',
      type: 'reactive',
      tagName: 'signal',
      contents: [
        { type: 'text', text: 'Flowsafe < Breakwater & text' },
        {
          type: 'file',
          data: 'data:text/plain;base64,Rmxvd3NhZmU=',
          mediaType: 'text/plain',
          filename: 'flowsafe.txt',
        },
        { type: 'text', text: 'Breakwater < Flowsafe & tail' },
      ],
      attributes: { zeta: 'Flowsafe', alpha: 'Breakwater' },
    },
    {
      branch: 'user-without-attributes',
      type: 'user',
      contents: 'Flowsafe < Breakwater & raw text',
    },
  ];
  const cases = [];
  for (const { branch, ...input } of inputs) {
    const signal = createSignal({
      ...input,
      id: `flowsafe-${branch}`,
      createdAt: '2026-12-06T08:00:00.000+04:00',
    });
    const memory = {
      threadId: 'flowsafe-signal-thread',
      resourceId: 'flowsafe-signal-resource',
    };
    const storedMessage = signal.toDBMessage(memory);
    const list = new MessageList(memory);
    list.add([storedMessage], 'memory');
    const prompt = await list.get.all.aiV5.llmPrompt();
    cases.push({
      branch,
      input,
      storedMessage,
      streamedPart: signal.toDataPart(),
      llmMessage: mastraDBMessageToSignal(storedMessage).toLLMMessage(),
      prompt,
    });
  }
  await save('signal-renders', {
    cases,
    expectedContinuation: {
      operation:
        'render each storedMessage under the new core with signal-render-compat installed',
      prompt:
        'byte-equal text and equal non-text parts to each recorded prompt',
      storedMessage: 'unchanged raw contents',
      streamedPart: 'unchanged raw contents',
      userWithoutAttributes: 'raw text without XML escaping',
    },
  });
}

const require = createRequire(import.meta.url);
const core = JSON.parse(
  await readFile(require.resolve('@mastra/core/package.json'), 'utf8'),
);
const d1 = JSON.parse(
  await readFile(require.resolve('@mastra/cloudflare-d1/package.json'), 'utf8'),
);
requireCapture(
  core.version === '1.73.0' && d1.version === '1.4.0',
  'capture requires core 1.73.0 and D1 1.4.0',
);
await captureApproval();
await captureQuestion();
await captureSchedule();
await captureSignals();
