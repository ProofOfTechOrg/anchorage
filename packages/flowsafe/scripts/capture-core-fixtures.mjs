// SPDX-License-Identifier: Apache-2.0

import { globalRunRegistry } from '@mastra/core/agent/durable';
import { MessageList } from '@mastra/core/agent/message-list';
import { createSignal, mastraDBMessageToSignal } from '@mastra/core/signals';
import { bindAgentThread } from '../dist/agent-runner/agent-run-state.js';
import {
  connectorGrantsForLeg,
  defaultResumeData,
  expectedSuspensionFor,
} from '../dist/approval-api/grants.js';
import { ApprovalService } from '../dist/approval-api/service.js';
import {
  answerQuestion,
  currentQuestions,
  openQuestion,
  QUESTION_ANSWER_RESUME_KEY,
} from '../dist/do-runner/questions.js';
import { createScheduleAgentDispatchReceipt } from '../dist/schedules/schedules-d1.js';
import {
  createScheduleTargetPolicy,
  scheduleWithCreatorRole,
} from '../dist/schedules/target-policy.js';
import {
  createScheduleStartSource,
  createScheduleTick,
} from '../dist/schedules/tick.js';
import {
  approvalAgentHost,
  comparableSignalPrompt,
  dump,
  harness,
  hostResume,
  owner,
  principal,
  requireCapture,
  requireEqual,
  requireOwner,
  reviewer,
  suspension,
  toolId,
  waitingWorkflow,
} from './core-fixture-helpers.mjs';

const plain = (value) => JSON.parse(JSON.stringify(value));

function close(h) {
  globalRunRegistry.clear();
  h.sql.close();
}

async function refused(operation, expectedName) {
  let failure;
  try {
    await operation();
  } catch (error) {
    failure = error;
  }
  requireCapture(failure, `operation did not refuse with ${expectedName}`);
  requireEqual(failure.name, expectedName, 'refusal type');
  return failure.name;
}

function replayResume(expected) {
  const { runId, ...options } = expected.resume;
  return { runId, options };
}

function trustedContext(tables, address) {
  const row = tables.mastra_workflow_snapshot.find(
    (candidate) =>
      candidate.workflow_name === address.workflowId &&
      candidate.run_id === address.runId,
  );
  requireCapture(row, 'agent root snapshot missing');
  const context = JSON.parse(row.snapshot).requestContext;
  return Object.fromEntries(
    [
      'runId',
      'threadId',
      'resourceId',
      'breakwater.actor',
      'breakwater.principalPermissions',
      'breakwater.auditContext',
    ].map((key) => [key, context[key]]),
  );
}

function publishedScheduleReceipt(trigger) {
  return {
    action: trigger.metadata.action,
    outcome: trigger.outcome,
    runId: trigger.runId,
    signalId: trigger.metadata.signalId,
  };
}

function threadOutcome(fixture, rows) {
  const before = fixture.tables.mastra_messages;
  requireEqual(rows.length, 2, 'thread message count');
  const initialRole = fixture.expectedContinuation.threadMessages.initialRole;
  const initial = before.find((row) => row.role === initialRole);
  requireCapture(initial, 'captured initial message missing');
  requireEqual(
    rows.find((row) => row.id === initial.id),
    initial,
    'captured initial message changed',
  );
  const assistant = before.find((row) => row.role === 'assistant');
  const result = rows.find((row) => row.id === assistant.id);
  requireCapture(result, 'captured assistant identity lost');
  const { content: beforeContent, ...beforeIdentity } = assistant;
  const { content, ...afterIdentity } = result;
  requireEqual(afterIdentity, beforeIdentity, 'assistant row identity');
  const parts = JSON.parse(content).parts;
  requireEqual(parts.length, 1, 'tool result part count');
  requireEqual(parts[0].type, 'tool-invocation', 'tool result part');
  requireEqual(
    parts[0].toolInvocation,
    {
      state: 'result',
      result: { published: true },
      toolCallId: 'flowsafe-call-1',
      toolName: toolId,
      args: { topic: 'Flowsafe' },
      approval: { id: 'flowsafe-call-1', approved: true },
    },
    'connector result and tool-call binding',
  );
  requireEqual(
    JSON.parse(content).metadata,
    JSON.parse(beforeContent).metadata,
    'assistant metadata',
  );
  requireEqual(
    rows.filter((row) => row.role === 'user').length,
    initialRole === 'user' ? 1 : 0,
    'duplicate user message',
  );
  return {
    initialRole,
    initialRowUnchanged: true,
    assistantIdentityPreserved: true,
    assistantToolCallState: 'result',
    additionalMessages: 0,
    toolResults: 1,
    userMessages: initialRole === 'user' ? 1 : 0,
    connectorResult: { published: true },
  };
}

export async function observeApproval(fixture) {
  const h = await harness(fixture);
  const hosted = approvalAgentHost(h, fixture.address, fixture.principal);
  const expected = fixture.expectedContinuation;
  let grant;
  const service = new ApprovalService({
    store: h.approvals,
    executionFence: h.fence,
    resumeRun: async (record, decision) => {
      requireEqual(
        record.resumeTarget,
        expected.resumeTarget,
        'approval resume target',
      );
      grant = await connectorGrantsForLeg(
        h.approvals,
        record.workflowId,
        record.runId,
        {
          kind: 'resume',
          step: record.stepPath,
          suspendedAt: record.suspendedAt,
          resumeCount: record.resumeCount,
        },
      );
      requireEqual(grant, [expected.grant], 'minted connector grant');
      return hostResume(hosted, fixture.address, {
        runId: record.runId,
        requestedBy: record.decidedBy,
        step: record.stepPath,
        resumeData: defaultResumeData(record, decision),
        ...expectedSuspensionFor(record),
      });
    },
  });
  const decided = await service.decide(
    expected.approvalId,
    expected.decision,
    reviewer,
  );
  requireCapture(
    decided.resume.attempted && decided.resume.ok,
    `approval resume failed: ${JSON.stringify(decided.resume)}`,
  );
  const summary = decided.resume.summary;
  requireEqual(summary.status, expected.status, 'approval continuation status');
  requireEqual(
    hosted.counters,
    { effects: 1, modelCalls: 0 },
    'approval resume side effects',
  );
  const resumedRows = dump(h.sql);
  const restoredContext = trustedContext(resumedRows.tables, fixture.address);
  const resumedRoot = resumedRows.tables.mastra_workflow_snapshot.find(
    (row) =>
      row.workflow_name === fixture.address.workflowId &&
      row.run_id === fixture.address.runId,
  );
  const scheduleDispatch = JSON.parse(resumedRoot.snapshot).requestContext?.[
    'flowsafe.runLifecycle'
  ]?.scheduleDispatch;
  let scheduleDispatchReceipt;
  if (expected.scheduleDispatchReceipt) {
    const trigger = await h.schedules.getTrigger(
      fixture.address.scheduleId,
      fixture.address.dispatchId,
    );
    scheduleDispatchReceipt = publishedScheduleReceipt(trigger);
    requireEqual(
      scheduleDispatchReceipt,
      expected.scheduleDispatchReceipt,
      'scheduled agent receipt after resume',
    );
  }
  if (expected.scheduleDispatch)
    requireEqual(
      scheduleDispatch,
      expected.scheduleDispatch,
      'scheduled agent dispatch after resume',
    );
  requireEqual(
    restoredContext,
    expected.trustedContextOnResume,
    'trusted resume context',
  );
  const thread = threadOutcome(fixture, resumedRows.tables.mastra_messages);
  requireEqual(thread, expected.threadMessages, 'thread continuation');
  const duplicateDecision = await refused(
    () => service.decide(expected.approvalId, expected.decision, reviewer),
    'ApprovalConflictError',
  );
  requireEqual(
    hosted.counters.effects,
    1,
    'repeated approval executed a connector',
  );
  const duplicateResume = await refused(
    () => hostResume(hosted, fixture.address, expected.resume),
    'RunNotSuspendedError',
  );
  requireEqual(
    hosted.counters,
    { effects: 1, modelCalls: 0 },
    'repeated resume executed work',
  );
  const observed = {
    status: summary.status,
    connectorResult: thread.connectorResult,
    sideEffectsOnResume: hosted.counters.effects,
    modelCallsOnResume: hosted.counters.modelCalls,
    grant,
    trustedContext: restoredContext,
    ...(expected.scheduleDispatch
      ? { scheduleDispatch, scheduleDispatchReceipt }
      : {}),
    threadMessages: thread,
    duplicateDecision,
    duplicateResume,
    repeatedDecisionAdditionalSideEffects: 0,
    hostStateAfterResume: h.hostState(),
    threadRowsAfterResume: dump(h.sql).tables.mastra_messages,
  };
  close(h);
  for (const mode of [
    'undecided-mismatched-resume',
    'decided-mismatched-resume',
  ]) {
    const negative = await harness(fixture);
    const negativeHost = approvalAgentHost(
      negative,
      fixture.address,
      fixture.principal,
    );
    if (mode.startsWith('decided'))
      await negative.service.decide(
        expected.approvalId,
        expected.decision,
        reviewer,
      );
    const before = dump(negative.sql);
    const error = await refused(
      () =>
        hostResume(negativeHost, fixture.address, {
          ...expected.resume,
          expectedSuspension: {
            ...expected.resume.expectedSuspension,
            suspendedAt: expected.resume.expectedSuspension.suspendedAt + 1,
          },
        }),
      'SuspensionChangedError',
    );
    requireEqual(
      negativeHost.counters,
      { effects: 0, modelCalls: 0 },
      'mismatched resume executed work',
    );
    requireEqual(
      dump(negative.sql),
      before,
      'mismatched resume changed stored state',
    );
    observed[mode] = {
      error,
      connectorExecutions: 0,
      modelCalls: 0,
      databaseUnchanged: true,
    };
    close(negative);
  }
  const undecided = await harness(fixture);
  const undecidedHost = approvalAgentHost(
    undecided,
    fixture.address,
    fixture.principal,
  );
  const noGrants = await connectorGrantsForLeg(
    undecided.approvals,
    fixture.address.workflowId,
    fixture.address.runId,
    {
      kind: 'resume',
      step: expected.resume.step,
      ...expected.resume.expectedSuspension,
    },
  );
  requireEqual(noGrants, [], 'undecided approval minted a grant');
  let undecidedStatus;
  let undecidedError;
  try {
    const undecidedSummary = await hostResume(
      undecidedHost,
      fixture.address,
      expected.resume,
    );
    undecidedStatus = undecidedSummary.status;
  } catch (error) {
    undecidedError = error.name;
  }
  requireEqual(
    undecidedHost.counters,
    { effects: 0, modelCalls: 0 },
    'undecided resume executed work',
  );
  const undecidedParts = dump(undecided.sql).tables.mastra_messages.flatMap(
    (row) => JSON.parse(row.content).parts,
  );
  requireCapture(
    !undecidedParts.some(
      (part) => part.toolInvocation?.result?.published === true,
    ),
    'undecided resume published a result',
  );
  observed.undecidedResume = {
    ...(undecidedStatus
      ? { status: undecidedStatus }
      : { error: undecidedError }),
    grants: noGrants,
    connectorExecutions: 0,
    modelCalls: 0,
    successfulToolResults: 0,
  };
  close(undecided);
  return observed;
}

async function captureApproval(save) {
  const h = await harness();
  const address = {
    workflowId: 'durable-agentic-loop',
    runId: 'flowsafe-tool-approval',
    agentId: 'flowsafe-writer',
    threadId: 'flowsafe-approval-thread',
    resourceId: 'flowsafe-approval-resource',
  };
  const hosted = approvalAgentHost(h, address);
  const envelope = await hosted.host.start(hosted.scope, {
    ...address,
    prompt: 'Publish the Flowsafe topic.',
    entryPath: 'http.start',
  });
  const { summary, approval } = envelope;
  const binding = suspension(summary);
  requireCapture(
    approval?.grantScope === 'tool-call' &&
      approval.toolCallId === 'flowsafe-call-1',
    'approval did not bind tool call',
  );
  for (const [kind, id] of [
    ['run', address.runId],
    ['thread', address.threadId],
    ['resource', address.resourceId],
  ])
    await requireOwner(h, kind, id);
  requireEqual(
    hosted.counters,
    { effects: 0, modelCalls: 1 },
    'approval start counters',
  );
  const fixture = approvalFixture(
    h,
    address,
    summary,
    approval,
    binding,
    principal,
  );
  close(h);
  fixture.observedContinuation = await observeApproval(fixture);
  await save('tool-approval', fixture);
}

function approvalFixture(
  h,
  address,
  summary,
  approval,
  binding,
  executionPrincipal,
  initialRole = 'user',
) {
  const resumeTarget = {
    kind: 'agent-thread',
    agentId: address.agentId,
    threadId: address.threadId,
    resourceId: address.resourceId,
    principal: executionPrincipal,
  };
  requireEqual(
    approval.resumeTarget,
    resumeTarget,
    'stored approval resume target',
  );
  const rows = dump(h.sql);
  requireEqual(rows.tables.mastra_messages.length, 2, 'captured thread rows');
  const startContext = trustedContext(rows.tables, address);
  for (const key of ['runId', 'threadId', 'resourceId'])
    requireEqual(startContext[key], address[key], `trusted ${key}`);
  requireEqual(
    startContext['breakwater.actor'],
    {
      id: executionPrincipal.id,
      kind: executionPrincipal.kind,
      role:
        executionPrincipal.kind === 'human'
          ? executionPrincipal.role
          : 'viewer',
    },
    'trusted actor',
  );
  requireEqual(
    startContext['breakwater.principalPermissions'],
    {
      permissions: ['flowsafe.publish'],
      policyVersion: 'flowsafe-fixture-v1',
    },
    'trusted principal permissions',
  );
  const audit = startContext['breakwater.auditContext'];
  requireEqual(
    audit.principalId,
    executionPrincipal.id,
    'trusted audit principal',
  );
  requireEqual(
    audit.principalKind,
    executionPrincipal.kind,
    'trusted audit principal kind',
  );
  requireEqual(
    audit.entryPath,
    initialRole === 'user' ? 'http.start' : 'schedule.fire',
    'trusted audit entry',
  );
  return {
    storageBackend: 'sqliteUnitDatabase',
    address,
    principal: executionPrincipal,
    reconstruction: {
      module: '../../../../scripts/core-fixture-reconstruction.mjs',
      factory: 'approvalAgentHost',
      toolId,
      toolCallId: 'flowsafe-call-1',
      toolInput: { topic: 'Flowsafe' },
      maxSteps: 1,
    },
    summary: plain(summary),
    ...rows,
    hostState: h.hostState(),
    expectedContinuation: {
      route:
        'ApprovalService.decide -> agent host resume route -> FlowsafeDurableAgent.resumeViaRuntime with thread memory',
      startTrustedContext: startContext,
      trustedContextOnResume: {
        ...startContext,
        'breakwater.auditContext': { ...audit, entryPath: 'approval.resume' },
      },
      approvalId: approval.id,
      decision: { decision: 'approve' },
      actor: reviewer,
      resumeTarget,
      resume: {
        runId: address.runId,
        requestedBy: reviewer.id,
        ...binding,
        resumeData: { approved: true, decidedBy: reviewer.id },
        memory: { thread: address.threadId, resource: address.resourceId },
      },
      grant: {
        scope: 'tool-call',
        connectorId: toolId,
        toolCallId: 'flowsafe-call-1',
        workflowId: address.workflowId,
        runId: address.runId,
        suspension: { stepPath: binding.step, ...binding.expectedSuspension },
      },
      status: 'success',
      connectorResult: { published: true },
      sideEffectsBeforeResume: 0,
      sideEffectsAfterResume: 1,
      modelCallsOnResume: 0,
      repeatedDecisionAdditionalSideEffects: 0,
      threadMessages: {
        initialRole,
        initialRowUnchanged: true,
        assistantIdentityPreserved: true,
        assistantToolCallState: 'result',
        additionalMessages: 0,
        toolResults: 1,
        userMessages: initialRole === 'user' ? 1 : 0,
        connectorResult: { published: true },
      },
      undecidedResume: {
        connectorExecutions: 0,
        modelCalls: 0,
        grants: [],
        successfulToolResults: 0,
      },
      negativeCases: {
        modes: ['undecided-mismatched-resume', 'decided-mismatched-resume'],
        changedField: 'expectedSuspension.suspendedAt + 1',
        error: 'SuspensionChangedError',
        connectorExecutions: 0,
        modelCalls: 0,
        databaseUnchanged: true,
      },
    },
  };
}

export async function observeQuestion(fixture) {
  const h = await harness(fixture);
  const flow = waitingWorkflow(h, fixture.address.workflowId, true);
  const expected = fixture.expectedContinuation;
  const answered = await answerQuestion(
    h.binding,
    expected.question,
    expected.principal,
    expected.answers,
    expected.idempotencyKey,
  );
  requireEqual(answered.answers, expected.answers, 'stored question answer');
  const { runId, options } = replayResume(expected);
  const summary = await h.runtime.resume(
    fixture.address.workflowId,
    runId,
    options,
  );
  requireEqual(summary.status, expected.status, 'question continuation status');
  requireEqual(summary.result, expected.result, 'question continuation result');
  requireEqual(
    flow.counters,
    { prepare: 0, effects: 1 },
    'question resume repeated completed work',
  );
  const repeatedAnswer = await answerQuestion(
    h.binding,
    expected.question,
    expected.principal,
    expected.answers,
    expected.idempotencyKey,
  );
  requireEqual(repeatedAnswer, answered, 'idempotent question answer');
  const duplicateResume = await refused(
    () => h.runtime.resume(fixture.address.workflowId, runId, options),
    'RunNotSuspendedError',
  );
  requireEqual(
    flow.counters,
    { prepare: 0, effects: 1 },
    'repeated answer executed work',
  );
  const observed = {
    status: summary.status,
    result: summary.result,
    prepareExecutionsOnResume: flow.counters.prepare,
    sideEffectsOnResume: flow.counters.effects,
    repeatedAnswerAdditionalSideEffects: 0,
    duplicateResume,
    answeredQuestion: answered,
  };
  close(h);
  return observed;
}

async function captureQuestion(save) {
  const h = await harness();
  const workflowId = 'flowsafe-question';
  const runId = 'flowsafe-question-run';
  const flow = waitingWorkflow(h, workflowId, true);
  requireCapture(
    await h.ownership.claim('run', runId, owner),
    'question ownership claim failed',
  );
  await requireOwner(h, 'run', runId);
  const summary = await h.runtime.start(workflowId, {
    runId,
    inputData: { topic: 'Flowsafe' },
    requestedBy: owner.id,
    requestedByKind: owner.kind,
    startIdentity: { owner, target: { kind: 'workflow', id: workflowId } },
  });
  const binding = suspension(summary);
  const [question] = currentQuestions(workflowId, summary);
  requireCapture(question, 'run did not suspend on question');
  await openQuestion(h.binding, question);
  requireEqual(
    flow.counters,
    { prepare: 1, effects: 0 },
    'question start counters',
  );
  const fixture = {
    storageBackend: 'sqliteUnitDatabase',
    address: { workflowId, runId },
    reconstruction: {
      module: '../../../../scripts/core-fixture-reconstruction.mjs',
      factory: 'waitingWorkflow',
      question: true,
      inputData: { topic: 'Flowsafe' },
    },
    summary: plain(summary),
    ...dump(h.sql),
    expectedContinuation: {
      route:
        'answerQuestion -> QUESTION_ANSWER_RESUME_KEY -> RunnerRuntime.resume',
      question,
      principal,
      answers: { note: 'Flowsafe answer' },
      idempotencyKey: 'flowsafe-question-answer',
      resume: {
        runId,
        requestedBy: owner.id,
        requestedByKind: owner.kind,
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
      prepareExecutionsBeforeResume: 1,
      prepareExecutionsOnResume: 0,
      sideEffectsBeforeResume: 0,
      sideEffectsAfterResume: 1,
      repeatedAnswerAdditionalSideEffects: 0,
    },
  };
  close(h);
  fixture.observedContinuation = await observeQuestion(fixture);
  await save('question-wait', fixture);
}

function workflowTick(h, workflowId, clock, onStart) {
  const source = createScheduleStartSource(h.schedules);
  return createScheduleTick({
    store: h.schedules,
    ownership: h.ownership,
    executionFence: h.fence,
    targetPolicy: createScheduleTargetPolicy({
      workflows: [{ id: workflowId }],
      agents: [],
    }),
    now: () => clock.at,
    status: (target) =>
      h.runtime.authoritativeStatus(
        target.workflowId ?? 'durable-agentic-loop',
        target.runId,
      ),
    start: async (input) => {
      requireCapture(
        (
          await source.resolveScheduleOrigin(
            input.scheduleId,
            input.dispatchId,
            input.runId,
          )
        )?.id === input.scheduleId,
        'schedule origin missing',
      );
      requireCapture(
        await h.ownership.claim('run', input.runId, owner),
        'scheduled run ownership claim failed',
      );
      await requireOwner(h, 'run', input.runId);
      const summary = await h.runtime.start(workflowId, {
        runId: input.runId,
        inputData: input.inputData,
        initialState: input.initialState,
        storedRequestContext: input.requestContext,
        startIdentity: { owner, target: { kind: 'workflow', id: workflowId } },
        requestedBy: owner.id,
        requestedByKind: owner.kind,
      });
      onStart?.(summary, {
        scheduleId: input.scheduleId,
        dispatchId: input.dispatchId,
      });
      return { runId: input.runId, status: summary.status };
    },
  });
}

export async function observeWorkflowSchedule(fixture) {
  const h = await harness(fixture);
  const flow = waitingWorkflow(h, fixture.address.workflowId, false);
  const expected = fixture.expectedContinuation;
  const clock = { at: expected.nextDueTickAt };
  let starts = 0;
  const tick = workflowTick(h, fixture.address.workflowId, clock, () => {
    starts++;
  });
  const overlap = await tick();
  requireEqual(
    { fired: overlap.fired, skipped: overlap.skipped, starts },
    { fired: 0, skipped: 1, starts: 0 },
    'suspended schedule overlap',
  );
  requireEqual(flow.counters, { prepare: 0, effects: 0 }, 'overlap ran work');
  const { runId, options } = replayResume(expected);
  const summary = await h.runtime.resume(
    fixture.address.workflowId,
    runId,
    options,
  );
  requireEqual(
    summary.status,
    expected.status,
    'scheduled workflow continuation status',
  );
  requireEqual(summary.result, expected.result, 'scheduled workflow result');
  requireEqual(
    flow.counters,
    { prepare: 0, effects: 1 },
    'scheduled resume repeated completed work',
  );
  const observed = {
    status: summary.status,
    result: summary.result,
    prepareExecutionsOnResume: 0,
    sideEffectsOnResume: 1,
    overlapTick: { at: clock.at, ...overlap, additionalRuns: starts },
  };
  close(h);
  const completed = await harness(fixture);
  const completedFlow = waitingWorkflow(
    completed,
    fixture.address.workflowId,
    false,
  );
  await completed.runtime.resume(fixture.address.workflowId, runId, options);
  let afterStarts = 0;
  const afterTick = await workflowTick(
    completed,
    fixture.address.workflowId,
    clock,
    () => {
      afterStarts++;
    },
  )();
  requireEqual(
    afterStarts,
    1,
    'completed run prevented next due schedule fire',
  );
  requireEqual(
    afterTick.fired,
    1,
    'next due schedule did not fire after completion',
  );
  requireEqual(
    completedFlow.counters,
    { prepare: 1, effects: 1 },
    'next schedule run counters',
  );
  observed.completedTick = {
    at: clock.at,
    ...afterTick,
    additionalRuns: afterStarts,
  };
  close(completed);
  return observed;
}

async function createSchedule(h, target, scheduleId, at) {
  await h.schedules.createSchedule(
    scheduleWithCreatorRole(
      {
        id: scheduleId,
        target,
        cron: '* * * * *',
        status: 'active',
        nextFireAt: at - 1000,
        createdAt: at,
        updatedAt: at,
        metadata: {},
        overlapPolicy: 'skip',
      },
      'operator',
    ),
  );
  requireCapture(
    await h.ownership.claim('schedule', scheduleId, owner),
    'schedule ownership claim failed',
  );
  await requireOwner(h, 'schedule', scheduleId);
}

async function captureWorkflowSchedule(save) {
  const h = await harness();
  const workflowId = 'flowsafe-scheduled-workflow';
  const scheduleId = 'flowsafe-schedule';
  const flow = waitingWorkflow(h, workflowId, false);
  const clock = { at: Date.now() };
  await createSchedule(
    h,
    { type: 'workflow', workflowId, inputData: { topic: 'Flowsafe' } },
    scheduleId,
    clock.at,
  );
  let summary;
  let dispatch;
  const tick = await workflowTick(h, workflowId, clock, (value, ref) => {
    summary = value;
    dispatch = ref;
  })();
  requireEqual(
    tick.fired,
    1,
    `workflow schedule fire: ${JSON.stringify(tick)}`,
  );
  const binding = suspension(summary);
  requireEqual(
    flow.counters,
    { prepare: 1, effects: 0 },
    'schedule start counters',
  );
  const fixture = {
    storageBackend: 'sqliteUnitDatabase',
    address: { workflowId, runId: summary.runId, ...dispatch },
    reconstruction: {
      module: '../../../../scripts/core-fixture-reconstruction.mjs',
      factory: 'waitingWorkflow',
      question: false,
      inputData: { topic: 'Flowsafe' },
    },
    summary: plain(summary),
    ...dump(h.sql),
    expectedContinuation: {
      route:
        'workflow schedule -> RunnerRuntime.resume without lifecycle scheduleDispatch; overlapPolicy skip at next due minute',
      resume: {
        runId: summary.runId,
        requestedBy: owner.id,
        requestedByKind: owner.kind,
        ...binding,
        resumeData: { approved: true },
      },
      status: 'success',
      result: { published: true },
      prepareExecutionsBeforeResume: 1,
      prepareExecutionsOnResume: 0,
      sideEffectsBeforeResume: 0,
      sideEffectsAfterResume: 1,
      scheduleFireCount: 1,
      nextDueTickAt: (await h.schedules.getSchedule(scheduleId)).nextFireAt,
      suspendedNextDueAdditionalRuns: 0,
      completedNextDueAdditionalRuns: 1,
      lifecycleScheduleDispatch: null,
    },
  };
  for (const row of fixture.tables.mastra_workflow_snapshot) {
    requireCapture(
      !JSON.parse(row.snapshot).requestContext?.['flowsafe.runLifecycle']
        ?.scheduleDispatch,
      'workflow schedule has agent dispatch lifecycle',
    );
  }
  close(h);
  fixture.observedContinuation = await observeWorkflowSchedule(fixture);
  await save('schedule-started', fixture);
}

async function captureAgentSchedule(save) {
  const h = await harness();
  const address = {
    workflowId: 'durable-agentic-loop',
    agentId: 'flowsafe-writer',
    threadId: 'flowsafe-schedule-thread',
    resourceId: 'flowsafe-schedule-resource',
  };
  const executionPrincipal = {
    kind: 'system',
    id: 'flowsafe-schedule-tick',
    purpose: 'schedule-fire',
  };
  const hosted = approvalAgentHost(h, address, executionPrincipal);
  const scheduleId = 'flowsafe-agent-schedule';
  const at = Date.now();
  await createSchedule(
    h,
    {
      type: 'agent',
      agentId: address.agentId,
      threadId: address.threadId,
      resourceId: address.resourceId,
      prompt: 'Publish the Flowsafe topic.',
    },
    scheduleId,
    at,
  );
  for (const [kind, id] of [
    ['thread', address.threadId],
    ['resource', address.resourceId],
  ]) {
    requireCapture(
      await h.ownership.claim(kind, id, owner),
      'scheduled agent ownership claim failed',
    );
    await requireOwner(h, kind, id);
  }
  await bindAgentThread(h.stateStorage, {
    version: 1,
    agentId: address.agentId,
    resourceId: address.resourceId,
  });
  let envelope;
  let settledWake;
  let dispatchError;
  let dispatch;
  const tick = await createScheduleTick({
    store: h.schedules,
    ownership: h.ownership,
    executionFence: h.fence,
    now: () => at,
    targetPolicy: createScheduleTargetPolicy({
      workflows: [],
      agents: [
        {
          id: address.agentId,
          allowedRoles: ['operator'],
          allowedAutomation: [
            { kind: 'system', entryPaths: ['schedule.fire'] },
          ],
        },
      ],
    }),
    status: (target) =>
      h.runtime.authoritativeStatus(
        target.workflowId ?? 'durable-agentic-loop',
        target.runId,
      ),
    start: async () => {
      throw new Error('agent schedule reached workflow start');
    },
    signalAgent: async (input) => {
      requireEqual(
        (
          await h.schedules.beginAgentScheduleDispatch(
            scheduleId,
            input.dispatchId,
            at,
          )
        ).state,
        'ready',
        'scheduled agent dispatch lease',
      );
      address.runId = input.runId;
      dispatch = { scheduleId, dispatchId: input.dispatchId };
      try {
        envelope = await hosted.host.start(hosted.scope, {
          ...address,
          entryPath: 'schedule.fire',
          ...dispatch,
          scheduleDispatchLease: 'executing',
          messages: createSignal({
            id: input.dispatchId,
            type: 'notification',
            tagName: 'schedule',
            contents: input.target.prompt,
            providerOptions: {
              mastra: { schedule: { scheduleId, threadId: address.threadId } },
            },
          }),
          threaded: true,
        });
      } catch (error) {
        dispatchError = error;
        throw error;
      }
      const receipt = createScheduleAgentDispatchReceipt('wake', {
        runId: input.runId,
        signalId: input.dispatchId,
      });
      await h.schedules.settleAgentScheduleDispatch(
        scheduleId,
        input.dispatchId,
        receipt,
      );
      settledWake = await h.schedules.agentScheduleDispatchState(
        scheduleId,
        input.dispatchId,
      );
      requireEqual(
        settledWake,
        { state: 'settled', receipt },
        'target-side scheduled wake receipt',
      );
      return receipt;
    },
  })();
  requireEqual(tick.fired, 1, `agent schedule fire: ${JSON.stringify(tick)}`);
  if (dispatchError) throw dispatchError;
  requireCapture(envelope, 'scheduled agent envelope missing');
  const { summary, approval } = envelope;
  const binding = suspension(summary);
  await requireOwner(h, 'run', address.runId);
  const fixture = approvalFixture(
    h,
    { ...address, ...dispatch },
    summary,
    approval,
    binding,
    executionPrincipal,
    'signal',
  );
  fixture.expectedContinuation.scheduleDispatch = dispatch;
  const receipt = {
    action: 'wake',
    outcome: 'succeeded',
    runId: address.runId,
    signalId: dispatch.dispatchId,
  };
  const trigger = await h.schedules.getTrigger(scheduleId, dispatch.dispatchId);
  requireEqual(
    publishedScheduleReceipt(trigger),
    receipt,
    'published scheduled agent receipt',
  );
  fixture.observedStart = { scheduleWake: settledWake };
  fixture.expectedContinuation.scheduleDispatchReceipt = receipt;
  fixture.expectedContinuation.terminalCleanup = {
    route: 'agent host terminate route',
    status: 'cancelled',
    dispatchDiscardCalls: 1,
    connectorExecutions: 0,
  };
  for (const row of fixture.tables.mastra_workflow_snapshot) {
    requireEqual(
      JSON.parse(row.snapshot).requestContext?.['flowsafe.runLifecycle']
        ?.scheduleDispatch,
      dispatch,
      'scheduled agent dispatch lifecycle',
    );
  }
  close(h);
  fixture.observedContinuation = await observeApproval(fixture);
  fixture.observedContinuation.terminalCleanup =
    await observeAgentScheduleTermination(fixture);
  await save('schedule-agent-started', fixture);
}

export async function observeAgentScheduleTermination(fixture) {
  const address = fixture.address;
  const dispatch = fixture.expectedContinuation.scheduleDispatch;
  const terminal = await harness(fixture);
  const terminalHost = approvalAgentHost(
    terminal,
    fixture.address,
    fixture.principal,
  );
  const response = await terminalHost.host.route(
    new Request(
      `https://flowsafe.invalid/_flowsafe/agent-host/runs/${address.agentId}/${address.runId}/terminate?resourceId=${address.resourceId}`,
      { method: 'POST' },
    ),
    terminalHost.scope,
  );
  requireCapture(
    response?.ok,
    `scheduled agent termination failed: ${response?.status}`,
  );
  const result = await response.json();
  requireEqual(
    result.summary.status,
    'cancelled',
    'scheduled agent terminal status',
  );
  requireEqual(
    terminalHost.discarded,
    [{ ...dispatch, runId: address.runId }],
    'scheduled agent terminal discard',
  );
  requireEqual(
    terminalHost.counters,
    { effects: 0, modelCalls: 0 },
    'terminated agent ran work',
  );
  const observed = {
    response: result,
    discarded: terminalHost.discarded,
    counters: terminalHost.counters,
  };
  close(terminal);
  return observed;
}

async function captureSignals(save) {
  const h = await harness();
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
  const memory = {
    threadId: 'flowsafe-signal-thread',
    resourceId: 'flowsafe-signal-resource',
  };
  const store = await h.storage.getStore('memory');
  await store.saveThread({
    thread: {
      id: memory.threadId,
      title: 'Flowsafe signals',
      resourceId: memory.resourceId,
      createdAt: new Date(),
      updatedAt: new Date(),
      metadata: {},
    },
  });
  for (const { branch, ...input } of inputs) {
    const signal = createSignal({
      ...input,
      id: `flowsafe-${branch}`,
      createdAt: '2026-12-06T08:00:00.000+04:00',
    });
    const storedMessage = signal.toDBMessage(memory);
    await store.saveMessages({ messages: [storedMessage] });
    cases.push({
      branch,
      input,
      storedMessage: plain(storedMessage),
      streamedPart: signal.toDataPart(),
    });
  }
  const rows = dump(h.sql);
  close(h);
  const reloaded = await harness(rows);
  const reloadedStore = await reloaded.storage.getStore('memory');
  const recalled = await reloadedStore.listMessages({
    threadId: memory.threadId,
    perPage: false,
  });
  for (const captured of cases) {
    const storedMessage = recalled.messages.find(
      (message) => message.id === captured.storedMessage.id,
    );
    requireEqual(
      plain(storedMessage),
      captured.storedMessage,
      'stored signal round trip',
    );
    const signal = mastraDBMessageToSignal(storedMessage);
    const list = new MessageList(memory);
    list.add([storedMessage], 'memory');
    const prompt = await list.get.all.aiV5.llmPrompt();
    captured.llmMessage = signal.toLLMMessage();
    captured.prompt = prompt;
    captured.comparablePrompt = comparableSignalPrompt(prompt);
    const renderedAgain = await list.get.all.aiV5.llmPrompt();
    requireEqual(
      comparableSignalPrompt(renderedAgain),
      captured.comparablePrompt,
      'recalled signal render',
    );
    captured.observedContinuation = {
      recalledFromStorage: true,
      repeatedRenderMatchesComparablePrompt: true,
      storedMessageUnchanged: true,
      streamedPartUnchanged: true,
    };
    requireEqual(
      plain(signal.toDataPart()),
      plain(captured.streamedPart),
      'stored signal streamed part',
    );
  }
  close(reloaded);
  await save('signal-renders', {
    storageBackend: 'sqliteUnitDatabase',
    ...rows,
    memory,
    cases,
    expectedContinuation: {
      operation:
        'reload stored signal rows and render with signal-render-compat on the new core',
      prompt:
        'byte-equal text and equal non-text payloads after omitting providerOptions.mastra.createdAt, which is render-time metadata',
      ignoredPromptPaths: ['[*].content[*].providerOptions.mastra.createdAt'],
      storedMessage: 'unchanged raw contents',
      streamedPart: 'unchanged raw contents',
      userWithoutAttributes: 'raw text without XML escaping',
    },
  });
}

export async function captureFixtures(save) {
  await captureApproval(save);
  await captureQuestion(save);
  await captureWorkflowSchedule(save);
  await captureAgentSchedule(save);
  await captureSignals(save);
}
