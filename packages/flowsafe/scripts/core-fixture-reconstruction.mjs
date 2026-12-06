// SPDX-License-Identifier: Apache-2.0

import { isDeepStrictEqual } from 'node:util';
import { MockMemory } from '@mastra/core/memory';
import {
  AuditLogger,
  createConnector,
  createGuardedAgent,
} from '@proofoftech/breakwater';
import { createThreadAgentHost } from '@proofoftech/flowsafe/agent-host';
import {
  QUESTION_ANSWER_RESUME_KEY,
  questionSuspendPayload,
} from '@proofoftech/flowsafe/do-runner';
import { z } from 'zod';

export const owner = { kind: 'human', id: 'flowsafe-operator' };
export const principal = { ...owner, role: 'operator' };
export const reviewer = { id: 'flowsafe-reviewer', role: 'reviewer' };
export const toolId = 'flowsafe-publish';
export const questionSchema = {
  version: 1,
  fields: [{ id: 'note', label: 'Note', kind: 'text', required: true }],
};

export function requireCapture(condition, message) {
  if (!condition) throw new Error(message);
}

export function requireEqual(actual, expected, message) {
  requireCapture(
    isDeepStrictEqual(actual, expected),
    `${message}: ${JSON.stringify({ actual, expected })}`,
  );
}

export function suspension(summary) {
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

export function toolCallModel(onCall = () => {}) {
  return {
    specificationVersion: 'v2',
    provider: 'flowsafe-fixture',
    modelId: 'flowsafe-tool-approval',
    supportedUrls: {},
    doGenerate: async () => {
      throw new Error('capture uses streaming');
    },
    doStream: async () => {
      onCall();
      return {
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
              usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
            });
            controller.close();
          },
        }),
      };
    },
  };
}

export function approvalAgentHost(h, address, executionPrincipal = principal) {
  const counters = { effects: 0, modelCalls: 0 };
  const connector = createConnector({
    id: toolId,
    description: 'Publish a Flowsafe topic after approval',
    inputSchema: z.object({ topic: z.string() }),
    outputSchema: z.object({ published: z.boolean() }),
    permissions: {
      sideEffect: 'write',
      requiresApproval: true,
      requiredPermissions: ['flowsafe.publish'],
    },
    policies: { audit: new AuditLogger() },
    execute: async () => {
      counters.effects++;
      return { published: true };
    },
  });
  const agent = createGuardedAgent({
    id: address.agentId,
    name: 'Flowsafe writer',
    instructions: 'Publish the Flowsafe topic after approval.',
    model: toolCallModel(() => {
      counters.modelCalls++;
    }),
    memory: new MockMemory({ storage: h.storage, enableMessageHistory: true }),
    tools: { [toolId]: connector },
    allowedRoles: ['operator'],
    allowedPrincipalKinds: ['human', 'system'],
    policies: [],
    audit: new AuditLogger(),
    maxSteps: 1,
    toolChoice: 'auto',
  });
  const discarded = [];
  const host = createThreadAgentHost({
    buildModules: () => [
      {
        meta: {
          id: address.agentId,
          title: 'Flowsafe writer',
          description: 'Publish after approval',
          allowedRoles: ['operator'],
          allowedAutomation: [
            { kind: 'system', entryPaths: ['schedule.fire'] },
          ],
        },
        agent,
      },
    ],
    resourceIdFromKey: () => address.resourceId,
    storage: () => h.storage,
    stateStorage: () => h.stateStorage,
    resourceAccess: () => h.ownership,
    scheduleSource: () => h.scheduleSource,
    discardScheduleDispatch: async (...args) => {
      await h.schedules.discardAgentScheduleDispatch(...args);
      discarded.push({
        scheduleId: args[0],
        dispatchId: args[1],
        runId: args[2],
      });
    },
    resolvePrincipalPermissions: () => ({
      permissions: ['flowsafe.publish'],
      policyVersion: 'flowsafe-fixture-v1',
    }),
    approvalService: () => h.service,
    systemPrincipalId: 'flowsafe-system',
    cache: false,
  });
  h.setHost(host);
  const scope = {
    threadId: address.threadId,
    principal: executionPrincipal,
    init: h,
  };
  return { host, scope, counters, discarded };
}

export async function hostResume(hosted, address, resume) {
  const response = await hosted.host.route(
    new Request('https://flowsafe.invalid/_flowsafe/agent-host/resume', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        ...address,
        entryPath: 'approval.resume',
        ...resume,
      }),
    }),
    hosted.scope,
  );
  requireCapture(response?.ok, `host resume failed: ${response?.status}`);
  return (await response.json()).summary;
}

export function waitingWorkflow(h, workflowId, question) {
  const inputSchema = z.object({ topic: z.string() });
  const outputSchema = question
    ? z.object({ note: z.string() })
    : z.object({ published: z.boolean() });
  const counters = { prepare: 0, effects: 0 };
  const workflow = h
    .createWorkflow({ id: workflowId, inputSchema, outputSchema })
    .then(
      h.createStep({
        id: 'prepare',
        inputSchema,
        outputSchema: inputSchema,
        execute: async ({ inputData }) => {
          counters.prepare++;
          return inputData;
        },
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
          counters.effects++;
          return question
            ? { note: resumeData[QUESTION_ANSWER_RESUME_KEY].answers.note }
            : { published: true };
        },
      }),
    )
    .commit();
  return { workflow, counters };
}

export function comparableSignalPrompt(prompt) {
  const result = structuredClone(prompt);
  for (const message of result) {
    if (!Array.isArray(message.content)) continue;
    for (const part of message.content) {
      if (part.providerOptions?.mastra)
        delete part.providerOptions.mastra.createdAt;
    }
  }
  return result;
}
