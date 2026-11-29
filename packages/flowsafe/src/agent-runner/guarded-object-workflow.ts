// SPDX-License-Identifier: Apache-2.0

import type { MessageListInput } from '@mastra/core/agent/message-list';
import {
  type AnyWorkflow,
  createStep,
  createWorkflow,
} from '@mastra/core/workflows';
import { z } from 'zod';

const GUARDED_AGENT_HOST_PROTOCOL = Symbol.for(
  '@proofoftech/breakwater/guarded-agent-host/v1',
);
const STEP_ID = 'generate-guarded-object';
const inputSchema = z.strictObject({ messages: z.json() });
const outputSchema = z.object({ object: z.unknown() });

/**
 * Build a run-object workflow that persists a policy-approved object on success.
 * As with durable agent runs, the run row stores caller-supplied messages before
 * Breakwater evaluates its input policies. Refused input stays in the run row
 * until retention removes it.
 */
export function createGuardedObjectWorkflow<T>({
  workflowId,
  agentId,
  schema,
}: {
  workflowId: string;
  agentId: string;
  schema: z.ZodType<T>;
}): AnyWorkflow {
  const generate = createStep({
    id: STEP_ID,
    inputSchema,
    outputSchema,
    execute: async ({
      mastra,
      inputData,
      requestContext,
      runId,
      abortSignal,
    }) => {
      // RunnerRuntime remaps registration keys that collide with Object.prototype.
      const agent = Object.hasOwn(Object.prototype, agentId)
        ? mastra.getAgentById(agentId)
        : mastra.getAgent(agentId);
      const protocol =
        GUARDED_AGENT_HOST_PROTOCOL in agent
          ? agent[GUARDED_AGENT_HOST_PROTOCOL]
          : undefined;
      if (
        !protocol ||
        typeof protocol !== 'object' ||
        !('version' in protocol) ||
        protocol.version !== 2 ||
        !('supportsDurableStructuredOutput' in protocol) ||
        protocol.supportsDurableStructuredOutput !== true
      ) {
        throw new TypeError(
          'createGuardedObjectWorkflow requires a Breakwater guarded agent with host protocol version 2',
        );
      }
      const { object } = await agent.generate(
        inputData.messages as MessageListInput,
        { requestContext, runId, abortSignal, structuredOutput: { schema } },
      );
      return { object };
    },
  });

  return createWorkflow({
    id: workflowId,
    inputSchema,
    outputSchema,
    options: {
      autoRestartActiveRuns: false,
      emitStepEvents: false,
      // The entry-end snapshot carries the step output before terminal success.
      shouldPersistSnapshot: ({ workflowStatus, stepResults }) =>
        workflowStatus === 'success' ||
        stepResults[STEP_ID]?.status !== 'success',
    },
  })
    .then(generate)
    .commit();
}
