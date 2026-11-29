// SPDX-License-Identifier: Apache-2.0

import type { MastraModelConfig } from '@mastra/core/llm';
import { MockMemory } from '@mastra/core/memory';
import { RequestContext } from '@mastra/core/request-context';
import { expect, it } from 'vitest';
import { z } from 'zod';

import {
  ACTOR_CONTEXT_KEY,
  AuditLogger,
  createGuardedAgent,
} from '../src/index.js';

it('streams and saves the approved structured value in workerd', async () => {
  const snapshot = '{"answer":"worker result"}';
  const model: MastraModelConfig = {
    specificationVersion: 'v2',
    provider: 'test-provider',
    modelId: 'test-model',
    supportedUrls: {},
    async doGenerate() {
      return {
        content: [{ type: 'text' as const, text: snapshot }],
        finishReason: 'stop' as const,
        usage: { inputTokens: 4, outputTokens: 3, totalTokens: 7 },
        warnings: [],
      };
    },
    async doStream() {
      throw new Error('unexpected doStream');
    },
  };
  const memory = new MockMemory();
  const agent = createGuardedAgent({
    id: 'structured-worker-agent',
    name: 'Structured worker agent',
    instructions: 'Answer the request.',
    allowedRoles: ['operator'],
    policies: [],
    audit: new AuditLogger({ sink: () => {} }),
    maxSteps: 1,
    toolChoice: 'none',
    structuredOutput: {},
    model,
    memory,
  });
  const requestContext = new RequestContext();
  requestContext.set(ACTOR_CONTEXT_KEY, { id: 'actor-1', role: 'operator' });
  const { fullStream, object } = await agent.stream('question', {
    requestContext,
    structuredOutput: { schema: z.strictObject({ answer: z.string() }) },
    memory: { thread: 'thread-1', resource: 'resource-1' },
  });

  const parts = [];
  for await (const part of fullStream) parts.push(part);
  expect(parts).toEqual([
    { type: 'object-result', object: { answer: 'worker result' } },
    {
      type: 'finish',
      usage: { inputTokens: 4, outputTokens: 3, totalTokens: 7 },
    },
  ]);
  await expect(object).resolves.toEqual({ answer: 'worker result' });
  const saved = await memory.recall({ threadId: 'thread-1' });
  expect(
    saved.messages.map(({ role, content }) => [role, content.parts]),
  ).toEqual([
    ['user', [{ type: 'text', text: 'question' }]],
    ['assistant', [{ type: 'text', text: snapshot }]],
  ]);
});
