// SPDX-License-Identifier: Apache-2.0

import { Agent } from '@mastra/core/agent';
import { createDurableAgent } from '@mastra/core/agent/durable';
import type { RequestContext } from '@mastra/core/request-context';
import {
  AuditLogger,
  createGuardedAgent,
  createSignalRenderCompatProcessor,
} from '@proofoftech/breakwater';
import { describe, expect, it, vi } from 'vitest';
import {
  assertSignalRenderCompat,
  SignalRenderCompatMissingError,
} from './signal-render-compat.js';

function agent(compatible: boolean): Agent {
  return new Agent({
    id: 'signal-agent',
    name: 'Signal agent',
    instructions: 'Receive signals.',
    model: 'openai/gpt-5',
    inputProcessors: compatible ? [createSignalRenderCompatProcessor()] : [],
  });
}

describe('signal delivery processor guard', () => {
  it.each([
    false,
    true,
  ])('accepts a guarded execution agent without resolving context-dependent skills (durable: %s)', async (durable) => {
    const skills = vi.fn(
      ({ requestContext }: { requestContext: RequestContext }) => {
        if (!requestContext.get('skill-scope'))
          throw new Error('skill scope is required');
        return [];
      },
    );
    const guarded = createGuardedAgent({
      id: 'guarded-signal-agent',
      name: 'Guarded signal agent',
      instructions: 'Receive signals.',
      model: 'openai/gpt-5',
      skills,
      allowedRoles: ['operator'],
      audit: new AuditLogger(),
      policies: [],
      maxSteps: 1,
      toolChoice: 'auto',
    });
    const target = guarded as unknown as Agent;
    await expect(
      assertSignalRenderCompat(
        durable ? createDurableAgent({ agent: target, cache: false }) : target,
      ),
    ).resolves.toMatchObject({ id: 'signal-render-compat' });
    expect(skills).not.toHaveBeenCalled();
  });

  it('refuses a plain agent before it can accept signals', async () => {
    await expect(assertSignalRenderCompat(agent(false))).rejects.toThrow(
      SignalRenderCompatMissingError,
    );
  });

  it('accepts the plain-agent compatibility processor', async () => {
    await expect(assertSignalRenderCompat(agent(true))).resolves.toMatchObject({
      id: 'signal-render-compat',
    });
  });

  it.each([
    true,
    false,
  ])('checks the wrapped execution agent when wrapper compatibility is %s', async (compatible) => {
    const wrapper = createDurableAgent({
      agent: agent(!compatible),
      cache: false,
    });
    Object.defineProperty(wrapper, '__listLLMRequestProcessors', {
      value: async () =>
        compatible ? [createSignalRenderCompatProcessor()] : [],
    });
    if (compatible) {
      await expect(assertSignalRenderCompat(wrapper)).rejects.toThrow(
        SignalRenderCompatMissingError,
      );
    } else {
      await expect(assertSignalRenderCompat(wrapper)).resolves.toMatchObject({
        id: 'signal-render-compat',
      });
    }
  });

  it('refuses an id without an LLM request hook', async () => {
    const target = new Agent({
      id: 'inert',
      name: 'Inert',
      instructions: 'Receive signals.',
      model: 'openai/gpt-5',
      inputProcessors: [
        {
          id: 'signal-render-compat',
          processInput: ({ messages }) => messages,
        },
      ],
    });
    await expect(assertSignalRenderCompat(target)).rejects.toThrow(
      SignalRenderCompatMissingError,
    );
  });
});
