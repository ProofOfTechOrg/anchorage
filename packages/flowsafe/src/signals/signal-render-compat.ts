// SPDX-License-Identifier: Apache-2.0

import type { Agent } from '@mastra/core/agent';
import type { InputProcessor } from '@mastra/core/processors';

export class SignalRenderCompatMissingError extends Error {
  constructor(agentId: string) {
    super(
      `Agent '${agentId}' requires the signal-render-compat input processor before signal delivery`,
    );
    this.name = 'SignalRenderCompatMissingError';
  }
}

export async function assertSignalRenderCompat(
  agent: Pick<Agent, 'id' | '__listLLMRequestProcessors'>,
): Promise<InputProcessor> {
  const executionAgent =
    (Reflect.get(agent, 'agentForExecution') as typeof agent | undefined) ??
    agent;
  const processors = await executionAgent.__listLLMRequestProcessors?.();
  const processor = processors?.find(
    (candidate): candidate is InputProcessor =>
      'id' in candidate &&
      candidate.id === 'signal-render-compat' &&
      'processLLMRequest' in candidate &&
      typeof candidate.processLLMRequest === 'function',
  );
  if (!processor) throw new SignalRenderCompatMissingError(agent.id);
  return processor;
}
