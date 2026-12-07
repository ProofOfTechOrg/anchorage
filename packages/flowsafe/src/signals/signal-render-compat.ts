// SPDX-License-Identifier: Apache-2.0

import type { Agent } from '@mastra/core/agent';
import type { InputProcessor } from '@mastra/core/processors';

const SIGNAL_RENDER_COMPAT_PROCESSOR = Symbol.for(
  '@proofoftech/breakwater/signal-render-compat/v1',
);

export type SignalRenderCompatProcessor = InputProcessor &
  Required<Pick<InputProcessor, 'processLLMRequest'>>;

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
): Promise<SignalRenderCompatProcessor> {
  const executionAgent =
    (Reflect.get(agent, 'agentForExecution') as typeof agent | undefined) ??
    agent;
  // The symbol keeps Breakwater optional and avoids request-context-free resolution.
  const installed = Reflect.get(
    executionAgent,
    SIGNAL_RENDER_COMPAT_PROCESSOR,
  ) as InputProcessor | undefined;
  const processors = installed
    ? [installed]
    : await executionAgent.__listLLMRequestProcessors?.();
  const processor = processors?.find(
    (candidate): candidate is SignalRenderCompatProcessor =>
      'id' in candidate &&
      candidate.id === 'signal-render-compat' &&
      'processLLMRequest' in candidate &&
      typeof candidate.processLLMRequest === 'function',
  );
  if (!processor) throw new SignalRenderCompatMissingError(agent.id);
  return processor;
}
