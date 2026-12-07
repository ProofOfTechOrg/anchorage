// SPDX-License-Identifier: Apache-2.0
import { Agent } from '@mastra/core/agent';
import type {
  SignalProvider,
  SignalProviderTarget,
} from '@mastra/core/signals';
import { createSignalRenderCompatProcessor } from '@proofoftech/breakwater';
import { describe, expect, it, vi } from 'vitest';
import { SignalRenderCompatMissingError } from '../signals/signal-render-compat.js';
import { githubSignalProvider } from './github-provider.js';

import { createWebhookSignalProvider } from './provider.js';

const buildNotification = () => ({
  source: 'test',
  kind: 'changed',
  summary: 'changed',
});

describe('createWebhookSignalProvider', () => {
  it.each([
    -1,
    1.5,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.MAX_SAFE_INTEGER + 1,
  ])('rejects an invalid poll interval synchronously: %s', (pollInterval) => {
    expect(() =>
      createWebhookSignalProvider({
        id: 'poller',
        pollInterval,
        buildNotification,
      }),
    ).toThrow(RangeError);
  });

  it('accepts zero as an explicit no-automatic-polling interval', () => {
    expect(
      createWebhookSignalProvider({
        id: 'webhook',
        pollInterval: 0,
        buildNotification,
      }).pollInterval,
    ).toBe(0);
  });

  it('describes the provider id as a stable slug, not a composite DO name', () => {
    expect(() =>
      createWebhookSignalProvider({
        id: 'not_valid',
        buildNotification,
      }),
    ).toThrow('stable lowercase URL/config slug');
  });
});

it.each([
  [
    'generic',
    () => createWebhookSignalProvider({ id: 'generic', buildNotification }),
  ],
  ['github', () => githubSignalProvider()],
] as const)('guards the connected %s provider notification path', async (_name, create) => {
  const provider = create() as unknown as SignalProvider;
  const sendNotificationSignal = vi.fn(async () => undefined);
  const target = { threadId: 'thread', resourceId: 'resource' };
  const incompatible = new Agent({
    id: 'incompatible',
    name: 'Incompatible',
    instructions: 'Receive notifications.',
    model: 'openai/gpt-5',
  });
  Object.defineProperty(incompatible, 'sendNotificationSignal', {
    value: sendNotificationSignal,
  });
  provider.connect(incompatible);
  const notify = Reflect.get(provider, 'notify') as (
    notification: ReturnType<typeof buildNotification>,
    target: SignalProviderTarget,
  ) => Promise<void>;
  await expect(
    notify.call(provider, buildNotification(), target),
  ).rejects.toThrow(SignalRenderCompatMissingError);
  expect(sendNotificationSignal).not.toHaveBeenCalled();
  const compatible = new Agent({
    id: 'compatible',
    name: 'Compatible',
    instructions: 'Receive notifications.',
    model: 'openai/gpt-5',
    inputProcessors: [createSignalRenderCompatProcessor()],
  });
  Object.defineProperty(compatible, 'sendNotificationSignal', {
    value: sendNotificationSignal,
  });
  provider.connect(compatible);
  await notify.call(provider, buildNotification(), target);
  expect(sendNotificationSignal).toHaveBeenCalledOnce();
});
