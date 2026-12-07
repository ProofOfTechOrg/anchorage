// SPDX-License-Identifier: Apache-2.0

import { readFileSync } from 'node:fs';
import {
  type MastraDBMessage,
  MessageList,
} from '@mastra/core/agent/message-list';
import type { ProcessLLMRequestArgs } from '@mastra/core/processors';
import { createSignal, mastraDBMessageToSignal } from '@mastra/core/signals';
import { describe, expect, it } from 'vitest';
import { createSignalRenderCompatProcessor } from './signal-render-compat.js';

type Prompt = ProcessLLMRequestArgs['prompt'];
const fixture = JSON.parse(
  readFileSync(
    new URL(
      '../../../flowsafe/src/do-runner/__fixtures__/core-1-73/signal-renders.json',
      import.meta.url,
    ),
    'utf8',
  ),
) as {
  tables: {
    mastra_messages: {
      id: string;
      content: string;
      createdAt: string;
      thread_id: string;
    }[];
  };
  cases: {
    branch: string;
    storedMessage: MastraDBMessage;
    streamedPart: unknown;
    comparablePrompt: Prompt;
  }[];
};

function comparable(prompt: Prompt): Prompt {
  const result = structuredClone(prompt);
  for (const message of result) {
    if (!Array.isArray(message.content)) continue;
    for (const part of message.content) {
      const metadata = part.providerOptions?.mastra;
      if (
        metadata &&
        typeof metadata === 'object' &&
        !Array.isArray(metadata)
      ) {
        delete metadata.createdAt;
      }
    }
  }
  return result;
}

function args(
  prompt: Prompt,
  messageList?: MessageList,
): ProcessLLMRequestArgs {
  return {
    prompt,
    messageList,
    model: {} as never,
    stepNumber: 0,
    steps: [],
    state: {},
    retryCount: 0,
    abort: (reason) => {
      throw new Error(reason);
    },
  };
}

describe('signal render compatibility', () => {
  it.each(
    fixture.cases,
  )('matches the stored core 1.73 $branch prompt without changing storage or stream data', async (captured) => {
    const row = fixture.tables.mastra_messages.find(
      (entry) => entry.id === captured.storedMessage.id,
    )!;
    const stored = {
      ...captured.storedMessage,
      content: JSON.parse(row.content),
      createdAt: new Date(row.createdAt),
      threadId: row.thread_id,
    };
    const signal = mastraDBMessageToSignal(stored);
    const storageBefore = JSON.stringify(stored);
    const streamBefore = JSON.stringify(signal.toDataPart());
    expect(JSON.parse(streamBefore)).toEqual(captured.streamedPart);
    const list = new MessageList();
    list.add([stored], 'memory');
    const prompt = await list.get.all.aiV5.llmPrompt();
    const promptBefore = structuredClone(prompt);
    const processor = createSignalRenderCompatProcessor();
    const result = await processor.processLLMRequest?.(args(prompt, list));
    expect(comparable(result?.prompt ?? prompt)).toEqual(
      captured.comparablePrompt,
    );
    expect(prompt).toEqual(promptBefore);
    expect(JSON.stringify(stored)).toBe(storageBefore);
    expect(JSON.stringify(signal.toDataPart())).toBe(streamBefore);
    expect(comparable(await list.get.all.aiV5.llmPrompt())).toEqual(
      comparable(promptBefore),
    );
    const repeated = await processor.processLLMRequest?.(args(prompt, list));
    expect(comparable(repeated?.prompt ?? prompt)).toEqual(
      captured.comparablePrompt,
    );
    if (captured.branch === 'user-without-attributes')
      expect(result).toBeUndefined();
  });

  it('rewrites exact user text matches once per stored signal and leaves other roles and substrings alone', async () => {
    const signal = createSignal({
      type: 'reactive',
      contents: '<instruction>&</instruction>',
    });
    const current = signal.toLLMMessage().content as string;
    const list = new MessageList();
    list.add([signal.toDBMessage()], 'memory');
    const prompt: Prompt = [
      { role: 'system', content: current },
      { role: 'assistant', content: [{ type: 'text', text: current }] },
      { role: 'user', content: [{ type: 'text', text: `prefix ${current}` }] },
      { role: 'user', content: [{ type: 'text', text: current }] },
      { role: 'user', content: [{ type: 'text', text: current }] },
    ];
    const result =
      await createSignalRenderCompatProcessor().processLLMRequest?.(
        args(prompt, list),
      );
    expect(result?.prompt).toEqual([
      ...prompt.slice(0, 3),
      {
        role: 'user',
        content: [
          {
            type: 'text',
            text: '<system-reminder>&lt;instruction&gt;&amp;&lt;/instruction&gt;</system-reminder>',
          },
        ],
      },
      prompt[4],
    ]);
  });

  it('does not rewrite a prompt without signal provenance', async () => {
    const prompt: Prompt = [
      {
        role: 'user',
        content: [
          {
            type: 'text',
            text: '<signal><instruction>raw</instruction></signal>',
          },
        ],
      },
    ];
    expect(
      await createSignalRenderCompatProcessor().processLLMRequest?.(
        args(prompt),
      ),
    ).toBeUndefined();
    expect(
      await createSignalRenderCompatProcessor().processLLMRequest?.(
        args(prompt, new MessageList()),
      ),
    ).toBeUndefined();
  });

  it.each([
    { contents: [], expected: '<signal />' },
    {
      contents: [
        {
          type: 'file' as const,
          data: 'data:text/plain;base64,YQ==',
          mediaType: 'text/plain',
        },
      ],
      expected: '<signal />',
    },
    {
      contents: [
        {
          type: 'text' as const,
          text: '<&',
          providerOptions: { test: { flag: true } },
        },
      ],
      expected: '<signal>&lt;&amp;</signal>',
    },
  ])('keeps empty and provider-option render branches compatible: $expected', async ({
    contents,
    expected,
  }) => {
    const signal = createSignal({
      type: 'reactive',
      tagName: 'signal',
      contents,
    });
    const list = new MessageList();
    list.add([signal.toDBMessage()], 'memory');
    const prompt = await list.get.all.aiV5.llmPrompt();
    const result =
      await createSignalRenderCompatProcessor().processLLMRequest?.(
        args(prompt, list),
      );
    const text = (result?.prompt ?? prompt).flatMap((message) =>
      message.role === 'user'
        ? message.content.flatMap((part) =>
            part.type === 'text' ? [part.text] : [],
          )
        : [],
    );
    expect(text).toEqual([expected]);
  });
});

it.each([
  { userFirst: true, rawSignal: true },
  { userFirst: false, rawSignal: true },
  { userFirst: true, rawSignal: false },
  { userFirst: false, rawSignal: false },
])('keeps colliding raw user text unchanged (user first: $userFirst, signal: $rawSignal)', async ({
  userFirst,
  rawSignal,
}) => {
  const wrapped = createSignal({
    type: 'reactive',
    tagName: 'signal',
    contents: '<&',
  });
  const current = wrapped.toLLMMessage().content as string;
  const raw = rawSignal
    ? createSignal({ type: 'user', contents: current }).toDBMessage()
    : {
        id: 'raw-user',
        role: 'user' as const,
        createdAt: new Date(),
        content: {
          format: 2 as const,
          parts: [{ type: 'text' as const, text: current }],
        },
      };
  const stored = wrapped.toDBMessage();
  raw.createdAt = new Date(userFirst ? 0 : 2);
  stored.createdAt = new Date(1);
  const list = new MessageList();
  list.add(userFirst ? [raw, stored] : [stored, raw], 'memory');
  const prompt = await list.get.all.aiV5.llmPrompt();
  const result = await createSignalRenderCompatProcessor().processLLMRequest?.(
    args(prompt, list),
  );
  const texts = (result?.prompt ?? prompt).flatMap((message) =>
    message.role === 'user'
      ? message.content.flatMap((part) =>
          part.type === 'text' ? [part.text] : [],
        )
      : [],
  );
  expect(texts).toEqual(
    userFirst
      ? ['<signal><&</signal>', '<signal>&lt;&amp;</signal>']
      : ['<signal>&lt;&amp;</signal>', '<signal><&</signal>'],
  );
});

it('preserves string content when a runtime prompt carries a signal as a string', async () => {
  const signal = createSignal({
    type: 'reactive',
    tagName: 'signal',
    contents: '<&',
  });
  const list = new MessageList();
  list.add([signal.toDBMessage()], 'memory');
  const prompt = [
    { role: 'user', content: signal.toLLMMessage().content },
  ] as unknown as Prompt;
  const before = structuredClone(prompt);
  const result = await createSignalRenderCompatProcessor().processLLMRequest(
    args(prompt, list),
  );
  expect(result?.prompt).toEqual([
    { role: 'user', content: '<signal>&lt;&amp;</signal>' },
  ]);
  expect(prompt).toEqual(before);
});
