// SPDX-License-Identifier: Apache-2.0

import type { CreatedAgentSignal } from '@mastra/core/agent';
import type { MastraDBMessage } from '@mastra/core/agent/message-list';
import { sealTurnMarkup, sealUserTurnMessage } from '@mastra/core/memory';
import type { InputProcessor } from '@mastra/core/processors';
import { mastraDBMessageToSignal } from '@mastra/core/signals';

export const SIGNAL_RENDER_COMPAT_PROCESSOR_ID = 'signal-render-compat';

/** Construction-time request processor used by signal delivery guards. */
export const SIGNAL_RENDER_COMPAT_PROCESSOR = Symbol.for(
  '@proofoftech/breakwater/signal-render-compat/v1',
);

function escapeXml(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;');
}

function markup173(signal: CreatedAgentSignal, contents: string): string {
  const attributes = Object.entries(signal.attributes ?? {})
    .filter(([, value]) => value !== null && value !== undefined)
    .map(
      ([key, value]) =>
        `${key}="${escapeXml(String(value)).replaceAll('"', '&quot;')}"`,
    )
    .join(' ');
  const tag = `${signal.tagName}${attributes ? ` ${attributes}` : ''}`;
  return contents
    ? `<${tag}>${escapeXml(contents)}</${signal.tagName}>`
    : `<${tag} />`;
}

export function renderSignal173(
  signal: CreatedAgentSignal,
): ReturnType<CreatedAgentSignal['toLLMMessage']> {
  // Core validates XML names and normalizes file payloads before this render.
  const current = signal.toLLMMessage();
  const hasAttributes = Object.values(signal.attributes ?? {}).some(
    (value) => value !== null && value !== undefined,
  );
  if (signal.type === 'user' && !hasAttributes) return current;
  const contents = signal.toDataPart().data.contents;
  const parts =
    typeof contents === 'string'
      ? [{ type: 'text' as const, text: contents }]
      : contents;
  if (typeof current.content === 'string') {
    return {
      ...current,
      content: markup173(
        signal,
        parts
          .flatMap((part) => (part.type === 'text' ? [part.text] : []))
          .join('\n'),
      ),
    };
  }
  let wrapped = false;
  const content = parts.map((part) => {
    if (wrapped || part.type !== 'text') return part;
    wrapped = true;
    return { ...part, text: markup173(signal, part.text) };
  });
  if (!wrapped) content.unshift({ type: 'text', text: markup173(signal, '') });
  return { ...current, content };
}

export function createSignalRenderCompatProcessor(): Required<
  Pick<InputProcessor, 'id' | 'processLLMRequest'>
> {
  return {
    id: SIGNAL_RENDER_COMPAT_PROCESSOR_ID,
    async processLLMRequest({ prompt, messageList, agent, requestContext }) {
      if (!messageList) return;
      const messages = messageList.get.all.db();
      const attributed = messages.filter((message) => {
        if (message.role !== 'signal') return false;
        const signal = mastraDBMessageToSignal(message);
        const keys = Object.keys(signal.attributes ?? {});
        const sorted = [...keys].sort();
        return (
          keys.length > 1 && keys.every((key, index) => key === sorted[index])
        );
      });
      let stored: MastraDBMessage[] = [];
      if (attributed.length) {
        try {
          const memory = await agent?.getMemory({ requestContext });
          const store = await memory?.storage.getStore('memory');
          if (store) {
            stored = (
              await store.listMessagesById({
                messageIds: attributed.map((message) => message.id),
              })
            ).messages;
          }
        } catch {
          // Storage supplies key order; escaping and turn sealing use the live signal.
        }
      }
      const pairs: { current: string; legacy: string }[] = [];
      for (const message of messages) {
        // Raw user text consumes its own match when it equals a signal render.
        if (message.role === 'user') {
          for (const part of sealUserTurnMessage(message).content.parts) {
            if (part.type === 'text')
              pairs.push({ current: part.text, legacy: part.text });
          }
          continue;
        }
        if (message.role !== 'signal') continue;
        const signal = mastraDBMessageToSignal(message);
        const current = signal.toLLMMessage().content;
        const row = stored.find(
          (candidate) =>
            candidate.id === message.id &&
            candidate.role === 'signal' &&
            candidate.threadId === message.threadId &&
            candidate.resourceId === message.resourceId,
        );
        try {
          const attributes = row && mastraDBMessageToSignal(row).attributes;
          // Durable memory refs hydrate sorted JSON; only the stored key order
          // is restored, so processor changes to values and contents stay live.
          if (
            attributes &&
            Object.keys(attributes).length ===
              Object.keys(signal.attributes ?? {}).length &&
            Object.entries(attributes).every(
              ([key, value]) =>
                Object.hasOwn(signal.attributes ?? {}, key) &&
                signal.attributes?.[key] === value,
            )
          ) {
            signal.attributes = { ...attributes };
          }
        } catch {
          // An unreadable stored signal leaves the live attribute order intact.
        }
        const legacy = renderSignal173(signal).content;
        // Core seals user-role prompt text before the request hook.
        if (typeof current === 'string' && typeof legacy === 'string') {
          pairs.push({
            current: sealTurnMarkup(current),
            legacy: sealTurnMarkup(legacy),
          });
        } else if (Array.isArray(current) && Array.isArray(legacy)) {
          for (const [index, part] of current.entries()) {
            const replacement = legacy[index];
            if (part.type === 'text' && replacement?.type === 'text') {
              pairs.push({
                current: sealTurnMarkup(part.text),
                legacy: sealTurnMarkup(replacement.text),
              });
            }
          }
        }
      }
      if (!pairs.some((pair) => pair.current !== pair.legacy)) return;
      const replace = (text: string): string => {
        const index = pairs.findIndex((pair) => pair.current === text);
        if (index < 0) return text;
        const [matched] = pairs.splice(index, 1);
        return matched ? matched.legacy : text;
      };
      return {
        prompt: prompt.map((message) => {
          if (message.role !== 'user') return message;
          const content = message.content as typeof message.content | string;
          if (typeof content === 'string') {
            // Runtime prompts can retain string content although the V2 type requires parts.
            return {
              ...message,
              content: replace(content),
            } as unknown as typeof message;
          }
          return {
            ...message,
            content: content.map((part) =>
              part.type === 'text'
                ? { ...part, text: replace(part.text) }
                : part,
            ),
          };
        }),
      };
    },
  };
}
