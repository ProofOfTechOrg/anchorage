// SPDX-License-Identifier: Apache-2.0

import type { RunSummary } from './runtime.js';

export const SUSPENSION_QUESTION_PAYLOAD_KEY = 'flowsafe.question';
export const SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY = 'flowsafe.awaitChildren';
export const CHILDREN_RESUME_KEY = 'flowsafe.children';

type SuspensionKind = NonNullable<RunSummary['suspensionKinds']>[string];

export function isSuspensionKind(value: unknown): boolean {
  return value === 'timer' || value === 'question' || value === 'children';
}

function record(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

export function childAwaitOf(
  value: unknown,
): { keys: string[]; mode: 'all' | 'any' } | undefined {
  const descriptor = record(value);
  const keys: unknown = descriptor?.keys;
  const mode = descriptor?.mode;
  if (
    (mode !== 'all' && mode !== 'any') ||
    !Array.isArray(keys) ||
    keys.length === 0 ||
    keys.length > 16
  )
    return undefined;
  const uniqueKeys = new Set<string>();
  for (const key of keys) {
    if (typeof key !== 'string' || key.length === 0) return undefined;
    uniqueKeys.add(key);
  }
  return { keys: [...uniqueKeys], mode };
}

export function childAwaitForStep(summary: RunSummary, step: string) {
  const payloads = record(summary.suspendPayload);
  const payload = record(
    payloads && Object.getOwnPropertyDescriptor(payloads, step)?.value,
  );
  return childAwaitOf(payload?.[SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY]);
}

export function suspensionKindsOf(
  summary: RunSummary,
  timers: readonly string[],
): RunSummary['suspensionKinds'] {
  if (summary.status !== 'suspended') return undefined;

  const payloads = record(summary.suspendPayload);
  const kinds = new Map<string, SuspensionKind>();
  for (const path of summary.suspended ?? []) {
    const step = path.join('.');
    const payload = record(
      payloads && Object.getOwnPropertyDescriptor(payloads, step)?.value,
    );
    if (payload && Object.hasOwn(payload, SUSPENSION_QUESTION_PAYLOAD_KEY)) {
      kinds.set(step, 'question');
    } else if (
      payload &&
      Object.hasOwn(payload, SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY)
    ) {
      kinds.set(step, 'children');
    } else if (timers.includes(step)) {
      kinds.set(step, 'timer');
    }
  }
  return kinds.size > 0 ? Object.fromEntries(kinds) : undefined;
}
