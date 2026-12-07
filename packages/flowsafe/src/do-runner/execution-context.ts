// SPDX-License-Identifier: Apache-2.0

import { isReservedRequestContextKey } from '@mastra/core/request-context';

import {
  BREAKWATER_ACTOR_KEY,
  BREAKWATER_CONNECTOR_EXECUTION_KEY,
  BREAKWATER_CONNECTOR_GRANTS_KEY,
  BREAKWATER_ISOLATION_SCOPE_KEY,
  BREAKWATER_PRINCIPAL_PERMISSIONS_KEY,
  BREAKWATER_WORKFLOW_SCOPE_KEY,
} from './breakwater-keys.js';
import { RUN_LIFECYCLE_CONTEXT_KEY } from './run-lifecycle.js';
import { RUN_LINEAGE_CONTEXT_KEY } from './run-lineage.js';

const BREAKWATER_KEY_PREFIX = 'breakwater.';
const GOAL_REQUEST_CONTEXT_KEY = 'mastra:goal';
export const QUESTION_ANSWER_RESUME_KEY = 'flowsafe.questionAnswer';
export const RUN_PROVENANCE_CONTEXT_KEY = 'flowsafe.runProvenance';
export const LEG_OUTCOME_CONTEXT_KEY = 'flowsafe.legOutcome';

/** Reports whether Flowsafe persisted a cooperative pause before the workflow finish callback. */
export function isPausedLegFinish(requestContext: {
  get(key: string): unknown;
}): boolean {
  return requestContext.get(LEG_OUTCOME_CONTEXT_KEY) === 'paused';
}

/**
 * Runtime-owned request-context keys. The predicate below also reserves the
 * complete `breakwater.*` namespace so future capability keys are protected
 * before this inventory is updated. A stored context carrying a reserved key
 * injects a standing capability or objective into each woken run, the
 * stored-capability class of the approval create-route leak. `__proto__`,
 * `constructor`, and `prototype` remain reserved so parsed JSON cannot mutate
 * a copied context's prototype.
 */
export const RESERVED_EXECUTION_CONTEXT_KEYS: readonly string[] = [
  BREAKWATER_CONNECTOR_GRANTS_KEY,
  BREAKWATER_CONNECTOR_EXECUTION_KEY,
  BREAKWATER_ACTOR_KEY,
  BREAKWATER_PRINCIPAL_PERMISSIONS_KEY,
  BREAKWATER_WORKFLOW_SCOPE_KEY,
  BREAKWATER_ISOLATION_SCOPE_KEY,
  GOAL_REQUEST_CONTEXT_KEY,
  QUESTION_ANSWER_RESUME_KEY,
  RUN_PROVENANCE_CONTEXT_KEY,
  RUN_LIFECYCLE_CONTEXT_KEY,
  RUN_LINEAGE_CONTEXT_KEY,
  LEG_OUTCOME_CONTEXT_KEY,
  'startReservation',
  'runId',
  'threadId',
  'resourceId',
  '__proto__',
  'constructor',
  'prototype',
];

const RESERVED_EXECUTION_CONTEXT_KEY_SET = new Set(
  RESERVED_EXECUTION_CONTEXT_KEYS,
);

export function isReservedExecutionContextKey(key: string): boolean {
  return (
    key.startsWith(BREAKWATER_KEY_PREFIX) ||
    isReservedRequestContextKey(key) ||
    RESERVED_EXECUTION_CONTEXT_KEY_SET.has(key)
  );
}

export function findReservedExecutionContextKey(
  context: Record<string, unknown>,
): string | undefined {
  return Object.keys(context).find(isReservedExecutionContextKey);
}

/**
 * Sanitize a persisted compatibility context. External request boundaries
 * must reject reserved keys with assertNoReservedExecutionContext instead.
 */
export function stripReservedExecutionContext(
  context: Record<string, unknown> | undefined,
): Record<string, unknown> {
  const safe: Record<string, unknown> = {};
  if (!context) return safe;
  for (const [key, value] of Object.entries(context)) {
    if (!isReservedExecutionContextKey(key)) {
      Object.defineProperty(safe, key, {
        value,
        enumerable: true,
        configurable: true,
        writable: true,
      });
    }
  }
  return safe;
}

export class ReservedExecutionContextError extends Error {
  readonly key: string;

  constructor(key: string, label = 'requestContext') {
    super(`${label} may not carry the reserved key '${key}'`);
    this.name = 'ReservedExecutionContextError';
    this.key = key;
  }
}

export function assertNoReservedExecutionContext(
  context: Record<string, unknown>,
  label?: string,
): void {
  const key = findReservedExecutionContextKey(context);
  if (key !== undefined) {
    throw new ReservedExecutionContextError(key, label);
  }
}
