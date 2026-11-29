// SPDX-License-Identifier: Apache-2.0

import { isExecutionPrincipalId } from '../approval-api/principal-identity.js';

/** A human on whose behalf a trusted host starts a run. */
export interface RunRequester {
  readonly id: string;
  readonly kind: 'human';
}

export const RUN_REQUESTER_HEADER = 'x-flowsafe-run-requester';

export function captureRunRequester(value: unknown): RunRequester | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    return undefined;
  const { id, kind } = value as Record<string, unknown>;
  if (kind !== 'human' || !isExecutionPrincipalId(id)) return undefined;
  return Object.freeze({ id, kind });
}

export function isRunRequester(value: unknown): value is RunRequester {
  return captureRunRequester(value) !== undefined;
}

export function encodeRunRequester({ id, kind }: RunRequester): string {
  // Headers require byte strings, so Unicode principal ids travel as JSON escapes.
  return JSON.stringify({ id, kind }).replace(
    /[^ -~]/g,
    (character) =>
      `\\u${character.charCodeAt(0).toString(16).padStart(4, '0')}`,
  );
}

export function decodeRunRequester(header: string): RunRequester | undefined {
  let value: unknown;
  try {
    value = JSON.parse(header);
  } catch {
    return undefined;
  }
  return captureRunRequester(value);
}
