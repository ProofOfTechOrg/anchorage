// SPDX-License-Identifier: Apache-2.0

import { isPathSafeId } from './path-safe-id.js';

export const RUN_LINEAGE_CONTEXT_KEY = 'flowsafe.runLineage';

export interface RunLineage {
  readonly version: 1;
  readonly parentWorkflowId: string;
  readonly parentRunId: string;
  readonly rootWorkflowId: string;
  readonly rootRunId: string;
  readonly depth: number;
  readonly childKey: string;
}

export function isChildRunDepth(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

export function parseRunLineage(value: unknown): RunLineage | undefined {
  if (value === undefined) return undefined;
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new Error('stored run lineage is malformed');
  const {
    version,
    parentWorkflowId,
    parentRunId,
    rootWorkflowId,
    rootRunId,
    depth,
    childKey,
  } = value as Record<string, unknown>;
  if (
    version !== 1 ||
    !isPathSafeId(parentWorkflowId) ||
    !isPathSafeId(parentRunId) ||
    !isPathSafeId(rootWorkflowId) ||
    !isPathSafeId(rootRunId) ||
    !isChildRunDepth(depth) ||
    typeof childKey !== 'string' ||
    childKey.length === 0
  )
    throw new Error('stored run lineage is malformed');
  return Object.freeze({
    version,
    parentWorkflowId,
    parentRunId,
    rootWorkflowId,
    rootRunId,
    depth,
    childKey,
  });
}

export function projectRunLineage(
  workflowId: string,
  runId: string,
  lineage: RunLineage | undefined,
) {
  if (!lineage)
    return { rootWorkflowId: workflowId, rootRunId: runId, depth: 0 };
  const { parentWorkflowId, parentRunId, rootWorkflowId, rootRunId, depth } =
    lineage;
  return { parentWorkflowId, parentRunId, rootWorkflowId, rootRunId, depth };
}
