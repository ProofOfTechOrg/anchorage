// SPDX-License-Identifier: Apache-2.0

export const LEGACY_DRAIN_CLASSIFIER_SOURCE_VERSIONS = Object.freeze([
  '0.31.0',
] as const);

export const LEGACY_DRAIN_EXPIRY_MARGIN_MS = Object.freeze({
  'remote-steps': 900_000,
  'start-reservations': 900_000,
});

function isId(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

function isTimestamp(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

export function classifyLegacyDrainRow(input: {
  sourceVersion: string;
  category: string;
  entry: { key: readonly string[]; detail: Readonly<Record<string, unknown>> };
  now: number;
  liveRuns?: { runIds: ReadonlySet<string>; coversEveryPrefix: true };
}): {
  classification: 'expired-unprogressable' | 'blocking';
  reason: string;
  key?: readonly string[];
} {
  const { sourceVersion, category, entry, now, liveRuns } = input;
  const key = Array.isArray(entry?.key) ? [...entry.key] : undefined;
  const audit = key?.length && key.every(isId) ? { key } : {};
  const blocking = (reason: string) => ({
    classification: 'blocking' as const,
    reason,
    ...audit,
  });
  const expired = (reason: string) => ({
    classification: 'expired-unprogressable' as const,
    reason,
    ...audit,
  });

  if (sourceVersion !== LEGACY_DRAIN_CLASSIFIER_SOURCE_VERSIONS[0])
    return blocking('Unsupported inventory source version');
  if (category !== 'remote-steps' && category !== 'start-reservations')
    return blocking('Unsupported inventory category');

  const detail = entry?.detail;
  if (
    audit.key?.length !== 1 ||
    !detail ||
    typeof detail !== 'object' ||
    Array.isArray(detail)
  )
    return blocking('Malformed inventory entry');
  const runId = detail.run_id;
  if (!isId(runId) && !(category === 'start-reservations' && runId === ''))
    return blocking('Malformed inventory entry');

  if (category === 'remote-steps') {
    if (!isId(detail.workflow_id) || !isTimestamp(detail.deadline_at))
      return blocking('Malformed remote step detail');
    if (Object.hasOwn(detail, 'operation_state'))
      return blocking('Remote step has an operation');
    if (
      detail.status === 'failed' &&
      (detail.settlement_outcome === 'deadline-expired' ||
        detail.settlement_outcome === 'terminal-not-success')
    )
      return expired('Remote step already settled');
    const retainedWorkflowResult =
      detail.status === 'result-retained' &&
      !Object.hasOwn(detail, 'agent_id') &&
      !Object.hasOwn(detail, 'thread_id');
    if (
      (detail.status !== 'pending' &&
        detail.status !== 'dispatched' &&
        !retainedWorkflowResult) ||
      Object.hasOwn(detail, 'settlement_outcome')
    )
      return blocking('Remote step detail does not prove an eligible status');
  } else if (detail.state !== 'started') {
    return blocking('Start reservation is not started');
  }

  const timestamp =
    category === 'remote-steps' ? detail.deadline_at : detail.updated_at;
  if (!isTimestamp(timestamp) || !isTimestamp(now))
    return blocking('Malformed expiry timestamps');
  if (timestamp > now - LEGACY_DRAIN_EXPIRY_MARGIN_MS[category])
    return blocking('Expiry margin has not elapsed');
  if (
    liveRuns?.coversEveryPrefix !== true ||
    typeof liveRuns.runIds?.has !== 'function'
  )
    return blocking('Live runs are required from every prefix');
  if (runId !== '' && liveRuns.runIds.has(runId) !== false)
    return blocking('Run is live');

  return expired(
    category === 'remote-steps'
      ? 'Remote step deadline and margin elapsed without a live run'
      : 'Start reservation is past its age margin without a live run',
  );
}
