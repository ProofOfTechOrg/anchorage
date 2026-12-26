// SPDX-License-Identifier: Apache-2.0

import { EXECUTION_FENCE_TABLE } from '#deployment-identity-protocol';
import {
  assertExecutionPrincipal,
  type ExecutionPrincipal,
} from '../approval-api/principal.js';
import type { SignalDatabase } from '../signals/d1-shared.js';
import {
  D1NotificationsStorage,
  DEFAULT_NOTIFICATION_OPERATION_RECEIPT_LIMIT,
  NOTIFICATION_OPERATION_PROJECTION_VERSION,
  NOTIFICATION_OPERATION_RECEIPTS_TABLE,
  type NotificationOperationInput,
  projectNotificationOperation,
} from '../signals/notifications-d1.js';
import { missingTableReadsEmpty } from './cause-chain.js';
import {
  RUN_TERMINAL_SNAPSHOT_SQL,
  RUN_TERMINAL_STATUSES,
} from './d1-storage.js';
import { credentialsMatch } from './deployment-identity.js';
import { type DoRefusalReason, DoStatusError } from './do-status-error.js';
import {
  assertMutationEpoch,
  type RemoteStepAddress,
  type RemoteStepInvocation,
} from './execution-admission.js';

export type {
  RemoteStepAddress,
  RemoteStepInvocation,
} from './execution-admission.js';

import { RUN_PROVENANCE_CONTEXT_KEY } from './execution-context.js';
import {
  admitsDrainableExecution,
  admitsExistingRun,
  captureExecutionFenceAdmissionSchema,
  type ExecutionFenceDatabase,
  type ExecutionFenceReading,
  type ExecutionFenceStore,
  executionFenceAdmissionSql,
  executionFenceAdmissionValues,
} from './execution-fence.js';
import { REMOTE_STEP_TABLE } from './notification-predicate.js';
import { isPathSafeId } from './path-safe-id.js';
import {
  MAX_REMOTE_STEP_CLOSE_NOTICE_INVOCATIONS,
  REMOTE_STEP_CLOSE_NOTICE_TABLE,
  REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS,
  type RemoteStepClosedInvocation,
  type RemoteStepCloseNotice,
} from './remote-step-close-notice.js';
import {
  EVERY_WORKFLOW,
  MAX_REMOTE_STEP_DISPATCH_EPOCHS,
  REMOTE_STEP_CONTROL_REFUSALS,
  REMOTE_STEP_CUSTODY_TRIGGER,
  REMOTE_STEP_CUSTODY_TRIGGER_SQL,
  REMOTE_STEP_EPOCH_TABLE,
  REMOTE_STEP_EPOCH_TABLE_SQL,
  REMOTE_STEP_HELD_TRIGGER,
  REMOTE_STEP_HELD_TRIGGER_SQL,
  REMOTE_STEP_HELD_WORKFLOW_TABLE,
  REMOTE_STEP_HELD_WORKFLOW_TABLE_SQL,
  REMOTE_STEP_HOLD_TABLE,
  REMOTE_STEP_HOLD_TABLE_SQL,
  type RemoteCloseSettlement,
  type RemoteStepCloseBlocker,
  type RemoteStepCloseReader,
  type RemoteStepControlRefusalCode,
  type RemoteStepDispatchEpoch,
  type RemoteStepHold,
  type RemoteStepHoldOutcome,
  type RemoteStepSettlingOutcome,
} from './remote-step-control.js';
import {
  lifecycleFromRequestContext,
  RUN_LIFECYCLE_CONTEXT_KEY,
} from './run-lifecycle.js';
import type { RunnerRuntime, RunSummary } from './runtime.js';
import {
  MASTRA_WORKFLOW_META_KEY,
  SUSPENSION_TIMEOUT_RESUME_KEY,
} from './suspension-deadline.js';
import { validateTablePrefix } from './table-prefix.js';

export { REMOTE_STEP_TABLE } from './notification-predicate.js';
export const REMOTE_STEP_SCHEMA_TABLE = 'flowsafe_remote_step_schema';
export const REMOTE_STEP_NOTIFICATION_CURSOR_TABLE =
  'flowsafe_remote_step_notification_cursor';
const REMOTE_STEP_NOTIFICATION_CURSOR_SQL = `CREATE TABLE ${REMOTE_STEP_NOTIFICATION_CURSOR_TABLE} (
  deployment_id TEXT NOT NULL,
  table_prefix TEXT NOT NULL,
  version INTEGER NOT NULL,
  after_invocation_id TEXT NOT NULL,
  PRIMARY KEY (deployment_id, table_prefix)
)`;
const REMOTE_STEP_RECOVERY_INDEX = 'flowsafe_remote_step_recovery';
const REMOTE_STEP_RECOVERY_INDEX_SQL = `CREATE INDEX ${REMOTE_STEP_RECOVERY_INDEX} ON ${REMOTE_STEP_TABLE} (invocation_id) WHERE status IN ('result-retained', 'resuming')`;
const REMOTE_STEP_AGENT_INDEX = 'flowsafe_remote_step_agent_suspension';
const REMOTE_STEP_WORKFLOW_INDEX = 'flowsafe_remote_step_workflow_suspension';
const REMOTE_STEP_AGENT_INDEX_SQL = `CREATE UNIQUE INDEX ${REMOTE_STEP_AGENT_INDEX} ON ${REMOTE_STEP_TABLE} (deployment_id, table_prefix, workflow_id, agent_id, thread_id, resource_id, run_id, step_path, suspended_at, resume_count) WHERE target_kind = 'agent'`;
const REMOTE_STEP_WORKFLOW_INDEX_SQL = `CREATE UNIQUE INDEX ${REMOTE_STEP_WORKFLOW_INDEX} ON ${REMOTE_STEP_TABLE} (deployment_id, table_prefix, workflow_id, run_id, step_path, suspended_at, resume_count) WHERE target_kind = 'workflow'`;
const REMOTE_STEP_WRITE_TRIGGER = 'flowsafe_remote_step_write_version';
const REMOTE_STEP_WRITE_TRIGGER_SQL = `CREATE TRIGGER ${REMOTE_STEP_WRITE_TRIGGER} BEFORE UPDATE ON ${REMOTE_STEP_TABLE} WHEN NEW.write_revision <= OLD.write_revision BEGIN SELECT RAISE(ABORT, 'remote step writer version changed'); END`;
const REMOTE_STEP_V5_WRITE_TRIGGER_SQL = `CREATE TRIGGER ${REMOTE_STEP_WRITE_TRIGGER} BEFORE UPDATE ON ${REMOTE_STEP_TABLE} WHEN NEW.write_generation <= OLD.write_generation OR NEW.write_revision <= OLD.write_revision BEGIN SELECT RAISE(ABORT, 'remote step writer version changed'); END`;
const REMOTE_STEP_OPERATION_INDEX =
  'flowsafe_remote_step_notification_recovery';
const REMOTE_STEP_OPERATION_INDEX_SQL = `CREATE INDEX ${REMOTE_STEP_OPERATION_INDEX} ON ${REMOTE_STEP_TABLE} (invocation_id) WHERE operation_state IN ('prepared', 'effect-admitted', 'receipt-recorded', 'resume-admitted', 'unresolved')`;
const REMOTE_STEP_RESULT_COLUMNS = [
  'result_json',
  'result_digest',
  'quiescence_digest',
  'executor_quiescent_at',
] as const;
const REMOTE_STEP_SETTLEMENT_COLUMNS = [
  'resume_lease_owner',
  'resume_lease_expires_at',
  'settled_at',
  'settlement_outcome',
] as const;
const REMOTE_STEP_COLUMNS = [
  'invocation_id',
  'principal_json',
  'start_token',
  'deployment_id',
  'table_prefix',
  'workflow_id',
  'agent_id',
  'thread_id',
  'resource_id',
  'run_id',
  'step_path',
  'suspended_at',
  'resume_count',
  'request_json',
  'deadline_at',
  'status',
  'permit_generation',
  'permit_epoch',
  'permit_revision',
  'permit_expires_at',
  'permit_consumed_at',
  'permit_digest',
  ...REMOTE_STEP_RESULT_COLUMNS,
  ...REMOTE_STEP_SETTLEMENT_COLUMNS,
  'target_kind',
  'suspension_marker',
  'request_digest',
  'write_revision',
] as const;
const REMOTE_STEP_V5_COLUMNS = [
  ...REMOTE_STEP_COLUMNS,
  'write_generation',
  'operation_key',
  'operation_id',
  'notification_id',
  'notification_request_json',
  'notification_projection_version',
  'notification_projection_json',
  'notification_request_digest',
  'operation_state',
  'effect_admitted_at',
  'receipt_recorded_at',
  'resume_admitted_at',
] as const;
const REMOTE_STEP_INTEGER_COLUMNS = new Set<string>([
  'suspended_at',
  'resume_count',
  'deadline_at',
  'permit_generation',
  'permit_epoch',
  'permit_revision',
  'permit_expires_at',
  'permit_consumed_at',
  'executor_quiescent_at',
  'resume_lease_expires_at',
  'settled_at',
  'write_revision',
  'write_generation',
  'effect_admitted_at',
  'receipt_recorded_at',
  'resume_admitted_at',
]);
export const REMOTE_STEP_MARKER = 'flowsafe.remote-step/v1';
export const WORKFLOW_REMOTE_STEP_MARKER = 'flowsafe.remote-step.workflow/v1';
export const WORKFLOW_REMOTE_STEP_RESULT_KEY =
  'flowsafe.workflowRemoteStepResult';
export const MAX_REMOTE_STEP_REQUEST_BYTES = 16_384;
export const MAX_REMOTE_STEP_RESULT_BYTES = 16_384;

const SHA256_HEX = /^[a-f0-9]{64}$/;
const RAW_PERMIT = /^[A-Za-z0-9_-]{43}$/;
const RESULT_RETAINED = 'remote step result is retained';
const INVOCATION_SETTLED = 'remote step invocation is settled';
const RUN_CAN_USE_RESULT = 'remote step run can still use a result';
const INVOCATION_HELD = 'remote step invocation is held';
const PERMIT_NOT_CONSUMED = 'remote step permit was not consumed';

const RESULTLESS_OPEN_INVOCATION_SQL =
  "status IN ('pending', 'dispatched') AND result_json IS NULL";
const RETAINED_WORKFLOW_INVOCATION_SQL =
  "target_kind = 'workflow' AND status = 'result-retained' AND result_json IS NOT NULL";
const RESUMING_WORKFLOW_INVOCATION_SQL =
  "target_kind = 'workflow' AND status = 'resuming' AND result_json IS NOT NULL";
const TERMINAL_SNAPSHOT_SQL = `CASE WHEN json_valid(snapshot)
  THEN (${RUN_TERMINAL_SNAPSHOT_SQL}) IS TRUE ELSE 0 END`;
const SNAPSHOT_STATUS_SQL =
  "CASE WHEN json_valid(snapshot) THEN json_extract(snapshot, '$.status') END";

const SNAPSHOT_LIFECYCLE_PATH = `$.requestContext."${RUN_LIFECYCLE_CONTEXT_KEY}"`;
const SNAPSHOT_PROVENANCE_PATH = `$.requestContext."${RUN_PROVENANCE_CONTEXT_KEY}"`;
const SNAPSHOT_DEADLINE_PATH = `${SNAPSHOT_LIFECYCLE_PATH}.deadlineAt`;
// SQLite and the runtime can read different values from duplicate JSON keys.
const AGENT_RUN_CAN_USE_RESULT_SQL = `CASE WHEN json_valid(snapshot) THEN
  NOT (${TERMINAL_SNAPSHOT_SQL})
  AND json_extract(snapshot, '$.status') IN (
    'running', 'suspended', 'waiting', 'paused', 'waiting_callback', 'waiting_signal',
    'retry_wait', 'cancelled', 'timed_out'
  )
  AND (SELECT count(*) FROM json_each(snapshot) WHERE key COLLATE BINARY = 'status') = 1
  AND (SELECT count(*) FROM json_each(snapshot) WHERE key COLLATE BINARY = 'requestContext') <= 1
  AND (SELECT count(*) FROM json_each(snapshot, '$.requestContext') WHERE key COLLATE BINARY = '${RUN_LIFECYCLE_CONTEXT_KEY}') <= 1
  AND (SELECT count(*) FROM json_each(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}') WHERE key COLLATE BINARY = 'deadlineAt') <= 1
  AND (
    json_type(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}') IS NULL
    OR (
      json_type(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}') = 'object'
      AND json_extract(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.version') = 1
      AND json_extract(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.revision') BETWEEN 1 AND 9007199254740991
      AND json_extract(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.revision') = CAST(
        json_extract(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.revision') AS INTEGER
      )
      AND (
        json_type(snapshot, '${SNAPSHOT_DEADLINE_PATH}') IS NULL
        OR (
          json_type(snapshot, '${SNAPSHOT_DEADLINE_PATH}') IN ('integer', 'real')
          AND json_extract(snapshot, '${SNAPSHOT_DEADLINE_PATH}') > ?
          AND json_extract(snapshot, '${SNAPSHOT_DEADLINE_PATH}') <= 9007199254740991
          AND json_extract(snapshot, '${SNAPSHOT_DEADLINE_PATH}') = CAST(
            json_extract(snapshot, '${SNAPSHOT_DEADLINE_PATH}') AS INTEGER
          )
        )
      )
    )
  )
  ELSE 0 END`;

function remoteStepTableSql(name: string, version: 4 | 5 = 5): string {
  return `CREATE TABLE IF NOT EXISTS ${name} (
        invocation_id TEXT PRIMARY KEY,
        principal_json TEXT NOT NULL,
        start_token TEXT NOT NULL,
        deployment_id TEXT NOT NULL,
        table_prefix TEXT NOT NULL,
        workflow_id TEXT NOT NULL,
        agent_id TEXT,
        thread_id TEXT,
        resource_id TEXT,
        run_id TEXT NOT NULL,
        step_path TEXT NOT NULL,
        suspended_at INTEGER NOT NULL,
        resume_count INTEGER NOT NULL,
        request_json TEXT NOT NULL,
        deadline_at INTEGER NOT NULL,
        status TEXT NOT NULL,
        permit_generation INTEGER NOT NULL DEFAULT 0,
        permit_epoch INTEGER,
        permit_revision INTEGER,
        permit_expires_at INTEGER,
        permit_consumed_at INTEGER,
        permit_digest TEXT,
        result_json TEXT,
        result_digest TEXT,
        quiescence_digest TEXT,
        executor_quiescent_at INTEGER,
        resume_lease_owner TEXT,
        resume_lease_expires_at INTEGER,
        settled_at INTEGER,
        settlement_outcome TEXT,
        target_kind TEXT NOT NULL CHECK (target_kind IN ('agent', 'workflow')),
        suspension_marker TEXT NOT NULL,
        request_digest TEXT,
        write_revision INTEGER NOT NULL DEFAULT 0${
          version === 5
            ? `,
        write_generation INTEGER NOT NULL CHECK (write_generation > 0),
        operation_key TEXT UNIQUE,
        operation_id TEXT,
        notification_id TEXT,
        notification_request_json TEXT,
        notification_projection_version TEXT,
        notification_projection_json TEXT,
        notification_request_digest TEXT,
        operation_state TEXT CHECK (operation_state IN ('prepared', 'effect-admitted', 'receipt-recorded', 'resume-admitted', 'unresolved')),
        effect_admitted_at INTEGER,
        receipt_recorded_at INTEGER,
        resume_admitted_at INTEGER,
        CHECK ((operation_state IS NULL AND operation_key IS NULL AND operation_id IS NULL
          AND notification_id IS NULL AND notification_request_json IS NULL
          AND notification_projection_version IS NULL AND notification_projection_json IS NULL
          AND notification_request_digest IS NULL AND effect_admitted_at IS NULL
          AND receipt_recorded_at IS NULL AND resume_admitted_at IS NULL) OR
          (target_kind = 'agent' AND operation_key IS NOT NULL AND operation_id IS NOT NULL
          AND notification_id IS NOT NULL AND notification_request_json IS NOT NULL
          AND notification_projection_version = 'notification-record-values-v1'
          AND notification_projection_json IS NOT NULL AND notification_request_digest IS NOT NULL))`
            : ''
        },
        CHECK ((target_kind = 'agent' AND agent_id IS NOT NULL
          AND thread_id IS NOT NULL AND resource_id IS NOT NULL
          AND suspension_marker = '${REMOTE_STEP_MARKER}') OR
          (target_kind = 'workflow' AND agent_id IS NULL
          AND thread_id IS NULL AND resource_id IS NULL
          AND suspension_marker = '${WORKFLOW_REMOTE_STEP_MARKER}'
          AND request_digest IS NOT NULL))
      )`;
}

const REMOTE_STEP_CLOSE_NOTICE_SQL = `CREATE TABLE IF NOT EXISTS ${REMOTE_STEP_CLOSE_NOTICE_TABLE} (
  invocation_id TEXT NOT NULL,
  write_generation INTEGER NOT NULL,
  deployment_id TEXT NOT NULL,
  table_prefix TEXT NOT NULL,
  workflow_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  target_kind TEXT NOT NULL,
  prior_status TEXT NOT NULL,
  permit_generation INTEGER NOT NULL,
  permit_consumed INTEGER NOT NULL,
  settlement_outcome TEXT NOT NULL,
  settled_at INTEGER NOT NULL,
  run_status TEXT,
  last_attempt_at INTEGER,
  PRIMARY KEY (invocation_id, write_generation)
)`;

// The CTE keeps `runStatus` after every parameter of the predicate it shares
// with the settling UPDATE, so both statements number those parameters alike.
function closeNoticeInsertSql(
  where: string,
  outcome: string,
  runStatus: string,
): string {
  return `WITH closing AS (
      SELECT invocation_id, write_generation + 1 AS write_generation,
        deployment_id, table_prefix, workflow_id, run_id, target_kind,
        status AS prior_status, permit_generation,
        (permit_consumed_at IS NOT NULL OR ${fencedEpochSql(REMOTE_STEP_TABLE)}) AS permit_consumed,
        ${outcome} AS settlement_outcome, ?1 AS settled_at
      FROM ${REMOTE_STEP_TABLE}
      WHERE ${where})
    INSERT INTO ${REMOTE_STEP_CLOSE_NOTICE_TABLE} (
      invocation_id, write_generation, deployment_id, table_prefix,
      workflow_id, run_id, target_kind, prior_status, permit_generation,
      permit_consumed, settlement_outcome, settled_at, run_status)
    SELECT invocation_id, write_generation, deployment_id, table_prefix,
      workflow_id, run_id, target_kind, prior_status, permit_generation,
      permit_consumed, settlement_outcome, settled_at, ${runStatus}
    FROM closing`;
}

/**
 * What the snapshot of a claimed row's run proves about the row's result:
 * `applied`, `terminal-not-success` when the run did not take it, or NULL.
 * The engine keeps only the last payload a step resumed with, as the step's
 * `resumeSchema` parsed it, so a payload without the invocation id is no proof
 * that the result was left out.
 */
function resumeEvidenceSql(snapshotTable: string, row: string): string {
  // A step the engine cancels before it executes also keeps the payload.
  return `(SELECT CASE
      WHEN json_extract(step.value, '$.resumePayload."${WORKFLOW_REMOTE_STEP_RESULT_KEY}".invocationId') = ${row}.invocation_id
        THEN CASE WHEN json_extract(step.value, '$.status') = 'canceled' THEN NULL ELSE 'applied' END
      WHEN json_extract(step.value, '$.status') = 'suspended'
        AND json_extract(step.value, '$.suspendedAt') = ${row}.suspended_at
        THEN 'terminal-not-success'
      WHEN json_type(step.value, '$.resumePayload."${SUSPENSION_TIMEOUT_RESUME_KEY}"') IS NOT NULL
        AND (SELECT json_extract(resumes.value, '$[1]')
          FROM json_each(run.snapshot, '${SNAPSHOT_PROVENANCE_PATH}.resumeCounts') AS resumes
          WHERE CASE resumes.type WHEN 'array' THEN json_extract(resumes.value, '$[0]') END = step.key
        ) = MAX(${row}.resume_count, 0) + 1
        THEN 'terminal-not-success'
    END
    FROM (
      SELECT CASE WHEN json_valid(snapshot) THEN snapshot ELSE '{}' END AS snapshot
      FROM ${snapshotTable}
      WHERE workflow_name = ${row}.workflow_id AND run_id = ${row}.run_id
    ) AS run, json_each(run.snapshot, '$.context') AS step
    WHERE step.type = 'object' AND step.key = json_extract(${row}.step_path, '$[0]')
      AND json_extract(run.snapshot, '${SNAPSHOT_PROVENANCE_PATH}.startToken') = ${row}.start_token)`;
}

function settledResumeOutcome(
  row: JournalRow | undefined,
): 'applied' | 'terminal-not-success' | undefined {
  const outcome = row?.settlement_outcome;
  return outcome === 'applied' || outcome === 'terminal-not-success'
    ? outcome
    : undefined;
}

type CloseNoticeRow = {
  invocation_id: string;
  write_generation: number;
  target_kind: RemoteStepClosedInvocation['targetKind'];
  prior_status: RemoteStepClosedInvocation['priorStatus'];
  permit_generation: number;
  permit_consumed: number;
  settlement_outcome: RemoteStepClosedInvocation['settlementOutcome'];
  settled_at: number;
  run_status: RunSummary['status'] | null;
  close_digest: string | null;
};

type EpochRow = {
  permit_generation: number;
  dispatch_epoch: number;
  permit_digest: string;
  permit_consumed_at: number;
  fence_digest: string;
  fenced_at: number;
};

type HoldRow = {
  invocation_id: string;
  permit_generation: number;
  hold_digest: string;
  held_at: number;
  outcome: RemoteStepHoldOutcome | null;
  resolution_digest: string | null;
  resolved_at: number | null;
  result_recorded: number;
};

type CloseBlockerRow = {
  invocation_id: string;
  workflow_id: string;
  run_id: string;
  permit_generation: number;
  dispatch_epoch: number;
  deadline_at: number;
  step_path: string;
  externally_held: number;
};

const SETTLING_OUTCOMES: ReadonlySet<string> =
  new Set<RemoteStepSettlingOutcome>([
    'expire-no-effect',
    'expire-settled-effect',
    'cancel',
  ]);

// Each fragment takes the name or alias of the invocation table and binds no
// value, so the placeholder numbers of the statement around it stay the same.
function fencedEpochSql(row: string): string {
  return `EXISTS (SELECT 1 FROM ${REMOTE_STEP_EPOCH_TABLE} e
    WHERE e.invocation_id = ${row}.invocation_id)`;
}

function dispatchEpochSql(row: string): string {
  return `(SELECT COUNT(*) + 1 FROM ${REMOTE_STEP_EPOCH_TABLE} e
    WHERE e.invocation_id = ${row}.invocation_id
      AND e.permit_generation < ${row}.permit_generation)`;
}

function heldSql(row: string): string {
  return `EXISTS (SELECT 1 FROM ${REMOTE_STEP_HOLD_TABLE} h
    WHERE h.invocation_id = ${row}.invocation_id AND h.reason = 'external' AND h.outcome IS NULL)`;
}

function custodySql(row: string): string {
  return `(${row}.target_kind = 'workflow' AND ${row}.status = 'dispatched'
    AND ${row}.result_json IS NULL
    AND (${row}.permit_consumed_at IS NOT NULL OR ${fencedEpochSql(row)}))`;
}

/** The scope table exists only on a database that has the custody trigger. */
function heldWorkflowSql(row: string): string {
  return `EXISTS (SELECT 1 FROM ${REMOTE_STEP_HELD_WORKFLOW_TABLE} w
    WHERE w.workflow_id IN ('${EVERY_WORKFLOW}', ${row}.workflow_id))`;
}

function awaitsHostSql(row: string): string {
  return `(${custodySql(row)} AND ${heldWorkflowSql(row)} AND NOT EXISTS (SELECT 1 FROM ${REMOTE_STEP_HOLD_TABLE} h
    WHERE h.invocation_id = ${row}.invocation_id AND h.permit_generation = ${row}.permit_generation
      AND h.outcome IN ('expire-no-effect', 'expire-settled-effect', 'cancel')))`;
}

/** The columns of `HoldRow`, read from the hold table under its own name. */
const HOLD_COLUMNS_SQL = `*, (SELECT i.result_json IS NOT NULL FROM ${REMOTE_STEP_TABLE} i
    WHERE i.invocation_id = ${REMOTE_STEP_HOLD_TABLE}.invocation_id) AS result_recorded`;

/** The settlement outcome a recorded close gives `row`, or `otherwise`. */
function closeOutcomeSql(row: string, otherwise: string): string {
  return `COALESCE(
    (SELECT CASE h.outcome WHEN 'cancel' THEN 'terminal-not-success' ELSE 'deadline-expired' END
      FROM ${REMOTE_STEP_HOLD_TABLE} h
      WHERE h.invocation_id = ${row}.invocation_id
        AND h.permit_generation = ${row}.permit_generation
        AND h.reason = 'close'),
    ${otherwise})`;
}

function closeBlockerColumnsSql(row: string): string {
  return `${row}.invocation_id, ${row}.workflow_id, ${row}.run_id, ${row}.permit_generation,
    ${row}.deadline_at, ${row}.step_path,
    ${dispatchEpochSql(row)} AS dispatch_epoch, ${heldSql(row)} AS externally_held`;
}

function closeBlocker(row: CloseBlockerRow): RemoteStepCloseBlocker {
  let stepPath: unknown;
  try {
    stepPath = JSON.parse(row.step_path);
  } catch {
    throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
  }
  if (!validStepPath(stepPath))
    throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
  return {
    invocationId: row.invocation_id,
    permitGeneration: row.permit_generation,
    dispatchEpoch: row.dispatch_epoch,
    deadlineAt: row.deadline_at,
    stepPath,
    externallyHeld: row.externally_held === 1,
  };
}

function dispatchEpoch(row: EpochRow): RemoteStepDispatchEpoch {
  return {
    dispatchEpoch: row.dispatch_epoch,
    permitGeneration: row.permit_generation,
    fenceDigest: row.fence_digest,
    fencedAt: row.fenced_at,
  };
}

function currentDispatchEpoch(
  permitGeneration: number,
  epochs: readonly EpochRow[],
): number {
  return (
    1 +
    epochs.filter((epoch) => epoch.permit_generation < permitGeneration).length
  );
}

function externalHold(row: HoldRow): RemoteStepHold {
  return {
    invocationId: row.invocation_id,
    permitGeneration: row.permit_generation,
    holdDigest: row.hold_digest,
    heldAt: row.held_at,
    ...(row.outcome === null ||
    row.resolution_digest === null ||
    row.resolved_at === null
      ? {}
      : {
          resolution: {
            outcome: row.outcome,
            digest: row.resolution_digest,
            resolvedAt: row.resolved_at,
          },
        }),
    ...(row.result_recorded === 1 ? { resultRecorded: true } : {}),
  };
}

function assertControlInput(
  permitGeneration: number,
  digest: string,
  ...rest: boolean[]
): void {
  if (
    !positiveTime(permitGeneration) ||
    typeof digest !== 'string' ||
    !SHA256_HEX.test(digest) ||
    rest.includes(false)
  )
    throw new RemoteStepRefusal(400, 'remote step control is malformed');
}

function boundedJsonBytes(value: string): void {
  if (
    typeof value !== 'string' ||
    new TextEncoder().encode(value).length > MAX_REMOTE_STEP_RESULT_BYTES
  )
    throw new RemoteStepRefusal(400, 'remote step JSON exceeds its limit');
  try {
    JSON.parse(value);
  } catch {
    throw new RemoteStepRefusal(400, 'remote step JSON is malformed');
  }
}

function rawDispatchPermit(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(32));
  let binary = '';
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary)
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/, '');
}

async function sha256Hex(value: string): Promise<string> {
  const digest = await crypto.subtle.digest(
    'SHA-256',
    new TextEncoder().encode(value),
  );
  return Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('');
}

const SNAPSHOT_EXECUTION_OPEN_SQL = `json_valid(snapshot)
  AND json_type(snapshot, '$.requestContext."${RUN_LIFECYCLE_CONTEXT_KEY}".transitionIntent') IS NULL
  AND json_type(snapshot, '$.requestContext."${RUN_LIFECYCLE_CONTEXT_KEY}".terminal') IS NULL`;

function numberedTerminalSnapshotSql(firstBinding: number): string {
  let binding = firstBinding;
  return TERMINAL_SNAPSHOT_SQL.replace(/\?/g, () => `?${binding++}`);
}

export interface WorkflowRemoteStepAddress {
  targetKind: 'workflow';
  deploymentId: string;
  tablePrefix: string;
  workflowId: string;
  runId: string;
}

export interface WorkflowRemoteStepInvocation
  extends Omit<RemoteStepInvocation, 'agentId' | 'threadId' | 'resourceId'> {
  targetKind: 'workflow';
  requestDigest: string;
}

export interface RemoteStepPermit {
  invocationId: string;
  generation: number;
  mutationEpoch: number;
  transitionRevision: number;
  expiresAt: number;
}

export interface RemoteStepExpirySettlement {
  kind: 'settled' | 'replay';
  invocation: RemoteStepInvocation | WorkflowRemoteStepInvocation;
}

export interface RemoteStepExpirySweepResult {
  settled: number;
  replayed: number;
  skippedLiveRun: number;
  suspendedRuns: number;
  refused: number;
  /**
   * Expired or closed-run invocations that only the host can settle: at most
   * `limit`, starting at a random invocation. A run with an accepted
   * cancellation or expiry is left out until it ends, because its close names
   * its invocations. Empty without `hostHeldClose`.
   */
  awaitingHost: (RemoteStepCloseBlocker & {
    workflowId: string;
    runId: string;
  })[];
  /** Present when the sweep has a close callback. Counts callback calls. */
  closeNotices?: { delivered: number; failed: number };
}

export type RemoteStepAwaitingHostListener = (
  awaitingHost: RemoteStepExpirySweepResult['awaitingHost'],
) => void | Promise<void>;

export interface RecordedRemoteStepResult {
  invocationId: string;
  resultJson: string;
  resultDigest: string;
  quiescenceDigest: string;
  executorQuiescentAt: number;
}

export interface WorkflowRemoteStepResumeData {
  [WORKFLOW_REMOTE_STEP_RESULT_KEY]: {
    version: 1;
    invocationId: string;
    requestDigest: string;
    resultJson: string;
    resultDigest: string;
  };
}

export type WorkflowRemoteStepResumeResult =
  | { kind: 'applied'; invocationId: string; summary: RunSummary }
  | { kind: 'already-applied'; invocationId: string };

export type WorkflowRemoteStepContinuationReader = Pick<
  RemoteStepJournal,
  | 'deploymentId'
  | 'tablePrefix'
  | 'getWorkflow'
  | 'readRetainedResult'
  | 'claimWorkflowResume'
  | 'settleWorkflowAfterResume'
> &
  Partial<
    Pick<
      RemoteStepJournal,
      | 'settleClosedRunInvocations'
      | 'readCloseNotice'
      | 'acknowledgeCloseNotice'
    >
  >;

export interface RemoteStepNotificationOperation {
  invocationId: string;
  operationId: string;
  operationKey: string;
  notificationId: string;
  requestJson: string;
  projectionVersion: typeof NOTIFICATION_OPERATION_PROJECTION_VERSION;
  projectionJson: string;
  requestDigest: string;
  state:
    | 'prepared'
    | 'effect-admitted'
    | 'receipt-recorded'
    | 'resume-admitted'
    | 'unresolved';
  effectAdmittedAt?: number;
  receiptRecordedAt?: number;
  resumeAdmittedAt?: number;
}

class RemoteStepRefusal extends DoStatusError {
  readonly status: number;
  declare readonly reason?: DoRefusalReason;

  constructor(status: number, message: string, reason?: DoRefusalReason) {
    super(message);
    this.name = 'RemoteStepRefusal';
    this.status = status;
    if (reason) this.reason = reason;
  }
}

function controlRefusal(
  code: RemoteStepControlRefusalCode,
  message: string,
): RemoteStepRefusal {
  return new RemoteStepRefusal(REMOTE_STEP_CONTROL_REFUSALS[code], message, {
    code,
  });
}

export class RemoteStepSettlementFencedError extends RemoteStepRefusal {
  constructor() {
    super(503, 'remote step execution is fenced');
    this.name = 'RemoteStepSettlementFencedError';
  }
}

type JournalRow = {
  invocation_id: string;
  principal_json: string;
  start_token: string;
  deployment_id: string;
  table_prefix: string;
  workflow_id: string;
  agent_id: string;
  thread_id: string;
  resource_id: string;
  run_id: string;
  step_path: string;
  suspended_at: number;
  resume_count: number;
  request_json: string;
  deadline_at: number;
  status: string;
  permit_generation: number;
  permit_epoch: number | null;
  permit_revision: number | null;
  permit_expires_at: number | null;
  permit_consumed_at: number | null;
  permit_digest: string | null;
  result_json: string | null;
  result_digest: string | null;
  quiescence_digest: string | null;
  executor_quiescent_at: number | null;
  resume_lease_owner: string | null;
  resume_lease_expires_at: number | null;
  settled_at: number | null;
  settlement_outcome: string | null;
  target_kind: string;
  suspension_marker: string;
  request_digest: string | null;
  write_revision: number;
  write_generation: number;
  operation_key: string | null;
  operation_id: string | null;
  notification_id: string | null;
  notification_request_json: string | null;
  notification_projection_version: string | null;
  notification_projection_json: string | null;
  notification_request_digest: string | null;
  operation_state: string | null;
  effect_admitted_at: number | null;
  receipt_recorded_at: number | null;
  resume_admitted_at: number | null;
};

function record(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function positiveTime(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function rowResult(value: unknown): JournalRow | undefined {
  const rows = record(value)?.results;
  return Array.isArray(rows) && rows.length === 1
    ? (rows[0] as JournalRow)
    : undefined;
}

function validLifecycle(row: JournalRow): boolean {
  return (
    Number.isSafeInteger(row.resume_count) &&
    (row.resume_count === -1 || row.resume_count >= 1) &&
    Number.isSafeInteger(row.permit_generation) &&
    row.permit_generation >= 0 &&
    [
      'pending',
      'dispatched',
      'result-retained',
      'resuming',
      'settled',
      'failed',
    ].includes(row.status) &&
    (row.settlement_outcome === null ||
      [
        'applied',
        'terminal-not-success',
        'deadline-expired',
        'advanced-without-proof',
      ].includes(row.settlement_outcome)) &&
    (row.status !== 'resuming' ||
      (isPathSafeId(row.resume_lease_owner) &&
        positiveTime(row.resume_lease_expires_at) &&
        row.result_json !== null)) &&
    (row.status === 'resuming' ||
      (row.resume_lease_owner === null &&
        row.resume_lease_expires_at === null)) &&
    (row.status !== 'settled' ||
      (row.settlement_outcome === 'applied' &&
        row.result_json !== null &&
        row.result_digest !== null &&
        positiveTime(row.executor_quiescent_at))) &&
    (row.settlement_outcome === null ||
      ((row.status === 'settled' || row.status === 'failed') &&
        positiveTime(row.settled_at)))
  );
}

function validPayloadBounds(row: JournalRow): boolean {
  return (
    typeof row.step_path === 'string' &&
    row.step_path.length <= 1_024 &&
    typeof row.request_json === 'string' &&
    new TextEncoder().encode(row.request_json).length <=
      MAX_REMOTE_STEP_REQUEST_BYTES
  );
}

function validStepPath(value: unknown): value is string[] {
  return (
    Array.isArray(value) &&
    value.length > 0 &&
    value.every((part) => typeof part === 'string' && part !== '')
  );
}

function decode(row: JournalRow): RemoteStepInvocation {
  if (
    row.target_kind !== 'agent' ||
    row.suspension_marker !== REMOTE_STEP_MARKER ||
    (row.request_digest !== null && !SHA256_HEX.test(row.request_digest)) ||
    !Number.isSafeInteger(row.write_revision) ||
    row.write_revision < 0 ||
    !positiveTime(row.write_generation) ||
    !validPayloadBounds(row) ||
    typeof row.principal_json !== 'string' ||
    !isPathSafeId(row.deployment_id) ||
    !isPathSafeId(row.workflow_id) ||
    !isPathSafeId(row.agent_id) ||
    !isPathSafeId(row.thread_id) ||
    !isPathSafeId(row.resource_id) ||
    !isPathSafeId(row.run_id) ||
    !isPathSafeId(row.start_token)
  )
    throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
  try {
    validateTablePrefix(row.table_prefix);
  } catch {
    throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
  }
  let stepPath: unknown;
  let request: unknown;
  let principal: ExecutionPrincipal;
  try {
    stepPath = JSON.parse(row.step_path);
    request = JSON.parse(row.request_json);
    principal = assertExecutionPrincipal(
      JSON.parse(row.principal_json),
      'stored remote step principal',
    );
  } catch {
    throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
  }
  if (
    !validStepPath(stepPath) ||
    !isPathSafeId(row.invocation_id) ||
    !positiveTime(row.suspended_at) ||
    !positiveTime(row.deadline_at) ||
    !validLifecycle(row)
  )
    throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
  return {
    invocationId: row.invocation_id,
    principal,
    startToken: row.start_token,
    deploymentId: row.deployment_id,
    tablePrefix: row.table_prefix,
    workflowId: row.workflow_id,
    agentId: row.agent_id,
    threadId: row.thread_id,
    resourceId: row.resource_id,
    runId: row.run_id,
    stepPath,
    suspendedAt: row.suspended_at,
    ...(row.resume_count < 0 ? {} : { resumeCount: row.resume_count }),
    request,
    deadlineAt: row.deadline_at,
    status: row.status as RemoteStepInvocation['status'],
    permitGeneration: row.permit_generation,
    ...(row.permit_epoch === null ? {} : { permitEpoch: row.permit_epoch }),
    ...(row.permit_revision === null
      ? {}
      : { permitRevision: row.permit_revision }),
    ...(row.permit_expires_at === null
      ? {}
      : { permitExpiresAt: row.permit_expires_at }),
    ...(row.permit_consumed_at === null
      ? {}
      : { permitConsumedAt: row.permit_consumed_at }),
    ...(row.resume_lease_expires_at === null
      ? {}
      : { resumeLeaseExpiresAt: row.resume_lease_expires_at }),
    ...(row.settlement_outcome === null
      ? {}
      : {
          settlementOutcome: row.settlement_outcome as
            | 'applied'
            | 'terminal-not-success'
            | 'deadline-expired'
            | 'advanced-without-proof',
        }),
  };
}

function decodeWorkflow(row: JournalRow): WorkflowRemoteStepInvocation {
  if (
    row.target_kind !== 'workflow' ||
    row.suspension_marker !== WORKFLOW_REMOTE_STEP_MARKER ||
    row.agent_id !== null ||
    row.thread_id !== null ||
    row.resource_id !== null ||
    !isPathSafeId(row.invocation_id) ||
    !isPathSafeId(row.deployment_id) ||
    !isPathSafeId(row.workflow_id) ||
    !isPathSafeId(row.run_id) ||
    !isPathSafeId(row.start_token) ||
    typeof row.request_digest !== 'string' ||
    !SHA256_HEX.test(row.request_digest) ||
    !Number.isSafeInteger(row.write_revision) ||
    row.write_revision < 0 ||
    !positiveTime(row.write_generation) ||
    !positiveTime(row.suspended_at) ||
    !positiveTime(row.deadline_at) ||
    !validLifecycle(row) ||
    !validPayloadBounds(row)
  )
    throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
  try {
    validateTablePrefix(row.table_prefix);
    const stepPath: unknown = JSON.parse(row.step_path);
    const request: unknown = JSON.parse(row.request_json);
    const principal = assertExecutionPrincipal(
      JSON.parse(row.principal_json),
      'stored remote step principal',
    );
    if (!validStepPath(stepPath)) throw new Error('invalid workflow row');
    return {
      targetKind: 'workflow',
      invocationId: row.invocation_id,
      principal,
      startToken: row.start_token,
      deploymentId: row.deployment_id,
      tablePrefix: row.table_prefix,
      workflowId: row.workflow_id,
      runId: row.run_id,
      stepPath,
      suspendedAt: row.suspended_at,
      ...(row.resume_count < 0 ? {} : { resumeCount: row.resume_count }),
      request,
      requestDigest: row.request_digest,
      deadlineAt: row.deadline_at,
      status: row.status as WorkflowRemoteStepInvocation['status'],
      permitGeneration: row.permit_generation,
      ...(row.permit_epoch === null ? {} : { permitEpoch: row.permit_epoch }),
      ...(row.permit_revision === null
        ? {}
        : { permitRevision: row.permit_revision }),
      ...(row.permit_expires_at === null
        ? {}
        : { permitExpiresAt: row.permit_expires_at }),
      ...(row.permit_consumed_at === null
        ? {}
        : { permitConsumedAt: row.permit_consumed_at }),
      ...(row.resume_lease_expires_at === null
        ? {}
        : { resumeLeaseExpiresAt: row.resume_lease_expires_at }),
      ...(row.settlement_outcome === null
        ? {}
        : {
            settlementOutcome:
              row.settlement_outcome as WorkflowRemoteStepInvocation['settlementOutcome'],
          }),
    };
  } catch {
    throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
  }
}

function decodeAny(
  row: JournalRow,
): RemoteStepInvocation | WorkflowRemoteStepInvocation {
  if (row.target_kind === 'agent') return decode(row);
  if (row.target_kind === 'workflow') return decodeWorkflow(row);
  throw new RemoteStepRefusal(503, 'remote step journal is unreadable');
}

function replaysExpirySettlement(
  row: JournalRow,
  settlingRetainedResult: boolean,
): boolean {
  if (settlingRetainedResult)
    return (
      row.target_kind === 'workflow' &&
      row.status === 'failed' &&
      row.result_json !== null &&
      row.settlement_outcome === 'terminal-not-success'
    );
  return (
    row.status === 'failed' &&
    row.result_json === null &&
    (row.settlement_outcome === 'deadline-expired' ||
      row.settlement_outcome === 'terminal-not-success')
  );
}

function assertResultCanBeRecorded(row: JournalRow): void {
  if (
    row.result_json === null &&
    (row.status === 'failed' || row.status === 'settled')
  )
    throw new RemoteStepRefusal(409, INVOCATION_SETTLED);
}

function assertWorkflowResultDeadline(row: JournalRow, now: number): void {
  if (
    row.target_kind === 'workflow' &&
    row.result_json === null &&
    row.deadline_at <= now
  )
    throw new RemoteStepRefusal(409, 'remote step deadline elapsed');
}

function decodeNotificationOperation(
  row: JournalRow,
): RemoteStepNotificationOperation | undefined {
  if (row.operation_state === null) {
    if (
      row.operation_key !== null ||
      row.operation_id !== null ||
      row.notification_id !== null ||
      row.notification_request_json !== null ||
      row.notification_projection_version !== null ||
      row.notification_projection_json !== null ||
      row.notification_request_digest !== null ||
      row.effect_admitted_at !== null ||
      row.receipt_recorded_at !== null ||
      row.resume_admitted_at !== null
    )
      throw new RemoteStepRefusal(503, 'remote step operation is unreadable');
    return undefined;
  }
  if (
    row.target_kind !== 'agent' ||
    !isPathSafeId(row.operation_key) ||
    !isPathSafeId(row.operation_id) ||
    !isPathSafeId(row.notification_id) ||
    typeof row.notification_request_json !== 'string' ||
    typeof row.notification_projection_json !== 'string' ||
    row.notification_projection_version !==
      NOTIFICATION_OPERATION_PROJECTION_VERSION ||
    typeof row.notification_request_digest !== 'string' ||
    !SHA256_HEX.test(row.notification_request_digest) ||
    ![
      'prepared',
      'effect-admitted',
      'receipt-recorded',
      'resume-admitted',
      'unresolved',
    ].includes(row.operation_state) ||
    new TextEncoder().encode(row.notification_request_json).length >
      MAX_REMOTE_STEP_REQUEST_BYTES ||
    new TextEncoder().encode(row.notification_projection_json).length >
      MAX_REMOTE_STEP_REQUEST_BYTES ||
    (row.operation_state === 'prepared' &&
      (row.effect_admitted_at !== null ||
        row.receipt_recorded_at !== null ||
        row.resume_admitted_at !== null)) ||
    (row.operation_state !== 'prepared' &&
      !positiveTime(row.effect_admitted_at)) ||
    (row.operation_state === 'effect-admitted' &&
      (row.receipt_recorded_at !== null || row.resume_admitted_at !== null)) ||
    (['receipt-recorded', 'resume-admitted'].includes(row.operation_state) &&
      !positiveTime(row.receipt_recorded_at)) ||
    (row.operation_state === 'receipt-recorded' &&
      row.resume_admitted_at !== null) ||
    (row.operation_state === 'resume-admitted' &&
      !positiveTime(row.resume_admitted_at))
  )
    throw new RemoteStepRefusal(503, 'remote step operation is unreadable');
  try {
    JSON.parse(row.notification_request_json);
    JSON.parse(row.notification_projection_json);
  } catch {
    throw new RemoteStepRefusal(503, 'remote step operation is unreadable');
  }
  return {
    invocationId: row.invocation_id,
    operationId: row.operation_id,
    operationKey: row.operation_key,
    notificationId: row.notification_id,
    requestJson: row.notification_request_json,
    projectionVersion: NOTIFICATION_OPERATION_PROJECTION_VERSION,
    projectionJson: row.notification_projection_json,
    requestDigest: row.notification_request_digest,
    state: row.operation_state as RemoteStepNotificationOperation['state'],
    ...(row.effect_admitted_at === null
      ? {}
      : { effectAdmittedAt: row.effect_admitted_at }),
    ...(row.receipt_recorded_at === null
      ? {}
      : { receiptRecordedAt: row.receipt_recorded_at }),
    ...(row.resume_admitted_at === null
      ? {}
      : { resumeAdmittedAt: row.resume_admitted_at }),
  };
}

function selectedSuspension(
  summary: RunSummary,
  allowedToolIds: ReadonlySet<string>,
): {
  stepPath: string[];
  suspendedAt: number;
  resumeCount?: number;
  requestJson: string;
} {
  if (summary.status !== 'suspended')
    throw new RemoteStepRefusal(409, 'run is not suspended');
  const payloads = record(summary.suspendPayload);
  const matches = (summary.suspended ?? []).flatMap((path) => {
    const key = path.join('.');
    const suspended = record(payloads?.[key]);
    const tool = record(suspended?.toolCallSuspended);
    return suspended?.type === 'suspension' &&
      tool?.remoteStep === REMOTE_STEP_MARKER
      ? [{ stepPath: path, key, tool, suspended }]
      : [];
  });
  if (matches.length !== 1)
    throw new RemoteStepRefusal(409, 'remote step suspension is ambiguous');
  const selected = matches[0];
  if (!selected)
    throw new RemoteStepRefusal(409, 'remote step suspension is ambiguous');
  const { stepPath, key, tool, suspended } = selected;
  const suspendedAt = summary.suspendedAt?.[key];
  const resumeCount = summary.resumeCount?.[key];
  if (
    !positiveTime(suspendedAt) ||
    typeof suspended.toolName !== 'string' ||
    !allowedToolIds.has(suspended.toolName) ||
    typeof suspended.toolCallId !== 'string' ||
    suspended.toolCallId === '' ||
    (resumeCount !== undefined &&
      (!Number.isSafeInteger(resumeCount) || resumeCount < 1)) ||
    !Object.hasOwn(tool, 'request')
  )
    throw new RemoteStepRefusal(503, 'remote step suspension is unreadable');
  const requestJson = JSON.stringify(tool.request);
  if (
    typeof requestJson !== 'string' ||
    new TextEncoder().encode(requestJson).length > MAX_REMOTE_STEP_REQUEST_BYTES
  )
    throw new RemoteStepRefusal(400, 'remote step request exceeds its limit');
  return {
    stepPath,
    suspendedAt,
    ...(resumeCount === undefined ? {} : { resumeCount }),
    requestJson,
  };
}

function selectedWorkflowSuspension(summary: RunSummary): {
  stepPath: string[];
  suspendedAt: number;
  resumeCount?: number;
  requestJson: string;
} {
  if (summary.status !== 'suspended')
    throw new RemoteStepRefusal(409, 'run is not suspended');
  const payloads = record(summary.suspendPayload);
  const matches = (summary.suspended ?? []).flatMap((path) => {
    const key = path.join('.');
    const suspended = record(payloads?.[key]);
    const remoteStep = record(suspended?.remoteStep);
    return suspended?.type === 'suspension' &&
      remoteStep?.marker === WORKFLOW_REMOTE_STEP_MARKER
      ? [{ path, key, remoteStep }]
      : [];
  });
  if (matches.length !== 1)
    throw new RemoteStepRefusal(409, 'remote step suspension is ambiguous');
  const selected = matches[0];
  if (!selected || !Object.hasOwn(selected.remoteStep, 'request'))
    throw new RemoteStepRefusal(503, 'remote step suspension is unreadable');
  const suspendedAt = summary.suspendedAt?.[selected.key];
  const resumeCount = summary.resumeCount?.[selected.key];
  const requestJson = JSON.stringify(selected.remoteStep.request);
  if (
    !positiveTime(suspendedAt) ||
    (resumeCount !== undefined &&
      (!Number.isSafeInteger(resumeCount) || resumeCount < 1)) ||
    typeof requestJson !== 'string' ||
    new TextEncoder().encode(requestJson).length > MAX_REMOTE_STEP_REQUEST_BYTES
  )
    throw new RemoteStepRefusal(503, 'remote step suspension is unreadable');
  return {
    stepPath: selected.path,
    suspendedAt,
    ...(resumeCount === undefined ? {} : { resumeCount }),
    requestJson,
  };
}

function heldWorkflowIds(
  option: boolean | { workflowIds: readonly string[] } | undefined,
): readonly string[] {
  if (option === undefined || option === false) return [];
  if (option === true) return [EVERY_WORKFLOW];
  const ids: unknown = option?.workflowIds;
  if (
    !Array.isArray(ids) ||
    ids.length === 0 ||
    !ids.every(isPathSafeId) ||
    new Set(ids).size !== ids.length
  )
    throw new Error('host-held close workflow ids are malformed');
  return [...ids];
}

export class RemoteStepJournal implements RemoteStepCloseReader {
  readonly #db: ExecutionFenceDatabase;
  readonly #fence: ExecutionFenceStore;
  readonly #runtime: Pick<
    RunnerRuntime,
    'authoritativeStatus' | 'authoritativeStartState'
  >;
  readonly #now: () => number;
  #closeNoticeTableReady = false;
  readonly #deploymentId: string;
  readonly #tablePrefix: string;
  readonly #allowedToolIds: ReadonlySet<string>;
  readonly #verifyCompletion: (input: {
    invocation: RemoteStepInvocation;
    rawPermit: string;
    resultJson: string;
    evidenceJson: string;
  }) => Promise<void>;
  readonly #verifyWorkflowCompletion?: (input: {
    invocation: WorkflowRemoteStepInvocation;
    rawPermit: string;
    resultJson: string;
    evidenceJson: string;
    /** The dispatch epoch and generation of the presented permit. */
    dispatchEpoch: number;
    permitGeneration: number;
  }) => Promise<void>;
  readonly #maxDispatchEpochs: number;
  readonly #heldWorkflowIds: readonly string[];
  #hostHeldClose: boolean;
  #controlReady = false;

  /**
   * @internal Whether consumed invocations of any workflow wait for the host.
   * Once the journal has read its schema, it is also true on a database whose
   * custody trigger another journal created.
   */
  get hostHeldClose(): boolean {
    return this.#hostHeldClose;
  }

  /** @internal Whether consumed invocations of this workflow wait for the host. */
  async holdsClose(workflowId: string): Promise<boolean> {
    await this.#ensureControl();
    if (
      this.#heldWorkflowIds.some(
        (id) => id === EVERY_WORKFLOW || id === workflowId,
      )
    )
      return true;
    // Without the journal table there is no scope table to read either.
    if (!this.#controlReady || !this.#hostHeldClose) return false;
    const { results } = await this.#db
      .prepare(`SELECT 1 FROM ${REMOTE_STEP_HELD_WORKFLOW_TABLE}
        WHERE workflow_id IN ('${EVERY_WORKFLOW}', ?) LIMIT 1`)
      .bind(workflowId)
      .all();
    return results.length > 0;
  }

  get deploymentId(): string {
    return this.#deploymentId;
  }

  get tablePrefix(): string {
    return this.#tablePrefix;
  }

  notificationStorage(
    operationReceiptLimit = DEFAULT_NOTIFICATION_OPERATION_RECEIPT_LIMIT,
  ): D1NotificationsStorage {
    const db = this.#db as ExecutionFenceDatabase & SignalDatabase;
    if (typeof db.batch !== 'function')
      throw new Error('notification operation requires database.batch()');
    return new D1NotificationsStorage(
      db,
      this.#tablePrefix,
      operationReceiptLimit,
    );
  }

  constructor(input: {
    db: ExecutionFenceDatabase;
    fence: ExecutionFenceStore;
    runtime: Pick<
      RunnerRuntime,
      'authoritativeStatus' | 'authoritativeStartState'
    >;
    deploymentId: string;
    tablePrefix: string;
    allowedToolIds: readonly string[];
    verifyCompletion: (input: {
      invocation: RemoteStepInvocation;
      rawPermit: string;
      resultJson: string;
      evidenceJson: string;
    }) => Promise<void>;
    verifyWorkflowCompletion?: (input: {
      invocation: WorkflowRemoteStepInvocation;
      rawPermit: string;
      resultJson: string;
      evidenceJson: string;
      dispatchEpoch: number;
      permitGeneration: number;
    }) => Promise<void>;
    /** Dispatches one workflow invocation may have. Default 1. */
    maxDispatchEpochs?: 1 | 2 | 3;
    /**
     * Leaves a consumed workflow invocation without a result for the host to
     * settle, for every workflow or for the listed ones. The database keeps the
     * union of the scopes its journals were built with. Default false. Requires
     * `verifyWorkflowCompletion`.
     */
    hostHeldClose?: boolean | { workflowIds: readonly string[] };
    now?: () => number;
  }) {
    if (!input.fence.usesDatabase(input.db))
      throw new Error('remote step fence uses another database');
    if (!isPathSafeId(input.deploymentId))
      throw new Error('remote step deployment id is malformed');
    validateTablePrefix(input.tablePrefix);
    if (
      !Array.isArray(input.allowedToolIds) ||
      input.allowedToolIds.length === 0 ||
      input.allowedToolIds.some((id) => !isPathSafeId(id)) ||
      new Set(input.allowedToolIds).size !== input.allowedToolIds.length
    )
      throw new Error('remote step tool ids are malformed');
    if (typeof input.verifyCompletion !== 'function')
      throw new Error('remote step completion verifier is required');
    const maxDispatchEpochs = input.maxDispatchEpochs ?? 1;
    if (
      !positiveTime(maxDispatchEpochs) ||
      maxDispatchEpochs > MAX_REMOTE_STEP_DISPATCH_EPOCHS
    )
      throw new Error('remote step dispatch epoch limit is malformed');
    if (input.hostHeldClose && !input.verifyWorkflowCompletion)
      throw new Error('host-held close requires verifyWorkflowCompletion');
    this.#db = input.db;
    this.#fence = input.fence;
    this.#runtime = input.runtime;
    this.#deploymentId = input.deploymentId;
    this.#tablePrefix = input.tablePrefix;
    this.#allowedToolIds = new Set(input.allowedToolIds);
    this.#verifyCompletion = input.verifyCompletion;
    this.#verifyWorkflowCompletion = input.verifyWorkflowCompletion;
    this.#maxDispatchEpochs = maxDispatchEpochs;
    this.#heldWorkflowIds = heldWorkflowIds(input.hostHeldClose);
    this.#hostHeldClose = this.#heldWorkflowIds.length > 0;
    this.#now = input.now ?? Date.now;
  }

  async initialize(): Promise<void> {
    await this.#db.prepare(remoteStepTableSql(REMOTE_STEP_TABLE)).run();
    await this.#db
      .prepare(`CREATE TABLE IF NOT EXISTS ${REMOTE_STEP_SCHEMA_TABLE} (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        version INTEGER NOT NULL
      )`)
      .run();
    await this.#db
      .prepare(
        REMOTE_STEP_NOTIFICATION_CURSOR_SQL.replace(
          'CREATE TABLE ',
          'CREATE TABLE IF NOT EXISTS ',
        ),
      )
      .run();
    const readSchema = async () => {
      const schema = await this.#db
        .prepare(`PRAGMA table_xinfo(${REMOTE_STEP_TABLE})`)
        .all();
      const columns = record(schema)?.results;
      if (!Array.isArray(columns))
        throw new RemoteStepRefusal(503, 'remote step schema is unreadable');
      const samePrefix = (
        expected: readonly string[],
        v4 = false,
        v5 = false,
      ) =>
        columns.length === expected.length &&
        columns.every((value, index) => {
          const column = record(value);
          const name = column?.name;
          return (
            name === expected[index] &&
            column?.type ===
              (REMOTE_STEP_INTEGER_COLUMNS.has(name as string)
                ? 'INTEGER'
                : 'TEXT') &&
            column?.notnull ===
              ((index > 0 &&
                index <= 16 &&
                !(v4 && index >= 6 && index <= 8)) ||
              ((v4 || v5) &&
                ['target_kind', 'suspension_marker', 'write_revision'].includes(
                  name as string,
                )) ||
              (v5 && name === 'write_generation')
                ? 1
                : 0) &&
            column?.pk === (index === 0 ? 1 : 0) &&
            column?.hidden === 0 &&
            column?.dflt_value ===
              (name === 'permit_generation' || name === 'write_revision'
                ? '0'
                : null)
          );
        });
      const indexes = record(
        await this.#db.prepare(`PRAGMA index_list(${REMOTE_STEP_TABLE})`).all(),
      )?.results;
      if (!Array.isArray(indexes))
        throw new RemoteStepRefusal(503, 'remote step schema is unreadable');
      const suspensionKey = [
        'deployment_id',
        'table_prefix',
        'workflow_id',
        'agent_id',
        'thread_id',
        'resource_id',
        'run_id',
        'step_path',
        'suspended_at',
        'resume_count',
      ];
      let uniqueSuspension = false;
      for (const value of indexes) {
        const indexRow = record(value);
        const name = indexRow?.name;
        if (
          indexRow?.unique !== 1 ||
          indexRow?.origin !== 'u' ||
          indexRow?.partial !== 0 ||
          typeof name !== 'string' ||
          !/^sqlite_autoindex_flowsafe_remote_step_invocations_[1-9][0-9]*$/.test(
            name,
          )
        )
          continue;
        const details = record(
          await this.#db.prepare(`PRAGMA index_info('${name}')`).all(),
        )?.results;
        if (
          Array.isArray(details) &&
          details.length === suspensionKey.length &&
          details.every(
            (part, index) =>
              record(part)?.seqno === index &&
              record(part)?.name === suspensionKey[index],
          )
        )
          uniqueSuspension = true;
      }
      const recoveryIndex = indexes.find(
        (value) => record(value)?.name === REMOTE_STEP_RECOVERY_INDEX,
      );
      const recoveryDefinition = record(
        await this.#db
          .prepare('SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?')
          .bind('index', REMOTE_STEP_RECOVERY_INDEX)
          .all(),
      )?.results;
      const validRecoveryIndex =
        record(recoveryIndex)?.unique === 0 &&
        record(recoveryIndex)?.origin === 'c' &&
        record(recoveryIndex)?.partial === 1 &&
        Array.isArray(recoveryDefinition) &&
        recoveryDefinition.length === 1 &&
        record(recoveryDefinition[0])?.sql === REMOTE_STEP_RECOVERY_INDEX_SQL;
      const validV4Index = async (name: string, sql: string) => {
        const entry = indexes.find((value) => record(value)?.name === name);
        const definition = record(
          await this.#db
            .prepare(
              'SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?',
            )
            .bind('index', name)
            .all(),
        )?.results;
        return (
          record(entry)?.unique === 1 &&
          record(entry)?.origin === 'c' &&
          record(entry)?.partial === 1 &&
          Array.isArray(definition) &&
          definition.length === 1 &&
          record(definition[0])?.sql === sql
        );
      };
      const validV4Table = async () => {
        const tableDefinition = record(
          await this.#db
            .prepare(
              'SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?',
            )
            .bind('table', REMOTE_STEP_TABLE)
            .all(),
        )?.results;
        const tableSql =
          Array.isArray(tableDefinition) && tableDefinition.length === 1
            ? record(tableDefinition[0])?.sql
            : undefined;
        return (
          typeof tableSql === 'string' &&
          tableSql.includes(
            "target_kind TEXT NOT NULL CHECK (target_kind IN ('agent', 'workflow'))",
          ) &&
          tableSql.includes(
            "CHECK ((target_kind = 'agent' AND agent_id IS NOT NULL",
          ) &&
          tableSql.includes("(target_kind = 'workflow' AND agent_id IS NULL") &&
          tableSql.includes('write_revision INTEGER NOT NULL DEFAULT 0')
        );
      };
      const validV4 = async () => {
        const trigger = record(
          await this.#db
            .prepare(
              'SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?',
            )
            .bind('trigger', REMOTE_STEP_WRITE_TRIGGER)
            .all(),
        )?.results;
        return (
          (await validV4Table()) &&
          validRecoveryIndex &&
          (await validV4Index(
            REMOTE_STEP_AGENT_INDEX,
            REMOTE_STEP_AGENT_INDEX_SQL,
          )) &&
          (await validV4Index(
            REMOTE_STEP_WORKFLOW_INDEX,
            REMOTE_STEP_WORKFLOW_INDEX_SQL,
          )) &&
          Array.isArray(trigger) &&
          trigger.length === 1 &&
          record(trigger[0])?.sql === REMOTE_STEP_WRITE_TRIGGER_SQL
        );
      };
      const validV5 = async () => {
        const tableDefinition = record(
          await this.#db
            .prepare(
              'SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?',
            )
            .bind('table', REMOTE_STEP_TABLE)
            .all(),
        )?.results;
        const tableSql = Array.isArray(tableDefinition)
          ? record(tableDefinition[0])?.sql
          : undefined;
        const operationIndex = indexes.find(
          (value) => record(value)?.name === REMOTE_STEP_OPERATION_INDEX,
        );
        const operationDefinition = record(
          await this.#db
            .prepare(
              'SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?',
            )
            .bind('index', REMOTE_STEP_OPERATION_INDEX)
            .all(),
        )?.results;
        const trigger = record(
          await this.#db
            .prepare(
              'SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?',
            )
            .bind('trigger', REMOTE_STEP_WRITE_TRIGGER)
            .all(),
        )?.results;
        return (
          typeof tableSql === 'string' &&
          tableSql.includes(
            'write_generation INTEGER NOT NULL CHECK (write_generation > 0)',
          ) &&
          tableSql.includes('operation_key TEXT UNIQUE') &&
          tableSql.includes(
            "CHECK ((target_kind = 'agent' AND agent_id IS NOT NULL",
          ) &&
          tableSql.includes("(target_kind = 'workflow' AND agent_id IS NULL") &&
          tableSql.includes(
            "operation_state TEXT CHECK (operation_state IN ('prepared', 'effect-admitted', 'receipt-recorded', 'resume-admitted', 'unresolved'))",
          ) &&
          tableSql.includes(
            'CHECK ((operation_state IS NULL AND operation_key IS NULL',
          ) &&
          tableSql.includes(
            "(target_kind = 'agent' AND operation_key IS NOT NULL",
          ) &&
          validRecoveryIndex &&
          (await validV4Index(
            REMOTE_STEP_AGENT_INDEX,
            REMOTE_STEP_AGENT_INDEX_SQL,
          )) &&
          (await validV4Index(
            REMOTE_STEP_WORKFLOW_INDEX,
            REMOTE_STEP_WORKFLOW_INDEX_SQL,
          )) &&
          record(operationIndex)?.unique === 0 &&
          record(operationIndex)?.origin === 'c' &&
          record(operationIndex)?.partial === 1 &&
          Array.isArray(operationDefinition) &&
          operationDefinition.length === 1 &&
          record(operationDefinition[0])?.sql ===
            REMOTE_STEP_OPERATION_INDEX_SQL &&
          Array.isArray(trigger) &&
          trigger.length === 1 &&
          record(trigger[0])?.sql === REMOTE_STEP_V5_WRITE_TRIGGER_SQL
        );
      };
      const versions = await this.#db
        .prepare(`SELECT id, version FROM ${REMOTE_STEP_SCHEMA_TABLE} LIMIT 2`)
        .all();
      const rows = record(versions)?.results;
      if (!Array.isArray(rows) || rows.length > 1)
        throw new RemoteStepRefusal(503, 'remote step schema is unreadable');
      if (rows.length === 1) {
        if (record(rows[0])?.id === 1 && record(rows[0])?.version === 5) {
          if (
            !samePrefix(REMOTE_STEP_V5_COLUMNS, true, true) ||
            !(await validV5())
          )
            throw new RemoteStepRefusal(
              503,
              'remote step schema is unreadable',
            );
          return 'current-v5';
        }
        if (record(rows[0])?.id === 1 && record(rows[0])?.version === 4) {
          if (!samePrefix(REMOTE_STEP_COLUMNS, true) || !(await validV4()))
            throw new RemoteStepRefusal(
              503,
              'remote step schema is unreadable',
            );
          return 'current-v4';
        }
        if (
          record(rows[0])?.id !== 1 ||
          (record(rows[0])?.version !== 3 && record(rows[0])?.version !== 2) ||
          !uniqueSuspension ||
          !samePrefix(
            record(rows[0])?.version === 3
              ? REMOTE_STEP_COLUMNS.slice(0, -4)
              : REMOTE_STEP_COLUMNS.slice(0, -8),
          ) ||
          (record(rows[0])?.version === 3 && !validRecoveryIndex)
        )
          throw new RemoteStepRefusal(503, 'remote step schema is unreadable');
        return record(rows[0])?.version === 3 ? 'prior-v3' : 'prior-v2';
      }
      if (uniqueSuspension && samePrefix(REMOTE_STEP_COLUMNS.slice(0, -12)))
        return 'prior-v1';
      if (uniqueSuspension && samePrefix(REMOTE_STEP_COLUMNS.slice(0, -8)))
        return 'unversioned-v2';
      if (uniqueSuspension && samePrefix(REMOTE_STEP_COLUMNS.slice(0, -4)))
        return 'unversioned-v3';
      if (samePrefix(REMOTE_STEP_COLUMNS, true) && (await validV4Table()))
        return 'unversioned-v4';
      if (samePrefix(REMOTE_STEP_V5_COLUMNS, true, true)) {
        const definition = record(
          await this.#db
            .prepare(
              'SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?',
            )
            .bind('table', REMOTE_STEP_TABLE)
            .all(),
        )?.results;
        const sql = Array.isArray(definition)
          ? record(definition[0])?.sql
          : undefined;
        if (
          typeof sql === 'string' &&
          sql.includes(
            'write_generation INTEGER NOT NULL CHECK (write_generation > 0)',
          ) &&
          sql.includes('operation_key TEXT UNIQUE') &&
          sql.includes(
            "operation_state TEXT CHECK (operation_state IN ('prepared', 'effect-admitted', 'receipt-recorded', 'resume-admitted', 'unresolved'))",
          ) &&
          sql.includes(
            'CHECK ((operation_state IS NULL AND operation_key IS NULL',
          ) &&
          sql.includes(
            "(target_kind = 'agent' AND operation_key IS NOT NULL",
          ) &&
          sql.includes(
            "CHECK ((target_kind = 'agent' AND agent_id IS NOT NULL",
          ) &&
          sql.includes("(target_kind = 'workflow' AND agent_id IS NULL")
        )
          return 'unversioned-v5';
      }
      throw new RemoteStepRefusal(503, 'remote step schema is unreadable');
    };
    const stage = await readSchema();
    if (stage === 'current-v5') return this.#initializeControl();
    if (
      stage === 'prior-v1' ||
      stage === 'prior-v2' ||
      stage === 'unversioned-v2'
    ) {
      const transactional = this.#db as ExecutionFenceDatabase & {
        batch?: (
          statements: ReturnType<ExecutionFenceDatabase['prepare']>[],
        ) => Promise<unknown>;
      };
      if (typeof transactional.batch !== 'function')
        throw new RemoteStepRefusal(
          503,
          'remote step schema upgrade is unavailable',
        );
      try {
        await transactional.batch([
          ...(stage === 'prior-v1' ? REMOTE_STEP_RESULT_COLUMNS : []).map(
            (column) =>
              this.#db.prepare(
                `ALTER TABLE ${REMOTE_STEP_TABLE} ADD COLUMN ${column} ${column === 'executor_quiescent_at' ? 'INTEGER' : 'TEXT'}`,
              ),
          ),
          ...REMOTE_STEP_SETTLEMENT_COLUMNS.map((column) =>
            this.#db.prepare(
              `ALTER TABLE ${REMOTE_STEP_TABLE} ADD COLUMN ${column} ${REMOTE_STEP_INTEGER_COLUMNS.has(column) ? 'INTEGER' : 'TEXT'}`,
            ),
          ),
          this.#db.prepare(REMOTE_STEP_RECOVERY_INDEX_SQL),
          this.#db.prepare(
            stage === 'prior-v2'
              ? `UPDATE ${REMOTE_STEP_SCHEMA_TABLE} SET version = 3 WHERE id = 1 AND version = 2`
              : `INSERT INTO ${REMOTE_STEP_SCHEMA_TABLE} (id, version) VALUES (1, 3)`,
          ),
        ]);
      } catch (error) {
        const current = await readSchema();
        if (
          current !== 'prior-v3' &&
          current !== 'current-v4' &&
          current !== 'current-v5'
        )
          throw error;
      }
      return this.initialize();
    }
    const transactional = this.#db as ExecutionFenceDatabase & {
      batch?: (
        statements: ReturnType<ExecutionFenceDatabase['prepare']>[],
      ) => Promise<unknown>;
    };
    if (typeof transactional.batch !== 'function')
      throw new RemoteStepRefusal(
        503,
        'remote step schema upgrade is unavailable',
      );
    if (stage === 'unversioned-v3') {
      try {
        await transactional.batch([
          this.#db.prepare(REMOTE_STEP_RECOVERY_INDEX_SQL),
          this.#db.prepare(
            `INSERT INTO ${REMOTE_STEP_SCHEMA_TABLE} (id, version) VALUES (1, 3)`,
          ),
        ]);
      } catch (error) {
        if ((await readSchema()) !== 'prior-v3') throw error;
      }
      return this.initialize();
    }
    if (stage === 'prior-v3') {
      const replacement = `${REMOTE_STEP_TABLE}_v4`;
      try {
        await transactional.batch([
          this.#db.prepare(remoteStepTableSql(replacement, 4)),
          this.#db.prepare(`INSERT INTO ${replacement} (${REMOTE_STEP_COLUMNS.join(', ')})
            SELECT ${REMOTE_STEP_COLUMNS.slice(0, -4).join(', ')}, 'agent', '${REMOTE_STEP_MARKER}', NULL, 0 FROM ${REMOTE_STEP_TABLE}`),
          this.#db.prepare(`DROP TABLE ${REMOTE_STEP_TABLE}`),
          this.#db.prepare(
            `ALTER TABLE ${replacement} RENAME TO ${REMOTE_STEP_TABLE}`,
          ),
          this.#db.prepare(REMOTE_STEP_RECOVERY_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_AGENT_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_WORKFLOW_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_WRITE_TRIGGER_SQL),
          this.#db.prepare(
            `UPDATE ${REMOTE_STEP_SCHEMA_TABLE} SET version = 4 WHERE id = 1 AND version = 3`,
          ),
        ]);
      } catch (error) {
        if (!['current-v4', 'current-v5'].includes(await readSchema()))
          throw error;
      }
      return this.initialize();
    }
    if (stage === 'unversioned-v4') {
      try {
        await transactional.batch([
          this.#db.prepare(REMOTE_STEP_RECOVERY_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_AGENT_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_WORKFLOW_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_WRITE_TRIGGER_SQL),
          this.#db.prepare(
            `INSERT INTO ${REMOTE_STEP_SCHEMA_TABLE} (id, version) VALUES (1, 4)`,
          ),
        ]);
      } catch (error) {
        if (!['current-v4', 'current-v5'].includes(await readSchema()))
          throw error;
      }
      return this.initialize();
    }
    if (stage === 'current-v4') {
      const replacement = `${REMOTE_STEP_TABLE}_v5`;
      try {
        await transactional.batch([
          this.#db.prepare(remoteStepTableSql(replacement)),
          this.#db.prepare(`INSERT INTO ${replacement} (${REMOTE_STEP_V5_COLUMNS.join(', ')})
            SELECT ${REMOTE_STEP_COLUMNS.join(', ')}, 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
            FROM ${REMOTE_STEP_TABLE}`),
          this.#db.prepare(`DROP TABLE ${REMOTE_STEP_TABLE}`),
          this.#db.prepare(
            `ALTER TABLE ${replacement} RENAME TO ${REMOTE_STEP_TABLE}`,
          ),
          this.#db.prepare(REMOTE_STEP_RECOVERY_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_AGENT_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_WORKFLOW_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_OPERATION_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_V5_WRITE_TRIGGER_SQL),
          this.#db.prepare(
            `UPDATE ${REMOTE_STEP_SCHEMA_TABLE} SET version = 5 WHERE id = 1 AND version = 4`,
          ),
        ]);
      } catch (error) {
        if ((await readSchema()) !== 'current-v5') throw error;
      }
      return this.#initializeControl();
    }
    if (stage === 'unversioned-v5') {
      try {
        await transactional.batch([
          this.#db.prepare(REMOTE_STEP_RECOVERY_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_AGENT_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_WORKFLOW_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_OPERATION_INDEX_SQL),
          this.#db.prepare(REMOTE_STEP_V5_WRITE_TRIGGER_SQL),
          this.#db.prepare(
            `INSERT INTO ${REMOTE_STEP_SCHEMA_TABLE} (id, version) VALUES (1, 5)`,
          ),
        ]);
      } catch (error) {
        if ((await readSchema()) !== 'current-v5') throw error;
      }
      return this.#initializeControl();
    }
    throw new RemoteStepRefusal(503, 'remote step schema is unreadable');
  }

  /**
   * Hosts may run `initialize` only when they provision, so an upgraded journal
   * creates its side tables on first use.
   */
  async #ensureControl(): Promise<void> {
    if (!this.#controlReady) await this.#initializeControl();
  }

  async #initializeControl(): Promise<void> {
    const objects = [
      ['TABLE', REMOTE_STEP_EPOCH_TABLE, REMOTE_STEP_EPOCH_TABLE_SQL],
      ['TABLE', REMOTE_STEP_HOLD_TABLE, REMOTE_STEP_HOLD_TABLE_SQL],
      [
        'TABLE',
        REMOTE_STEP_HELD_WORKFLOW_TABLE,
        REMOTE_STEP_HELD_WORKFLOW_TABLE_SQL,
      ],
      ['TRIGGER', REMOTE_STEP_HELD_TRIGGER, REMOTE_STEP_HELD_TRIGGER_SQL],
      ['TRIGGER', REMOTE_STEP_CUSTODY_TRIGGER, REMOTE_STEP_CUSTODY_TRIGGER_SQL],
    ] as const;
    const readStored = async () => {
      const { results } = await this.#db
        .prepare(
          'SELECT name, sql FROM sqlite_schema WHERE name IN (?, ?, ?, ?, ?, ?)',
        )
        .bind(REMOTE_STEP_TABLE, ...objects.map(([, name]) => name))
        .all<{ name: string; sql: string | null }>();
      return new Map(results.map(({ name, sql }) => [name, sql]));
    };
    let stored = await readStored();
    // The triggers need the journal table. Without it, the statement that
    // follows reports the missing table.
    if (!stored.has(REMOTE_STEP_TABLE)) return;
    const holdsAny = this.#heldWorkflowIds.length > 0;
    const missing = objects.filter(
      ([, name]) =>
        !stored.has(name) &&
        (holdsAny ||
          (name !== REMOTE_STEP_HELD_WORKFLOW_TABLE &&
            name !== REMOTE_STEP_CUSTODY_TRIGGER)),
    );
    const createMissing = async (created: 'TABLE' | 'TRIGGER') => {
      for (const [type, , sql] of missing)
        if (type === created)
          await this.#db
            .prepare(
              sql.replace(`CREATE ${type} `, `CREATE ${type} IF NOT EXISTS `),
            )
            .run();
    };
    await createMissing('TABLE');
    // The scope precedes the trigger, because a journal that finds the trigger
    // applies whatever scope is stored.
    if (holdsAny)
      await this.#db
        .prepare(`INSERT OR IGNORE INTO ${REMOTE_STEP_HELD_WORKFLOW_TABLE} (workflow_id)
          SELECT value FROM json_each(?)`)
        .bind(JSON.stringify(this.#heldWorkflowIds))
        .run();
    await createMissing('TRIGGER');
    if (missing.length > 0) stored = await readStored();
    const heldClose = stored.has(REMOTE_STEP_CUSTODY_TRIGGER);
    for (const [, name, sql] of objects) {
      if (
        !holdsAny &&
        !heldClose &&
        (name === REMOTE_STEP_HELD_WORKFLOW_TABLE ||
          name === REMOTE_STEP_CUSTODY_TRIGGER)
      )
        continue;
      if (stored.get(name) !== sql)
        throw new RemoteStepRefusal(503, 'remote step schema is unreadable');
    }
    this.#hostHeldClose = heldClose;
    this.#controlReady = true;
  }

  async #snapshot(
    address: RemoteStepAddress | WorkflowRemoteStepAddress,
  ): Promise<string> {
    const result = await this.#db
      .prepare(
        `SELECT snapshot FROM "${address.tablePrefix}mastra_workflow_snapshot"
         WHERE workflow_name = ? AND run_id = ? LIMIT 2`,
      )
      .bind(address.workflowId, address.runId)
      .all();
    const rows = record(result)?.results;
    if (
      !Array.isArray(rows) ||
      rows.length !== 1 ||
      typeof record(rows[0])?.snapshot !== 'string'
    )
      throw new RemoteStepRefusal(503, 'remote step snapshot is unreadable');
    return record(rows[0])?.snapshot as string;
  }

  async #current(address: RemoteStepAddress | WorkflowRemoteStepAddress) {
    const summary = await this.#runtime.authoritativeStatus(
      address.workflowId,
      address.runId,
    );
    if (!summary) throw new RemoteStepRefusal(404, 'run not found');
    return 'targetKind' in address
      ? selectedWorkflowSuspension(summary)
      : selectedSuspension(summary, this.#allowedToolIds);
  }

  async #stableSnapshot(
    address: RemoteStepAddress | WorkflowRemoteStepAddress,
  ) {
    const before = await this.#current(address);
    const snapshot = await this.#snapshot(address);
    const state = await this.#execution(address);
    const lifecycle = lifecycleFromRequestContext(
      state.snapshot.requestContext,
    );
    if (lifecycle?.transitionIntent || lifecycle?.terminal)
      throw new RemoteStepRefusal(409, 'remote step run is ending');
    const after = await this.#current(address);
    if (
      before.suspendedAt !== after.suspendedAt ||
      before.resumeCount !== after.resumeCount ||
      JSON.stringify(before.stepPath) !== JSON.stringify(after.stepPath) ||
      before.requestJson !== after.requestJson
    )
      throw new RemoteStepRefusal(409, 'remote step suspension changed');
    return { suspension: after, snapshot, state };
  }

  async register(
    address: RemoteStepAddress,
    hostDeadlineAt: number,
    originalPrincipal: ExecutionPrincipal,
  ): Promise<RemoteStepInvocation> {
    if (
      address.deploymentId !== this.#deploymentId ||
      address.tablePrefix !== this.#tablePrefix ||
      !isPathSafeId(address.workflowId) ||
      !isPathSafeId(address.agentId) ||
      !isPathSafeId(address.threadId) ||
      !isPathSafeId(address.resourceId) ||
      !isPathSafeId(address.runId) ||
      !positiveTime(hostDeadlineAt)
    )
      throw new RemoteStepRefusal(400, 'remote step address is malformed');
    validateTablePrefix(address.tablePrefix);
    let principal: ExecutionPrincipal;
    try {
      principal = assertExecutionPrincipal(
        originalPrincipal,
        'remote step principal',
      );
    } catch {
      throw new RemoteStepRefusal(400, 'remote step principal is malformed');
    }
    const execution = await this.#execution(address, principal);
    const { suspension, snapshot } = await this.#stableSnapshot(address);
    const summary = await this.#runtime.authoritativeStatus(
      address.workflowId,
      address.runId,
    );
    const deadlineAt = Math.min(
      hostDeadlineAt,
      summary?.deadlineAt ?? hostDeadlineAt,
    );
    if (deadlineAt <= this.#now())
      throw new RemoteStepRefusal(409, 'remote step deadline elapsed');
    const invocationId = crypto.randomUUID();
    const stepPath = JSON.stringify(suspension.stepPath);
    await this.#db
      .prepare(`INSERT INTO ${REMOTE_STEP_TABLE} (
        invocation_id, principal_json, start_token, deployment_id, table_prefix, workflow_id, agent_id,
        thread_id, resource_id, run_id, step_path, suspended_at, resume_count,
        request_json, deadline_at, status, target_kind, suspension_marker, write_generation)
        SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 'agent', '${REMOTE_STEP_MARKER}', 1
        WHERE EXISTS (SELECT 1 FROM "${address.tablePrefix}mastra_workflow_snapshot"
          WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
            AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
        ON CONFLICT DO NOTHING`)
      .bind(
        invocationId,
        JSON.stringify(principal),
        execution.execution.startToken,
        address.deploymentId,
        address.tablePrefix,
        address.workflowId,
        address.agentId,
        address.threadId,
        address.resourceId,
        address.runId,
        stepPath,
        suspension.suspendedAt,
        suspension.resumeCount ?? -1,
        suspension.requestJson,
        deadlineAt,
        address.workflowId,
        address.runId,
        snapshot,
      )
      .run();
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET deadline_at = MIN(deadline_at, ?), write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE deployment_id = ? AND table_prefix = ? AND workflow_id = ?
          AND agent_id = ? AND thread_id = ? AND resource_id = ? AND run_id = ?
          AND step_path = ? AND suspended_at = ? AND resume_count = ?
          AND request_json = ? AND principal_json = ? AND start_token = ?
          AND EXISTS (SELECT 1 FROM "${address.tablePrefix}mastra_workflow_snapshot"
            WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
              AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
        RETURNING *`)
      .bind(
        deadlineAt,
        address.deploymentId,
        address.tablePrefix,
        address.workflowId,
        address.agentId,
        address.threadId,
        address.resourceId,
        address.runId,
        stepPath,
        suspension.suspendedAt,
        suspension.resumeCount ?? -1,
        suspension.requestJson,
        JSON.stringify(principal),
        execution.execution.startToken,
        address.workflowId,
        address.runId,
        snapshot,
      )
      .all();
    const row = rowResult(result);
    if (!row || row.request_json !== suspension.requestJson)
      throw new RemoteStepRefusal(
        409,
        'remote step registration did not settle',
      );
    return decode(row);
  }

  async registerWorkflow(
    address: WorkflowRemoteStepAddress,
    hostDeadlineAt: number,
    originalPrincipal: ExecutionPrincipal,
  ): Promise<WorkflowRemoteStepInvocation> {
    if (
      address.targetKind !== 'workflow' ||
      address.deploymentId !== this.#deploymentId ||
      address.tablePrefix !== this.#tablePrefix ||
      !isPathSafeId(address.workflowId) ||
      !isPathSafeId(address.runId) ||
      !positiveTime(hostDeadlineAt)
    )
      throw new RemoteStepRefusal(400, 'remote step address is malformed');
    validateTablePrefix(address.tablePrefix);
    let principal: ExecutionPrincipal;
    try {
      principal = assertExecutionPrincipal(
        originalPrincipal,
        'remote step principal',
      );
    } catch {
      throw new RemoteStepRefusal(400, 'remote step principal is malformed');
    }
    const execution = await this.#execution(address, principal);
    const { suspension, snapshot } = await this.#stableSnapshot(address);
    const summary = await this.#runtime.authoritativeStatus(
      address.workflowId,
      address.runId,
    );
    const deadlineAt = Math.min(
      hostDeadlineAt,
      summary?.deadlineAt ?? hostDeadlineAt,
    );
    if (deadlineAt <= this.#now())
      throw new RemoteStepRefusal(409, 'remote step deadline elapsed');
    const requestDigest = await sha256Hex(suspension.requestJson);
    const stepPath = JSON.stringify(suspension.stepPath);
    const invocationId = crypto.randomUUID();
    await this.#ensureControl();
    await this.#db
      .prepare(`INSERT INTO ${REMOTE_STEP_TABLE} (
        invocation_id, principal_json, start_token, deployment_id, table_prefix,
        workflow_id, run_id, step_path, suspended_at, resume_count, request_json,
        deadline_at, status, target_kind, suspension_marker, request_digest, write_generation)
        SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 'workflow',
          '${WORKFLOW_REMOTE_STEP_MARKER}', ?, 1
        WHERE EXISTS (SELECT 1 FROM "${address.tablePrefix}mastra_workflow_snapshot"
          WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
            AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
        ON CONFLICT DO NOTHING`)
      .bind(
        invocationId,
        JSON.stringify(principal),
        execution.execution.startToken,
        address.deploymentId,
        address.tablePrefix,
        address.workflowId,
        address.runId,
        stepPath,
        suspension.suspendedAt,
        suspension.resumeCount ?? -1,
        suspension.requestJson,
        deadlineAt,
        requestDigest,
        address.workflowId,
        address.runId,
        snapshot,
      )
      .run();
    const identitySql = `target_kind = 'workflow' AND deployment_id = ?
            AND table_prefix = ? AND workflow_id = ? AND run_id = ?
            AND step_path = ? AND suspended_at = ? AND resume_count = ?
            AND request_json = ? AND request_digest = ?
            AND principal_json = ? AND start_token = ?`;
    const identity = [
      address.deploymentId,
      address.tablePrefix,
      address.workflowId,
      address.runId,
      stepPath,
      suspension.suspendedAt,
      suspension.resumeCount ?? -1,
      suspension.requestJson,
      requestDigest,
      JSON.stringify(principal),
      execution.execution.startToken,
    ];
    let row = rowResult(
      await this.#db
        .prepare(`UPDATE ${REMOTE_STEP_TABLE}
          SET deadline_at = MIN(deadline_at, ?), write_revision = write_revision + 1, write_generation = write_generation + 1
          WHERE ${identitySql} AND NOT ${heldSql(REMOTE_STEP_TABLE)}
            AND EXISTS (SELECT 1 FROM "${address.tablePrefix}mastra_workflow_snapshot"
              WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
                AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
          RETURNING *`)
        .bind(
          deadlineAt,
          ...identity,
          address.workflowId,
          address.runId,
          snapshot,
        )
        .all(),
    );
    row ??= rowResult(
      await this.#db
        .prepare(`SELECT * FROM ${REMOTE_STEP_TABLE}
          WHERE ${identitySql} AND ${heldSql(REMOTE_STEP_TABLE)}`)
        .bind(...identity)
        .all(),
    );
    if (!row)
      throw new RemoteStepRefusal(
        409,
        'remote step registration did not settle',
      );
    return decodeWorkflow(row);
  }

  async get(invocationId: string): Promise<RemoteStepInvocation | undefined> {
    const row = await this.#getRow(invocationId);
    return row?.target_kind === 'agent' ? decode(row) : undefined;
  }

  async getWorkflow(
    invocationId: string,
  ): Promise<WorkflowRemoteStepInvocation | undefined> {
    const row = await this.#getRow(invocationId);
    return row?.target_kind === 'workflow' ? decodeWorkflow(row) : undefined;
  }

  async #getRow(invocationId: string): Promise<JournalRow | undefined> {
    if (!isPathSafeId(invocationId))
      throw new RemoteStepRefusal(400, 'invocation id is malformed');
    const row = rowResult(
      await this.#db
        .prepare(`SELECT * FROM ${REMOTE_STEP_TABLE} WHERE invocation_id = ?`)
        .bind(invocationId)
        .all(),
    );
    return row;
  }

  async #getAny(
    invocationId: string,
  ): Promise<RemoteStepInvocation | WorkflowRemoteStepInvocation | undefined> {
    const row = await this.#getRow(invocationId);
    return row ? decodeAny(row) : undefined;
  }

  async readDispatchRequestJson(invocationId: string): Promise<string> {
    return this.#readDispatchRequestJson(invocationId, 'agent');
  }

  async readWorkflowDispatchRequestJson(invocationId: string): Promise<string> {
    return this.#readDispatchRequestJson(invocationId, 'workflow');
  }

  async #readDispatchRequestJson(
    invocationId: string,
    targetKind: 'agent' | 'workflow',
  ): Promise<string> {
    if (!isPathSafeId(invocationId))
      throw new RemoteStepRefusal(400, 'invocation id is malformed');
    const row = rowResult(
      await this.#db
        .prepare(`SELECT * FROM ${REMOTE_STEP_TABLE} WHERE invocation_id = ?`)
        .bind(invocationId)
        .all(),
    );
    if (!row) throw new RemoteStepRefusal(404, 'invocation not found');
    if (row.target_kind !== targetKind)
      throw new RemoteStepRefusal(404, 'invocation not found');
    decodeAny(row);
    return row.request_json;
  }

  async #execution(
    address: RemoteStepAddress | WorkflowRemoteStepAddress,
    principal?: ExecutionPrincipal,
  ) {
    const state = await this.#runtime.authoritativeStartState(
      address.workflowId,
      address.runId,
    );
    const target = state?.provenance.startIdentity?.target;
    if (state?.storage !== 'd1' || !target)
      throw new RemoteStepRefusal(
        503,
        'remote step run identity is unreadable',
      );
    if (
      (principal !== undefined &&
        (state.provenance.startIdentity?.owner.kind !== principal.kind ||
          state.provenance.startIdentity.owner.id !== principal.id)) ||
      state.execution.tablePrefix !== address.tablePrefix ||
      state.execution.workflowId !== address.workflowId ||
      state.execution.runId !== address.runId
    )
      throw new RemoteStepRefusal(409, 'remote step run identity changed');
    if ('targetKind' in address) {
      if (
        target.kind !== 'workflow' ||
        target.id !== address.workflowId ||
        state.provenance.agentStart !== undefined
      )
        throw new RemoteStepRefusal(409, 'remote step run identity changed');
    } else if (target.kind !== 'agent' || !isPathSafeId(target.resourceId)) {
      throw new RemoteStepRefusal(
        503,
        'remote step run identity is unreadable',
      );
    } else if (
      target.id !== address.agentId ||
      target.threadId !== address.threadId ||
      address.resourceId !== target.resourceId
    )
      throw new RemoteStepRefusal(409, 'remote step run identity changed');
    return state;
  }

  async #admission(
    invocation: RemoteStepInvocation | WorkflowRemoteStepInvocation,
    priorBindings: number,
  ) {
    const observed = await this.#fence.readForAdmission();
    const proof = (await this.#execution(invocation, invocation.principal))
      .execution;
    if (proof.startToken !== invocation.startToken)
      throw new RemoteStepRefusal(409, 'remote step run generation changed');
    if (!admitsExistingRun(observed.reading, proof))
      throw new RemoteStepRefusal(503, 'remote step execution is fenced');
    const schema = await captureExecutionFenceAdmissionSchema(
      await this.#db
        .prepare(`PRAGMA table_xinfo(${EXECUTION_FENCE_TABLE})`)
        .all(),
    );
    const values: unknown[] = [];
    const bind = (value: unknown) => {
      values.push(value);
      return `?${priorBindings + values.length}`;
    };
    const predicate = executionFenceAdmissionSql({
      callerEpoch: bind(observed.reading.mutationEpoch ?? null),
      semantic: executionFenceAdmissionValues(observed).map(bind),
      schema: bind(schema),
      statePredicate: `f.state IN ('open', 'draining') OR
        (f.state = 'proof-only' AND f.proof_table_prefix IS ${bind(proof.tablePrefix)}
          AND f.proof_workflow_id IS ${bind(proof.workflowId)}
          AND f.proof_run_id IS ${bind(proof.runId)}
          AND f.proof_start_token IS ${bind(proof.startToken)})`,
    });
    return { predicate, values, bind, observed: observed.reading };
  }

  async #settlementAdmission(priorBindings: number) {
    const observed = await this.#fence.readForAdmission();
    if (!admitsDrainableExecution(observed.reading))
      throw new RemoteStepSettlementFencedError();
    const schema = await captureExecutionFenceAdmissionSchema(
      await this.#db
        .prepare(`PRAGMA table_xinfo(${EXECUTION_FENCE_TABLE})`)
        .all(),
    );
    const values: unknown[] = [];
    const bind = (value: unknown) => {
      values.push(value);
      return `?${priorBindings + values.length}`;
    };
    const predicate = executionFenceAdmissionSql({
      callerEpoch: bind(observed.reading.mutationEpoch ?? null),
      semantic: executionFenceAdmissionValues(observed).map(bind),
      schema: bind(schema),
      statePredicate: "f.state IN ('open', 'draining')",
    });
    return { predicate, values, observed: observed.reading };
  }

  /** Throws when the fence moved after `observed`, so its gate matched no row. */
  async #assertSettlementFenceUnchanged(
    observed: ExecutionFenceReading,
  ): Promise<void> {
    const fence = await this.#fence.readForAdmission();
    if (
      !admitsDrainableExecution(fence.reading) ||
      fence.reading.transitionRevision !== observed.transitionRevision
    )
      throw new RemoteStepSettlementFencedError();
  }

  /** Commits the statements in one D1 transaction. */
  async #transaction(
    statements: ReturnType<ExecutionFenceDatabase['prepare']>[],
  ): Promise<{ results: unknown[] }[]> {
    const db = this.#db as ExecutionFenceDatabase & {
      batch?: (
        statements: ReturnType<ExecutionFenceDatabase['prepare']>[],
      ) => Promise<{ results: unknown[] }[]>;
    };
    if (typeof db.batch !== 'function')
      throw new RemoteStepRefusal(
        503,
        'remote step storage requires database.batch()',
      );
    return db.batch(statements);
  }

  /** The part of a settlement's predicate that leaves host-controlled rows alone. */
  #settleableSql(row: string): string {
    return `NOT ${heldSql(row)}${
      this.#hostHeldClose ? ` AND NOT ${awaitsHostSql(row)}` : ''
    }`;
  }

  async #ensureCloseNoticeTable(): Promise<void> {
    if (this.#closeNoticeTableReady) return;
    await this.#db.prepare(REMOTE_STEP_CLOSE_NOTICE_SQL).run();
    this.#closeNoticeTableReady = true;
  }

  /**
   * `closeNotices` stores a notice with each settlement it commits that did not
   * apply the invocation's result, and throws when invocations can remain open
   * because the run's cleanup is incomplete or the fence moved. A claimed
   * invocation settles once its lease has expired, by what the run's snapshot
   * proves about its result, and stays open when that proves nothing.
   */
  async settleClosedRunInvocations(
    workflowId: string,
    runId: string,
    { closeNotices = false }: { closeNotices?: boolean } = {},
  ): Promise<{ settled: number }> {
    return this.#settleClosedRun(workflowId, runId, closeNotices);
  }

  /** `resumingInvocationId` limits the settlement to that claimed invocation. */
  async #settleClosedRun(
    workflowId: string,
    runId: string,
    closeNotices: boolean,
    resumingInvocationId?: string,
  ): Promise<{ settled: number }> {
    await this.#ensureControl();
    const now = this.#now();
    const snapshotTable = `"${this.#tablePrefix}mastra_workflow_snapshot"`;
    const bindings = [
      now,
      this.#deploymentId,
      this.#tablePrefix,
      workflowId,
      runId,
      workflowId,
      runId,
      ...RUN_TERMINAL_STATUSES,
    ];
    if (resumingInvocationId !== undefined) bindings.push(resumingInvocationId);
    const onlyInvocation =
      resumingInvocationId === undefined
        ? ''
        : `AND invocation_id = ?${bindings.length}`;
    const gate = await this.#settlementAdmission(bindings.length);
    let runStatus: RunSummary['status'] | undefined;
    if (closeNotices) {
      await this.#ensureCloseNoticeTable();
      // The runtime cannot read a run whose workflow is no longer registered.
      const { results: snapshots } = await this.#db
        .prepare(`SELECT ${SNAPSHOT_STATUS_SQL} AS status, ${TERMINAL_SNAPSHOT_SQL} AS terminal
          FROM ${snapshotTable}
          WHERE workflow_name = ? AND run_id = ? LIMIT 1`)
        .bind(...RUN_TERMINAL_STATUSES, workflowId, runId)
        .all<{ status: RunSummary['status'] | null; terminal: number }>();
      const status = snapshots[0]?.status ?? undefined;
      if (snapshots[0]?.terminal !== 1) {
        if (status === 'cancelled' || status === 'timed_out')
          throw new RemoteStepRefusal(
            503,
            'remote step run cleanup is incomplete',
          );
        return { settled: 0 };
      }
      runStatus = status;
    }
    const evidence = resumeEvidenceSql(snapshotTable, REMOTE_STEP_TABLE);
    const applied = `(status = 'resuming' AND ${evidence} = 'applied')`;
    // A host can settle a close after the deadline of an invocation that was
    // cancelled in time, so its recorded outcome stands over the clock.
    const outcome = `CASE WHEN ${applied} THEN 'applied'
              WHEN result_json IS NOT NULL THEN 'terminal-not-success'
              ELSE ${closeOutcomeSql(
                REMOTE_STEP_TABLE,
                `CASE WHEN deadline_at <= ?1
                  THEN 'deadline-expired' ELSE 'terminal-not-success' END`,
              )} END`;
    const values = [...bindings, ...gate.values];
    const inserts: ReturnType<ExecutionFenceDatabase['prepare']>[] = [];
    const updates: ReturnType<ExecutionFenceDatabase['prepare']>[] = [];
    const resuming = `${RESUMING_WORKFLOW_INVOCATION_SQL} AND resume_lease_expires_at <= ?1
            AND ${evidence} IS NOT NULL`;
    const settlements =
      resumingInvocationId === undefined
        ? ([
            [
              'workflow',
              `(${RESULTLESS_OPEN_INVOCATION_SQL}) OR (${RETAINED_WORKFLOW_INVOCATION_SQL})
            OR (${resuming})`,
            ],
            ['agent', RESULTLESS_OPEN_INVOCATION_SQL],
          ] as const)
        : ([['workflow', resuming]] as const);
    for (const [targetKind, invocationPredicate] of settlements) {
      const where = `deployment_id = ? AND table_prefix = ? AND workflow_id = ? AND run_id = ?
          AND target_kind = '${targetKind}'
          AND (${invocationPredicate}) AND operation_state IS NULL
          AND ${this.#settleableSql(REMOTE_STEP_TABLE)}
          AND EXISTS (
            SELECT 1 FROM ${snapshotTable}
            WHERE workflow_name = ? AND run_id = ? AND (${TERMINAL_SNAPSHOT_SQL}))
          ${onlyInvocation}
          AND ${gate.predicate}`;
      if (closeNotices)
        inserts.push(
          this.#db
            .prepare(
              closeNoticeInsertSql(
                `(${where}) AND NOT ${applied}`,
                outcome,
                `?${values.length + 1}`,
              ),
            )
            .bind(...values, runStatus),
        );
      updates.push(
        this.#db
          .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET status = CASE WHEN ${applied} THEN 'settled' ELSE 'failed' END,
            settlement_outcome = ${outcome},
            resume_lease_owner = NULL, resume_lease_expires_at = NULL,
            settled_at = ?1, write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE ${where}
        RETURNING invocation_id`)
          .bind(...values),
      );
    }
    let settled = 0;
    if (closeNotices) {
      const committed = await this.#transaction([...inserts, ...updates]);
      for (const { results } of committed.slice(inserts.length))
        settled += results.length;
      if (settled === 0)
        await this.#assertSettlementFenceUnchanged(gate.observed);
    } else {
      for (const update of updates)
        settled += (await update.all()).results.length;
    }
    return { settled };
  }

  /** The oldest-attempted runs with notices that are still retried. */
  async readPendingCloseNoticeRuns(
    limit: number,
  ): Promise<{ workflowId: string; runId: string }[]> {
    const { results } = await this.#db
      .prepare(`SELECT workflow_id, run_id FROM ${REMOTE_STEP_CLOSE_NOTICE_TABLE}
        WHERE deployment_id = ? AND table_prefix = ? AND settled_at > ?
        GROUP BY workflow_id, run_id
        ORDER BY MIN(COALESCE(last_attempt_at, 0)), MIN(settled_at) LIMIT ?`)
      .bind(
        this.#deploymentId,
        this.#tablePrefix,
        this.#now() - REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS,
        limit,
      )
      .all<Pick<JournalRow, 'workflow_id' | 'run_id'>>()
      .catch((error: unknown): { results: JournalRow[] } => {
        if (missingTableReadsEmpty(error, REMOTE_STEP_CLOSE_NOTICE_TABLE))
          return { results: [] };
        throw error;
      });
    return results.map((row) => ({
      workflowId: row.workflow_id,
      runId: row.run_id,
    }));
  }

  /** Moves a run behind the others in `readPendingCloseNoticeRuns`. */
  async recordCloseNoticeAttempt(
    workflowId: string,
    runId: string,
  ): Promise<void> {
    const bindings = [
      this.#now(),
      this.#deploymentId,
      this.#tablePrefix,
      workflowId,
      runId,
    ];
    const gate = await this.#settlementAdmission(bindings.length);
    await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_CLOSE_NOTICE_TABLE} SET last_attempt_at = ?
        WHERE deployment_id = ? AND table_prefix = ? AND workflow_id = ? AND run_id = ?
          AND ${gate.predicate}`)
      .bind(...bindings, ...gate.values)
      .run();
  }

  /**
   * One page of unacknowledged settlements, newest first. Refused while the
   * fence would refuse the acknowledgement. `includeExpired` adds settlements
   * past the retry window, which must not be sent.
   */
  async readCloseNotice(
    workflowId: string,
    runId: string,
    { includeExpired = false }: { includeExpired?: boolean } = {},
  ): Promise<RemoteStepCloseNotice | undefined> {
    const fence = await this.#fence.readForAdmission();
    if (!admitsDrainableExecution(fence.reading))
      throw new RemoteStepSettlementFencedError();
    await this.#ensureControl();
    const { results } = await this.#db
      .prepare(`SELECT invocation_id, write_generation, target_kind, prior_status,
          permit_generation, permit_consumed, settlement_outcome, settled_at, run_status,
          (SELECT h.resolution_digest FROM ${REMOTE_STEP_HOLD_TABLE} h
            WHERE h.invocation_id = n.invocation_id AND h.permit_generation = n.permit_generation
              AND h.reason = 'close') AS close_digest
        FROM ${REMOTE_STEP_CLOSE_NOTICE_TABLE} AS n
        WHERE deployment_id = ? AND table_prefix = ? AND workflow_id = ? AND run_id = ?
          AND settled_at > ?
        ORDER BY settled_at DESC, invocation_id, write_generation LIMIT ?`)
      .bind(
        this.#deploymentId,
        this.#tablePrefix,
        workflowId,
        runId,
        includeExpired ? -1 : this.#now() - REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS,
        MAX_REMOTE_STEP_CLOSE_NOTICE_INVOCATIONS,
      )
      .all<CloseNoticeRow>()
      .catch((error: unknown): { results: CloseNoticeRow[] } => {
        if (missingTableReadsEmpty(error, REMOTE_STEP_CLOSE_NOTICE_TABLE))
          return { results: [] };
        throw error;
      });
    const first = results[0];
    if (!first) return undefined;
    // An open run can settle one invocation and close later, so one run can
    // hold settlements made under different statuses.
    const end = results.findIndex((row) => row.run_status !== first.run_status);
    const page = results.slice(0, end === -1 ? undefined : end);
    const closeSettlementDigest = page.find(
      (row) => row.close_digest !== null,
    )?.close_digest;
    return {
      phase: 'closed',
      workflowId,
      runId,
      ...(first.run_status === null ? {} : { runStatus: first.run_status }),
      invocations: page.map((row) => ({
        invocationId: row.invocation_id,
        writeGeneration: row.write_generation,
        targetKind: row.target_kind,
        priorStatus: row.prior_status,
        permitGeneration: row.permit_generation,
        permitConsumed: row.permit_consumed === 1,
        settlementOutcome: row.settlement_outcome,
        settledAt: row.settled_at,
      })),
      ...(closeSettlementDigest ? { closeSettlementDigest } : {}),
    };
  }

  /** Deletes the notice's rows. Repeating an acknowledgement does nothing. */
  async acknowledgeCloseNotice(notice: RemoteStepCloseNotice): Promise<void> {
    const bindings = [
      this.#deploymentId,
      this.#tablePrefix,
      notice.workflowId,
      notice.runId,
      JSON.stringify(
        notice.invocations.map(({ invocationId, writeGeneration }) => [
          invocationId,
          writeGeneration,
        ]),
      ),
    ];
    const gate = await this.#settlementAdmission(bindings.length);
    await this.#db
      .prepare(`DELETE FROM ${REMOTE_STEP_CLOSE_NOTICE_TABLE}
        WHERE deployment_id = ? AND table_prefix = ? AND workflow_id = ? AND run_id = ?
          AND (invocation_id, write_generation) IN (
            SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]') FROM json_each(?))
          AND ${gate.predicate}`)
      .bind(...bindings, ...gate.values)
      .run();
  }

  async settleExpiredInvocation(
    invocationId: string,
    { closeNotices = false }: { closeNotices?: boolean } = {},
  ): Promise<RemoteStepExpirySettlement> {
    const { kind, invocation } = await this.#settleExpiredInvocation(
      invocationId,
      false,
      closeNotices,
    );
    return { kind, invocation };
  }

  async #settleExpiredInvocation(
    invocationId: string,
    settlingRetainedResult: boolean,
    closeNotices: boolean,
  ): Promise<RemoteStepExpirySettlement & { suspendedRun?: boolean }> {
    await this.#ensureControl();
    const stored = await this.#getRow(invocationId);
    if (
      !stored ||
      stored.deployment_id !== this.#deploymentId ||
      stored.table_prefix !== this.#tablePrefix
    )
      throw new RemoteStepRefusal(404, 'invocation not found');
    const invocation = decodeAny(stored);
    if (replaysExpirySettlement(stored, settlingRetainedResult))
      return { kind: 'replay', invocation };
    const wrongResultState = settlingRetainedResult
      ? stored.target_kind !== 'workflow' ||
        stored.status !== 'result-retained' ||
        stored.result_json === null
      : stored.result_json !== null ||
        ['result-retained', 'resuming', 'settled'].includes(stored.status);
    if (wrongResultState) throw new RemoteStepRefusal(409, RESULT_RETAINED);
    if (stored.status === 'failed')
      throw new RemoteStepRefusal(409, INVOCATION_SETTLED);
    const now = this.#now();
    if (!settlingRetainedResult && stored.deadline_at > now)
      throw new RemoteStepRefusal(409, 'remote step deadline has not elapsed');
    if (stored.target_kind === 'workflow') {
      const control = await this.#hostControl(invocationId);
      if (control.held)
        throw controlRefusal('REMOTE_STEP_HELD', INVOCATION_HELD);
      if (control.awaitsHost)
        throw controlRefusal(
          'REMOTE_STEP_HELD',
          'remote step invocation awaits host settlement',
        );
    }

    const snapshotTable = `"${this.#tablePrefix}mastra_workflow_snapshot"`;
    const { results: snapshots } = await this.#db
      .prepare(`SELECT snapshot, ${SNAPSHOT_STATUS_SQL} AS status, ${TERMINAL_SNAPSHOT_SQL} AS terminal
        FROM ${snapshotTable} WHERE workflow_name = ? AND run_id = ? LIMIT 2`)
      .bind(...RUN_TERMINAL_STATUSES, invocation.workflowId, invocation.runId)
      .all<{
        snapshot: string;
        status: RunSummary['status'] | null;
        terminal: number;
      }>();
    if (snapshots.length > 1)
      throw new RemoteStepRefusal(503, 'remote step snapshot is unreadable');
    const liveSnapshot = snapshots.find(({ terminal }) => terminal !== 1);
    let suspendedRun = false;
    let runStatus: RunSummary['status'] | undefined;
    if (liveSnapshot) {
      if (settlingRetainedResult)
        throw new RemoteStepRefusal(409, RUN_CAN_USE_RESULT);
      if (typeof liveSnapshot.snapshot !== 'string')
        throw new RemoteStepRefusal(503, 'remote step snapshot is unreadable');
      const summary = await this.#runtime.authoritativeStatus(
        invocation.workflowId,
        invocation.runId,
      );
      if (!summary || summary.runId !== invocation.runId)
        throw new RemoteStepRefusal(
          503,
          'remote step run status is unreadable',
        );
      if (
        stored.target_kind === 'agent' &&
        !(summary.deadlineAt !== undefined && summary.deadlineAt <= now)
      )
        throw new RemoteStepRefusal(409, RUN_CAN_USE_RESULT);
      runStatus = summary.status;
      suspendedRun =
        stored.target_kind === 'workflow' &&
        summary.deadlineAt === undefined &&
        summary.status === 'suspended';
    } else {
      // The runtime cannot read a run whose workflow is no longer registered.
      runStatus = snapshots[0]?.status ?? undefined;
    }

    const bindings = [
      now,
      invocationId,
      this.#deploymentId,
      this.#tablePrefix,
      stored.start_token,
      stored.principal_json,
      stored.permit_generation,
      stored.permit_epoch,
      stored.write_revision,
      stored.write_generation,
      invocation.workflowId,
      invocation.runId,
    ];
    // An accepted resume can replace the run deadline.
    const runPredicate = liveSnapshot
      ? `EXISTS (
        SELECT 1 FROM ${snapshotTable} WHERE workflow_name = ? AND run_id = ? AND snapshot = ?)`
      : `NOT EXISTS (
        SELECT 1 FROM ${snapshotTable} WHERE workflow_name = ? AND run_id = ?
          AND NOT (${TERMINAL_SNAPSHOT_SQL}))`;
    if (liveSnapshot) bindings.push(liveSnapshot.snapshot);
    else bindings.push(...RUN_TERMINAL_STATUSES);
    const gate = await this.#settlementAdmission(bindings.length);
    const invocationPredicate = settlingRetainedResult
      ? RETAINED_WORKFLOW_INVOCATION_SQL
      : `${RESULTLESS_OPEN_INVOCATION_SQL} AND deadline_at <= ?1`;
    // The sweep can reach an invocation between its recorded close settlement
    // and the commit of the run.
    const outcome = settlingRetainedResult
      ? `'terminal-not-success'`
      : closeOutcomeSql(REMOTE_STEP_TABLE, `'deadline-expired'`);
    const where = `invocation_id = ? AND ${invocationPredicate} AND operation_state IS NULL
          AND ${this.#settleableSql(REMOTE_STEP_TABLE)}
          AND deployment_id = ? AND table_prefix = ?
          AND start_token = ? AND principal_json = ? AND permit_generation = ? AND permit_epoch IS ?
          AND write_revision = ? AND write_generation = ?
          AND ${runPredicate} AND ${gate.predicate}`;
    const values = [...bindings, ...gate.values];
    const update = this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET status = 'failed', settlement_outcome = ${outcome}, settled_at = ?1,
            write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE ${where}
        RETURNING *`)
      .bind(...values);
    let settled: JournalRow | undefined;
    if (closeNotices) {
      await this.#ensureCloseNoticeTable();
      const committed = await this.#transaction([
        this.#db
          .prepare(
            closeNoticeInsertSql(where, outcome, `?${values.length + 1}`),
          )
          .bind(...values, runStatus ?? null),
        update,
      ]);
      settled = rowResult(committed[1]);
    } else {
      settled = rowResult(await update.all());
    }
    if (settled)
      return { kind: 'settled', invocation: decodeAny(settled), suspendedRun };

    const after = await this.#getRow(invocationId);
    if (
      after?.deployment_id === this.#deploymentId &&
      after.table_prefix === this.#tablePrefix
    ) {
      if (replaysExpirySettlement(after, settlingRetainedResult))
        return { kind: 'replay', invocation: decodeAny(after) };
      if (!settlingRetainedResult && after.result_json !== null)
        throw new RemoteStepRefusal(409, RESULT_RETAINED);
    }
    await this.#assertSettlementFenceUnchanged(gate.observed);
    throw new RemoteStepRefusal(409, 'remote step settlement changed');
  }

  /**
   * Throws the first settlement failure after it has tried the other rows.
   * `onAwaitingHost` receives a list that is not empty before that throw, so an
   * invocation that never settles cannot hide the ones the host must settle.
   */
  async settleExpiredInvocations({
    limit,
    closeNotices = false,
    onAwaitingHost,
  }: {
    limit: number;
    closeNotices?: boolean;
    onAwaitingHost?: RemoteStepAwaitingHostListener;
  }): Promise<RemoteStepExpirySweepResult> {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 100)
      throw new RemoteStepRefusal(400, 'remote step expiry limit is malformed');
    await this.#ensureControl();
    const now = this.#now();
    const snapshotTable = `"${this.#tablePrefix}mastra_workflow_snapshot"`;
    const result: RemoteStepExpirySweepResult = {
      settled: 0,
      replayed: 0,
      skippedLiveRun: 0,
      suspendedRuns: 0,
      refused: 0,
      awaitingHost: [],
    };
    let after: { deadline_at: number; invocation_id: string } | undefined;
    let firstFailure: { error: unknown } | undefined;
    for (let page = 0; page < 10 && result.settled < limit; page += 1) {
      const bindings = [
        this.#deploymentId,
        this.#tablePrefix,
        now,
        ...RUN_TERMINAL_STATUSES,
        now,
        ...RUN_TERMINAL_STATUSES,
        now,
        ...RUN_TERMINAL_STATUSES,
      ];
      const keyset = after ? 'AND (deadline_at, invocation_id) > (?, ?)' : '';
      if (after) bindings.push(after.deadline_at, after.invocation_id);
      const { results: candidates } = await this.#db
        .prepare(`SELECT deadline_at, invocation_id, status, workflow_id, run_id FROM ${REMOTE_STEP_TABLE} AS i
          WHERE deployment_id = ? AND table_prefix = ? AND operation_state IS NULL
            AND ${this.#settleableSql('i')}
            AND (
              (${RESULTLESS_OPEN_INVOCATION_SQL} AND deadline_at <= ?
                AND (target_kind IS NOT 'agent' OR NOT EXISTS (
                  SELECT 1 FROM ${snapshotTable}
                  WHERE workflow_name = i.workflow_id AND run_id = i.run_id
                    AND (${AGENT_RUN_CAN_USE_RESULT_SQL})
                )))
              OR (${RETAINED_WORKFLOW_INVOCATION_SQL} AND NOT EXISTS (
                SELECT 1 FROM ${snapshotTable}
                WHERE workflow_name = i.workflow_id AND run_id = i.run_id
                  AND NOT (${TERMINAL_SNAPSHOT_SQL})
              ))
              OR (${RESUMING_WORKFLOW_INVOCATION_SQL} AND resume_lease_expires_at <= ?
                AND EXISTS (
                  SELECT 1 FROM ${snapshotTable}
                  WHERE workflow_name = i.workflow_id AND run_id = i.run_id
                    AND (${TERMINAL_SNAPSHOT_SQL})
                )
                AND ${resumeEvidenceSql(snapshotTable, 'i')} IS NOT NULL)
            )
            ${keyset}
          ORDER BY deadline_at, invocation_id LIMIT ?`)
        .bind(...bindings, limit)
        .all<{
          deadline_at: number;
          invocation_id: string;
          status: string;
          workflow_id: string;
          run_id: string;
        }>()
        .catch((error: unknown) => {
          if (missingTableReadsEmpty(error, REMOTE_STEP_TABLE))
            return { results: [] };
          throw error;
        });
      for (const candidate of candidates) {
        try {
          if (candidate.status === 'resuming') {
            const { settled } = await this.#settleClosedRun(
              candidate.workflow_id,
              candidate.run_id,
              closeNotices,
              candidate.invocation_id,
            );
            if (settled === 0) result.refused += 1;
            else result.settled += 1;
            if (result.settled === limit) break;
            continue;
          }
          const settlement = await this.#settleExpiredInvocation(
            candidate.invocation_id,
            candidate.status === 'result-retained',
            closeNotices,
          );
          if (settlement.kind === 'replay') {
            result.replayed += 1;
          } else {
            result.settled += 1;
            if (settlement.suspendedRun) {
              const { workflowId, runId, invocationId } = settlement.invocation;
              console.log(
                JSON.stringify({
                  type: 'remote-step-expired-run-suspended',
                  workflowId,
                  runId,
                  invocationId,
                }),
              );
              result.suspendedRuns += 1;
            }
            if (result.settled === limit) break;
          }
        } catch (error) {
          if (
            error instanceof RemoteStepRefusal &&
            error.status === 409 &&
            error.message === RUN_CAN_USE_RESULT
          ) {
            result.skippedLiveRun += 1;
          } else if (error instanceof DoStatusError && error.status === 409) {
            result.refused += 1;
          } else {
            firstFailure ??= { error };
          }
        }
      }
      if (candidates.length < limit) break;
      after = candidates.at(-1);
    }
    if (this.#hostHeldClose) {
      try {
        result.awaitingHost = await this.#readAwaitingHost(limit, now);
        if (result.awaitingHost.length > 0)
          await onAwaitingHost?.(result.awaitingHost);
      } catch (error) {
        firstFailure ??= { error };
      }
    }
    if (firstFailure) throw firstFailure.error;
    return result;
  }

  async #readAwaitingHost(
    limit: number,
    now: number,
  ): Promise<RemoteStepExpirySweepResult['awaitingHost']> {
    const snapshotTable = `"${this.#tablePrefix}mastra_workflow_snapshot"`;
    // Invocation ids are random, so a random start reports every row in time
    // without a stored cursor.
    const start = crypto.randomUUID();
    // A hold resolved for an expiry would limit the outcomes of a close that
    // was accepted before the invocation expired, so any stored intent leaves
    // the invocation to that close, also before its `closeHold` is stored.
    const page = async (range: '>=' | '<', size: number) => {
      const { results } = await this.#db
        .prepare(`SELECT ${closeBlockerColumnsSql('i')} FROM ${REMOTE_STEP_TABLE} AS i
          WHERE i.deployment_id = ? AND i.table_prefix = ?
            AND ${awaitsHostSql('i')} AND NOT ${heldSql('i')}
            AND (i.deadline_at <= ? OR NOT EXISTS (
              SELECT 1 FROM ${snapshotTable}
              WHERE workflow_name = i.workflow_id AND run_id = i.run_id
                AND NOT (${TERMINAL_SNAPSHOT_SQL})))
            AND NOT EXISTS (
              SELECT 1 FROM ${snapshotTable}
              WHERE workflow_name = i.workflow_id AND run_id = i.run_id
                AND CASE WHEN json_valid(snapshot)
                  THEN json_type(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.transitionIntent') IS NOT NULL
                  ELSE 0 END)
            AND i.invocation_id ${range} ?
          ORDER BY i.invocation_id LIMIT ?`)
        .bind(
          this.#deploymentId,
          this.#tablePrefix,
          now,
          ...RUN_TERMINAL_STATUSES,
          start,
          size,
        )
        .all<CloseBlockerRow>()
        .catch((error: unknown): { results: CloseBlockerRow[] } => {
          if (missingTableReadsEmpty(error, REMOTE_STEP_TABLE))
            return { results: [] };
          throw error;
        });
      return results;
    };
    const rows = await page('>=', limit);
    if (rows.length < limit)
      rows.push(...(await page('<', limit - rows.length)));
    return rows.map((row) => ({
      ...closeBlocker(row),
      workflowId: row.workflow_id,
      runId: row.run_id,
    }));
  }

  async #hostControl(
    invocationId: string,
  ): Promise<{ held: boolean; awaitsHost: boolean }> {
    const { results } = await this.#db
      .prepare(`SELECT ${heldSql('i')} AS held,
          ${this.#hostHeldClose ? awaitsHostSql('i') : '0'} AS awaits_host
        FROM ${REMOTE_STEP_TABLE} AS i WHERE i.invocation_id = ?`)
      .bind(invocationId)
      .all<{ held: number; awaits_host: number }>();
    return {
      held: results[0]?.held === 1,
      awaitsHost: results[0]?.awaits_host === 1,
    };
  }

  async #epochRows(invocationId: string): Promise<EpochRow[]> {
    const { results } = await this.#db
      .prepare(`SELECT permit_generation, dispatch_epoch, permit_digest,
          permit_consumed_at, fence_digest, fenced_at
        FROM ${REMOTE_STEP_EPOCH_TABLE} WHERE invocation_id = ?
        ORDER BY permit_generation`)
      .bind(invocationId)
      .all<EpochRow>();
    return results;
  }

  /** This deployment's stored workflow invocation. */
  async #controlledRow(invocationId: string): Promise<JournalRow> {
    await this.#ensureControl();
    const row = await this.#getRow(invocationId);
    if (
      row?.target_kind !== 'workflow' ||
      row.deployment_id !== this.#deploymentId ||
      row.table_prefix !== this.#tablePrefix
    )
      throw new RemoteStepRefusal(404, 'invocation not found');
    decodeWorkflow(row);
    return row;
  }

  /** Records that the host stopped a consumed dispatch, which admits the next. */
  async fenceDispatchEpoch({
    invocationId,
    dispatchEpoch: epoch,
    permitGeneration,
    fenceDigest,
  }: {
    invocationId: string;
    dispatchEpoch: number;
    permitGeneration: number;
    fenceDigest: string;
  }): Promise<{ kind: 'fenced' | 'replay' } & RemoteStepDispatchEpoch> {
    assertControlInput(permitGeneration, fenceDigest, positiveTime(epoch));
    await this.#controlledRow(invocationId);
    const bindings = [
      invocationId,
      permitGeneration,
      epoch,
      fenceDigest,
      this.#now(),
    ];
    const gate = await this.#settlementAdmission(bindings.length);
    const { results } = await this.#db
      .prepare(`INSERT INTO ${REMOTE_STEP_EPOCH_TABLE} (
          invocation_id, permit_generation, dispatch_epoch, permit_digest,
          permit_consumed_at, fence_digest, fenced_at)
        SELECT i.invocation_id, i.permit_generation, ?3, i.permit_digest,
          i.permit_consumed_at, ?4, ?5
        FROM ${REMOTE_STEP_TABLE} AS i
        WHERE i.invocation_id = ?1 AND i.target_kind = 'workflow'
          AND i.permit_generation = ?2 AND i.status = 'dispatched'
          AND i.permit_consumed_at IS NOT NULL AND i.permit_digest IS NOT NULL
          AND i.result_json IS NULL AND ${dispatchEpochSql('i')} = ?3
          AND ${gate.predicate}
        ON CONFLICT DO NOTHING RETURNING *`)
      .bind(...bindings, ...gate.values)
      .all<EpochRow>();
    if (results[0]) return { kind: 'fenced', ...dispatchEpoch(results[0]) };

    const row = await this.#controlledRow(invocationId);
    const epochs = await this.#epochRows(invocationId);
    const fenced = epochs.find((entry) => entry.dispatch_epoch === epoch);
    if (fenced?.permit_generation === permitGeneration) {
      if (fenced.fence_digest !== fenceDigest)
        throw controlRefusal(
          'REMOTE_STEP_FENCE_CONFLICT',
          'remote step dispatch epoch has another fence',
        );
      return { kind: 'replay', ...dispatchEpoch(fenced) };
    }
    await this.#assertSettlementFenceUnchanged(gate.observed);
    if (
      row.permit_generation !== permitGeneration ||
      currentDispatchEpoch(row.permit_generation, epochs) !== epoch
    )
      throw controlRefusal(
        'REMOTE_STEP_EPOCH_CHANGED',
        'remote step dispatch epoch changed',
      );
    if (row.result_json !== null)
      throw new RemoteStepRefusal(409, RESULT_RETAINED);
    if (row.status === 'failed')
      throw new RemoteStepRefusal(409, INVOCATION_SETTLED);
    throw new RemoteStepRefusal(409, PERMIT_NOT_CONSUMED);
  }

  async readDispatchEpochs(invocationId: string): Promise<{
    current: number;
    permitGeneration: number;
    fenced: RemoteStepDispatchEpoch[];
  }> {
    const row = await this.#controlledRow(invocationId);
    const epochs = await this.#epochRows(invocationId);
    return {
      current: currentDispatchEpoch(row.permit_generation, epochs),
      permitGeneration: row.permit_generation,
      fenced: epochs.map(dispatchEpoch),
    };
  }

  /** Stops dispatch, resume, expiry and close settlement until `resolveHold`. */
  async holdInvocation({
    invocationId,
    permitGeneration,
    holdDigest,
  }: {
    invocationId: string;
    permitGeneration: number;
    holdDigest: string;
  }): Promise<{ kind: 'held' | 'replay'; hold: RemoteStepHold }> {
    assertControlInput(permitGeneration, holdDigest);
    await this.#controlledRow(invocationId);
    const bindings = [invocationId, permitGeneration, holdDigest, this.#now()];
    const gate = await this.#settlementAdmission(bindings.length);
    const closeRow = `SELECT 1 FROM ${REMOTE_STEP_HOLD_TABLE} h
            WHERE h.invocation_id = ?1 AND h.permit_generation = ?2 AND h.reason = 'close'`;
    const { results } = await this.#db
      .prepare(`INSERT INTO ${REMOTE_STEP_HOLD_TABLE} (
          invocation_id, permit_generation, reason, hold_digest, held_at)
        SELECT i.invocation_id, i.permit_generation, 'external', ?3, ?4
        FROM ${REMOTE_STEP_TABLE} AS i
        WHERE i.invocation_id = ?1 AND i.target_kind = 'workflow'
          AND i.permit_generation = ?2
          AND i.status IN ('dispatched', 'result-retained')
          AND NOT EXISTS (${closeRow})
          AND ${gate.predicate}
        ON CONFLICT DO NOTHING RETURNING ${HOLD_COLUMNS_SQL}`)
      .bind(...bindings, ...gate.values)
      .all<HoldRow>();
    if (results[0]) return { kind: 'held', hold: externalHold(results[0]) };

    const hold = await this.readHold(invocationId, permitGeneration);
    if (hold) {
      if (hold.holdDigest !== holdDigest)
        throw controlRefusal(
          'REMOTE_STEP_HOLD_CONFLICT',
          'remote step invocation has another hold',
        );
      return { kind: 'replay', hold };
    }
    await this.#assertSettlementFenceUnchanged(gate.observed);
    const row = await this.#controlledRow(invocationId);
    if (row.permit_generation !== permitGeneration)
      throw controlRefusal(
        'REMOTE_STEP_EPOCH_CHANGED',
        'remote step permit generation changed',
      );
    if (await this.readCloseSettlement(invocationId, permitGeneration))
      throw controlRefusal(
        'REMOTE_STEP_HOLD_CONFLICT',
        'remote step invocation has a close settlement',
      );
    throw new RemoteStepRefusal(
      409,
      row.status === 'resuming'
        ? 'remote step resume is claimed'
        : INVOCATION_SETTLED,
    );
  }

  /** The external hold on one generation, open or resolved. */
  async readHold(
    invocationId: string,
    permitGeneration: number,
  ): Promise<RemoteStepHold | undefined> {
    if (!isPathSafeId(invocationId) || !positiveTime(permitGeneration))
      throw new RemoteStepRefusal(400, 'remote step control is malformed');
    await this.#ensureControl();
    const { results } = await this.#db
      .prepare(`SELECT ${HOLD_COLUMNS_SQL} FROM ${REMOTE_STEP_HOLD_TABLE}
        WHERE invocation_id = ? AND permit_generation = ? AND reason = 'external'`)
      .bind(invocationId, permitGeneration)
      .all<HoldRow>();
    return results[0] && externalHold(results[0]);
  }

  /**
   * `finalize` releases the invocation to wait for its result; any other
   * outcome settles it. A finalized hold accepts one settling outcome once no
   * result can arrive. A settling outcome is refused while the run can still
   * use a recorded result; `finalize` then releases that result.
   */
  async resolveHold({
    invocationId,
    permitGeneration,
    outcome,
    digest,
  }: {
    invocationId: string;
    permitGeneration: number;
    outcome: RemoteStepHoldOutcome;
    digest: string;
  }): Promise<{ kind: 'resolved' | 'replay'; hold: RemoteStepHold }> {
    const settles = outcome !== 'finalize';
    assertControlInput(
      permitGeneration,
      digest,
      !settles || SETTLING_OUTCOMES.has(outcome),
    );
    await this.#controlledRow(invocationId);
    const now = this.#now();
    const bindings = [
      invocationId,
      permitGeneration,
      outcome,
      digest,
      now,
      ...RUN_TERMINAL_STATUSES,
    ];
    const gate = await this.#settlementAdmission(bindings.length);
    const runSnapshot = `FROM "${this.#tablePrefix}mastra_workflow_snapshot"
      WHERE workflow_name = i.workflow_id AND run_id = i.run_id`;
    const finalizable = `(i.deadline_at > ?5 AND EXISTS (SELECT 1 ${runSnapshot}
      AND CASE WHEN json_valid(snapshot)
        THEN ${SNAPSHOT_EXECUTION_OPEN_SQL} AND NOT (${numberedTerminalSnapshotSql(6)})
        ELSE 0 END))`;
    const closedInTime = (intent: string, time: string) =>
      `(json_extract(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.${intent}.status') = 'cancelled'
        AND i.deadline_at > json_extract(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.${intent}.${time}')) IS TRUE`;
    const cancellable = `COALESCE((SELECT CASE
        WHEN NOT json_valid(snapshot) THEN 0
        WHEN json_type(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.transitionIntent') IS NOT NULL
          THEN ${closedInTime('transitionIntent', 'requestedAt')}
        WHEN json_type(snapshot, '${SNAPSHOT_LIFECYCLE_PATH}.terminal') IS NOT NULL
          THEN ${closedInTime('terminal', 'transitionedAt')}
        ELSE i.deadline_at > ?5 END ${runSnapshot}), i.deadline_at > ?5)`;
    const legal =
      outcome === 'finalize'
        ? finalizable
        : outcome === 'cancel'
          ? cancellable
          : '1';
    const usableResult = `(i.result_json IS NOT NULL AND ${finalizable})`;
    const contradictsClose = `EXISTS (SELECT 1 FROM ${REMOTE_STEP_HOLD_TABLE} h
      WHERE h.invocation_id = ?1 AND h.permit_generation = ?2
        AND h.reason = 'close' AND h.outcome <> ?3)`;
    const resolvable = settles
      ? `((${REMOTE_STEP_HOLD_TABLE}.outcome IS NULL AND NOT ${usableResult}) OR (
            ${REMOTE_STEP_HOLD_TABLE}.outcome = 'finalize'
            AND ${custodySql('i')} AND NOT ${finalizable} AND NOT ${contradictsClose}))`
      : `${REMOTE_STEP_HOLD_TABLE}.outcome IS NULL`;
    const statements = [
      this.#db
        .prepare(`UPDATE ${REMOTE_STEP_HOLD_TABLE}
          SET outcome = ?3, resolution_digest = ?4, resolved_at = ?5
          WHERE invocation_id = ?1 AND permit_generation = ?2 AND reason = 'external'
            AND EXISTS (SELECT 1 FROM ${REMOTE_STEP_TABLE} AS i
              WHERE i.invocation_id = ?1 AND i.permit_generation = ?2
                AND i.status IN ('dispatched', 'result-retained')
                AND ${resolvable} AND ${legal})
            AND ${gate.predicate}
          RETURNING ${HOLD_COLUMNS_SQL}`)
        .bind(...bindings, ...gate.values),
    ];
    // The hold trigger aborts this write unless the hold is already resolved.
    if (settles)
      statements.push(
        this.#db
          .prepare(`UPDATE ${REMOTE_STEP_TABLE}
            SET status = 'failed', settlement_outcome = ?5, settled_at = ?6,
                write_revision = write_revision + 1, write_generation = write_generation + 1
            WHERE invocation_id = ?1 AND permit_generation = ?2
              AND status IN ('dispatched', 'result-retained')
              AND EXISTS (SELECT 1 FROM ${REMOTE_STEP_HOLD_TABLE} h
                WHERE h.invocation_id = ?1 AND h.permit_generation = ?2
                  AND h.reason = 'external' AND h.outcome = ?3 AND h.resolution_digest = ?4)`)
          .bind(
            invocationId,
            permitGeneration,
            outcome,
            digest,
            outcome === 'cancel' ? 'terminal-not-success' : 'deadline-expired',
            now,
          ),
      );
    const [resolved] = await this.#transaction(statements);
    const committed = resolved?.results[0] as HoldRow | undefined;
    if (committed) return { kind: 'resolved', hold: externalHold(committed) };

    const hold = await this.readHold(invocationId, permitGeneration);
    if (!hold)
      throw controlRefusal(
        'REMOTE_STEP_HOLD_NOT_FOUND',
        'remote step hold not found',
      );
    if (
      hold.resolution?.outcome === outcome &&
      hold.resolution.digest === digest
    )
      return { kind: 'replay', hold };
    await this.#assertSettlementFenceUnchanged(gate.observed);
    const { results: states } = await this.#db
      .prepare(`SELECT ${custodySql('i')} AS custody, ${finalizable} AS finalizable,
          ${cancellable} AS cancellable, ${usableResult} AS usable_result,
          ${contradictsClose} AS contradicts_close
        FROM ${REMOTE_STEP_TABLE} AS i
        WHERE i.invocation_id = ?1 AND i.permit_generation = ?2`)
      .bind(...bindings)
      .all<{
        custody: number;
        finalizable: number;
        cancellable: number;
        usable_result: number;
        contradicts_close: number;
      }>();
    const state = states[0];
    if (
      hold.resolution &&
      (!settles ||
        hold.resolution.outcome !== 'finalize' ||
        state?.custody !== 1 ||
        state.finalizable === 1 ||
        state.contradicts_close === 1)
    )
      throw controlRefusal(
        'REMOTE_STEP_HOLD_CONFLICT',
        'remote step hold has another resolution',
      );
    if (settles && state?.usable_result === 1)
      throw controlRefusal(
        'REMOTE_STEP_RESULT_RETAINED',
        'remote step invocation has a result its run can still use',
      );
    if (outcome === 'finalize' && state?.finalizable !== 1)
      throw controlRefusal(
        'REMOTE_STEP_FINALIZE_UNAVAILABLE',
        'remote step invocation can no longer finalize',
      );
    if (outcome === 'cancel' && state?.cancellable !== 1)
      throw controlRefusal(
        'REMOTE_STEP_CANCEL_EXPIRED',
        'remote step invocation expired before its cancellation',
      );
    throw new RemoteStepRefusal(409, 'remote step settlement changed');
  }

  /**
   * @internal The run's invocations in custody or held, ordered by id. On a
   * database with host-held close, custody counts only for its workflows.
   */
  async readCloseBlockers(
    workflowId: string,
    runId: string,
  ): Promise<RemoteStepCloseBlocker[]> {
    await this.#ensureControl();
    const custody = this.#hostHeldClose
      ? `(${custodySql('i')} AND ${heldWorkflowSql('i')})`
      : custodySql('i');
    const { results } = await this.#db
      .prepare(`SELECT ${closeBlockerColumnsSql('i')} FROM ${REMOTE_STEP_TABLE} AS i
        WHERE i.deployment_id = ? AND i.table_prefix = ?
          AND i.workflow_id = ? AND i.run_id = ?
          AND (${custody} OR ${heldSql('i')})
        ORDER BY i.invocation_id`)
      .bind(this.#deploymentId, this.#tablePrefix, workflowId, runId)
      .all<CloseBlockerRow>()
      .catch((error: unknown): { results: CloseBlockerRow[] } => {
        if (missingTableReadsEmpty(error, REMOTE_STEP_TABLE))
          return { results: [] };
        throw error;
      });
    return results.map(closeBlocker);
  }

  /** @internal Stores every row of a close settlement, or none. */
  async recordCloseSettlement({
    digest,
    invocations,
  }: RemoteCloseSettlement): Promise<void> {
    if (
      typeof digest !== 'string' ||
      !SHA256_HEX.test(digest) ||
      invocations.length === 0 ||
      invocations.some(
        ({ invocationId, permitGeneration, outcome }) =>
          !isPathSafeId(invocationId) ||
          !positiveTime(permitGeneration) ||
          !SETTLING_OUTCOMES.has(outcome),
      ) ||
      new Set(invocations.map(({ invocationId }) => invocationId)).size !==
        invocations.length
    )
      throw new RemoteStepRefusal(400, 'remote step control is malformed');
    await this.#ensureControl();
    const listed = JSON.stringify(
      invocations.map(({ invocationId, permitGeneration, outcome }) => [
        invocationId,
        permitGeneration,
        outcome,
      ]),
    );
    const bindings = [
      listed,
      digest,
      this.#now(),
      this.#deploymentId,
      this.#tablePrefix,
    ];
    const gate = await this.#settlementAdmission(bindings.length);
    const heldListed = `EXISTS (SELECT 1 FROM json_each(?1) AS l
          JOIN ${REMOTE_STEP_HOLD_TABLE} AS h ON h.invocation_id = json_extract(l.value, '$[0]')
          WHERE h.reason = 'external' AND h.outcome IS NULL)`;
    await this.#db
      .prepare(`INSERT INTO ${REMOTE_STEP_HOLD_TABLE} (
          invocation_id, permit_generation, reason, hold_digest, held_at,
          outcome, resolution_digest, resolved_at)
        SELECT json_extract(s.value, '$[0]'), json_extract(s.value, '$[1]'), 'close', ?2, ?3,
          json_extract(s.value, '$[2]'), ?2, ?3
        FROM json_each(?1) AS s
        WHERE NOT ${heldListed}
          AND NOT EXISTS (SELECT 1 FROM json_each(?1) AS l
            JOIN ${REMOTE_STEP_HOLD_TABLE} AS h ON h.invocation_id = json_extract(l.value, '$[0]')
              AND h.permit_generation = json_extract(l.value, '$[1]')
            WHERE h.reason = 'close')
          AND (SELECT COUNT(*) FROM json_each(?1) AS l
            JOIN ${REMOTE_STEP_TABLE} AS i ON i.invocation_id = json_extract(l.value, '$[0]')
              AND i.permit_generation = json_extract(l.value, '$[1]')
            WHERE i.target_kind = 'workflow' AND i.deployment_id = ?4 AND i.table_prefix = ?5
              AND NOT EXISTS (SELECT 1 FROM ${REMOTE_STEP_HOLD_TABLE} AS h
                WHERE h.invocation_id = i.invocation_id AND h.permit_generation = i.permit_generation
                  AND h.reason = 'external'
                  AND h.outcome NOT IN ('finalize', json_extract(l.value, '$[2]')))
          ) = json_array_length(?1)
          AND ${gate.predicate}
        ON CONFLICT DO NOTHING`)
      .bind(...bindings, ...gate.values)
      .run();

    const stored = await Promise.all(
      invocations.map(({ invocationId, permitGeneration }) =>
        this.readCloseSettlement(invocationId, permitGeneration),
      ),
    );
    if (
      stored.every(
        (row, index) =>
          row?.digest === digest && row.outcome === invocations[index]?.outcome,
      )
    )
      return;
    if (stored.some((row) => row !== undefined))
      throw controlRefusal(
        'RUN_CLOSE_SETTLEMENT_CONFLICT',
        'remote step close has another settlement',
      );
    await this.#assertSettlementFenceUnchanged(gate.observed);
    const { results: held } = await this.#db
      .prepare(`SELECT ${heldListed} AS held`)
      .bind(listed)
      .all<{ held: number }>();
    if (held[0]?.held === 1)
      throw controlRefusal('REMOTE_STEP_HELD', INVOCATION_HELD);
    throw controlRefusal(
      'RUN_CLOSE_SETTLEMENT_MISMATCH',
      'remote step close settlement does not match its invocations',
    );
  }

  /** @internal The invocation's part of a recorded close settlement. */
  async readCloseSettlement(
    invocationId: string,
    permitGeneration: number,
  ): Promise<
    { outcome: RemoteStepSettlingOutcome; digest: string } | undefined
  > {
    await this.#ensureControl();
    const { results } = await this.#db
      .prepare(`SELECT outcome, resolution_digest AS digest FROM ${REMOTE_STEP_HOLD_TABLE}
        WHERE invocation_id = ? AND permit_generation = ? AND reason = 'close'`)
      .bind(invocationId, permitGeneration)
      .all<{ outcome: RemoteStepSettlingOutcome; digest: string }>();
    const row = results[0];
    return row && { outcome: row.outcome, digest: row.digest };
  }

  /**
   * `dispatchEpoch` names the dispatch the permit is for: the current epoch,
   * or the next one once the current one is fenced. Default: the current one.
   */
  async issuePermit(
    invocationId: string,
    lifetimeMs: number,
    options: { dispatchEpoch?: number } = {},
  ): Promise<RemoteStepPermit> {
    const requestedEpoch = options.dispatchEpoch;
    if (requestedEpoch !== undefined && !positiveTime(requestedEpoch))
      throw new RemoteStepRefusal(400, 'remote step control is malformed');
    await this.#ensureControl();
    const invocation = await this.#getAny(invocationId);
    if (
      !invocation ||
      (requestedEpoch !== undefined && !('targetKind' in invocation))
    )
      throw new RemoteStepRefusal(404, 'invocation not found');
    if ('targetKind' in invocation && !this.#verifyWorkflowCompletion)
      throw new RemoteStepRefusal(
        503,
        'workflow remote step completion is unavailable',
      );
    if (!positiveTime(lifetimeMs))
      throw new RemoteStepRefusal(400, 'permit lifetime is malformed');
    const now = this.#now();
    const expiresAt = Math.min(invocation.deadlineAt, now + lifetimeMs);
    if (!positiveTime(expiresAt) || expiresAt <= now)
      throw new RemoteStepRefusal(409, 'remote step deadline elapsed');
    const address = invocation;
    const { suspension, snapshot } = await this.#stableSnapshot(address);
    if (
      suspension.suspendedAt !== invocation.suspendedAt ||
      suspension.resumeCount !== invocation.resumeCount ||
      suspension.requestJson !== JSON.stringify(invocation.request) ||
      JSON.stringify(suspension.stepPath) !==
        JSON.stringify(invocation.stepPath) ||
      ('targetKind' in invocation &&
        (await sha256Hex(suspension.requestJson)) !== invocation.requestDigest)
    )
      throw new RemoteStepRefusal(409, 'remote step suspension changed');
    const gate = await this.#admission(invocation, 13);
    let advances = false;
    if ('targetKind' in invocation) {
      const epochs = await this.#epochRows(invocationId);
      if ((await this.#hostControl(invocationId)).held)
        throw controlRefusal('REMOTE_STEP_HELD', INVOCATION_HELD);
      const current = currentDispatchEpoch(invocation.permitGeneration, epochs);
      const requested = requestedEpoch ?? current;
      advances = requested === current + 1;
      if (requested !== current && !advances)
        throw controlRefusal(
          'REMOTE_STEP_EPOCH_CHANGED',
          'remote step dispatch epoch changed',
        );
      if (requested > this.#maxDispatchEpochs && advances)
        throw controlRefusal(
          'REMOTE_STEP_EPOCH_CAP',
          'remote step dispatch epoch limit is reached',
        );
      if (
        advances &&
        !epochs.some(
          (fenced) => fenced.permit_generation === invocation.permitGeneration,
        )
      )
        throw controlRefusal(
          'REMOTE_STEP_EPOCH_UNFENCED',
          'remote step dispatch epoch is not fenced',
        );
    }
    if (
      invocation.status === 'dispatched' &&
      invocation.permitConsumedAt === undefined &&
      invocation.permitExpiresAt !== undefined &&
      invocation.permitExpiresAt > now &&
      invocation.permitEpoch === gate.observed.mutationEpoch &&
      invocation.permitRevision === gate.observed.transitionRevision
    )
      return {
        invocationId,
        generation: invocation.permitGeneration,
        mutationEpoch: invocation.permitEpoch,
        transitionRevision: invocation.permitRevision,
        expiresAt: invocation.permitExpiresAt,
      };
    if (
      invocation.status === 'failed' ||
      (invocation.permitConsumedAt !== undefined && !advances)
    )
      throw new RemoteStepRefusal(409, 'remote step dispatch is active');
    const epoch = gate.observed.mutationEpoch;
    const revision = gate.observed.transitionRevision;
    if (epoch === undefined || revision === undefined)
      throw new RemoteStepRefusal(503, 'remote step fence is unversioned');
    const priorPermitSql = advances
      ? `permit_consumed_at IS NOT NULL AND result_json IS NULL AND EXISTS (
            SELECT 1 FROM ${REMOTE_STEP_EPOCH_TABLE} e
            WHERE e.invocation_id = ${REMOTE_STEP_TABLE}.invocation_id
              AND e.permit_generation = ${REMOTE_STEP_TABLE}.permit_generation)`
      : 'permit_consumed_at IS NULL';
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE} SET
        status = 'dispatched', permit_generation = permit_generation + 1,
        permit_epoch = ?, permit_revision = ?,
        permit_expires_at = MIN(?, deadline_at), permit_consumed_at = NULL,
        permit_digest = NULL, write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND permit_generation = ? AND deadline_at > ?
          AND status IN ('pending', 'dispatched')
          AND ${priorPermitSql} AND NOT ${heldSql(REMOTE_STEP_TABLE)} AND request_json = ?
          AND target_kind = ? AND suspension_marker = ?
          AND request_digest IS ?
          AND EXISTS (SELECT 1 FROM "${address.tablePrefix}mastra_workflow_snapshot"
            WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
              AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
          AND ${gate.predicate} RETURNING *`)
      .bind(
        epoch,
        revision,
        expiresAt,
        invocationId,
        invocation.permitGeneration,
        now,
        suspension.requestJson,
        'targetKind' in invocation ? 'workflow' : 'agent',
        'targetKind' in invocation
          ? WORKFLOW_REMOTE_STEP_MARKER
          : REMOTE_STEP_MARKER,
        'targetKind' in invocation ? invocation.requestDigest : null,
        invocation.workflowId,
        invocation.runId,
        snapshot,
        ...gate.values,
      )
      .all();
    const row = rowResult(result);
    if (!row) throw new RemoteStepRefusal(409, 'remote step dispatch changed');
    return {
      invocationId,
      generation: row.permit_generation,
      mutationEpoch: epoch,
      transitionRevision: revision,
      expiresAt: row.permit_expires_at as number,
    };
  }

  async consumePermit(
    permit: RemoteStepPermit,
  ): Promise<
    { kind: 'accepted'; rawPermit: string } | { kind: 'already-consumed' }
  > {
    await this.#ensureControl();
    const invocation = await this.#getAny(permit.invocationId);
    if (!invocation) throw new RemoteStepRefusal(404, 'invocation not found');
    if ('targetKind' in invocation && !this.#verifyWorkflowCompletion)
      throw new RemoteStepRefusal(
        503,
        'workflow remote step completion is unavailable',
      );
    if (
      invocation.permitGeneration !== permit.generation ||
      invocation.permitEpoch !== permit.mutationEpoch ||
      invocation.permitRevision !== permit.transitionRevision ||
      invocation.permitExpiresAt !== permit.expiresAt
    )
      throw new RemoteStepRefusal(409, 'remote step permit changed');
    if (invocation.status === 'failed')
      throw new RemoteStepRefusal(409, INVOCATION_SETTLED);
    if (invocation.permitConsumedAt !== undefined)
      return { kind: 'already-consumed' };
    const now = this.#now();
    const { suspension, snapshot } = await this.#stableSnapshot(invocation);
    if (
      suspension.suspendedAt !== invocation.suspendedAt ||
      suspension.resumeCount !== invocation.resumeCount ||
      suspension.requestJson !== JSON.stringify(invocation.request) ||
      JSON.stringify(suspension.stepPath) !==
        JSON.stringify(invocation.stepPath) ||
      ('targetKind' in invocation &&
        (await sha256Hex(suspension.requestJson)) !== invocation.requestDigest)
    )
      throw new RemoteStepRefusal(409, 'remote step suspension changed');
    const rawPermit = rawDispatchPermit();
    const permitDigest = await sha256Hex(rawPermit);
    const gate = await this.#admission(invocation, 16);
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET permit_consumed_at = ?, permit_digest = ?, write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND permit_generation = ?
          AND permit_epoch = ? AND permit_revision = ?
          AND permit_expires_at = ? AND permit_expires_at > ?
          AND deadline_at > ? AND permit_consumed_at IS NULL
          AND NOT ${heldSql(REMOTE_STEP_TABLE)}
          AND status = 'dispatched' AND request_json = ?
          AND target_kind = ? AND suspension_marker = ?
          AND request_digest IS ?
          AND EXISTS (SELECT 1 FROM "${invocation.tablePrefix}mastra_workflow_snapshot"
            WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
              AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
          AND ${gate.predicate} RETURNING invocation_id`)
      .bind(
        now,
        permitDigest,
        permit.invocationId,
        permit.generation,
        permit.mutationEpoch,
        permit.transitionRevision,
        permit.expiresAt,
        now,
        now,
        suspension.requestJson,
        'targetKind' in invocation ? 'workflow' : 'agent',
        'targetKind' in invocation
          ? WORKFLOW_REMOTE_STEP_MARKER
          : REMOTE_STEP_MARKER,
        'targetKind' in invocation ? invocation.requestDigest : null,
        invocation.workflowId,
        invocation.runId,
        snapshot,
        ...gate.values,
      )
      .all();
    if (rowResult(result)) return { kind: 'accepted', rawPermit };
    const after = await this.#getAny(permit.invocationId);
    if (after?.status === 'failed')
      throw new RemoteStepRefusal(409, INVOCATION_SETTLED);
    if (
      after?.permitGeneration === permit.generation &&
      after.permitConsumedAt !== undefined
    )
      return { kind: 'already-consumed' };
    if (after && (await this.#hostControl(after.invocationId)).held)
      throw controlRefusal('REMOTE_STEP_HELD', INVOCATION_HELD);
    throw new RemoteStepRefusal(409, 'remote step permit is unavailable');
  }

  async recordResult(
    invocationId: string,
    rawPermit: string,
    resultJson: string,
    evidenceJson: string,
  ): Promise<{
    kind: 'recorded' | 'replay';
    resultJson: string;
    resultDigest: string;
    /** The epoch of the presented permit. Workflow invocations only. */
    dispatchEpoch?: number;
  }> {
    if (!isPathSafeId(invocationId) || !RAW_PERMIT.test(rawPermit))
      throw new RemoteStepRefusal(
        400,
        'remote step result identity is malformed',
      );
    boundedJsonBytes(resultJson);
    boundedJsonBytes(evidenceJson);
    await this.#ensureControl();
    const stored = rowResult(
      await this.#db
        .prepare(`SELECT * FROM ${REMOTE_STEP_TABLE} WHERE invocation_id = ?`)
        .bind(invocationId)
        .all(),
    );
    if (!stored) throw new RemoteStepRefusal(404, 'invocation not found');
    const invocation = decodeAny(stored);
    assertResultCanBeRecorded(stored);
    const epochs =
      stored.target_kind === 'workflow'
        ? await this.#epochRows(invocationId)
        : [];
    // An earlier epoch's result leaves that epoch's digest on a row of a later
    // generation, so the epoch rows come last and decide a digest found in both.
    const consumedPermits = [
      ...(typeof stored.permit_digest === 'string' &&
      SHA256_HEX.test(stored.permit_digest) &&
      stored.permit_consumed_at !== null
        ? [
            {
              digest: stored.permit_digest,
              consumedAt: stored.permit_consumed_at,
              permitGeneration: stored.permit_generation,
              dispatchEpoch: currentDispatchEpoch(
                stored.permit_generation,
                epochs,
              ),
            },
          ]
        : []),
      ...epochs.map((epoch) => ({
        digest: epoch.permit_digest,
        consumedAt: epoch.permit_consumed_at,
        permitGeneration: epoch.permit_generation,
        dispatchEpoch: epoch.dispatch_epoch,
      })),
    ];
    if (consumedPermits.length === 0)
      throw new RemoteStepRefusal(409, PERMIT_NOT_CONSUMED);
    const presentedDigest = await sha256Hex(rawPermit);
    let permit: (typeof consumedPermits)[number] | undefined;
    for (const candidate of consumedPermits)
      if (await credentialsMatch(presentedDigest, candidate.digest))
        permit = candidate;
    if (!permit)
      throw new RemoteStepRefusal(403, 'remote step permit is invalid');
    const { consumedAt, permitGeneration } = permit;
    const presentedEpoch =
      stored.target_kind === 'workflow'
        ? { dispatchEpoch: permit.dispatchEpoch }
        : {};
    const resultDigest = await sha256Hex(resultJson);
    const quiescenceDigest = await sha256Hex(evidenceJson);
    const replay = (row: JournalRow) => {
      if (
        row.result_json !== resultJson ||
        row.result_digest !== resultDigest ||
        row.quiescence_digest !== quiescenceDigest ||
        !positiveTime(row.executor_quiescent_at)
      )
        throw new RemoteStepRefusal(409, 'remote step result conflicts');
      return {
        kind: 'replay' as const,
        resultJson,
        resultDigest,
        ...presentedEpoch,
      };
    };
    if (stored.result_json !== null) return replay(stored);
    assertWorkflowResultDeadline(stored, this.#now());
    if ('targetKind' in invocation) {
      if (!this.#verifyWorkflowCompletion)
        throw new RemoteStepRefusal(
          503,
          'workflow remote step completion is unavailable',
        );
      await this.#verifyWorkflowCompletion({
        invocation,
        rawPermit,
        resultJson,
        evidenceJson,
        dispatchEpoch: permit.dispatchEpoch,
        permitGeneration,
      });
    } else {
      await this.#verifyCompletion({
        invocation,
        rawPermit,
        resultJson,
        evidenceJson,
      });
    }
    const requiresOpenRun =
      stored.target_kind === 'workflow' &&
      (await this.holdsClose(stored.workflow_id));
    const now = this.#now();
    const openRunSql = `EXISTS (SELECT 1 FROM "${invocation.tablePrefix}mastra_workflow_snapshot"
            WHERE workflow_name = ? AND run_id = ? AND ${SNAPSHOT_EXECUTION_OPEN_SQL})`;
    const run = [invocation.workflowId, invocation.runId];
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET result_json = ?, result_digest = ?, quiescence_digest = ?,
            executor_quiescent_at = ?, status = 'result-retained',
            permit_digest = COALESCE(permit_digest, ?),
            permit_consumed_at = COALESCE(permit_consumed_at, ?),
            write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND result_json IS NULL AND status = 'dispatched'
          AND ((permit_digest = ? AND permit_consumed_at IS NOT NULL)
            OR EXISTS (SELECT 1 FROM ${REMOTE_STEP_EPOCH_TABLE} e
              WHERE e.invocation_id = ${REMOTE_STEP_TABLE}.invocation_id
                AND e.permit_digest = ?))
          AND (target_kind <> 'workflow' OR deadline_at > ?)
          ${requiresOpenRun ? `AND ${openRunSql}` : ''}
        RETURNING *`)
      .bind(
        resultJson,
        resultDigest,
        quiescenceDigest,
        now,
        presentedDigest,
        consumedAt,
        invocationId,
        presentedDigest,
        presentedDigest,
        now,
        ...(requiresOpenRun ? run : []),
      )
      .all();
    if (rowResult(result))
      return { kind: 'recorded', resultJson, resultDigest, ...presentedEpoch };
    const after = rowResult(
      await this.#db
        .prepare(`SELECT * FROM ${REMOTE_STEP_TABLE} WHERE invocation_id = ?`)
        .bind(invocationId)
        .all(),
    );
    if (!after)
      throw new RemoteStepRefusal(503, 'remote step result is unreadable');
    assertResultCanBeRecorded(after);
    assertWorkflowResultDeadline(after, now);
    if (requiresOpenRun && after.result_json === null) {
      const { results: runs } = await this.#db
        .prepare(`SELECT ${openRunSql} AS open`)
        .bind(...run)
        .all<{ open: number }>();
      if (runs[0]?.open !== 1)
        throw controlRefusal(
          'REMOTE_STEP_RUN_CLOSING',
          'remote step run is closing',
        );
    }
    return replay(after);
  }

  async readRetainedResult(
    invocationId: string,
  ): Promise<RecordedRemoteStepResult | undefined> {
    const row = await this.#getRow(invocationId);
    if (!row) return undefined;
    decodeAny(row);
    return this.#retainedResultFromRow(row);
  }

  async #retainedResultFromRow(
    row: JournalRow,
  ): Promise<RecordedRemoteStepResult | undefined> {
    const resultJson = row.result_json;
    const resultDigest = row.result_digest;
    const quiescenceDigest = row.quiescence_digest;
    const executorQuiescentAt = row.executor_quiescent_at;
    if (resultJson === null) return undefined;
    if (row.status === 'settled' || row.status === 'failed') return undefined;
    if (
      !['result-retained', 'resuming'].includes(row.status) ||
      row.permit_consumed_at === null ||
      typeof resultDigest !== 'string' ||
      !SHA256_HEX.test(resultDigest) ||
      typeof quiescenceDigest !== 'string' ||
      !SHA256_HEX.test(quiescenceDigest) ||
      !positiveTime(executorQuiescentAt)
    )
      throw new RemoteStepRefusal(503, 'remote step result is unreadable');
    try {
      boundedJsonBytes(resultJson);
    } catch {
      throw new RemoteStepRefusal(503, 'remote step result is unreadable');
    }
    if ((await sha256Hex(resultJson)) !== resultDigest)
      throw new RemoteStepRefusal(503, 'remote step result is unreadable');
    return {
      invocationId: row.invocation_id,
      resultJson,
      resultDigest,
      quiescenceDigest,
      executorQuiescentAt,
    };
  }

  async readNotificationOperation(
    invocationId: string,
  ): Promise<RemoteStepNotificationOperation | undefined> {
    const row = await this.#getRow(invocationId);
    if (!row) return undefined;
    decodeAny(row);
    return this.#notificationOperationFromRow(row);
  }

  async #notificationOperationFromRow(
    row: JournalRow,
  ): Promise<RemoteStepNotificationOperation | undefined> {
    const operation = decodeNotificationOperation(row);
    if (
      operation &&
      (await sha256Hex(operation.projectionJson)) !== operation.requestDigest
    )
      throw new RemoteStepRefusal(503, 'remote step operation is unreadable');
    return operation;
  }

  async prepareNotificationOperation(
    invocationId: string,
    operationId: string,
    input: Omit<NotificationOperationInput, 'id'>,
  ): Promise<RemoteStepNotificationOperation> {
    if (!isPathSafeId(operationId))
      throw new RemoteStepRefusal(400, 'remote step operation id is malformed');
    const stored = await this.#getRow(invocationId);
    const invocation =
      stored?.target_kind === 'agent' ? decode(stored) : undefined;
    if (stored && !invocation) decodeAny(stored);
    const retained = stored
      ? await this.#retainedResultFromRow(stored)
      : undefined;
    if (
      !stored ||
      !invocation ||
      invocation.status !== 'result-retained' ||
      !retained
    )
      throw new RemoteStepRefusal(409, 'remote step result is unavailable');
    const operationKey = await sha256Hex(
      JSON.stringify([
        invocation.deploymentId,
        invocation.invocationId,
        invocation.startToken,
        invocation.stepPath,
        invocation.suspendedAt,
        invocation.resumeCount ?? -1,
        operationId,
      ]),
    );
    const notificationId = operationKey;
    const request = { ...input, id: notificationId };
    const projection = await projectNotificationOperation(request);
    const requestJson = JSON.stringify(request);
    if (
      new TextEncoder().encode(requestJson).length >
        MAX_REMOTE_STEP_REQUEST_BYTES ||
      new TextEncoder().encode(projection.requestJson).length >
        MAX_REMOTE_STEP_REQUEST_BYTES
    )
      throw new RemoteStepRefusal(
        400,
        'remote step operation exceeds its limit',
      );
    const existing = await this.#notificationOperationFromRow(stored);
    if (existing) {
      if (
        existing.operationKey !== operationKey ||
        existing.requestJson !== requestJson ||
        existing.projectionJson !== projection.requestJson ||
        existing.requestDigest !== projection.requestDigest
      )
        throw new RemoteStepRefusal(409, 'remote step operation changed');
      return existing;
    }
    const result = rowResult(
      await this.#db
        .prepare(`UPDATE ${REMOTE_STEP_TABLE}
      SET operation_key = ?, operation_id = ?, notification_id = ?,
        notification_request_json = ?, notification_projection_version = ?,
        notification_projection_json = ?, notification_request_digest = ?,
        operation_state = 'prepared',
        write_revision = write_revision + 1, write_generation = write_generation + 1
      WHERE invocation_id = ? AND target_kind = 'agent'
        AND status = 'result-retained' AND operation_state IS NULL
        AND principal_json = ? AND start_token = ? AND result_digest = ?
        AND write_revision = ? AND write_generation = ?
      RETURNING *`)
        .bind(
          operationKey,
          operationId,
          notificationId,
          requestJson,
          projection.version,
          projection.requestJson,
          projection.requestDigest,
          invocationId,
          JSON.stringify(invocation.principal),
          invocation.startToken,
          retained.resultDigest,
          stored.write_revision,
          stored.write_generation,
        )
        .all(),
    );
    if (result)
      return decodeNotificationOperation(
        result,
      ) as RemoteStepNotificationOperation;
    const after = await this.readNotificationOperation(invocationId);
    if (
      after?.operationKey === operationKey &&
      after.requestDigest === projection.requestDigest
    )
      return after;
    throw new RemoteStepRefusal(409, 'remote step operation changed');
  }

  async admitNotificationEffect(
    invocationId: string,
  ): Promise<RemoteStepNotificationOperation> {
    const stored = await this.#getRow(invocationId);
    if (!stored) throw new RemoteStepRefusal(404, 'invocation not found');
    const invocation = decode(stored);
    const operation = await this.#notificationOperationFromRow(stored);
    if (
      !operation ||
      !['prepared', 'effect-admitted'].includes(operation.state)
    )
      throw new RemoteStepRefusal(409, 'remote step operation is unavailable');
    if (operation.state === 'effect-admitted') return operation;
    const retained = await this.#retainedResultFromRow(stored);
    if (!retained || invocation.status !== 'result-retained')
      throw new RemoteStepRefusal(409, 'remote step result is unavailable');
    const { suspension, snapshot } = await this.#stableSnapshot(invocation);
    if (
      suspension.suspendedAt !== invocation.suspendedAt ||
      suspension.resumeCount !== invocation.resumeCount ||
      suspension.requestJson !== JSON.stringify(invocation.request) ||
      JSON.stringify(suspension.stepPath) !==
        JSON.stringify(invocation.stepPath)
    )
      throw new RemoteStepRefusal(409, 'remote step suspension changed');
    const now = this.#now();
    const base = [
      now,
      invocationId,
      invocation.deploymentId,
      invocation.tablePrefix,
      invocation.workflowId,
      invocation.agentId,
      invocation.threadId,
      invocation.resourceId,
      invocation.runId,
      invocation.startToken,
      JSON.stringify(invocation.principal),
      retained.resultDigest,
      operation.operationKey,
      operation.requestDigest,
      stored.write_revision,
      stored.write_generation,
      now,
      invocation.workflowId,
      invocation.runId,
      snapshot,
    ];
    const gate = await this.#admission(invocation, base.length);
    try {
      const row = rowResult(
        await this.#db
          .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET operation_state = 'effect-admitted', effect_admitted_at = ?,
          write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND deployment_id = ? AND table_prefix = ?
          AND workflow_id = ? AND agent_id = ? AND thread_id = ?
          AND resource_id = ? AND run_id = ? AND start_token = ?
          AND principal_json = ? AND result_digest = ?
          AND operation_key = ? AND notification_request_digest = ?
          AND write_revision = ? AND write_generation = ? AND deadline_at > ?
          AND target_kind = 'agent' AND status = 'result-retained'
          AND operation_state = 'prepared'
          AND EXISTS (SELECT 1 FROM "${invocation.tablePrefix}mastra_workflow_snapshot"
            WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
              AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
          AND ${gate.predicate} RETURNING *`)
          .bind(...base, ...gate.values)
          .all(),
      );
      if (row)
        return decodeNotificationOperation(
          row,
        ) as RemoteStepNotificationOperation;
    } catch (error) {
      const after = await this.readNotificationOperation(invocationId);
      if (
        after?.state === 'effect-admitted' &&
        after.operationKey === operation.operationKey &&
        after.requestDigest === operation.requestDigest
      )
        return after;
      throw error;
    }
    const after = await this.readNotificationOperation(invocationId);
    if (
      after?.state === 'effect-admitted' &&
      after.operationKey === operation.operationKey &&
      after.requestDigest === operation.requestDigest
    )
      return after;
    throw new RemoteStepRefusal(409, 'remote step effect admission changed');
  }

  async recordNotificationReceipt(
    invocationId: string,
    receipt: {
      operationKey: string;
      notificationId: string;
      threadId: string;
      requestDigest: string;
    },
  ): Promise<RemoteStepNotificationOperation> {
    const stored = await this.#getRow(invocationId);
    if (!stored) throw new RemoteStepRefusal(404, 'invocation not found');
    decode(stored);
    const operation = await this.#notificationOperationFromRow(stored);
    if (
      operation?.state !== 'effect-admitted' ||
      receipt.operationKey !== operation.operationKey ||
      receipt.notificationId !== operation.notificationId ||
      receipt.threadId !== stored.thread_id ||
      receipt.requestDigest !== operation.requestDigest
    )
      throw new RemoteStepRefusal(
        409,
        'remote step notification receipt changed',
      );
    const row = rowResult(
      await this.#db
        .prepare(`UPDATE ${REMOTE_STEP_TABLE}
      SET operation_state = 'receipt-recorded', receipt_recorded_at = ?,
        write_revision = write_revision + 1, write_generation = write_generation + 1
      WHERE invocation_id = ? AND status = 'result-retained'
        AND operation_state = 'effect-admitted' AND operation_key = ?
        AND notification_id = ? AND notification_request_digest = ?
        AND result_digest = ? AND write_revision = ? AND write_generation = ?
        AND EXISTS (SELECT 1 FROM "${stored.table_prefix}${NOTIFICATION_OPERATION_RECEIPTS_TABLE}"
          WHERE operation_key = ? AND request_digest = ?
            AND thread_id = ? AND notification_id = ?)
      RETURNING *`)
        .bind(
          this.#now(),
          invocationId,
          operation.operationKey,
          operation.notificationId,
          operation.requestDigest,
          stored.result_digest,
          stored.write_revision,
          stored.write_generation,
          operation.operationKey,
          operation.requestDigest,
          stored.thread_id,
          operation.notificationId,
        )
        .all(),
    );
    if (row)
      return decodeNotificationOperation(
        row,
      ) as RemoteStepNotificationOperation;
    throw new RemoteStepRefusal(
      409,
      'remote step notification receipt changed',
    );
  }

  async admitNotificationResume(invocationId: string): Promise<string> {
    const stored = await this.#getRow(invocationId);
    if (!stored) throw new RemoteStepRefusal(404, 'invocation not found');
    const invocation = decode(stored);
    const operation = await this.#notificationOperationFromRow(stored);
    if (
      operation?.state !== 'receipt-recorded' ||
      invocation.status !== 'result-retained'
    )
      throw new RemoteStepRefusal(
        409,
        'remote step continuation is unavailable',
      );
    const retained = await this.#retainedResultFromRow(stored);
    if (!retained)
      throw new RemoteStepRefusal(409, 'remote step result is unavailable');
    const { suspension, snapshot } = await this.#stableSnapshot(invocation);
    if (
      suspension.suspendedAt !== invocation.suspendedAt ||
      suspension.resumeCount !== invocation.resumeCount ||
      suspension.requestJson !== JSON.stringify(invocation.request) ||
      JSON.stringify(suspension.stepPath) !==
        JSON.stringify(invocation.stepPath)
    )
      throw new RemoteStepRefusal(409, 'remote step suspension changed');
    const now = this.#now();
    const owner = crypto.randomUUID();
    const base = [
      owner,
      now + 60_000,
      now,
      invocationId,
      invocation.deploymentId,
      invocation.tablePrefix,
      invocation.workflowId,
      invocation.agentId,
      invocation.threadId,
      invocation.resourceId,
      invocation.runId,
      invocation.startToken,
      JSON.stringify(invocation.principal),
      retained.resultDigest,
      operation.operationKey,
      operation.requestDigest,
      stored.write_revision,
      stored.write_generation,
      now,
      invocation.workflowId,
      invocation.runId,
      snapshot,
    ];
    const gate = await this.#admission(invocation, base.length);
    const row = rowResult(
      await this.#db
        .prepare(`UPDATE ${REMOTE_STEP_TABLE}
      SET status = 'resuming', resume_lease_owner = ?, resume_lease_expires_at = ?,
        operation_state = 'resume-admitted', resume_admitted_at = ?,
        write_revision = write_revision + 1, write_generation = write_generation + 1
      WHERE invocation_id = ? AND deployment_id = ? AND table_prefix = ?
        AND workflow_id = ? AND agent_id = ? AND thread_id = ?
        AND resource_id = ? AND run_id = ? AND start_token = ?
        AND principal_json = ? AND result_digest = ? AND operation_key = ?
        AND notification_request_digest = ? AND write_revision = ?
        AND write_generation = ? AND deadline_at > ?
        AND operation_state = 'receipt-recorded' AND status = 'result-retained'
        AND receipt_recorded_at IS NOT NULL AND resume_admitted_at IS NULL
        AND EXISTS (SELECT 1 FROM "${invocation.tablePrefix}mastra_workflow_snapshot"
          WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
            AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
        AND ${gate.predicate} RETURNING invocation_id`)
        .bind(...base, ...gate.values)
        .all(),
    );
    if (!row)
      throw new RemoteStepRefusal(409, 'remote step continuation changed');
    return owner;
  }

  async claimWorkflowResume(
    invocationId: string,
    leaseMs: number,
    expectedMutationEpoch?: number,
  ): Promise<string> {
    if (
      !isPathSafeId(invocationId) ||
      !Number.isSafeInteger(leaseMs) ||
      leaseMs < 1 ||
      leaseMs > 60_000
    )
      throw new RemoteStepRefusal(400, 'remote step resume claim is malformed');
    const stored = await this.#getRow(invocationId);
    if (stored?.target_kind !== 'workflow')
      throw new RemoteStepRefusal(404, 'invocation not found');
    const invocation = decodeWorkflow(stored);
    if (invocation.status !== 'result-retained')
      throw new RemoteStepRefusal(409, 'remote step result is unavailable');
    const retained = await this.#retainedResultFromRow(stored);
    if (!retained)
      throw new RemoteStepRefusal(409, 'remote step result is unavailable');
    const { suspension, snapshot, state } =
      await this.#stableSnapshot(invocation);
    if (state.kind !== 'result')
      throw new RemoteStepRefusal(409, 'remote step suspension changed');
    const currentPayload = record(
      record(state.summary.suspendPayload)?.[suspension.stepPath.join('.')],
    );
    if (
      suspension.stepPath.length !== 1 ||
      suspension.stepPath[0]?.includes('.') ||
      (currentPayload && MASTRA_WORKFLOW_META_KEY in currentPayload) ||
      JSON.stringify(suspension.stepPath) !==
        JSON.stringify(invocation.stepPath) ||
      suspension.suspendedAt !== invocation.suspendedAt ||
      suspension.resumeCount !== invocation.resumeCount ||
      suspension.requestJson !== stored.request_json ||
      (await sha256Hex(stored.request_json)) !== invocation.requestDigest
    )
      throw new RemoteStepRefusal(409, 'remote step suspension changed');
    await this.#ensureControl();
    const now = this.#now();
    if ((state.summary.deadlineAt ?? invocation.deadlineAt) <= now)
      throw new RemoteStepRefusal(409, 'remote step deadline elapsed');
    const owner = crypto.randomUUID();
    const base = [
      owner,
      now + leaseMs,
      invocationId,
      invocation.deploymentId,
      invocation.tablePrefix,
      invocation.workflowId,
      invocation.runId,
      invocation.startToken,
      JSON.stringify(invocation.principal),
      stored.step_path,
      invocation.suspendedAt,
      stored.resume_count,
      stored.request_json,
      invocation.requestDigest,
      retained.resultDigest,
      invocation.permitGeneration,
      invocation.permitEpoch ?? null,
      stored.write_revision,
      stored.write_generation,
      now,
      invocation.workflowId,
      invocation.runId,
      snapshot,
    ];
    const gate = await this.#admission(invocation, base.length);
    assertMutationEpoch(gate.observed, expectedMutationEpoch);
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET status = 'resuming', resume_lease_owner = ?, resume_lease_expires_at = ?,
          write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND target_kind = 'workflow' AND operation_state IS NULL
          AND deployment_id = ? AND table_prefix = ? AND workflow_id = ? AND run_id = ?
          AND start_token = ? AND principal_json = ? AND step_path = ?
          AND suspended_at = ? AND resume_count = ? AND request_json = ? AND request_digest = ?
          AND result_digest = ? AND permit_generation = ? AND permit_epoch IS ?
          AND write_revision = ? AND write_generation = ? AND deadline_at > ?
          AND status = 'result-retained' AND NOT ${heldSql(REMOTE_STEP_TABLE)}
          AND EXISTS (SELECT 1 FROM "${invocation.tablePrefix}mastra_workflow_snapshot"
            WHERE workflow_name = ? AND run_id = ? AND snapshot = ?
              AND ${SNAPSHOT_EXECUTION_OPEN_SQL})
          AND ${gate.predicate} RETURNING invocation_id`)
      .bind(...base, ...gate.values)
      .all();
    if (!rowResult(result)) {
      if ((await this.#hostControl(invocationId)).held)
        throw controlRefusal('REMOTE_STEP_HELD', INVOCATION_HELD);
      throw new RemoteStepRefusal(409, 'remote step resume is claimed');
    }
    return owner;
  }

  async settleWorkflowAfterResume(
    invocationId: string,
    leaseOwner: string,
    witnessed: RunSummary,
  ): Promise<'applied' | 'terminal-not-success' | 'unresolved'> {
    if (!isPathSafeId(invocationId) || !isPathSafeId(leaseOwner))
      throw new RemoteStepRefusal(400, 'remote step resume claim is malformed');
    const stored = await this.#getRow(invocationId);
    if (stored?.target_kind !== 'workflow')
      throw new RemoteStepRefusal(404, 'invocation not found');
    const invocation = decodeWorkflow(stored);
    // An invocation is claimed at most once, so a settlement made after the
    // lease expired is the outcome of this claim.
    const recorded = settledResumeOutcome(stored);
    if (recorded) return recorded;
    if (
      invocation.status !== 'resuming' ||
      stored.resume_lease_owner !== leaseOwner
    )
      throw new RemoteStepRefusal(409, 'remote step resume claim changed');
    const retained = await this.#retainedResultFromRow(stored);
    if (!retained)
      throw new RemoteStepRefusal(503, 'remote step result is unreadable');
    const start = await this.#execution(invocation, invocation.principal);
    if (start.execution.startToken !== invocation.startToken)
      throw new RemoteStepRefusal(409, 'remote step run generation changed');
    const current = await this.#runtime.authoritativeStatus(
      invocation.workflowId,
      invocation.runId,
    );
    if (!current || current.runId !== invocation.runId)
      throw new RemoteStepRefusal(503, 'remote step outcome is unreadable');
    const key = invocation.stepPath.join('.');
    const same =
      current.status === 'suspended' &&
      current.suspended?.some(
        (path) => JSON.stringify(path) === JSON.stringify(invocation.stepPath),
      ) &&
      current.suspendedAt?.[key] === invocation.suspendedAt &&
      current.resumeCount?.[key] === invocation.resumeCount;
    if (same || JSON.stringify(witnessed) !== JSON.stringify(current))
      return 'unresolved';
    const outcome =
      current.status === 'success' || current.status === 'suspended'
        ? 'applied'
        : [
              'failed',
              'tripwire',
              'canceled',
              'bailed',
              'skipped',
              'cancelled',
              'timed_out',
            ].includes(current.status)
          ? 'terminal-not-success'
          : 'unresolved';
    if (outcome === 'unresolved') return outcome;
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET status = ?, resume_lease_owner = NULL, resume_lease_expires_at = NULL,
          settled_at = ?, settlement_outcome = ?,
          write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND target_kind = 'workflow' AND operation_state IS NULL
          AND status = 'resuming' AND resume_lease_owner = ?
          AND deployment_id = ? AND table_prefix = ? AND workflow_id = ? AND run_id = ?
          AND start_token = ? AND principal_json = ? AND permit_generation = ? AND permit_epoch IS ?
          AND result_digest = ? AND write_revision = ? AND write_generation = ?
        RETURNING invocation_id`)
      .bind(
        outcome === 'applied' ? 'settled' : 'failed',
        this.#now(),
        outcome,
        invocationId,
        leaseOwner,
        invocation.deploymentId,
        invocation.tablePrefix,
        invocation.workflowId,
        invocation.runId,
        invocation.startToken,
        JSON.stringify(invocation.principal),
        invocation.permitGeneration,
        invocation.permitEpoch ?? null,
        retained.resultDigest,
        stored.write_revision,
        stored.write_generation,
      )
      .all();
    if (!rowResult(result)) {
      const settled = settledResumeOutcome(await this.#getRow(invocationId));
      if (settled) return settled;
      throw new RemoteStepRefusal(409, 'remote step resume claim changed');
    }
    return outcome;
  }

  async claimResume(invocationId: string, leaseMs: number): Promise<string> {
    if (
      !isPathSafeId(invocationId) ||
      !Number.isSafeInteger(leaseMs) ||
      leaseMs < 1 ||
      leaseMs > 60_000
    )
      throw new RemoteStepRefusal(400, 'remote step resume claim is malformed');
    const invocation = await this.get(invocationId);
    if (!invocation) throw new RemoteStepRefusal(404, 'invocation not found');
    if (invocation.status !== 'result-retained')
      throw new RemoteStepRefusal(409, 'remote step result is unavailable');
    const start = await this.#execution(invocation, invocation.principal);
    if (start.execution.startToken !== invocation.startToken)
      throw new RemoteStepRefusal(409, 'remote step run generation changed');
    if (!(await this.readRetainedResult(invocationId)))
      throw new RemoteStepRefusal(409, 'remote step result is unavailable');
    const now = this.#now();
    const owner = crypto.randomUUID();
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET status = 'resuming', resume_lease_owner = ?, resume_lease_expires_at = ?,
            write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND operation_state IS NULL
          AND deployment_id = ? AND table_prefix = ?
          AND workflow_id = ? AND agent_id = ? AND thread_id = ?
          AND resource_id = ? AND run_id = ? AND start_token = ?
          AND permit_generation = ? AND permit_epoch IS ?
          AND result_digest IS NOT NULL
          AND status = 'result-retained'
        RETURNING invocation_id`)
      .bind(
        owner,
        now + leaseMs,
        invocationId,
        invocation.deploymentId,
        invocation.tablePrefix,
        invocation.workflowId,
        invocation.agentId,
        invocation.threadId,
        invocation.resourceId,
        invocation.runId,
        invocation.startToken,
        invocation.permitGeneration,
        invocation.permitEpoch ?? null,
      )
      .all();
    if (!rowResult(result))
      throw new RemoteStepRefusal(409, 'remote step resume is claimed');
    return owner;
  }

  async settleAfterResume(
    invocationId: string,
    leaseOwner: string,
    witnessed?: RunSummary,
  ): Promise<
    | 'retry'
    | 'applied'
    | 'terminal-not-success'
    | 'deadline-expired'
    | 'advanced-without-proof'
  > {
    if (!isPathSafeId(invocationId) || !isPathSafeId(leaseOwner))
      throw new RemoteStepRefusal(400, 'remote step resume claim is malformed');
    const invocation = await this.get(invocationId);
    if (invocation?.status !== 'resuming')
      throw new RemoteStepRefusal(409, 'remote step resume claim changed');
    const start = await this.#execution(invocation, invocation.principal);
    if (start.execution.startToken !== invocation.startToken)
      throw new RemoteStepRefusal(409, 'remote step run generation changed');
    const current = await this.#runtime.authoritativeStatus(
      invocation.workflowId,
      invocation.runId,
    );
    if (!current || current.runId !== invocation.runId)
      throw new RemoteStepRefusal(503, 'remote step outcome is unreadable');
    const same = (summary: RunSummary) => {
      if (summary.status !== 'suspended') return false;
      const key = invocation.stepPath.join('.');
      const pathPresent = summary.suspended?.some(
        (path) => JSON.stringify(path) === JSON.stringify(invocation.stepPath),
      );
      const suspended = record(record(summary.suspendPayload)?.[key]);
      const tool = record(suspended?.toolCallSuspended);
      return (
        pathPresent === true &&
        summary.suspendedAt?.[key] === invocation.suspendedAt &&
        summary.resumeCount?.[key] === invocation.resumeCount &&
        suspended?.type === 'suspension' &&
        tool?.remoteStep === REMOTE_STEP_MARKER &&
        JSON.stringify(tool.request) === JSON.stringify(invocation.request)
      );
    };
    const sameObservedOutcome = (left: RunSummary, right: RunSummary) =>
      left.runId === right.runId &&
      left.status === right.status &&
      ((left.status === 'success' &&
        JSON.stringify(left.result) === JSON.stringify(right.result)) ||
        (left.status === 'suspended' &&
          JSON.stringify(left.suspended) === JSON.stringify(right.suspended) &&
          JSON.stringify(left.suspendedAt) ===
            JSON.stringify(right.suspendedAt) &&
          JSON.stringify(left.resumeCount) ===
            JSON.stringify(right.resumeCount) &&
          JSON.stringify(left.suspendPayload) ===
            JSON.stringify(right.suspendPayload)));
    let outcome:
      | 'retry'
      | 'applied'
      | 'terminal-not-success'
      | 'deadline-expired'
      | 'advanced-without-proof';
    if (same(current))
      outcome =
        this.#now() >= invocation.deadlineAt ? 'deadline-expired' : 'retry';
    else if (current.status === 'suspended' || current.status === 'success')
      outcome =
        witnessed && sameObservedOutcome(witnessed, current) && !same(witnessed)
          ? 'applied'
          : 'advanced-without-proof';
    else if (
      [
        'failed',
        'tripwire',
        'canceled',
        'bailed',
        'skipped',
        'cancelled',
        'timed_out',
      ].includes(current.status)
    )
      outcome = 'terminal-not-success';
    else
      throw new RemoteStepRefusal(503, 'remote step outcome is still changing');
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET status = ?, resume_lease_owner = NULL, resume_lease_expires_at = NULL,
            settled_at = ?, settlement_outcome = ?, write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND status = 'resuming'
          AND resume_lease_owner = ? AND permit_generation = ?
          AND permit_epoch IS ? AND start_token = ?
          AND deployment_id = ? AND table_prefix = ? AND workflow_id = ?
          AND agent_id = ? AND thread_id = ? AND resource_id = ? AND run_id = ?
        RETURNING invocation_id`)
      .bind(
        outcome === 'retry'
          ? 'result-retained'
          : outcome === 'applied'
            ? 'settled'
            : 'failed',
        outcome === 'retry' ? null : this.#now(),
        outcome === 'retry' ? null : outcome,
        invocationId,
        leaseOwner,
        invocation.permitGeneration,
        invocation.permitEpoch ?? null,
        invocation.startToken,
        invocation.deploymentId,
        invocation.tablePrefix,
        invocation.workflowId,
        invocation.agentId,
        invocation.threadId,
        invocation.resourceId,
        invocation.runId,
      )
      .all();
    if (!rowResult(result))
      throw new RemoteStepRefusal(409, 'remote step resume claim changed');
    return outcome;
  }

  async nextNotificationRecoveryBatch(limit: number): Promise<string[]> {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 100)
      throw new RemoteStepRefusal(
        400,
        'notification recovery limit is malformed',
      );
    await this.initialize();
    const definition = record(
      await this.#db
        .prepare('SELECT sql FROM sqlite_schema WHERE type = ? AND name = ?')
        .bind('table', REMOTE_STEP_NOTIFICATION_CURSOR_TABLE)
        .all(),
    )?.results;
    if (
      !Array.isArray(definition) ||
      definition.length !== 1 ||
      record(definition[0])?.sql !== REMOTE_STEP_NOTIFICATION_CURSOR_SQL
    )
      throw new RemoteStepRefusal(
        503,
        'notification recovery cursor is unreadable',
      );
    await this.#db
      .prepare(`INSERT OR IGNORE INTO ${REMOTE_STEP_NOTIFICATION_CURSOR_TABLE}
        (deployment_id, table_prefix, version, after_invocation_id)
        VALUES (?, ?, 1, '')`)
      .bind(this.#deploymentId, this.#tablePrefix)
      .run();
    const cursorRows = record(
      await this.#db
        .prepare(`SELECT version, after_invocation_id
          FROM ${REMOTE_STEP_NOTIFICATION_CURSOR_TABLE}
          WHERE deployment_id = ? AND table_prefix = ?`)
        .bind(this.#deploymentId, this.#tablePrefix)
        .all(),
    )?.results;
    const cursor =
      Array.isArray(cursorRows) && cursorRows.length === 1
        ? record(cursorRows[0])
        : undefined;
    const after = cursor?.after_invocation_id;
    if (
      cursor?.version !== 1 ||
      typeof after !== 'string' ||
      (after !== '' && !isPathSafeId(after))
    )
      throw new RemoteStepRefusal(
        503,
        'notification recovery cursor is unreadable',
      );
    const scan = async (afterInvocationId: string) => {
      const values = record(
        await this.#db
          .prepare(`SELECT invocation_id FROM ${REMOTE_STEP_TABLE}
            INDEXED BY ${REMOTE_STEP_OPERATION_INDEX}
            WHERE invocation_id > ? AND deployment_id = ? AND table_prefix = ?
              AND target_kind = 'agent'
              AND status IN ('result-retained', 'resuming')
              AND operation_state IN ('prepared', 'effect-admitted',
                'receipt-recorded', 'resume-admitted', 'unresolved')
            ORDER BY invocation_id LIMIT ?`)
          .bind(afterInvocationId, this.#deploymentId, this.#tablePrefix, limit)
          .all(),
      )?.results;
      if (
        !Array.isArray(values) ||
        values.some((value) => !isPathSafeId(record(value)?.invocation_id))
      )
        throw new RemoteStepRefusal(
          503,
          'notification recovery scan is unreadable',
        );
      return values.map((value) => record(value)?.invocation_id as string);
    };
    let ids = await scan(after);
    if (ids.length === 0 && after !== '') ids = await scan('');
    const next = ids.at(-1) ?? '';
    const advanced = record(
      await this.#db
        .prepare(`UPDATE ${REMOTE_STEP_NOTIFICATION_CURSOR_TABLE}
          SET after_invocation_id = ?
          WHERE deployment_id = ? AND table_prefix = ? AND version = 1
            AND after_invocation_id = ?
          RETURNING after_invocation_id`)
        .bind(next, this.#deploymentId, this.#tablePrefix, after)
        .all(),
    )?.results;
    if (!Array.isArray(advanced) || advanced.length !== 1)
      throw new RemoteStepRefusal(409, 'notification recovery cursor changed');
    return ids;
  }

  async recoverableResults(
    limit: number,
    afterInvocationId = '',
  ): Promise<{ invocationIds: string[]; nextCursor?: string }> {
    if (
      !Number.isSafeInteger(limit) ||
      limit < 1 ||
      limit > 100 ||
      (afterInvocationId !== '' && !isPathSafeId(afterInvocationId))
    )
      throw new RemoteStepRefusal(
        400,
        'remote step recovery limit is malformed',
      );
    const now = this.#now();
    const rows = record(
      await this.#db
        .prepare(`SELECT invocation_id, status, resume_lease_expires_at
        FROM ${REMOTE_STEP_TABLE} INDEXED BY ${REMOTE_STEP_RECOVERY_INDEX}
        WHERE invocation_id > ?
          AND target_kind = 'agent'
          AND operation_state IS NULL
          AND status IN ('result-retained', 'resuming')
        ORDER BY invocation_id LIMIT ?`)
        .bind(afterInvocationId, limit)
        .all(),
    )?.results;
    if (
      !Array.isArray(rows) ||
      rows.some(
        (row) =>
          !isPathSafeId(record(row)?.invocation_id) ||
          !['result-retained', 'resuming'].includes(
            record(row)?.status as string,
          ) ||
          (record(row)?.status === 'resuming' &&
            !positiveTime(record(row)?.resume_lease_expires_at)),
      )
    )
      throw new RemoteStepRefusal(
        503,
        'remote step recovery scan is unreadable',
      );
    const invocationIds = rows
      .filter((row) => {
        const value = record(row);
        return (
          value?.status === 'result-retained' ||
          (value?.status === 'resuming' &&
            positiveTime(value.resume_lease_expires_at) &&
            value.resume_lease_expires_at <= now)
        );
      })
      .map((row) => record(row)?.invocation_id as string);
    const last = rows.at(-1);
    return {
      invocationIds,
      ...(rows.length === limit && last
        ? { nextCursor: record(last)?.invocation_id as string }
        : {}),
    };
  }

  async reconcileResult(
    invocationId: string,
  ): Promise<
    | 'retry'
    | 'applied'
    | 'terminal-not-success'
    | 'deadline-expired'
    | 'advanced-without-proof'
    | 'pending-quiescence'
  > {
    const invocation = await this.get(invocationId);
    if (!invocation) throw new RemoteStepRefusal(404, 'invocation not found');
    if (invocation.status === 'resuming') return 'pending-quiescence';
    const owner = await this.claimResume(invocationId, 60_000);
    return this.settleAfterResume(invocationId, owner);
  }
}
