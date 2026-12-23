// SPDX-License-Identifier: Apache-2.0

import { REMOTE_STEP_TABLE } from './notification-predicate.js';

export const REMOTE_STEP_EPOCH_TABLE = 'flowsafe_remote_step_epochs';
export const REMOTE_STEP_HOLD_TABLE = 'flowsafe_remote_step_holds';
export const REMOTE_STEP_HELD_WORKFLOW_TABLE =
  'flowsafe_remote_step_held_workflows';
/** The stored scope of `hostHeldClose: true`. No workflow id can equal it. */
export const EVERY_WORKFLOW = '*';
export const REMOTE_STEP_HELD_TRIGGER = 'flowsafe_remote_step_held';
export const REMOTE_STEP_CUSTODY_TRIGGER = 'flowsafe_remote_step_custody';
export const MAX_REMOTE_STEP_DISPATCH_EPOCHS = 3;

/** A row is a consumed dispatch epoch that was fenced. */
export const REMOTE_STEP_EPOCH_TABLE_SQL = `CREATE TABLE ${REMOTE_STEP_EPOCH_TABLE} (
  invocation_id TEXT NOT NULL,
  permit_generation INTEGER NOT NULL CHECK (permit_generation > 0),
  dispatch_epoch INTEGER NOT NULL CHECK (dispatch_epoch BETWEEN 1 AND ${MAX_REMOTE_STEP_DISPATCH_EPOCHS}),
  permit_digest TEXT NOT NULL,
  permit_consumed_at INTEGER NOT NULL,
  fence_digest TEXT NOT NULL,
  fenced_at INTEGER NOT NULL,
  PRIMARY KEY (invocation_id, permit_generation),
  UNIQUE (invocation_id, dispatch_epoch)
)`;

/**
 * A `close` row records one invocation's part of a close settlement. It is
 * inserted already resolved, with both digests equal to the settlement digest.
 */
export const REMOTE_STEP_HOLD_TABLE_SQL = `CREATE TABLE ${REMOTE_STEP_HOLD_TABLE} (
  invocation_id TEXT NOT NULL,
  permit_generation INTEGER NOT NULL CHECK (permit_generation > 0),
  reason TEXT NOT NULL CHECK (reason IN ('external', 'close')),
  hold_digest TEXT NOT NULL,
  held_at INTEGER NOT NULL,
  outcome TEXT CHECK (outcome IN ('finalize', 'expire-no-effect', 'expire-settled-effect', 'cancel')),
  resolution_digest TEXT,
  resolved_at INTEGER,
  PRIMARY KEY (invocation_id, permit_generation, reason),
  CHECK ((outcome IS NULL) = (resolution_digest IS NULL) AND (outcome IS NULL) = (resolved_at IS NULL))
)`;

/**
 * The workflows the custody trigger covers. They are rows, so the trigger's
 * text is the same for every scope. Created only by a journal built with
 * `hostHeldClose`.
 */
export const REMOTE_STEP_HELD_WORKFLOW_TABLE_SQL = `CREATE TABLE ${REMOTE_STEP_HELD_WORKFLOW_TABLE} (workflow_id TEXT NOT NULL PRIMARY KEY)`;

/** Created by every journal. */
export const REMOTE_STEP_HELD_TRIGGER_SQL = `CREATE TRIGGER ${REMOTE_STEP_HELD_TRIGGER} BEFORE UPDATE ON ${REMOTE_STEP_TABLE}
WHEN NOT (OLD.status = 'dispatched' AND NEW.status = 'result-retained')
  AND EXISTS (SELECT 1 FROM ${REMOTE_STEP_HOLD_TABLE} h
    WHERE h.invocation_id = OLD.invocation_id AND h.reason = 'external' AND h.outcome IS NULL)
BEGIN SELECT RAISE(ABORT, 'remote step invocation is held'); END`;

/** Created only by a journal built with `hostHeldClose`. */
export const REMOTE_STEP_CUSTODY_TRIGGER_SQL = `CREATE TRIGGER ${REMOTE_STEP_CUSTODY_TRIGGER} BEFORE UPDATE OF status ON ${REMOTE_STEP_TABLE}
WHEN OLD.target_kind = 'workflow' AND OLD.status = 'dispatched' AND OLD.result_json IS NULL
  AND NEW.status = 'failed'
  AND (OLD.permit_consumed_at IS NOT NULL OR EXISTS (SELECT 1 FROM ${REMOTE_STEP_EPOCH_TABLE} e
    WHERE e.invocation_id = OLD.invocation_id))
  AND NOT EXISTS (SELECT 1 FROM ${REMOTE_STEP_HOLD_TABLE} h
    WHERE h.invocation_id = OLD.invocation_id AND h.permit_generation = OLD.permit_generation
      AND h.outcome IN ('expire-no-effect', 'expire-settled-effect', 'cancel'))
  AND EXISTS (SELECT 1 FROM ${REMOTE_STEP_HELD_WORKFLOW_TABLE} w
    WHERE w.workflow_id IN ('${EVERY_WORKFLOW}', OLD.workflow_id))
BEGIN SELECT RAISE(ABORT, 'remote step invocation awaits host settlement'); END`;

/** HTTP status of each coded refusal. */
export const REMOTE_STEP_CONTROL_REFUSALS = {
  REMOTE_STEP_EPOCH_CAP: 409,
  REMOTE_STEP_EPOCH_UNFENCED: 409,
  REMOTE_STEP_EPOCH_CHANGED: 409,
  REMOTE_STEP_FENCE_CONFLICT: 409,
  REMOTE_STEP_HELD: 409,
  REMOTE_STEP_HOLD_CONFLICT: 409,
  REMOTE_STEP_HOLD_NOT_FOUND: 404,
  REMOTE_STEP_FINALIZE_UNAVAILABLE: 409,
  REMOTE_STEP_RESULT_RETAINED: 409,
  REMOTE_STEP_CANCEL_EXPIRED: 409,
  REMOTE_STEP_RUN_CLOSING: 409,
  RUN_CLOSE_NOT_PENDING: 409,
  RUN_CLOSE_SETTLEMENT_MISMATCH: 409,
  RUN_CLOSE_SETTLEMENT_CONFLICT: 409,
} as const;

export type RemoteStepControlRefusalCode =
  keyof typeof REMOTE_STEP_CONTROL_REFUSALS;

export type RemoteStepHoldOutcome =
  | 'finalize'
  | 'expire-no-effect'
  | 'expire-settled-effect'
  | 'cancel';
export type RemoteStepSettlingOutcome = Exclude<
  RemoteStepHoldOutcome,
  'finalize'
>;

export interface RemoteStepHold {
  invocationId: string;
  permitGeneration: number;
  holdDigest: string;
  heldAt: number;
  resolution?: {
    outcome: RemoteStepHoldOutcome;
    digest: string;
    resolvedAt: number;
  };
  /**
   * Present when the invocation has a recorded result. With a settling
   * resolution, the run never received that result.
   */
  resultRecorded?: true;
}

export interface RemoteStepDispatchEpoch {
  dispatchEpoch: number;
  permitGeneration: number;
  fenceDigest: string;
  fencedAt: number;
}

/** An open invocation that stops its run closing or its step resuming. */
export interface RemoteStepCloseBlocker {
  invocationId: string;
  permitGeneration: number;
  dispatchEpoch: number;
  deadlineAt: number;
  stepPath: string[];
  externallyHeld: boolean;
}

export interface HeldCloseInvocation {
  invocationId: string;
  permitGeneration: number;
  dispatchEpoch: number;
  deadlineAt: number;
  /** The invocation's own deadline came first, so outcome `cancel` is refused. */
  expired: boolean;
}

export interface RemoteCloseSettlement {
  digest: string;
  invocations: readonly {
    invocationId: string;
    permitGeneration: number;
    outcome: RemoteStepSettlingOutcome;
  }[];
}

export type RemoteCloseSettlementResult = {
  kind: 'committed' | 'replay';
  status: 'cancelled' | 'timed_out';
  settlementDigest: string;
};

export interface RunClosePending {
  status: 'cancelled' | 'timed_out';
  requestedAt: number;
  runDeadlineAt?: number;
  invocations: HeldCloseInvocation[];
}

export interface RemoteClosePendingNotice extends RunClosePending {
  workflowId: string;
  runId: string;
  /** Lifecycle revision. With `runId`, and `stepDeadlineAt` when present, the host's duplicate key. */
  revision: number;
  /**
   * Present when the run is not closing: this step's suspension deadline is due
   * while its invocation is in custody. Hold and resolve the invocation; there
   * is no run close to settle.
   */
  stepDeadlineAt?: number;
}

/** May settle the close before it resolves. Delivery is at least once. */
export type RemoteClosePendingNotifier = (
  notice: RemoteClosePendingNotice,
  signal: AbortSignal,
) => Promise<void>;

/** What the run object needs from the journal. */
export interface RemoteStepCloseReader {
  /** Whether the host settles closes of any workflow. */
  readonly hostHeldClose: boolean;
  /** Whether the host settles closes of this workflow. */
  holdsClose(workflowId: string): Promise<boolean>;
  readCloseBlockers(
    workflowId: string,
    runId: string,
  ): Promise<RemoteStepCloseBlocker[]>;
  /** The external hold on one generation, open or resolved. */
  readHold(
    invocationId: string,
    permitGeneration: number,
  ): Promise<RemoteStepHold | undefined>;
  recordCloseSettlement(settlement: RemoteCloseSettlement): Promise<void>;
  readCloseSettlement(
    invocationId: string,
    permitGeneration: number,
  ): Promise<
    { outcome: RemoteStepSettlingOutcome; digest: string } | undefined
  >;
}

/** The stored form of a blocker under the lifecycle's accepted intent. */
export function heldCloseInvocation(
  blocker: RemoteStepCloseBlocker,
  lifecycle:
    | { transitionIntent?: Pick<RunClosePending, 'status' | 'requestedAt'> }
    | undefined,
): HeldCloseInvocation {
  const intent = lifecycle?.transitionIntent;
  if (!intent) throw new Error('held close requires a stored intent');
  return {
    invocationId: blocker.invocationId,
    permitGeneration: blocker.permitGeneration,
    dispatchEpoch: blocker.dispatchEpoch,
    deadlineAt: blocker.deadlineAt,
    expired:
      intent.status === 'timed_out' || blocker.deadlineAt <= intent.requestedAt,
  };
}

/**
 * Why a close settlement may not name `outcome` for a listed invocation, or
 * undefined when it may. `hold` is the external hold on the listed generation.
 */
export function closeSettlementRefusal(
  invocation: Pick<HeldCloseInvocation, 'expired'>,
  hold: Pick<RemoteStepHold, 'resolution'> | undefined,
  outcome: RemoteStepSettlingOutcome,
):
  | Extract<
      RemoteStepControlRefusalCode,
      'REMOTE_STEP_HELD' | 'RUN_CLOSE_SETTLEMENT_MISMATCH'
    >
  | undefined {
  if (hold && !hold.resolution) return 'REMOTE_STEP_HELD';
  const resolved = hold?.resolution?.outcome;
  // A settling outcome the host already recorded stands as evidence, so the expiry rule is not applied to it again.
  const legal =
    resolved === undefined || resolved === 'finalize'
      ? outcome !== 'cancel' || !invocation.expired
      : outcome === resolved;
  return legal ? undefined : 'RUN_CLOSE_SETTLEMENT_MISMATCH';
}
