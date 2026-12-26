// SPDX-License-Identifier: Apache-2.0
// Classic fetch-contract Durable Object (constructor(state, env) + fetch).
// Deliberately NOT `extends DurableObject` from 'cloudflare:workers': the
// classic contract needs no workers-only runtime import, so this module and
// everything under it load in node/vitest. Run state lives in D1, not DO
// storage — that is what lets a run started before a restart resume after
// one. Serialization of execution and lifecycle mutations on a single run is
// enforced by RunnerRuntime's per-run FIFO locks; routing one DO instance per run
// (idFromName(`${workflowId}:${runId}`)) makes those locks authoritative,
// since all traffic for a run lands on one instance. The object's alarm is
// reserved for settling a run whose execution leg stopped mid-step, for
// recovering run-owner claims that outlive an interrupted start, for the
// per-suspension deadlines of this run (suspension-deadline.ts), and for the
// host's close notices (remote-step-close-notice.ts); the duties share one
// wake, armed at the earliest due time.

import { AnswersInvalidError } from '../answer-schema.js';
import type {
  ApprovalAuditEvent,
  ApprovalAuditSink,
} from '../approval-api/contract.js';
import {
  decodeExecutionPrincipal,
  type ExecutionPrincipal,
  type ExecutionPrincipalKind,
  isExecutionPrincipalId,
  isExecutionPrincipalKind,
  isOwnedBy,
  samePrincipal,
} from '../approval-api/principal.js';
import type { ApprovalDatabase } from '../approval-api/types.js';
import { DURABLE_AGENTIC_LOOP_WORKFLOW_ID } from '../durable-agent-workflow-id.js';
import { readBoundedBody } from '../http-body.js';
import { errorMessageOf } from './cause-chain.js';
import type { DurableObjectRunnerState, WebSocketLike } from './cf-types.js';
import { newWebSocketPair, safeSend } from './cf-types.js';
import {
  ChildRunLedger,
  type ChildRunLedgerEntry,
} from './child-run-ledger.js';
import {
  assertChildRunKey,
  CHILD_RUN_CALL_TIMEOUT_MS,
  type ChildRunRefusalCode,
  ChildRunRefusedError,
  type ChildRunStartRequest,
  type ChildRunStartResult,
  type ChildRunTopology,
  type ChildrenResumeData,
  captureChildRunStart,
  childJsonDigest,
  deriveChildRunId,
  withChildRunHost,
  withinChildRunCall,
} from './child-runs.js';
import {
  isDatabaseBinding,
  verifyDurableObjectDeploymentIdentity,
  verifyDurableObjectDeploymentRequest,
} from './deployment-identity.js';
import { DoStatusError, doErrorResponse } from './do-error-response.js';
import {
  type D1RunExecutionIdentity,
  ExecutionFenceUnreadableError,
  isRunStartPendingError,
  MUTATION_EPOCH_HEADER,
  mutationEpochFromHeader,
  normalizeD1RunExecutionIdentity,
  normalizeRunExecutionIdentity,
  normalizeStartExecutionIdentity,
  normalizeStartIdentity,
  type RunExecutionIdentity,
  RunStartPendingError,
} from './execution-admission.js';
import { assertNoReservedExecutionContext } from './execution-context.js';
import {
  admitsRunStart,
  ExecutionFencedError,
  type ExecutionFenceReading,
  isExecutionFenceRefusal,
  readExecutionFence,
} from './execution-fence.js';
import { EXECUTION_PRINCIPAL_HEADER } from './execution-principal-header.js';
import { isDefinitiveInitialAdmissionRefusal } from './initial-admission-refusal.js';
import { ownDataCopy } from './own-data-copy.js';
import { isPathSafeId } from './path-safe-id.js';
import {
  type AuthorizeAnswer,
  answerQuestion,
  currentQuestions,
  deleteEarlyAnswer,
  expireQuestion,
  getQuestion,
  isQuestionFingerprint,
  isQuestionId,
  listQuestions,
  openQuestion,
  QUESTION_ANSWER_RESUME_KEY,
  type QuestionAnswerResumeData,
  type QuestionFingerprint,
  QuestionNotOpenError,
  type QuestionRecord,
  readEarlyAnswer,
  retainEarlyAnswer,
  sameQuestionSuspension,
  supersedeOpenQuestions,
  supersedeQuestion,
} from './questions.js';
import {
  REMOTE_STEP_CLOSE_CALL_TIMEOUT_MS,
  REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS,
  type RemoteStepCloseNotifier,
  type WorkflowRemoteStepHost,
  waitForSignal,
} from './remote-step-close-notice.js';
import {
  closeSettlementRefusal,
  type RemoteClosePendingNotice,
  type RemoteClosePendingNotifier,
  type RemoteCloseSettlement,
  type RemoteCloseSettlementResult,
  type RemoteStepCloseBlocker,
  type RemoteStepCloseReader,
} from './remote-step-control.js';
import {
  RemoteStepSettlementFencedError,
  WORKFLOW_REMOTE_STEP_MARKER,
  WORKFLOW_REMOTE_STEP_RESULT_KEY,
  type WorkflowRemoteStepContinuationReader,
  type WorkflowRemoteStepResumeData,
} from './remote-step-journal.js';
import {
  isSettlementDigest,
  lifecycleFromRequestContext,
  type RunCloseHold,
  RunCloseRefusedError,
  type RunLifecycleState,
  type RunTerminalStatus,
  runClosePending,
  terminalCleanupFor,
} from './run-lifecycle.js';
import {
  parseRunLineage,
  projectRunLineage,
  RUN_LINEAGE_CONTEXT_KEY,
  type RunLineage,
} from './run-lineage.js';
import {
  decodeRunRequester,
  RUN_REQUESTER_HEADER,
  type RunRequester,
} from './run-requester.js';
import {
  isDurableRunStatus,
  isTerminalRunStatus,
} from './run-terminal-state.js';
import {
  type AuthoritativeStartState,
  assertRunInputDepth,
  ChildAwaitResumeSchemaError,
  type ChildRunParent,
  currentWorkflowLeg,
  type InterruptedRunSettlement,
  InvalidRunRequestError,
  type PendingStartTerminal,
  parsePauseGeneration,
  parsePauseRunOptions,
  type RecoveredStart,
  type ResumeRunOptions,
  RunAlreadyExistsError,
  type RunCloseGuard,
  type RunLifecycleCas,
  type RunLifecycleTransitionResult,
  RunNotSuspendedError,
  RunnerRuntime,
  RunStateUnreadableError,
  type RunSummary,
  RunTerminalConflictError,
  type StartRunOptions,
  SuspensionChangedError,
  UnknownRunError,
} from './runtime.js';
import {
  resolveScheduleStartOwner,
  type ScheduleSourceStore,
  type ScheduleSourceWorkflowTarget,
} from './schedule-source.js';
import {
  captureReservation,
  type StartReservationReading,
  sameReservationIdentity,
} from './start-reservation-contract.js';
import {
  dueSuspensionDeadline,
  hasInvalidChildAwait,
  isReadableRunSummary,
  isSuspensionDeadlineDue,
  MAX_SUSPENSION_DEADLINE_ATTEMPTS,
  MAX_SUSPENSION_DEADLINES_PER_RUN,
  mergeSuspensionDeadlines,
  nextSuspensionDeadlineAt,
  ownSuspensionDeadlines,
  parseSuspensionDeadlineRecord,
  type RejectedSuspensionDeadline,
  SUSPENSION_DEADLINE_PRINCIPAL_ID,
  SUSPENSION_DEADLINE_STORAGE_KEY,
  SUSPENSION_TIMEOUT_RESUME_KEY,
  type SuspensionDeadlineEntry,
  type SuspensionDeadlineRecord,
  type SuspensionTimeoutResumeData,
  suspensionDeadlinesOf,
  suspensionTimeoutResumeData,
  suspensionTimerSteps,
  tombstoned,
} from './suspension-deadline.js';
import {
  CHILDREN_RESUME_KEY,
  childAwaitForStep,
  suspensionKindsOf,
} from './suspension-kinds.js';
import type { SnapshotDatabase } from './workflow-snapshot-row.js';

export interface DurableObjectRunOwner {
  readonly kind: ExecutionPrincipalKind;
  readonly id: string;
}

export interface DurableObjectRunOwnershipStore {
  owner(
    kind: 'run' | 'schedule' | 'thread' | 'resource',
    resourceId: string,
  ): Promise<DurableObjectRunOwner | undefined>;
  reservedOwner?(
    kind: 'run',
    resourceId: string,
  ): Promise<DurableObjectRunOwner | undefined>;
  reserveAll(
    claims: readonly { kind: 'run'; resourceId: string }[],
    owner: DurableObjectRunOwner,
    token: string,
  ): Promise<boolean>;
  settleReservation(
    token: string,
    release: readonly { kind: 'run'; resourceId: string }[],
  ): Promise<void>;
  release?(
    kind: 'run',
    resourceId: string,
    owner: DurableObjectRunOwner,
  ): Promise<boolean>;
}

export interface ChildRunStartParent extends ChildRunParent {
  readonly owner: ExecutionPrincipal;
}

export type BeforeStartChild = (
  parent: ChildRunStartParent,
  request: ChildRunStartRequest,
) => boolean | Promise<boolean>;

export type WorkflowVersion = (
  workflowId: string,
) => string | undefined | Promise<string | undefined>;

export interface DurableObjectRunLifecycleHooks {
  childRunTopology?: ChildRunTopology;
  authorizeChildStart?: (
    parent: ChildRunStartParent,
    request: ChildRunStartRequest,
    mutationEpoch: number | undefined,
  ) => Promise<void>;
  beforeStartChild?: BeforeStartChild;
  workflowVersion?: WorkflowVersion;
  /** Write question notification intents when the host has a human notification drain. */
  humanNotifications?: boolean;
  /** Recheck a stored submission using the submitter's current role. */
  authorizeAnswer?: AuthorizeAnswer;
  /** Receive audit events for discarded early answers. */
  audit?: ApprovalAuditSink;
  abandonApprovals(
    workflowId: string,
    runId: string,
    status: 'cancelled' | 'timed_out',
  ): Promise<void>;
  discardScheduleDispatch?(
    scheduleId: string,
    dispatchId: string,
    runId: string,
  ): Promise<void>;
  /**
   * Reconcile the approvals of a run at a boundary the object reached on its
   * own, with no host request to reconcile them (docs/do-runner-design.md,
   * "Approvals the run object files"). Called under the object's operation
   * lock with an authoritative summary: from its alarm, and from the resume
   * route when the runtime refuses a resume because its step moved to
   * another suspension. Skip steps identified by `summary.suspensionKinds`
   * or `summary.suspensionTimers` when filing approvals.
   *
   * After a suspension-deadline resume it is called whatever the run did next,
   * so `summary` need not be suspended, and `ended` names the suspension that
   * resume ended, which nothing can decide any more. An implementation
   * honours `ended` by superseding each open record whose step, `suspendedAt`
   * and `resumeCount` equal it exactly, counting a record's absent
   * `resumeCount` as 0, and by leaving every other record alone while the run
   * is suspended. `createFlowsafeRunnerLifecycle()` does, and once `summary`
   * is terminal it supersedes every open record of the run. An implementation
   * that ignores `ended` leaves such a record open.
   *
   * Best effort, one attempt: a failure is logged and never retried, and a
   * host read with approval reconciliation files what it missed, so it must be
   * idempotent beside that read. Host reconciliation can use an authoritative
   * read after filing to withdraw an approval that arrived after the close.
   * A failed read or hook, an eviction before this call, or a resume that
   * throws after saving its result can leave an ended approval for the SLA sweep.
   */
  reconcileApprovals?(
    workflowId: string,
    summary: RunSummary,
    ended?: Pick<
      SuspensionDeadlineEntry,
      'step' | 'suspendedAt' | 'resumeCount'
    >,
  ): Promise<void>;
}

const RUN_OWNER_RECOVERY_KEY = 'flowsafe:run-owner-recovery:v1';
const START_PRINCIPAL_RECEIPT_KEY = 'flowsafe:start-principal:v1';
const CHILD_START_RECOVERY_KEY = 'flowsafe:child-start-recovery:v1';
export const RUN_OWNER_RECOVERY_DELAY_MS = 60_000;
const SUSPENSION_DEADLINE_RETRY_MS = 60_000;
// How long a run's state may stay unreadable before the entries due under it
// are given up on. A read that never succeeds is never charged, so without this
// bound one run whose workflow registration a deploy dropped for good would
// keep a 60 s heartbeat forever. A day is four orders of magnitude past any
// credible storage incident, so nothing but a permanent fault reaches it.
//
// The bound is per DUE BATCH, not per entry: one failed read stamps every entry
// due at that wake, so a record of any size clears about a day after its last
// entry falls due. An entry armed far in the future starts its own day only
// when it comes due — until then it is not this wake's business and is left
// untouched.
const SUSPENSION_DEADLINE_UNREADABLE_LIMIT_MS = 86_400_000;
// Cloudflare runs an alarm scheduled in the past immediately. An entry that is
// already due therefore cannot be armed at its own deadline: the wake would
// re-arm at the same past time and spin. Every arm is floored this far out, so
// a wake that fails to consume its entry costs one wake per second at worst
// until the retry ledger backs it off or drops it. The ledger is what ends
// that, so the floor only bounds a wake that CHARGES one. The three classes
// that never do converge nothing and keep the 60 s recovery cadence instead: a
// wake whose authoritative read did not succeed (uncharged by design — it is
// no evidence about the entry), a wake that could not BUILD its runtime (a
// misconfigured binding is a fault of the host, and says nothing about any
// entry either), and a wake that could not read its record or write its ledger
// at all. The first has one exception: a read that has not succeeded for a day
// abandons the entries due under it, and abandoning IS a convergence — that
// wake arms from what is left, which for a record holding nothing else is the
// delete that ends the heartbeat. Otherwise an unrelated entry's wake is
// deferred to the watchdog — up to a minute late, and only while the fault
// lasts.
const SUSPENSION_DEADLINE_ARM_FLOOR_MS = 1_000;
// The marker of the execution leg this object is driving. It outlives an
// isolate that dies mid-step, which is how the next wake learns that a run
// left `running` has nothing driving it.
const RUN_LEG_KEY = 'flowsafe:run-leg:v1';
const QUESTION_RECOVERY_KEY = 'flowsafe:question-recovery:v1';
const PARENT_NOTIFY_KEY = 'flowsafe:parent-notify:v1';
const CHILD_CASCADE_KEY = 'flowsafe:child-cascade:v1';
const CHILD_RUN_RETRY_LIMIT_MS = 86_400_000;
const RUN_CLOSE_KEY = 'flowsafe:run-close:v1';
const RUN_CLOSE_RETRY_MS = 60_000;
const RUN_CLOSE_RETRY_MAX_MS = 900_000;
// How long a record is kept for a run that has no stored intent yet.
const RUN_CLOSE_INTENT_WAIT_MS = 900_000;

interface RunClose {
  workflowId: string;
  runId: string;
  armedAt: number;
  nextAttemptAt: number;
  attempts: number;
  /**
   * Steps whose due suspension deadline waits for the host to settle or
   * release an invocation; `'*'` while the run is close-pending.
   */
  blockedSteps?: '*' | string[];
  /** The latest attempt was refused by the execution fence. */
  fenceRefused?: boolean;
}

const MAX_CLOSE_SETTLEMENT_BYTES = 1_048_576;

type WorkflowRemoteReader = WorkflowRemoteStepContinuationReader &
  Partial<RemoteStepCloseReader>;

const REMOTE_STEP_CLOSE_KEY = 'flowsafe:remote-step-close:v1';

interface RemoteStepCloseDelivery {
  workflowId: string;
  runId: string;
  /** Start of the retry window. A fence refusal restarts it. */
  startedAt: number;
  nextAttemptAt: number;
  attempts: number;
  /** Consecutive fence refusals, which back off without spending `attempts`. */
  fenceRefusals: number;
}

interface ParentNotice {
  workflowId: string;
  runId: string;
  settledAt: number;
  nextAttemptAt: number;
  attempts: number;
  cleanupRevision?: number;
}

interface ChildCascade {
  parentWorkflowId: string;
  parentRunId: string;
  status: RunTerminalStatus;
  startedAt: number;
  nextAttemptAt: number;
  attempts: number;
  childRunIds?: string[];
  pendingCommit?: true;
  retryChildren?: false;
}

interface ChildAwaitDelivery {
  ready: boolean;
  childRunIds: string[];
  resumeData: ChildrenResumeData;
}
// Far past the 15 minutes a pending operation keeps a Durable Object running
// without a connected client. A leg frame this old belongs to an invocation
// that ended without settling the leg's promise — which still holds this
// object's locks — or to a leg whose client has stayed connected all along.
// Resetting the object bounds the first and ends the second.
const RUN_LEG_MAX_AGE_MS = 7_200_000;
// The bound on a marker whose run cannot be settled, for instance because a
// deploy unregistered its workflow: the bound the suspension-deadline duty
// allows an unreadable run.
const RUN_LEG_UNSETTLED_LIMIT_MS = SUSPENSION_DEADLINE_UNREADABLE_LIMIT_MS;

type RunLegTrigger = 'start' | 'resume' | 'deadline';

class QuestionResumeUnresolvedError extends DoStatusError {
  readonly status = 503;
}

interface QuestionResumeRetry extends QuestionFingerprint {
  questionId: string;
  attempts: number;
  nextAttemptAt: number;
}

interface QuestionRecovery {
  workflowId: string;
  runId: string;
  retries?: QuestionResumeRetry[];
}

interface RunLegMarker {
  version: 1;
  workflowId: string;
  runId: string;
  token: string;
  trigger: RunLegTrigger;
  startedAt: number;
}

interface RunLegFrame {
  token: string;
  startedAt: number;
}

type RunOwnerRecovery = {
  version: 2;
  workflowId: string;
  runId: string;
  token: string;
  owner: DurableObjectRunOwner;
  startReservation?: StartReservationReading;
  /** Set once the host has read the start's outcome from the run's row. */
  outcomeRead?: true;
} & (
  | { phase: 'preparing'; execution?: never }
  | { phase: 'prepared'; execution: D1RunExecutionIdentity }
  | { phase: 'prepared-unfenced'; execution: RunExecutionIdentity }
);

interface RunStartFrame {
  token: string;
  owner: DurableObjectRunOwner;
  unwound: boolean;
  childLineage?: RunLineage;
  pendingTerminal?: PendingStartTerminal;
}

function recoveryObject(value: unknown): Record<string, unknown> {
  return ownDataCopy(value, () => {
    throw new Error('stored run owner recovery is malformed');
  });
}

function runLegMarker(value: unknown): RunLegMarker {
  let stored: Record<string, unknown>;
  try {
    stored = recoveryObject(value);
  } catch {
    throw new Error('stored run leg marker is malformed');
  }
  if (
    stored.version !== 1 ||
    !isPathSafeId(stored.workflowId) ||
    !isPathSafeId(stored.runId) ||
    !isPathSafeId(stored.token) ||
    (stored.trigger !== 'start' &&
      stored.trigger !== 'resume' &&
      stored.trigger !== 'deadline') ||
    !Number.isSafeInteger(stored.startedAt)
  )
    throw new Error('stored run leg marker is malformed');
  return {
    version: 1,
    workflowId: stored.workflowId,
    runId: stored.runId,
    token: stored.token,
    trigger: stored.trigger,
    startedAt: stored.startedAt as number,
  };
}

function sameRunRecovery(
  actual: RunOwnerRecovery,
  expected: RunOwnerRecovery,
): boolean {
  const claim = actual.startReservation;
  const wantedClaim = expected.startReservation;
  return (
    actual.version === expected.version &&
    actual.phase === expected.phase &&
    actual.token === expected.token &&
    actual.workflowId === expected.workflowId &&
    actual.runId === expected.runId &&
    actual.owner.kind === expected.owner.kind &&
    actual.owner.id === expected.owner.id &&
    actual.execution?.tablePrefix === expected.execution?.tablePrefix &&
    actual.execution?.workflowId === expected.execution?.workflowId &&
    actual.execution?.runId === expected.execution?.runId &&
    actual.execution?.startToken === expected.execution?.startToken &&
    (claim === undefined
      ? wantedClaim === undefined
      : wantedClaim !== undefined &&
        sameReservationIdentity(claim, wantedClaim) &&
        claim.state === wantedClaim.state &&
        claim.updatedAt === wantedClaim.updatedAt &&
        claim.binding.kind === wantedClaim.binding.kind)
  );
}

function preparedRunExecution(
  recovery: RunOwnerRecovery,
): RunExecutionIdentity | undefined {
  return recovery.execution;
}

interface StartBody {
  startReservation?: unknown;
  workflowId?: string;
  runId?: string;
  inputData?: unknown;
  initialState?: unknown;
  requestContext?: Record<string, unknown>;
  scheduleId?: unknown;
  dispatchId?: unknown;
  deadlineMs?: unknown;
  /**
   * The start's idempotency key, arriving on the INTERNAL Worker-to-DO channel
   * only. Every request that reaches this route carries the deployment-identity
   * header (a tenant request bearing one is refused before routing), so a key
   * here is one the trusted run router reserved — which is what lets the
   * proof-only fence match it. It is deliberately not an open request-context
   * key and never a field of the public POST /runs body.
   * @internal
   */
  idempotencyKey?: unknown;
}

interface ChildAdmission {
  owner: ExecutionPrincipal;
  lineage: RunLineage;
  parentDeadlineAt?: number;
  runRequester?: RunRequester;
}

interface ResumeBody {
  step?: string | string[];
  resumeData?: unknown;
  requestedBy?: unknown;
  requestedByKind?: unknown;
  deadlineMs?: unknown;
  expectedSuspension?: unknown;
}

interface DeadlineBody {
  expectedRevision?: unknown;
  expectedDeadlineAt?: unknown;
}

class DurableObjectRunIdentityError extends DoStatusError {
  readonly status = 403;
}

class HeldCloseUnavailableError extends DoStatusError {
  readonly status = 503;
}

/**
 * Does this env carry a database to fence against?
 *
 * `isDatabaseBinding` is deployment-identity's, imported rather than restated:
 * it is the SAME question about the SAME binding (an RPC binding — a service
 * binding with a named entrypoint, a Durable Object stub — is a proxy that
 * answers every property with a callable, so `fetch` is what separates that
 * family from a D1Database). Two copies would be two places for that
 * discrimination to be revised, and a deployment where they disagreed would
 * pass the identity check and skip the fence assert, or the reverse.
 */
function hasDatabaseBinding(env: unknown): boolean {
  return isDatabaseBinding((env as { DB?: unknown } | null | undefined)?.DB);
}

/**
 * A run object bound to a real database must never serve from a fence-less
 * runtime. `init()` makes that true for every host that hands it the binding —
 * its `{ DB }` branch has no opt-out — so what is left for this assert is the
 * host that builds a RunnerRuntime by hand inside `build()` and forgets: that
 * deployment would then execute straight through a migration lock, silently,
 * and the fence would look wired because every OTHER surface reports it.
 *
 * Scoped to runtimes THIS PACKAGE built. A test double cast to the type is not
 * a RunnerRuntime and carries no fence by construction; asserting on it would
 * indict every stub for a property it was never meant to have, and would say
 * nothing about the production wiring this guard exists for.
 */
function assertFencedRuntime(runtime: RunnerRuntime, env: unknown): void {
  if (!(runtime instanceof RunnerRuntime)) return;
  if (!hasDatabaseBinding(env)) return;
  if (runtime.executionFence === undefined) {
    throw new Error(
      'DurableObjectRunner: build() returned a runtime with no execution fence while this deployment carries a DB binding — wire it through init({ DB }) (which builds one) or pass an ExecutionFenceStore, so a migration-locked deployment cannot execute',
    );
  }
  // The same guard, for the same failure. A hand-built runtime with no
  // reservation store still EXECUTES idempotent starts — the router reserves
  // and claims above it — but never marks their reservations spent, so every
  // key this deployment ever honoured stays in the drain inventory and never
  // becomes purgeable. That is invisible until the day someone tries to prove
  // the deployment empty, which is the day it matters most.
  if (runtime.startIdempotency === undefined) {
    throw new Error(
      'DurableObjectRunner: build() returned a runtime with no start-reservation store while this deployment carries a DB binding — wire it through init({ DB }) (which builds one), so an idempotent start can be marked settled when its run ends',
    );
  }
}

export abstract class DurableObjectRunner<TEnv = unknown> {
  protected readonly env: TEnv;
  /** Absent in Node tests; present under workerd for storage and the alarm. */
  protected readonly state?: DurableObjectRunnerState;
  #runtime?: RunnerRuntime;
  readonly #childStartsInFlight = new Map<string, Promise<void>>();
  #childLedger?: ChildRunLedger;
  #workflowRemoteReader?: WorkflowRemoteReader;
  #operationTail = Promise.resolve();
  /** `step\0reason` of every suspension deadline this object has reported. */
  #reportedSuspensionRejections = new Set<string>();
  /** Persisted claims outlive an isolate and cannot establish run liveness. */
  readonly #startsInFlight = new Map<string, RunStartFrame>();
  /** Execution legs running in this isolate. */
  readonly #legs = new Set<RunLegFrame>();

  constructor(state: DurableObjectRunnerState | undefined, env: TEnv) {
    this.state = state;
    this.env = env;
  }

  /** Define workflows via init() and return its runtime. Called once, lazily. */
  protected abstract build(env: TEnv): RunnerRuntime;

  protected async workflowRemoteSteps(
    _env: TEnv,
    _runtime: RunnerRuntime,
  ): Promise<
    | (WorkflowRemoteStepContinuationReader & Partial<RemoteStepCloseReader>)
    | undefined
  > {
    return undefined;
  }

  /**
   * Callbacks into the host's record of remote work. With `notifyClosed`, the
   * alarm reports each remote-step invocation that closing the run settled.
   * With `notifyClosePending`, a cancelled or expired run with an invocation in
   * custody ends only when the host settles it.
   */
  protected workflowRemoteStepHost(
    _env: TEnv,
  ): WorkflowRemoteStepHost | undefined {
    return undefined;
  }

  protected childRunTopology(env: TEnv): ChildRunTopology | undefined {
    return this.runLifecycle(env)?.childRunTopology;
  }

  protected beforeStartChild(env: TEnv): BeforeStartChild | undefined {
    return this.runLifecycle(env)?.beforeStartChild;
  }

  protected workflowVersion(env: TEnv): WorkflowVersion | undefined {
    return this.runLifecycle(env)?.workflowVersion;
  }

  /** The deployment-local ownership registry used for recoverable run starts. */
  protected abstract runOwnership(env: TEnv): DurableObjectRunOwnershipStore;

  /** Existing schedules domain used only for target-verifiable schedule fires. */
  protected scheduleSource(_env: TEnv): ScheduleSourceStore | undefined {
    return undefined;
  }

  /**
   * Required when the host exposes terminate or deadline lifecycle routes.
   * Its optional `reconcileApprovals` files the approvals the object reaches
   * from its alarm, or from a resume refused because its step moved on.
   */
  protected runLifecycle(
    _env: TEnv,
  ): DurableObjectRunLifecycleHooks | undefined {
    return undefined;
  }

  async fetch(request: Request): Promise<Response> {
    try {
      const encodedPrincipal = request.headers.get(EXECUTION_PRINCIPAL_HEADER);
      const encodedEpoch = request.headers.get(MUTATION_EPOCH_HEADER);
      // Deployment-identity check BEFORE any routing or storage work: under
      // workerd this instance refuses to serve until its env tag matches the
      // database sentinel (fail closed on a mis-provisioned binding); off
      // workerd (node tests, state undefined) it is a no-op. Memoized after
      // the first success, so steady-state requests pay nothing.
      await verifyDurableObjectDeploymentRequest(request, this.state, this.env);
      const mutationEpoch = mutationEpochFromHeader(encodedEpoch);
      return await this.#route(request, encodedPrincipal, mutationEpoch);
    } catch (error) {
      return doErrorResponse(error);
    }
  }

  #ensureRuntime(): RunnerRuntime {
    if (!this.#runtime) {
      const runtime = this.build(this.env);
      assertFencedRuntime(runtime, this.env);
      this.#runtime = runtime;
    }
    return this.#runtime;
  }

  /**
   * This object's execution fence, or the open reading when the host built an
   * unfenced runtime. Taken from the RUNTIME rather than constructed here, so
   * the routes below and the start/resume backstop inside the runtime can
   * never be gating two different databases.
   */
  async #readExecutionFence(): Promise<ExecutionFenceReading> {
    return readExecutionFence(this.#ensureRuntime().executionFence);
  }

  // Enforce host-owned run ids at the DO boundary: this instance was addressed
  // as idFromName(`${workflowId}:${runId}`) by the trusted Worker, and id.name
  // is unforgeable at this boundary. If a request asks the instance to act on
  // a DIFFERENT (workflowId, runId), someone routed around the name join —
  // acting on the request's ids would run outside this instance's identity
  // (and outside its per-run serialization). Refuse loudly. `id.name` is only
  // populated for idFromName-created ids; it is absent under node tests
  // (state undefined / minimal stubs), where the runtime's own validation
  // still applies.
  /** Does `workflowId:runId` name this object's run (or does it carry no name)? */
  #isOwnRun(workflowId: string, runId: string): boolean {
    const name = this.state?.id?.name;
    return name === undefined || name === `${workflowId}:${runId}`;
  }

  #assertRunIdentity(workflowId: string, runId: string): void {
    const name = this.state?.id?.name;
    if (!this.#isOwnRun(workflowId, runId)) {
      throw new Error(
        `DO identity mismatch: instance is '${name}' but the request names '${workflowId}:${runId}' — refusing`,
      );
    }
  }

  /**
   * The same `workflowId:runId` join the DO name and the runtime's own run key
   * use — composed here so the in-flight set cannot be keyed by runId alone,
   * which would make two workflows' runs of the same id one another's liveness.
   */
  #inFlightKey(workflowId: string, runId: string): string {
    return `${workflowId}:${runId}`;
  }

  /**
   * Is a start for this run executing in THIS object right now?
   *
   * Two sources, ORed, because they cover different halves of the window: the
   * route's own set covers from the recovery journal to the response (including
   * the gap before core persists anything), and the runtime's `#activeRuns`
   * covers a run driven through this isolate's runtime by any other path — an
   * in-process host, a resume, an agent loop sharing the runtime. Neither alone
   * is the whole window, and a false negative here is the expensive direction:
   * it turns a live run into an UNRESOLVABLE refusal.
   */
  #isStartLive(workflowId: string, runId: string): boolean {
    if (this.#startsInFlight.has(this.#inFlightKey(workflowId, runId))) {
      return true;
    }
    return this.#ensureRuntime().isRunActive(workflowId, runId);
  }

  /**
   * Validate an internal-channel idempotency key. Absent stays absent; anything
   * present must be path-safe, because the same string is compared against the
   * fence's proof key and stored as a reservation's primary key.
   */
  #startIdempotencyKey(value: unknown): string | undefined {
    if (value === undefined || value === null) return undefined;
    if (!isPathSafeId(value)) {
      throw new InvalidRunRequestError(
        'idempotencyKey must be a URL-path-safe identifier',
      );
    }
    return value;
  }

  #requestedBy(value: unknown): string {
    if (!isExecutionPrincipalId(value)) {
      throw new InvalidRunRequestError('run requester is missing or malformed');
    }
    return value;
  }

  #requestedByKind(value: unknown): DurableObjectRunOwner['kind'] {
    if (!isExecutionPrincipalKind(value)) {
      throw new InvalidRunRequestError('run requester kind is malformed');
    }
    return value;
  }

  /** Caller-supplied timeout data would select the timeout branch with caller provenance. */
  #resumeData(value: unknown): unknown {
    if (value !== null && typeof value === 'object') {
      for (const key of [
        SUSPENSION_TIMEOUT_RESUME_KEY,
        WORKFLOW_REMOTE_STEP_RESULT_KEY,
        QUESTION_ANSWER_RESUME_KEY,
        CHILDREN_RESUME_KEY,
      ]) {
        if (key in value) {
          throw new InvalidRunRequestError(
            `resume data must not carry the reserved '${key}' key`,
          );
        }
      }
    }
    return value;
  }

  #questionDatabase(): ApprovalDatabase | undefined {
    const db = (this.env as { DB?: unknown } | undefined)?.DB;
    return isDatabaseBinding(db) ? (db as ApprovalDatabase) : undefined;
  }

  #childRunLedger(): ChildRunLedger {
    const db = (this.env as { DB?: unknown } | undefined)?.DB;
    if (!isDatabaseBinding(db)) throw new ChildRunRefusedError('HOST_REFUSED');
    if (!this.#childLedger) {
      this.#childLedger = new ChildRunLedger(db as SnapshotDatabase);
    }
    return this.#childLedger;
  }

  async #childParent(workflowId: string, runId: string, key: string) {
    const source = await this.#ensureRuntime().authoritativeStartState(
      workflowId,
      runId,
      { includeLegacy: true },
    );
    if (!source || isTerminalRunStatus(source.snapshot.status))
      throw new ChildRunRefusedError('HOST_REFUSED');
    const context = source.snapshot.requestContext;
    const lifecycle = lifecycleFromRequestContext(context);
    if (lifecycle?.transitionIntent || lifecycle?.terminal)
      throw new ChildRunRefusedError('HOST_REFUSED');
    const { rootWorkflowId, rootRunId, depth } = projectRunLineage(
      workflowId,
      runId,
      parseRunLineage(context?.[RUN_LINEAGE_CONTEXT_KEY]),
    );
    const provenance = source.kind === 'legacy' ? undefined : source.provenance;
    const runRequester = provenance?.runRequester;
    const parent: ChildRunParent = Object.freeze({
      workflowId,
      runId,
      rootRunId,
      depth,
      key,
      ...(runRequester === undefined ? {} : { runRequester }),
    });
    return {
      parent,
      rootWorkflowId,
      deadlineAt: lifecycle?.deadlineAt,
      originalOwner: provenance?.startIdentity?.owner,
    };
  }

  async #registeredChildOwner(
    parentRunId: string,
    principal: ExecutionPrincipal | undefined,
    originalOwner: DurableObjectRunOwner | undefined,
  ): Promise<ExecutionPrincipal> {
    if (!principal) throw new ChildRunRefusedError('HOST_REFUSED');
    const ownership = this.runOwnership(this.env);
    const owner =
      (await ownership.owner('run', parentRunId)) ??
      (await ownership.reservedOwner?.('run', parentRunId)) ??
      (await ownership.owner('run', parentRunId));
    if (
      !owner ||
      !isOwnedBy(owner, principal) ||
      (originalOwner && !isOwnedBy(owner, originalOwner))
    )
      throw new ChildRunRefusedError('HOST_REFUSED');
    return principal;
  }

  async #startChild(
    workflowId: string,
    runId: string,
    supplied: ChildRunStartRequest,
  ): Promise<ChildRunStartResult> {
    const request = captureChildRunStart(supplied);
    const { key, version, inputData, deadlineMs, requestContext } = request;
    const ledger = this.#childRunLedger();
    const topology = this.childRunTopology(this.env);
    if (!topology) throw new ChildRunRefusedError('HOST_REFUSED');
    if (typeof topology.cascadeTerminate !== 'function')
      throw new ChildRunRefusedError('CHILD_CASCADE_UNAVAILABLE');
    const address = {
      parentWorkflowId: workflowId,
      parentRunId: runId,
      childKey: key,
    };
    const inputDigest = await childJsonDigest(inputData);
    const dispatchDigest = await childJsonDigest([
      deadlineMs ?? null,
      requestContext ?? null,
    ]);
    let entry = await ledger.get(address);
    let existing = entry !== undefined;
    if (!entry) {
      const { parent, deadlineAt, originalOwner } = await this.#childParent(
        workflowId,
        runId,
        key,
      );
      const { maxDepth, maxChildrenPerRun } =
        this.#ensureRuntime().childRunLimits;
      let refusalCode: ChildRunRefusalCode | undefined;
      if (parent.depth >= maxDepth) refusalCode = 'DEPTH_EXCEEDED';
      else if ((await ledger.countAccepted(address)) >= maxChildrenPerRun)
        refusalCode = 'CHILD_LIMIT_EXCEEDED';
      else if (deadlineAt !== undefined && deadlineAt <= Date.now()) {
        refusalCode = 'HOST_REFUSED';
      }
      const childRunId = await deriveChildRunId(workflowId, runId, key);
      if (refusalCode === undefined) {
        const fence = await this.#readExecutionFence();
        if (!admitsRunStart(fence))
          throw new ExecutionFencedError(fence.state, 'child run start');
        try {
          const receipt = await this.#readStartPrincipalReceipt(
            workflowId,
            runId,
          );
          const owner = await this.#registeredChildOwner(
            runId,
            receipt?.principal,
            originalOwner,
          );
          const authority = this.runLifecycle(this.env)?.authorizeChildStart;
          if (!authority) throw new ChildRunRefusedError('HOST_REFUSED');
          const startParent = Object.freeze({ ...parent, owner });
          await authority(
            startParent,
            structuredClone(request),
            fence.mutationEpoch,
          );
          if (
            (await this.beforeStartChild(this.env)?.(
              startParent,
              structuredClone(request),
            )) === false
          )
            throw new ChildRunRefusedError('HOST_REFUSED');
        } catch (error) {
          if (!(error instanceof ChildRunRefusedError)) throw error;
          refusalCode = error.code;
        }
      }
      if (refusalCode === undefined) {
        await this.#armNextAlarm(Date.now() + RUN_OWNER_RECOVERY_DELAY_MS);
        await this.state?.storage.put(CHILD_START_RECOVERY_KEY, true);
      }
      if (!currentWorkflowLeg()?.isActive())
        throw new ChildRunRefusedError('HOST_REFUSED');
      const reservation = await ledger.reserve(
        {
          ...address,
          childRunId,
          childWorkflowId: request.workflowId,
          versionPin: version,
          inputDigest,
          dispatchDigest,
          rootRunId: parent.rootRunId,
          depth: parent.depth + 1,
        },
        Date.now(),
        { refusalCode, maxChildrenPerRun },
      );
      ({ entry, existing } = reservation);
    }
    if (
      entry.inputDigest !== inputDigest ||
      entry.childWorkflowId !== request.workflowId ||
      entry.versionPin !== version
    ) {
      throw new ChildRunRefusedError('CHILD_KEY_CONFLICT');
    }
    if (entry.state === 'refused')
      throw new ChildRunRefusedError(entry.refusalCode ?? 'HOST_REFUSED');
    if (entry.state === 'starting') {
      if (entry.dispatchDigest !== dispatchDigest)
        throw new ChildRunRefusedError('CHILD_KEY_CONFLICT');
      const leg = currentWorkflowLeg();
      if (!leg?.isActive()) throw new ChildRunRefusedError('HOST_REFUSED');
      const childRunId = entry.childRunId;
      let dispatch = this.#childStartsInFlight.get(childRunId);
      if (!dispatch) {
        dispatch = withinChildRunCall(
          topology.startChild({
            workflowId: entry.childWorkflowId,
            runId: childRunId,
            inputData,
            deadlineMs,
            requestContext,
          }),
        )
          .catch(async (error: unknown) => {
            if (error instanceof ChildRunRefusedError)
              await ledger.markRefused(childRunId, Date.now(), error.code);
            throw error;
          })
          .finally(() => this.#childStartsInFlight.delete(childRunId));
        this.#childStartsInFlight.set(childRunId, dispatch);
      }
      // Releasing the leg lets the parent cascade even while admission is pending.
      await waitForChildCall(dispatch, leg.signal);
    }
    return { key, runId: entry.childRunId, existing };
  }

  async #cascadeChildren(
    workflowId: string,
    runId: string,
    status: RunTerminalStatus,
    commitIntent?: () => Promise<void>,
  ): Promise<void> {
    if (!hasDatabaseBinding(this.env)) return;
    const parent = { parentWorkflowId: workflowId, parentRunId: runId };
    const rows = await this.#childRunLedger().listUnresolved(parent);
    if (rows.length === 0) return;
    const topology = this.childRunTopology(this.env);
    if (commitIntent && typeof topology?.cascadeTerminate !== 'function')
      throw new ChildRunRefusedError('CHILD_CASCADE_UNAVAILABLE');
    if (
      !rows.some(
        (row) =>
          row.state !== 'indeterminate' || row.cancelRequestedAt === undefined,
      )
    )
      return;
    if (!commitIntent) {
      const selected = await this.#ensureRuntime().authoritativeStartState(
        workflowId,
        runId,
        { includeLegacy: true },
      );
      const lifecycle = lifecycleFromRequestContext(
        selected?.snapshot.requestContext,
      );
      if (
        !isTerminalRunStatus(selected?.summary?.status) ||
        lifecycle?.transitionIntent
      )
        return;
      status = lifecycle?.terminal?.status ?? status;
    }
    const storage = this.state?.storage;
    if (!storage) throw new Error('child cascade requires durable storage');
    const previous = await storage.get<ChildCascade>(CHILD_CASCADE_KEY);
    const now = Date.now();
    const prior = previous?.status === status ? previous : undefined;
    const cascade: ChildCascade = {
      ...parent,
      status,
      startedAt: prior?.startedAt ?? now,
      nextAttemptAt: prior?.nextAttemptAt ?? now,
      attempts: prior?.attempts ?? 0,
      childRunIds: rows.map((row) => row.childRunId),
      ...(commitIntent ? { pendingCommit: true } : {}),
    };
    // The alarm can finish a committed intent if the request stops before its terminal write.
    await this.#armNextAlarm(now + SUSPENSION_DEADLINE_RETRY_MS);
    await storage.put(CHILD_CASCADE_KEY, cascade);
    await commitIntent?.();
    await this.#runChildCascade(cascade, topology);
  }

  async #runChildCascade(
    cascade: ChildCascade,
    topology: ChildRunTopology | undefined,
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    const { parentWorkflowId, parentRunId, status, attempts } = cascade;
    this.#assertRunIdentity(parentWorkflowId, parentRunId);
    const parent = { parentWorkflowId, parentRunId, status };
    const ledger = this.#childRunLedger();
    const now = Date.now();
    let nextExpiry = Infinity;
    const rows = cascade.childRunIds
      ? await ledger.requestCancellation(parent, cascade.childRunIds, now)
      : (await ledger.listUnresolved(parent)).filter(
          (row) => row.cancelRequestedAt !== undefined,
        );
    const outcomes = await Promise.allSettled(
      rows.map(async (row) => {
        const expiresAt =
          row.state === 'indeterminate'
            ? row.updatedAt + CHILD_RUN_RETRY_LIMIT_MS
            : Infinity;
        const remaining = expiresAt - Date.now();
        if (remaining <= 0) {
          if (cascade.nextAttemptAt <= expiresAt)
            logChildRunRetryAbandoned(row.childWorkflowId, row.childRunId);
          return;
        }
        try {
          if (typeof topology?.cascadeTerminate !== 'function')
            throw new ChildRunRefusedError('CHILD_CASCADE_UNAVAILABLE');
          const signal = AbortSignal.timeout(
            Math.min(CHILD_RUN_CALL_TIMEOUT_MS, remaining),
          );
          const cancel = topology.cascadeTerminate(
            row.childWorkflowId,
            row.childRunId,
            parent,
            signal,
          );
          // The probe can wait for the child's lock, which cancellation helps release.
          const probe =
            row.state === 'starting'
              ? Promise.resolve()
                  .then(() =>
                    topology.resolveChildStart(
                      row.childWorkflowId,
                      row.childRunId,
                    ),
                  )
                  .catch((error: unknown) => {
                    console.error('child start resolution failed', error);
                  })
              : undefined;
          await waitForChildCall(Promise.all([cancel, probe]), signal);
          const settled = await ledger.getByRunId(row.childRunId);
          if (settled?.state !== 'terminal' && settled?.state !== 'refused')
            throw new RunStateUnreadableError(
              row.childWorkflowId,
              row.childRunId,
            );
        } catch (error) {
          await ledger.markIndeterminate(row.childRunId);
          const unresolved = await ledger.getByRunId(row.childRunId);
          if (
            !unresolved ||
            unresolved.state === 'starting' ||
            unresolved.state === 'started'
          )
            throw new RunStateUnreadableError(
              row.childWorkflowId,
              row.childRunId,
            );
          if (unresolved.state === 'indeterminate') {
            console.error('child cascade failed', error);
            return unresolved.updatedAt + CHILD_RUN_RETRY_LIMIT_MS;
          }
        }
      }),
    );
    for (const outcome of outcomes) {
      if (outcome.status === 'rejected') throw outcome.reason;
      if (outcome.value !== undefined)
        nextExpiry = Math.min(nextExpiry, outcome.value);
    }
    if (nextExpiry === Infinity) {
      if (cascade.pendingCommit)
        await storage.put<ChildCascade>(CHILD_CASCADE_KEY, {
          ...cascade,
          retryChildren: false,
        });
      else await storage.delete(CHILD_CASCADE_KEY);
      return;
    }
    await storage.put<ChildCascade>(CHILD_CASCADE_KEY, {
      ...cascade,
      attempts: attempts + 1,
      nextAttemptAt: childRunRetryAt(Date.now(), attempts + 1, nextExpiry),
    });
  }

  async #cascadeAfterRunEnd(
    workflowId: string,
    summary: RunSummary,
  ): Promise<void> {
    if (isTerminalRunStatus(summary.status))
      await this.#cascadeChildren(workflowId, summary.runId, 'cancelled');
  }

  async #recordRunEnd(workflowId: string, summary: RunSummary): Promise<void> {
    await this.#cascadeAfterRunEnd(workflowId, summary);
    await this.#recordChildOutcome(workflowId, summary);
  }

  async #completeChildCascade(): Promise<void> {
    const storage = this.state?.storage;
    const cascade = await storage?.get<ChildCascade>(CHILD_CASCADE_KEY);
    if (!storage || !cascade?.pendingCommit) return;
    if (cascade.retryChildren === false) {
      await storage.delete(CHILD_CASCADE_KEY);
    } else {
      const { pendingCommit: _pendingCommit, ...retry } = cascade;
      await storage.put(CHILD_CASCADE_KEY, retry);
    }
  }

  async #retryChildCascade(): Promise<void> {
    const storage = this.state?.storage;
    const cascade = await storage?.get<ChildCascade>(CHILD_CASCADE_KEY);
    if (!storage || !cascade || cascade.nextAttemptAt > Date.now()) return;
    const {
      parentWorkflowId: workflowId,
      parentRunId: runId,
      status,
    } = cascade;
    try {
      this.#assertRunIdentity(workflowId, runId);
      const runtime = this.#ensureRuntime();
      const current = await runtime.authoritativeStartState(workflowId, runId, {
        includeLegacy: true,
      });
      const lifecycle = lifecycleFromRequestContext(
        current?.snapshot.requestContext,
      );
      const intent = lifecycle?.transitionIntent;
      const terminal = lifecycle?.terminal;
      const hold = intent?.closeHold;
      const terminalStatus =
        !intent && isTerminalRunStatus(current?.summary?.status)
          ? (terminal?.status ?? 'cancelled')
          : undefined;
      const pendingTransition =
        (intent?.childCascadeStarted && intent.status === status
          ? intent
          : undefined) ??
        (terminalStatus === status && terminal?.cleanupCompletedAt === undefined
          ? terminal
          : undefined);
      if (cascade.pendingCommit && pendingTransition) {
        const [principal] = pendingTransition.replayPrincipals;
        if (!principal) throw new RunStateUnreadableError(workflowId, runId);
        const owner =
          (await this.runOwnership(this.env).owner('run', runId)) ?? principal;
        const closeGuard =
          intent && !hold
            ? await this.#remoteCloseGuard(runtime, workflowId, runId)
            : undefined;
        if (closeGuard)
          await this.#armRunClose(workflowId, runId, { required: true });
        const closeSettlement = hold
          ? await this.#recordedCloseSettlement(runtime, hold)
          : undefined;
        if (hold && !closeSettlement)
          throw new Error('run close waits for its host settlement');
        const result = await runtime.cascadeTerminateAsPrincipal(
          workflowId,
          runId,
          status,
          owner,
          (nextStatus, commitIntent) =>
            this.#cascadeChildren(workflowId, runId, nextStatus, commitIntent),
          { recordedIntentOnly: true, closeGuard, closeSettlement },
        );
        if (result.closePending) {
          await this.#publishPendingClose(workflowId, runId, result.summary);
          throw new Error('run close waits for its host settlement');
        }
        await this.#finalizeAndPublishTerminal(
          runtime,
          workflowId,
          runId,
          owner,
          result,
        );
      } else if (terminalStatus === status && cascade.retryChildren !== false) {
        await this.#runChildCascade(cascade, this.childRunTopology(this.env));
      } else {
        await storage.delete(CHILD_CASCADE_KEY);
      }
    } catch (error) {
      const pending = await storage.get<ChildCascade>(CHILD_CASCADE_KEY);
      if (!pending) throw error;
      const expiresAt = pending.startedAt + CHILD_RUN_RETRY_LIMIT_MS;
      if (Date.now() >= expiresAt) {
        logChildRunRetryAbandoned(workflowId, runId);
        await storage.delete(CHILD_CASCADE_KEY);
      } else {
        await storage.put<ChildCascade>(CHILD_CASCADE_KEY, {
          ...pending,
          attempts: pending.attempts + 1,
          nextAttemptAt: childRunRetryAt(
            Date.now(),
            pending.attempts + 1,
            expiresAt,
          ),
        });
      }
      throw error;
    }
  }

  /**
   * Record that this run is being closed, so the alarm can finish the close.
   * `required` refuses the close when the record cannot be kept: a held close
   * without a wake could strand the run.
   */
  async #armRunClose(
    workflowId: string,
    runId: string,
    { required = false }: { required?: boolean } = {},
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage?.setAlarm) {
      if (required)
        throw new HeldCloseUnavailableError(
          'held close requires Durable Object alarms',
        );
      return;
    }
    try {
      const previous = await storage.get<RunClose>(RUN_CLOSE_KEY);
      const now = Date.now();
      const nextAttemptAt = now + RUN_CLOSE_RETRY_MS;
      // An earlier record supplies its own due time to the arm. Passing it here
      // would replace the recovery cadence with a wake up to 15 minutes out.
      await this.#armNextAlarm(previous ? undefined : nextAttemptAt);
      await storage.put<RunClose>(RUN_CLOSE_KEY, {
        attempts: 0,
        nextAttemptAt,
        ...previous,
        workflowId,
        runId,
        armedAt: now,
      });
    } catch (error) {
      if (required) throw error;
      console.error('run close could not be recorded', error);
    }
  }

  /**
   * The custody read a close must pass, or undefined when the host does not
   * settle closes of this workflow. It refuses before anything is stored when
   * the host asks for held close and its journal cannot serve it. A hook or a
   * scope read that throws refuses only a run whose stored state can hold a
   * workflow remote step.
   */
  async #remoteCloseGuard(
    runtime: RunnerRuntime,
    workflowId: string,
    runId: string,
  ): Promise<RunCloseGuard | undefined> {
    let hostError: unknown;
    try {
      if (!this.#closePendingNotifier()) return undefined;
    } catch (error) {
      hostError = error;
    }
    let reader: WorkflowRemoteReader | undefined;
    let readerError: unknown;
    let holdsClose: boolean | undefined;
    try {
      reader = await this.#resolveWorkflowRemoteReader(runtime);
      holdsClose = await reader?.holdsClose?.(workflowId);
    } catch (error) {
      readerError = error;
    }
    // Read after `holdsClose`, which makes the journal read its schema.
    const hostHeldClose = reader?.hostHeldClose === true;
    if (hostHeldClose && holdsClose === false) return undefined;
    if (hostError !== undefined && !hostHeldClose) {
      // The callback object cannot say whether the host settles closes, and
      // the journal does not.
      console.error('remote step host is unavailable', hostError);
      return undefined;
    }
    const readCloseBlockers = reader?.readCloseBlockers?.bind(reader);
    if (
      hostError !== undefined ||
      !hostHeldClose ||
      holdsClose !== true ||
      !readCloseBlockers
    ) {
      const cause = hostError ?? readerError;
      const unavailable = () =>
        new HeldCloseUnavailableError('held close is unavailable', { cause });
      if (cause === undefined) throw unavailable();
      const stored = await runtime.authoritativeStartState(workflowId, runId, {
        includeLegacy: true,
      });
      if (stored && mayHoldRemoteStep(stored.snapshot)) throw unavailable();
      console.error('remote step hooks are unavailable', cause);
      // The run can suspend on a remote step before its intent is stored, and
      // no permit is consumed after that.
      return async (state) => {
        if (mayHoldRemoteStep(state)) throw unavailable();
        return [];
      };
    }
    return () => readCloseBlockers(workflowId, runId);
  }

  #closePendingNotifier(): RemoteClosePendingNotifier | undefined {
    const host = this.workflowRemoteStepHost(this.env);
    return host?.notifyClosePending?.bind(host);
  }

  /** Publish a close its host must settle, and wake the object to tell it. */
  async #publishPendingClose(
    workflowId: string,
    runId: string,
    summary: RunSummary,
  ): Promise<RunSummary> {
    await this.#armRunClose(workflowId, runId, { required: true });
    await this.#updateRunClose({
      blockedSteps: '*',
      nextAttemptAt: Date.now() + SUSPENSION_DEADLINE_ARM_FLOOR_MS,
    });
    await this.#armNextAlarm();
    this.#broadcastRunSummary(summary);
    return this.#withSuspensionTimers(workflowId, summary);
  }

  async #updateRunClose(patch: Partial<RunClose>): Promise<void> {
    const storage = this.state?.storage;
    const current = await storage?.get<RunClose>(RUN_CLOSE_KEY);
    if (storage && current)
      await storage.put<RunClose>(RUN_CLOSE_KEY, { ...current, ...patch });
  }

  /** The settlement recorded for every invocation of `hold`, if there is one. */
  async #recordedCloseSettlement(
    runtime: RunnerRuntime,
    hold: RunCloseHold,
  ): Promise<{ digest: string; settledAt: number } | undefined> {
    const digest = await this.#recordedCloseDigest(runtime, hold.invocations);
    return digest === undefined ? undefined : { digest, settledAt: Date.now() };
  }

  async #recordedCloseDigest(
    runtime: RunnerRuntime,
    invocations: readonly { invocationId: string; permitGeneration: number }[],
  ): Promise<string | undefined> {
    const reader = await this.#resolveWorkflowRemoteReader(runtime);
    const digests = new Set<string | undefined>();
    for (const { invocationId, permitGeneration } of invocations)
      digests.add(
        (await reader?.readCloseSettlement?.(invocationId, permitGeneration))
          ?.digest,
      );
    const [digest] = digests;
    return digests.size === 1 ? digest : undefined;
  }

  /** Invocations that stop their step resuming. */
  async #resumeBlockers(
    runtime: RunnerRuntime,
    workflowId: string,
    runId: string,
  ): Promise<RemoteStepCloseBlocker[]> {
    const waiting = await this.#remoteStepWait(runtime, workflowId, runId);
    return waiting ? resumeBlockers(waiting.reader, workflowId, runId) : [];
  }

  /**
   * The journal reader and lifecycle of a run suspended on a workflow remote
   * step, or undefined for any other run. The stored suspension decides it, so
   * a failing reader refuses only a resume that could reach a held step.
   */
  async #remoteStepWait(
    runtime: RunnerRuntime,
    workflowId: string,
    runId: string,
  ): Promise<
    | {
        reader: WorkflowRemoteReader | undefined;
        lifecycle: RunLifecycleState | undefined;
      }
    | undefined
  > {
    if (
      this.workflowRemoteSteps ===
      DurableObjectRunner.prototype.workflowRemoteSteps
    )
      return undefined;
    const state = await runtime.authoritativeStartState(workflowId, runId, {
      includeLegacy: true,
    });
    if (!state || !suspendedOnRemoteStep(state.summary)) return undefined;
    return {
      reader: await this.#resolveWorkflowRemoteReader(runtime),
      lifecycle: lifecycleFromRequestContext(state.snapshot.requestContext),
    };
  }

  /**
   * `stored` without the due steps an invocation blocks, or undefined when the
   * run is closing under held close and nothing may resume. A step that is
   * newly blocked adds a notice for each of its invocations.
   */
  async #resumableDeadlines(
    runtime: RunnerRuntime,
    stored: SuspensionDeadlineRecord,
    now: number,
    notices: RemoteClosePendingNotice[],
  ): Promise<SuspensionDeadlineRecord | undefined> {
    const { workflowId, runId } = stored;
    const storage = this.state?.storage;
    if (!storage || !this.#isOwnRun(workflowId, runId)) return stored;
    const waiting = await this.#remoteStepWait(runtime, workflowId, runId);
    if (waiting?.lifecycle?.transitionIntent) {
      const holdsClose = await waiting.reader?.holdsClose?.(workflowId);
      if (waiting.reader?.hostHeldClose === true && holdsClose !== false)
        return undefined;
    }
    const blockers = waiting
      ? await resumeBlockers(waiting.reader, workflowId, runId)
      : [];
    const blocked = blockedDeadlines(stored, blockers, now);
    const record = await storage.get<RunClose>(RUN_CLOSE_KEY);
    const known = Array.isArray(record?.blockedSteps)
      ? record.blockedSteps
      : [];
    if (blocked.length === 0 && known.length === 0) return stored;
    const steps = blocked.map((entry) => entry.step);
    const found = blocked.filter((entry) => !known.includes(entry.step));
    if (found.length > 0 || known.length !== steps.length)
      await storage.put<RunClose>(RUN_CLOSE_KEY, {
        workflowId,
        runId,
        armedAt: now,
        attempts: 0,
        nextAttemptAt: now + RUN_CLOSE_RETRY_MS,
        ...record,
        blockedSteps: steps,
      });
    if (found.length > 0)
      notices.push(
        ...stepNotices(stored, found, blockers, waiting?.lifecycle, now),
      );
    return {
      ...stored,
      entries: stored.entries.filter((entry) => !steps.includes(entry.step)),
    };
  }

  /**
   * Read again the steps the record lists as blocked. Returns whether any is,
   * after adding a notice for each of their invocations.
   */
  async #recheckBlockedSteps(
    runtime: RunnerRuntime,
    { workflowId, runId, blockedSteps }: RunClose,
    lifecycle: RunLifecycleState | undefined,
    now: number,
    notices: RemoteClosePendingNotice[],
  ): Promise<boolean> {
    if (!Array.isArray(blockedSteps) || blockedSteps.length === 0) return false;
    const stored = ownSuspensionDeadlines(
      await this.#readSuspensionDeadlines(),
      workflowId,
      runId,
    );
    const blockers = await this.#resumeBlockers(runtime, workflowId, runId);
    const blocked = stored
      ? blockedDeadlines(stored, blockers, now).filter((entry) =>
          blockedSteps.includes(entry.step),
        )
      : [];
    await this.#updateRunClose({
      blockedSteps: blocked.map((entry) => entry.step),
    });
    if (!stored || blocked.length === 0) return false;
    notices.push(...stepNotices(stored, blocked, blockers, lifecycle, now));
    return true;
  }

  /**
   * Identify a remote-step request: the invocation belongs to this deployment
   * and run, and `principal` owns both. `owner` is absent once cleanup has
   * released the run.
   */
  async #authorizeRemoteStep(
    runtime: RunnerRuntime,
    reader: WorkflowRemoteReader,
    {
      workflowId,
      runId,
      invocationId,
    }: { workflowId: string; runId: string; invocationId: string },
    principal: ExecutionPrincipal,
  ) {
    const refused = (error: string, status: number) => ({
      refusal: json({ error }, status),
    });
    const invocation = await reader.getWorkflow(invocationId);
    const deploymentId =
      this.env &&
      typeof this.env === 'object' &&
      'DEPLOYMENT_TENANT' in this.env
        ? this.env.DEPLOYMENT_TENANT
        : undefined;
    if (
      invocation?.targetKind !== 'workflow' ||
      invocation.invocationId !== invocationId ||
      invocation.deploymentId !== reader.deploymentId ||
      invocation.deploymentId !== deploymentId ||
      invocation.tablePrefix !== reader.tablePrefix ||
      invocation.workflowId !== workflowId ||
      invocation.runId !== runId ||
      !samePrincipal(invocation.principal, principal)
    )
      return refused('invocation not found', 404);
    const state = await runtime.authoritativeStartState(workflowId, runId);
    const identity = state?.provenance.startIdentity;
    if (
      state?.storage !== 'd1' ||
      state.kind !== 'result' ||
      state.execution.tablePrefix !== invocation.tablePrefix ||
      state.execution.workflowId !== workflowId ||
      state.execution.runId !== runId ||
      state.execution.startToken !== invocation.startToken ||
      identity?.target.kind !== 'workflow' ||
      identity.target.id !== workflowId ||
      !isOwnedBy(identity.owner, principal) ||
      state.provenance.agentStart !== undefined
    )
      return refused('remote step run changed', 409);
    const owner = await this.runOwnership(this.env).owner('run', runId);
    if (owner && !isOwnedBy(owner, principal))
      return refused('run not found', 404);
    return { invocation, state, owner };
  }

  /** Whether `principal` started the run whose ownership has been released. */
  async #startedBy(
    workflowId: string,
    runId: string,
    principal: ExecutionPrincipal,
  ): Promise<boolean> {
    const receipt = await this.#readStartPrincipalReceipt(workflowId, runId);
    return receipt !== undefined && samePrincipal(receipt.principal, principal);
  }

  /** Settle a held close, or replay the settlement that already ended it. */
  async #settleRemoteStepClose(
    workflowId: string,
    runId: string,
    invocationId: string,
    settlement: RemoteCloseSettlement,
    principal: ExecutionPrincipal,
  ): Promise<Response> {
    const runtime = this.#ensureRuntime();
    const reader = await this.#resolveWorkflowRemoteReader(runtime);
    if (
      !reader?.recordCloseSettlement ||
      !reader.readCloseSettlement ||
      !reader.readHold
    )
      return json({ error: 'remote steps are unavailable' }, 503);
    const authorized = await this.#authorizeRemoteStep(
      runtime,
      reader,
      { workflowId, runId, invocationId },
      principal,
    );
    if ('refusal' in authorized) return authorized.refusal;
    const { state, owner } = authorized;
    const { digest, invocations } = settlement;
    const lifecycle = lifecycleFromRequestContext(
      state.snapshot.requestContext,
    );
    const terminal = lifecycle?.terminal;
    if (!owner && !(await this.#startedBy(workflowId, runId, principal)))
      return json({ error: 'run not found' }, 404);
    if (terminal) {
      const stored =
        terminal.settlement?.digest ??
        (await this.#recordedCloseDigest(runtime, invocations));
      if (stored === undefined)
        throw new RunCloseRefusedError('RUN_CLOSE_NOT_PENDING');
      if (stored !== digest)
        throw new RunCloseRefusedError('RUN_CLOSE_SETTLEMENT_CONFLICT');
      return json({
        kind: 'replay',
        status: terminal.status,
        settlementDigest: digest,
      } satisfies RemoteCloseSettlementResult);
    }
    const hold = lifecycle?.transitionIntent?.closeHold;
    if (!hold) throw new RunCloseRefusedError('RUN_CLOSE_NOT_PENDING');
    if (!owner) return json({ error: 'run not found' }, 404);
    const listed = new Map(
      hold.invocations.map((held) => [held.invocationId, held]),
    );
    if (
      invocations.length !== listed.size ||
      invocations.some(
        (named) =>
          listed.get(named.invocationId)?.permitGeneration !==
          named.permitGeneration,
      )
    )
      throw new RunCloseRefusedError('RUN_CLOSE_SETTLEMENT_MISMATCH');
    for (const named of invocations) {
      const held = listed.get(named.invocationId);
      const refusal =
        held &&
        closeSettlementRefusal(
          held,
          await reader.readHold(named.invocationId, named.permitGeneration),
          named.outcome,
        );
      if (refusal) throw new RunCloseRefusedError(refusal);
    }
    // The alarm commits from the recorded settlement if this request stops
    // after recording it.
    await this.#armRunClose(workflowId, runId, { required: true });
    await this.#updateRunClose({
      nextAttemptAt: Date.now() + RUN_CLOSE_RETRY_MS,
    });
    await this.#armNextAlarm();
    await reader.recordCloseSettlement(settlement);
    const result = await runtime.settleHeldClose(
      workflowId,
      runId,
      { digest, settledAt: Date.now() },
      (status, commitIntent) =>
        this.#cascadeChildren(workflowId, runId, status, commitIntent),
    );
    await this.#finalizeAndPublishTerminal(
      runtime,
      workflowId,
      runId,
      owner,
      result,
    );
    return json({
      kind: 'committed',
      status: result.cleanup.status,
      settlementDigest: digest,
    } satisfies RemoteCloseSettlementResult);
  }

  /**
   * Tell the host what waits for it. It runs outside the operation lock, which
   * the host's settlement of the close takes. The next attempt is stored
   * before the call, so a failure needs no write.
   */
  async #deliverClosePending(
    notices: readonly RemoteClosePendingNotice[],
  ): Promise<void> {
    if (notices.length === 0) return;
    const logFailure = (error: unknown) =>
      console.error('remote step pending notice failed', error);
    let notify: RemoteClosePendingNotifier | undefined;
    try {
      notify = this.#closePendingNotifier();
    } catch (error) {
      logFailure(error);
      return;
    }
    if (!notify) {
      // A host that only holds invocations needs no callback for a due step.
      for (const { workflowId, runId, stepDeadlineAt } of notices)
        if (stepDeadlineAt === undefined)
          console.error(
            `run '${runId}' of workflow '${workflowId}' stays open until its host settles the pending close, but workflowRemoteStepHost returns no notifyClosePending: restore the callback, or settle the invocations in the run's closePending through settle-close`,
          );
      return;
    }
    const send = notify;
    await Promise.all(
      notices.map(async (notice) => {
        try {
          const signal = AbortSignal.timeout(REMOTE_STEP_CLOSE_CALL_TIMEOUT_MS);
          await waitForSignal(send(notice, signal), signal);
        } catch (error) {
          logFailure(error);
        }
      }),
    );
  }

  async #clearRunClose(): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    try {
      if ((await storage.get<RunClose>(RUN_CLOSE_KEY)) === undefined) return;
      await storage.delete(RUN_CLOSE_KEY);
      // A run with no suspension deadline gets no later arm, so the record's
      // own wake would remain.
      await this.#armNextAlarm();
    } catch (error) {
      // The run has ended, and the alarm drops a record it finds afterwards.
      console.error('run close record could not be cleared', error);
    }
  }

  /**
   * Finish a cancellation or expiry that stopped before the run ended, and
   * collect the notices of what still waits for the host. Answers whether a due
   * attempt could not read the run.
   */
  async #finishRunClose(notices: RemoteClosePendingNotice[]): Promise<boolean> {
    const storage = this.state?.storage;
    const record = await storage?.get<RunClose>(RUN_CLOSE_KEY);
    const now = Date.now();
    if (!storage || !record || record.nextAttemptAt > now) return false;
    const { workflowId, runId, armedAt, attempts, fenceRefused } = record;
    // Stored before any work, so an attempt that stops or throws leaves a
    // future due time.
    await storage.put<RunClose>(RUN_CLOSE_KEY, {
      ...record,
      attempts: attempts + 1,
      fenceRefused: false,
      nextAttemptAt:
        now +
        Math.min(RUN_CLOSE_RETRY_MS * 2 ** attempts, RUN_CLOSE_RETRY_MAX_MS),
    });
    // Requests arm outside the operation lock. A record armed since the read
    // above belongs to a close this duty has not seen.
    const drop = async () => {
      const current = await storage.get<RunClose>(RUN_CLOSE_KEY);
      if (current?.armedAt === armedAt) await storage.delete(RUN_CLOSE_KEY);
    };
    try {
      this.#assertRunIdentity(workflowId, runId);
      const runtime = this.#ensureRuntime();
      const current = await runtime
        .authoritativeStartState(workflowId, runId, { includeLegacy: true })
        .catch((error: unknown) => {
          console.error('run close recovery could not read the run', error);
          return 'unreadable' as const;
        });
      // Kept without a time limit: the run may hold an accepted intent.
      if (current === 'unreadable') return true;
      const lifecycle = lifecycleFromRequestContext(
        current?.snapshot.requestContext,
      );
      const intent = lifecycle?.transitionIntent;
      const terminal = lifecycle?.terminal;
      const pending = intent ?? terminal;
      if (
        !current ||
        terminal?.cleanupCompletedAt !== undefined ||
        (!pending && isTerminalRunStatus(current.summary?.status))
      ) {
        await drop();
        return false;
      }
      if (!pending) {
        if (
          await this.#recheckBlockedSteps(
            runtime,
            record,
            lifecycle,
            now,
            notices,
          )
        )
          return false;
        if (now >= armedAt + RUN_CLOSE_INTENT_WAIT_MS) await drop();
        return false;
      }
      const hold = intent?.closeHold;
      const closeSettlement = hold
        ? await this.#recordedCloseSettlement(runtime, hold)
        : undefined;
      const closePending = runClosePending(lifecycle);
      if (lifecycle && closePending && !closeSettlement) {
        await this.#updateRunClose({ blockedSteps: '*' });
        notices.push({
          ...closePending,
          workflowId,
          runId,
          revision: lifecycle.revision,
        });
        return false;
      }
      if (
        intent?.childCascadeStarted &&
        (await storage.get(CHILD_CASCADE_KEY)) !== undefined
      )
        return false;
      const [principal] = pending.replayPrincipals;
      if (!principal) throw new RunStateUnreadableError(workflowId, runId);
      const owner =
        (await this.runOwnership(this.env).owner('run', runId)) ?? principal;
      const cascade = (
        status: RunTerminalStatus,
        commitIntent: () => Promise<void>,
      ) => this.#cascadeChildren(workflowId, runId, status, commitIntent);
      const result = closeSettlement
        ? await runtime.settleHeldClose(
            workflowId,
            runId,
            closeSettlement,
            cascade,
          )
        : await runtime.cascadeTerminateAsPrincipal(
            workflowId,
            runId,
            pending.status,
            owner,
            cascade,
            {
              closeGuard: intent
                ? await this.#remoteCloseGuard(runtime, workflowId, runId)
                : undefined,
            },
          );
      if (result.closePending) {
        await this.#publishPendingClose(workflowId, runId, result.summary);
        return false;
      }
      await this.#finalizeAndPublishTerminal(
        runtime,
        workflowId,
        runId,
        owner,
        result,
      );
    } catch (error) {
      if (!isExecutionFenceRefusal(error)) throw error;
      if (!fenceRefused)
        console.error(
          'run close recovery refused by the execution fence',
          error,
        );
      const current = await storage.get<RunClose>(RUN_CLOSE_KEY);
      if (current)
        await storage.put<RunClose>(RUN_CLOSE_KEY, {
          ...current,
          attempts,
          fenceRefused: true,
          nextAttemptAt: Date.now() + RUN_CLOSE_RETRY_MS,
        });
    }
    return false;
  }

  async #childResult(
    workflowId: string,
    runId: string,
    key: string,
  ): Promise<RunSummary> {
    assertChildRunKey(key);
    const ledger = this.#childRunLedger();
    const address = {
      parentWorkflowId: workflowId,
      parentRunId: runId,
      childKey: key,
    };
    const topology = this.childRunTopology(this.env);
    let entry = await ledger.get(address);
    if (topology && entry?.state === 'starting') {
      await withinChildRunCall(
        topology.resolveChildStart(entry.childWorkflowId, entry.childRunId),
      );
      entry = await ledger.get(address);
    }
    if (!entry || entry.state === 'refused')
      throw new ChildRunRefusedError(entry?.refusalCode ?? 'HOST_REFUSED');
    const result = await topology?.status(
      entry.childWorkflowId,
      entry.childRunId,
    );
    if (!result)
      throw new UnknownRunError(entry.childWorkflowId, entry.childRunId);
    return result;
  }

  async #stageParentNotice(
    workflowId: string,
    runId: string,
    cleanupRevision?: number,
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) throw new ChildRunRefusedError('HOST_REFUSED');
    if ((await storage.get<ParentNotice>(PARENT_NOTIFY_KEY)) !== undefined)
      return;
    const now = Date.now();
    const nextAttemptAt = now + SUSPENSION_DEADLINE_ARM_FLOOR_MS;
    // The wake can finish the ledger CAS if the object stops after writing the marker.
    await this.#armNextAlarm(nextAttemptAt);
    await storage.put<ParentNotice>(PARENT_NOTIFY_KEY, {
      workflowId,
      runId,
      settledAt: now,
      nextAttemptAt,
      attempts: 0,
      cleanupRevision,
    });
  }

  async #recordChildOutcome(
    workflowId: string,
    summary: RunSummary,
  ): Promise<void> {
    if (!summary.parentRunId || !isTerminalRunStatus(summary.status)) return;
    try {
      const entry = await this.#childRunLedger().getByRunId(summary.runId);
      if (!entry || entry.state === 'terminal' || entry.state === 'refused')
        return;
      const selected = await this.#ensureRuntime().authoritativeStartState(
        workflowId,
        summary.runId,
      );
      if (selected?.kind !== 'result')
        throw new RunStateUnreadableError(workflowId, summary.runId);
      const lifecycle = lifecycleFromRequestContext(
        selected.snapshot.requestContext,
      );
      if (
        lifecycle?.transitionIntent ||
        (lifecycle?.terminal &&
          !terminalCleanupFor(lifecycle)?.cleanupCompleted)
      )
        return;
      await this.#stageParentNotice(workflowId, summary.runId);
      await this.#settleChildOutcome(entry, selected);
    } catch (error) {
      console.error('child outcome recording failed', error);
      // Managed terminal cleanup stages its own notice before completion.
      if (summary.status === 'cancelled' || summary.status === 'timed_out')
        return;
      try {
        await this.#stageParentNotice(workflowId, summary.runId);
      } catch (noticeError) {
        console.error('child outcome recovery could not be armed', noticeError);
      }
    }
  }

  async #settleChildOutcome(
    entry: ChildRunLedgerEntry,
    selected: AuthoritativeStartState,
  ): Promise<void> {
    if (
      selected.kind !== 'result' ||
      !isTerminalRunStatus(selected.summary.status)
    )
      throw new RunStateUnreadableError(
        entry.childWorkflowId,
        entry.childRunId,
      );
    const lineage = parseRunLineage(
      selected.snapshot.requestContext?.[RUN_LINEAGE_CONTEXT_KEY],
    );
    if (!matchesChildLineage(entry, lineage))
      throw new Error('child outcome does not match its reservation');
    const ledger = this.#childRunLedger();
    if (entry.state === 'starting')
      await ledger.resolveStarting(entry.childRunId, 'admitted');
    await ledger.settle(entry.childRunId, selected.summary);
  }

  async #receiveChildCascade(
    request: Request,
    workflowId: string,
    runId: string,
  ): Promise<Response> {
    this.#assertRunIdentity(workflowId, runId);
    const { status, parentWorkflowId, parentRunId } =
      (await readJson<Partial<ChildCascade>>(request)) ?? {};
    if (
      (status !== 'cancelled' && status !== 'timed_out') ||
      !isPathSafeId(parentWorkflowId) ||
      !isPathSafeId(parentRunId)
    )
      throw new InvalidRunRequestError('invalid child cascade body');
    const ledger = this.#childRunLedger();
    const entry = await ledger.getByRunId(runId);
    if (
      !entry ||
      entry.childWorkflowId !== workflowId ||
      entry.parentWorkflowId !== parentWorkflowId ||
      entry.parentRunId !== parentRunId ||
      entry.cancelRequestedAt === undefined
    )
      throw new ChildRunRefusedError('HOST_REFUSED');
    const done = () => new Response(null, { status: 204 });
    if (entry.state === 'terminal' || entry.state === 'refused') return done();

    const runtime = this.#ensureRuntime();
    const read = async () => {
      const selected = await runtime.authoritativeStartState(workflowId, runId);
      const lineage = parseRunLineage(
        selected?.snapshot.requestContext?.[RUN_LINEAGE_CONTEXT_KEY],
      );
      if (selected && !matchesChildLineage(entry, lineage))
        throw new ChildRunRefusedError('HOST_REFUSED');
      return selected;
    };
    // Read first: a run this object cannot read must not leave a record.
    const selected = await read();
    const closeGuard = await this.#remoteCloseGuard(runtime, workflowId, runId);
    await this.#armRunClose(workflowId, runId, {
      required: closeGuard !== undefined,
    });
    const frameKey = this.#inFlightKey(workflowId, runId);
    const frame = this.#startsInFlight.get(frameKey);
    const frameOwner = matchesChildLineage(entry, frame?.childLineage)
      ? frame?.owner
      : undefined;
    const owner = selected?.provenance.startIdentity?.owner ?? frameOwner;
    const lifecycle = lifecycleFromRequestContext(
      selected?.snapshot.requestContext,
    );
    if (owner && !lifecycle?.terminal) {
      try {
        await runtime.cancelActiveExecution(
          workflowId,
          runId,
          lifecycle?.transitionIntent?.status ?? status,
          [owner],
          undefined,
          undefined,
          closeGuard !== undefined,
        );
      } catch (error) {
        if (!(error instanceof RunTerminalConflictError)) {
          if (
            !(error instanceof UnknownRunError) ||
            !frameOwner ||
            !frame ||
            frame.unwound ||
            this.#startsInFlight.get(frameKey) !== frame
          )
            throw error;
          frame.pendingTerminal ??= { status, replayPrincipals: [frameOwner] };
        }
      }
    }

    return this.#withOperationLock(async () => {
      const current = await read();
      if (!current) {
        const journal = await this.state?.storage?.get(RUN_OWNER_RECOVERY_KEY);
        if (journal !== undefined) throw new RunStartPendingError();
        // A queued start rechecks the stamped reservation before admission.
        if (await ledger.refuseCancelledStart(runId)) return done();
        const row = await ledger.getByRunId(runId);
        if (row?.state === 'refused' || row?.state === 'terminal')
          return done();
        throw new RunStateUnreadableError(workflowId, runId);
      }
      const currentLifecycle = lifecycleFromRequestContext(
        current.snapshot.requestContext,
      );
      if (
        current.kind === 'result' &&
        isTerminalRunStatus(current.summary.status) &&
        !currentLifecycle?.transitionIntent &&
        (!currentLifecycle?.terminal ||
          terminalCleanupFor(currentLifecycle)?.cleanupCompleted)
      ) {
        await this.#recordRunEnd(workflowId, current.summary);
        return done();
      }
      const currentOwner = current.provenance.startIdentity?.owner;
      if (!currentOwner) throw new ChildRunRefusedError('HOST_REFUSED');
      const transition = await runtime.cascadeTerminateAsPrincipal(
        workflowId,
        runId,
        currentLifecycle?.transitionIntent?.status ?? status,
        currentOwner,
        (terminalStatus, commitIntent) =>
          this.#cascadeChildren(
            workflowId,
            runId,
            terminalStatus,
            commitIntent,
          ),
        { closeGuard },
      );
      if (transition.closePending) {
        await this.#publishPendingClose(workflowId, runId, transition.summary);
        return done();
      }
      await this.#finalizeAndPublishTerminal(
        runtime,
        workflowId,
        runId,
        currentOwner,
        transition,
      );
      return done();
    });
  }

  async #sendParentNotice(): Promise<void> {
    const storage = this.state?.storage;
    const notice = await storage?.get<ParentNotice>(PARENT_NOTIFY_KEY);
    if (!storage || !notice || notice.nextAttemptAt > Date.now()) return;
    const { workflowId, runId } = notice;
    this.#assertRunIdentity(workflowId, runId);
    const abandon = async () => {
      await storage.delete(PARENT_NOTIFY_KEY);
      logChildRunRetryAbandoned(workflowId, runId);
    };
    let expiresAt = notice.settledAt + CHILD_RUN_RETRY_LIMIT_MS;
    try {
      const ledger = this.#childRunLedger();
      let entry = await ledger.getByRunId(runId);
      if (entry && entry.state !== 'terminal' && entry.state !== 'refused') {
        const runtime = this.#ensureRuntime();
        const selected = await runtime.authoritativeStartState(
          workflowId,
          runId,
        );
        if (
          selected?.kind !== 'result' ||
          !isTerminalRunStatus(selected.summary.status)
        )
          throw new RunStateUnreadableError(workflowId, runId);
        const lifecycle = lifecycleFromRequestContext(
          selected.snapshot.requestContext,
        );
        const cleanup = terminalCleanupFor(lifecycle);
        if (
          lifecycle?.transitionIntent ||
          (cleanup &&
            !cleanup.cleanupCompleted &&
            cleanup.revision !== notice.cleanupRevision)
        )
          throw new RunStateUnreadableError(workflowId, runId);
        const summary =
          cleanup && !cleanup.cleanupCompleted
            ? await runtime.completeTerminalCleanup(
                workflowId,
                runId,
                cleanup.revision,
              )
            : selected.summary;
        await this.#settleChildOutcome(entry, { ...selected, summary });
        entry = await ledger.getByRunId(runId);
      }
      if (!entry || entry.state === 'refused') {
        await storage.delete(PARENT_NOTIFY_KEY);
        return;
      }
      if (entry.state !== 'terminal')
        throw new RunStateUnreadableError(workflowId, runId);
      expiresAt = entry.updatedAt + CHILD_RUN_RETRY_LIMIT_MS;
      if (Date.now() >= expiresAt) {
        await abandon();
        return;
      }
      const topology = this.childRunTopology(this.env);
      if (topology?.notifyChildSettled) {
        const signal = AbortSignal.timeout(
          Math.min(
            CHILD_RUN_CALL_TIMEOUT_MS,
            Math.max(0, expiresAt - Date.now()),
          ),
        );
        await waitForChildCall(
          topology.notifyChildSettled(
            entry.parentWorkflowId,
            entry.parentRunId,
            signal,
          ),
          signal,
        );
      }
      await storage.delete(PARENT_NOTIFY_KEY);
    } catch (error) {
      const now = Date.now();
      if (now >= expiresAt) {
        await abandon();
        return;
      }
      const attempts = notice.attempts + 1;
      await storage.put<ParentNotice>(PARENT_NOTIFY_KEY, {
        ...notice,
        attempts,
        nextAttemptAt: childRunRetryAt(now, attempts, expiresAt),
      });
      console.error('child settlement notice failed', error);
    }
  }

  async #readChildAwait(
    workflowId: string,
    summary: RunSummary,
    entry: SuspensionDeadlineEntry,
  ): Promise<ChildAwaitDelivery | undefined> {
    const awaitChildren = childAwaitForStep(summary, entry.step);
    if (!awaitChildren) return undefined;
    const { keys, mode } = awaitChildren;
    const rows = await this.#childRunLedger().listTerminal(
      { parentWorkflowId: workflowId, parentRunId: summary.runId },
      keys,
    );
    const childRunIds: string[] = [];
    const outcomes = new Map<
      string,
      NonNullable<ChildRunLedgerEntry['outcome']>
    >();
    let finishedOnTime = 0;
    let newlyFinishedOnTime = false;
    for (const row of rows) {
      if (!row.outcome) continue;
      const undelivered = row.deliveredAt === undefined;
      if (undelivered) childRunIds.push(row.childRunId);
      outcomes.set(row.childKey, row.outcome);
      if (row.updatedAt <= entry.deadlineAt) {
        finishedOnTime++;
        if (undelivered) newlyFinishedOnTime = true;
      }
    }
    return {
      ready:
        newlyFinishedOnTime &&
        (mode === 'any' || finishedOnTime === keys.length),
      childRunIds,
      resumeData: {
        [CHILDREN_RESUME_KEY]: { mode, outcomes: Object.fromEntries(outcomes) },
      },
    };
  }

  async #resumeChildAwait(
    runtime: RunnerRuntime,
    workflowId: string,
    summary: RunSummary,
    entry: SuspensionDeadlineEntry,
    delivery: ChildAwaitDelivery,
    armed: boolean,
    timeout?: SuspensionTimeoutResumeData,
  ): Promise<RunSummary> {
    const { runId, requestedBy, requestedByKind } = summary;
    const next = await this.#withLeg(
      workflowId,
      runId,
      timeout ? 'deadline' : 'resume',
      () =>
        runtime.resumeChildAwait(workflowId, runId, {
          step: [entry.step],
          expectedSuspension: {
            suspendedAt: entry.suspendedAt,
            resumeCount: entry.resumeCount,
          },
          resumeData: { ...timeout, ...delivery.resumeData },
          ...(requestedBy === undefined && timeout
            ? {
                requestedBy: SUSPENSION_DEADLINE_PRINCIPAL_ID,
                requestedByKind: 'system' as const,
              }
            : requestedBy !== undefined && requestedByKind === undefined
              ? { requestedBy, requestedByKind: 'human' as const }
              : {}),
        }),
      armed,
      false,
    );
    if (this.#suspensionFenceMatches(next, entry))
      throw new Error('child await resume outcome is unresolved');
    try {
      await this.#childRunLedger().markDelivered(delivery.childRunIds);
      if (hasChildAwait(next)) this.#queueChildAwait(workflowId, runId);
    } catch (error) {
      console.error('child await delivery bookkeeping failed', error);
    }
    return next;
  }

  async #attemptChildAwait(
    runtime: RunnerRuntime,
    summary: RunSummary,
    stored: SuspensionDeadlineRecord,
    entry: SuspensionDeadlineEntry,
    armed: boolean,
    now: number,
  ): Promise<RunSummary | null | undefined> {
    const { workflowId, runId } = stored;
    const attempts = (entry.attempts ?? 0) + 1;
    const exhausted = attempts >= MAX_SUSPENSION_DEADLINE_ATTEMPTS;
    let settling = entry.childRetry === 'settle';
    let failure: unknown;
    if (!settling) {
      try {
        const delivery = await this.#readChildAwait(workflowId, summary, entry);
        if (!delivery) return undefined;
        if (!delivery.ready && now < entry.deadlineAt) {
          if (entry.childRetry === undefined) return undefined;
          await this.#writeSuspensionDeadlines(workflowId, runId, stored, [
            ...entriesWithoutStep(stored.entries, entry.step),
            { ...entry, nextAttemptAt: entry.deadlineAt },
          ]);
          return null;
        }
        await runtime.assertExistingRunAllowed(workflowId, runId);
        return await this.#resumeChildAwait(
          runtime,
          workflowId,
          summary,
          entry,
          delivery,
          armed,
          delivery.ready ? undefined : suspensionTimeoutResumeData(entry, now),
        );
      } catch (error) {
        failure = error;
        settling =
          error instanceof ChildAwaitResumeSchemaError ||
          (exhausted && !isExecutionFenceRefusal(error));
      }
    }
    if (settling) {
      try {
        await this.#stageRemoteStepClose(workflowId, runId);
        const failed = await runtime.failChildAwaitResume(
          workflowId,
          runId,
          entry,
        );
        if (failed) {
          try {
            await this.#reconcileQuestions(workflowId, failed);
          } catch (error) {
            console.error(
              'child await failure question reconciliation failed',
              error,
            );
          }
          await this.#recordRunEnd(workflowId, failed);
          await this.#settleClosedRunInvocationsBestEffort(workflowId, runId);
        }
        return failed ?? (await runtime.authoritativeStatus(workflowId, runId));
      } catch (error) {
        failure = error;
      }
    }
    console.error(
      exhausted
        ? 'child await retry budget exhausted'
        : 'child await resume will retry',
      { workflowId, runId, step: entry.step, attempts, error: failure },
    );
    const retryAt =
      Date.now() + SUSPENSION_DEADLINE_RETRY_MS * 2 ** (attempts - 1);
    await this.#writeSuspensionDeadlines(workflowId, runId, stored, [
      ...entriesWithoutStep(stored.entries, entry.step),
      exhausted
        ? tombstoned(entry)
        : {
            ...entry,
            attempts,
            childRetry: settling ? 'settle' : 'resume',
            // Keep one attempt for the deadline after pre-deadline failures.
            nextAttemptAt:
              !settling && attempts === MAX_SUSPENSION_DEADLINE_ATTEMPTS - 1
                ? Math.max(retryAt, entry.deadlineAt)
                : retryAt,
          },
    ]);
    return null;
  }

  async #resumeReadyChildAwait(
    workflowId: string,
    runId: string,
    armed: boolean,
    stored?: SuspensionDeadlineRecord | null,
  ): Promise<
    { summary: RunSummary; ended: SuspensionDeadlineEntry } | null | undefined
  > {
    const runtime = this.#ensureRuntime();
    const selected = await runtime.authoritativeStartState(workflowId, runId, {
      includeLegacy: true,
    });
    if (
      selected?.summary?.status !== 'suspended' ||
      lifecycleFromRequestContext(selected.snapshot.requestContext)
        ?.transitionIntent
    )
      return undefined;
    const { summary } = selected;
    if (hasInvalidChildAwait(summary)) return undefined;
    const previous =
      stored === undefined
        ? await this.#readSuspensionDeadlines()
        : (stored ?? undefined);
    const record: SuspensionDeadlineRecord = {
      version: 1,
      workflowId,
      runId,
      entries: mergeSuspensionDeadlines(
        ownSuspensionDeadlines(previous, workflowId, runId),
        suspensionDeadlinesOf(summary).entries,
      ),
    };
    for (const entry of record.entries) {
      const now = Date.now();
      if (entry.deadlineAt <= now || entry.attempts !== undefined) continue;
      const next = await this.#attemptChildAwait(
        runtime,
        summary,
        record,
        entry,
        armed,
        now,
      );
      if (next !== undefined) return next && { summary: next, ended: entry };
    }
    return undefined;
  }

  #queueChildAwait(workflowId: string, runId: string): void {
    const queued = this.#withOperationLock(async () => {
      try {
        const resumed = await this.#resumeReadyChildAwait(
          workflowId,
          runId,
          false,
        );
        if (!resumed) return;
        if (
          await this.#reconcileSuspensionDeadlinesBestEffort(
            workflowId,
            runId,
            resumed.summary,
          )
        )
          await this.#armNextAlarm();
        await this.#publishChildAwaitResume(
          workflowId,
          resumed.summary,
          resumed.ended,
        );
      } catch (error) {
        console.error('child await reconciliation failed', error);
        await this.#armNextAlarm(Date.now() + SUSPENSION_DEADLINE_RETRY_MS);
      }
    }).catch((error: unknown) =>
      console.error('child await wake failed', error),
    );
    this.state?.waitUntil?.(queued);
  }

  async #publishChildAwaitResume(
    workflowId: string,
    summary: RunSummary,
    ended?: SuspensionDeadlineEntry,
  ): Promise<void> {
    try {
      this.#broadcastRunSummary(summary);
    } catch (error) {
      console.error('child await broadcast failed', error);
    }
    await this.#reconcileApprovalsBestEffort(
      workflowId,
      summary.runId,
      summary,
      ended,
    );
  }

  async #rejectInvalidChildAwait(
    workflowId: string,
    summary: RunSummary,
  ): Promise<RunSummary> {
    if (!hasInvalidChildAwait(summary)) return summary;
    await this.#stageRemoteStepClose(workflowId, summary.runId);
    const failed = await this.#ensureRuntime().failInvalidChildAwait(
      workflowId,
      summary.runId,
      hasInvalidChildAwait,
    );
    if (failed)
      await this.#settleClosedRunInvocationsBestEffort(
        workflowId,
        summary.runId,
      );
    return failed ?? summary;
  }

  async #reconcileChildStarts(
    workflowId: string,
    runId: string,
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage || !hasDatabaseBinding(this.env)) return;
    const topology = this.childRunTopology(this.env);
    if (!topology) return;
    const address = { parentWorkflowId: workflowId, parentRunId: runId };
    const ledger = this.#childRunLedger();
    const starting = await ledger.listStarting(address);
    const recovery = await storage.get(CHILD_START_RECOVERY_KEY);
    if (starting.length === 0) {
      if (recovery !== undefined)
        await storage.delete(CHILD_START_RECOVERY_KEY);
      return;
    }
    if (recovery === undefined)
      await storage.put(CHILD_START_RECOVERY_KEY, true);
    const resolutions = await Promise.allSettled(
      starting.map((entry) =>
        withinChildRunCall(
          topology.resolveChildStart(entry.childWorkflowId, entry.childRunId),
        ),
      ),
    );
    for (const resolution of resolutions) {
      if (resolution.status === 'rejected')
        console.error('child start resolution failed', resolution.reason);
    }
    if ((await ledger.listStarting(address)).length === 0)
      await storage.delete(CHILD_START_RECOVERY_KEY);
  }

  async #resolveChildStart(workflowId: string, runId: string): Promise<void> {
    const ledger = this.#childRunLedger();
    const runtime = this.#ensureRuntime();
    const resolve = async (allowAbsence: boolean) => {
      const entry = await ledger.getByRunId(runId);
      if (entry?.state !== 'starting' || entry.childWorkflowId !== workflowId)
        return true;
      const state = await runtime.authoritativeStartState(workflowId, runId);
      if (state) {
        const lineage = parseRunLineage(
          state.snapshot.requestContext?.[RUN_LINEAGE_CONTEXT_KEY],
        );
        if (!matchesChildLineage(entry, lineage))
          throw new RunStateUnreadableError(workflowId, runId);
        // Start recovery and cascade record the outcome after their own cleanup.
        const recordOutcome =
          entry.cancelRequestedAt === undefined &&
          state.kind === 'result' &&
          isTerminalRunStatus(state.summary.status) &&
          (await this.state?.storage.get(RUN_OWNER_RECOVERY_KEY)) === undefined;
        await ledger.resolveStarting(runId, 'admitted');
        if (recordOutcome)
          await this.#recordChildOutcome(workflowId, state.summary);
        return true;
      }
      if (
        Date.now() - entry.createdAt < CHILD_RUN_CALL_TIMEOUT_MS &&
        entry.cancelRequestedAt === undefined
      )
        return true;
      if (!allowAbsence) return false;
      if (
        entry.cancelRequestedAt !== undefined &&
        (await this.state?.storage.get(RUN_OWNER_RECOVERY_KEY)) !== undefined
      )
        throw new RunStartPendingError();
      await ledger.resolveStarting(runId, 'absent');
      return true;
    };
    // An absent observation must exclude a concurrent initial admission.
    if (!(await resolve(false)))
      await this.#withOperationLock(() => resolve(true));
  }

  async #childStartEntry(
    workflowId: string,
    runId: string,
    body: StartBody,
  ): Promise<ChildRunLedgerEntry> {
    const { inputData, deadlineMs, requestContext } = body;
    assertRunInputDepth('inputData', inputData);
    for (const value of Object.values(requestContext ?? {}))
      assertRunInputDepth('a requestContext value', value);
    const entry = await this.#childRunLedger().getByRunId(runId);
    if (
      !entry ||
      entry.childWorkflowId !== workflowId ||
      entry.inputDigest !== (await childJsonDigest(inputData)) ||
      (entry.state === 'starting' &&
        entry.dispatchDigest !==
          (await childJsonDigest([deadlineMs ?? null, requestContext ?? null])))
    ) {
      throw new ChildRunRefusedError('HOST_REFUSED');
    }
    if (entry.state === 'refused')
      throw new ChildRunRefusedError(entry.refusalCode ?? 'HOST_REFUSED');
    return entry;
  }

  async #childAdmission(entry: ChildRunLedgerEntry): Promise<ChildAdmission> {
    try {
      return await this.#readChildAdmission(entry);
    } catch (error) {
      if (error instanceof ChildRunRefusedError)
        await this.#childRunLedger().markRefused(
          entry.childRunId,
          Date.now(),
          error.code,
        );
      throw error;
    }
  }

  async #readChildAdmission(
    entry: ChildRunLedgerEntry,
  ): Promise<ChildAdmission> {
    const ledger = this.#childRunLedger();
    const { parentWorkflowId, parentRunId, childKey, childWorkflowId } = entry;
    const source = await this.#childParent(
      parentWorkflowId,
      parentRunId,
      childKey,
    );
    const receipt = await this.childRunTopology(this.env)?.startPrincipal(
      parentWorkflowId,
      parentRunId,
    );
    const owner = await this.#registeredChildOwner(
      parentRunId,
      receipt?.principal,
      source.originalOwner,
    );
    if (
      source.parent.rootRunId !== entry.rootRunId ||
      source.parent.depth + 1 !== entry.depth
    ) {
      throw new ChildRunRefusedError('HOST_REFUSED');
    }
    if (
      entry.versionPin !== undefined &&
      (await this.workflowVersion(this.env)?.(childWorkflowId)) !==
        entry.versionPin
    ) {
      throw new ChildRunRefusedError('VERSION_UNAVAILABLE');
    }
    const current = await ledger.getByRunId(entry.childRunId);
    if (
      current?.state !== 'starting' ||
      current.cancelRequestedAt !== undefined ||
      (source.deadlineAt !== undefined && source.deadlineAt <= Date.now())
    ) {
      throw new ChildRunRefusedError('HOST_REFUSED');
    }
    const lineage: RunLineage = {
      version: 1,
      parentWorkflowId,
      parentRunId,
      rootWorkflowId: source.rootWorkflowId,
      rootRunId: entry.rootRunId,
      depth: entry.depth,
      childKey,
    };
    return {
      owner,
      lineage,
      parentDeadlineAt: source.deadlineAt,
      runRequester: source.parent.runRequester,
    };
  }

  async #reconcileQuestions(
    workflowId: string,
    summary: RunSummary,
  ): Promise<void> {
    const questions = currentQuestions(workflowId, summary);
    if (questions.length === 0 && !isTerminalRunStatus(summary.status)) return;
    const db = this.#questionDatabase();
    if (!db) {
      if (questions.length > 0)
        throw new Error('question suspensions require a D1 database');
      return;
    }
    if (isTerminalRunStatus(summary.status)) {
      await supersedeOpenQuestions(db, workflowId, summary.runId);
    }
    for (const question of questions) {
      let existing = await getQuestion(
        db,
        workflowId,
        summary.runId,
        question.questionId,
        question,
      );
      if (!existing) {
        await this.#ensureRuntime().assertExistingRunAllowed(
          workflowId,
          summary.runId,
        );
        await openQuestion(
          db,
          question,
          this.runLifecycle(this.env)?.humanNotifications,
        );
        existing = await getQuestion(
          db,
          workflowId,
          summary.runId,
          question.questionId,
          question,
        );
      }
      if (existing) await this.#applyEarlyAnswer(db, existing);
    }
  }

  async #armQuestionRecovery(workflowId: string, runId: string): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    await this.#armNextAlarm(Date.now() + RUN_OWNER_RECOVERY_DELAY_MS);
    const previous = await storage.get<QuestionRecovery>(QUESTION_RECOVERY_KEY);
    if (previous?.workflowId !== workflowId || previous.runId !== runId)
      await storage.put<QuestionRecovery>(QUESTION_RECOVERY_KEY, {
        workflowId,
        runId,
      });
  }

  async #applyEarlyAnswer(
    db: ApprovalDatabase,
    question: QuestionRecord,
  ): Promise<void> {
    const early = await readEarlyAnswer(db, question);
    if (!early) return;
    if (question.state !== 'open') {
      await deleteEarlyAnswer(db, question);
      return;
    }
    const { workflowId, runId, questionId } = question;
    await this.#ensureRuntime().assertExistingRunAllowed(workflowId, runId);
    const hooks = this.runLifecycle(this.env);
    let decision: ApprovalAuditEvent['decision'] = 'denied';
    let reason = 'forbidden';
    let fieldIds: string[] = [];
    let allowed = false;
    if (early.state === 'invalid') {
      decision = 'error';
      reason = 'invalid stored submission';
    } else {
      try {
        allowed =
          (await hooks?.authorizeAnswer?.(question, early.principal, {
            storedSubmission: true,
          })) === true;
      } catch {
        decision = 'error';
        reason = 'authorization failed';
      }
    }
    if (early.state === 'ready' && allowed) {
      await this.#armQuestionRecovery(workflowId, runId);
      try {
        await answerQuestion(
          db,
          question,
          early.principal,
          early.answers,
          early.idempotencyKey,
        );
        await deleteEarlyAnswer(db, question);
        return;
      } catch (error) {
        if (!(error instanceof AnswersInvalidError)) throw error;
        fieldIds = error.fieldIds;
        reason = 'invalid answers';
      }
    }
    await deleteEarlyAnswer(db, question);
    const event: ApprovalAuditEvent = {
      action: 'question.early-answer',
      actor:
        early.principal?.kind === 'human'
          ? { id: early.principal.id, role: early.principal.role }
          : null,
      resource: `question:${workflowId}:${runId}:${questionId}`,
      decision,
      reason,
      detail: { fieldIds },
    };
    try {
      if (hooks?.audit) {
        Promise.resolve(hooks.audit(event)).catch((error: unknown) => {
          console.error('early question answer audit failed', error);
        });
      } else {
        console.log(JSON.stringify({ type: 'audit', ...event }));
      }
    } catch (error) {
      console.error('early question answer audit failed', error);
    }
  }

  async #reconcileQuestionsOnRead(
    workflowId: string,
    summary: RunSummary,
  ): Promise<RunSummary> {
    const questions = currentQuestions(workflowId, summary);
    if (questions.length === 0) return summary;
    const db = this.#questionDatabase();
    if (db) {
      const settled = await Promise.all(
        questions.map(async (question) => {
          const existing = await getQuestion(
            db,
            workflowId,
            summary.runId,
            question.questionId,
            question,
          );
          return (
            existing !== null &&
            existing.state !== 'answered' &&
            existing.state !== 'expired' &&
            (existing.state !== 'open' ||
              !(await readEarlyAnswer(db, question)))
          );
        }),
      );
      if (settled.every(Boolean)) return summary;
    }
    return this.#withOperationLock(async () => {
      const runtime = this.#ensureRuntime();
      const current = await runtime.authoritativeStatus(
        workflowId,
        summary.runId,
      );
      if (!current) return summary;
      try {
        return await this.#recoverQuestionResumes(
          runtime,
          workflowId,
          current,
          false,
        );
      } catch (error) {
        console.error('question status reconciliation failed', error);
        return current;
      }
    });
  }

  async #recoverQuestionResumes(
    runtime: RunnerRuntime,
    workflowId: string,
    summary: RunSummary,
    armed: boolean,
  ): Promise<RunSummary> {
    await this.#reconcileQuestions(workflowId, summary);
    const db = this.#questionDatabase();
    let pending = false;
    if (db) {
      for (const question of currentQuestions(workflowId, summary)) {
        const stored = await getQuestion(
          db,
          workflowId,
          summary.runId,
          question.questionId,
          question,
        );
        if (stored?.state !== 'answered' && stored?.state !== 'expired')
          continue;
        pending = true;
        const resumed = await this.#resumeSettledQuestion(
          runtime,
          db,
          stored,
          summary,
          armed,
        );
        if (resumed === null) continue;
        return (
          resumed ??
          (await runtime.authoritativeStatus(workflowId, summary.runId)) ??
          summary
        );
      }
    }
    if (!pending) await this.#clearQuestionRecovery();
    return summary;
  }

  async #clearQuestionRecovery(): Promise<void> {
    const storage = this.state?.storage;
    if (storage && (await storage.get(QUESTION_RECOVERY_KEY)) !== undefined)
      await storage.delete(QUESTION_RECOVERY_KEY);
  }

  async #resumeSettledQuestion(
    runtime: RunnerRuntime,
    db: ApprovalDatabase,
    question: QuestionRecord,
    summary: RunSummary,
    armed: boolean,
  ): Promise<RunSummary | null | undefined> {
    const { workflowId, runId, questionId, stepKey, suspendedAt, resumeCount } =
      question;
    const storage = this.state?.storage;
    const recovery = await storage?.get<QuestionRecovery>(
      QUESTION_RECOVERY_KEY,
    );
    const retries =
      recovery?.workflowId === workflowId && recovery.runId === runId
        ? (recovery.retries ?? [])
        : [];
    const retry = retries.find(
      (entry) =>
        entry.questionId === questionId &&
        sameQuestionSuspension(entry, question),
    );
    if (retry && retry.nextAttemptAt > Date.now()) return null;
    if (recovery?.workflowId !== workflowId || recovery.runId !== runId)
      await this.#armQuestionRecovery(workflowId, runId);
    const settle = async () => {
      const failed = await runtime.failQuestionResume(
        workflowId,
        runId,
        question,
      );
      if (failed) {
        await this.#reconcileQuestions(workflowId, failed);
        await this.#recordRunEnd(workflowId, failed);
        await this.#finishQuestionResume(workflowId, failed);
      }
      return failed;
    };
    if (retry?.attempts === MAX_SUSPENSION_DEADLINE_ATTEMPTS) return settle();
    try {
      return await this.#resumeQuestion(runtime, db, question, summary, armed);
    } catch (error) {
      if (
        isExecutionFenceRefusal(error) ||
        isRunStartPendingError(error) ||
        error instanceof RunStateUnreadableError ||
        error instanceof RunTerminalConflictError
      )
        throw error;

      const attempts = (retry?.attempts ?? 0) + 1;
      const exhausted = attempts >= MAX_SUSPENSION_DEADLINE_ATTEMPTS;
      const current = currentQuestions(workflowId, summary);
      const now = Date.now();
      await storage?.put<QuestionRecovery>(QUESTION_RECOVERY_KEY, {
        workflowId,
        runId,
        retries: [
          ...retries.filter(
            (entry) =>
              entry !== retry &&
              current.some(
                (candidate) =>
                  candidate.questionId === entry.questionId &&
                  sameQuestionSuspension(candidate, entry),
              ),
          ),
          {
            questionId,
            stepKey,
            suspendedAt,
            resumeCount,
            attempts,
            nextAttemptAt: exhausted
              ? now
              : now + SUSPENSION_DEADLINE_RETRY_MS * 2 ** (attempts - 1),
          },
        ],
      });
      if (exhausted) return settle();
      throw error;
    }
  }

  async #resumeQuestion(
    runtime: RunnerRuntime,
    db: ApprovalDatabase,
    question: QuestionRecord,
    summary: RunSummary,
    armed: boolean,
  ): Promise<RunSummary | undefined> {
    const { workflowId, runId, questionId, stepKey, suspendedAt, resumeCount } =
      question;
    const expired = question.state === 'expired';
    let answer: QuestionAnswerResumeData[typeof QUESTION_ANSWER_RESUME_KEY];
    let requestedBy: string;
    let requestedByKind: ExecutionPrincipalKind;
    if (expired) {
      answer = { questionId, answered: false, reason: 'expired' };
      requestedBy = summary.requestedBy ?? SUSPENSION_DEADLINE_PRINCIPAL_ID;
      requestedByKind =
        summary.requestedByKind ??
        (summary.requestedBy === undefined ? 'system' : 'human');
    } else {
      const { answers, answeredBy } = question;
      if (!answers || !answeredBy)
        throw new Error('stored question answer has no answers');
      answer = { questionId, answered: true, answers, answeredBy };
      requestedBy = answeredBy.id;
      requestedByKind = answeredBy.kind;
    }
    let resumed: RunSummary;
    try {
      resumed = await this.#withLeg(
        workflowId,
        runId,
        expired ? 'deadline' : 'resume',
        () =>
          runtime.resume(workflowId, runId, {
            // The storage key is the complete step id, which can contain dots.
            step: [stepKey],
            expectedSuspension: {
              suspendedAt,
              ...(resumeCount === 0 ? {} : { resumeCount }),
            },
            requestedBy,
            requestedByKind,
            resumeData: {
              [QUESTION_ANSWER_RESUME_KEY]: answer,
            } satisfies QuestionAnswerResumeData,
          }),
        armed,
      );
    } catch (error) {
      if (error instanceof SuspensionChangedError) {
        await supersedeQuestion(db, question);
        return undefined;
      }
      if (error instanceof RunNotSuspendedError) return undefined;
      throw error;
    }
    const remaining = currentQuestions(workflowId, resumed);
    if (
      remaining.some(
        (entry) =>
          entry.questionId === questionId &&
          sameQuestionSuspension(entry, question),
      )
    ) {
      throw new QuestionResumeUnresolvedError(
        'question resume outcome is unresolved',
      );
    }
    await this.#finishQuestionResume(workflowId, resumed);
    return resumed;
  }

  async #finishQuestionResume(
    workflowId: string,
    summary: RunSummary,
  ): Promise<void> {
    const { runId } = summary;
    try {
      if (currentQuestions(workflowId, summary).length === 0)
        await this.#clearQuestionRecovery();
      if (
        await this.#reconcileSuspensionDeadlinesBestEffort(
          workflowId,
          runId,
          summary,
        )
      )
        await this.#armNextAlarm();
      this.#broadcastRunSummary(summary);
    } catch (error) {
      console.error('question resume finalization failed', error);
    }
    await this.#reconcileApprovalsBestEffort(workflowId, runId, summary);
  }

  async #answerQuestion(
    request: Request,
    db: ApprovalDatabase,
    workflowId: string,
    runId: string,
    questionId: string,
    encodedPrincipal: string | null,
  ): Promise<Response> {
    const principal = this.#trustedExecutionPrincipal(encodedPrincipal);
    const body = await readJson<{
      answers?: unknown;
      idempotencyKey?: unknown;
      expected?: unknown;
      early?: unknown;
    }>(request);
    const idempotencyKey = body?.idempotencyKey;
    if (!isPathSafeId(idempotencyKey))
      throw new InvalidRunRequestError(
        'question answer requires an idempotency key',
      );
    let expected: QuestionFingerprint;
    const runtime = this.#ensureRuntime();
    const early = body?.early === true;
    if (early) {
      if (body?.expected !== undefined)
        throw new InvalidRunRequestError(
          'early answers cannot name a suspension',
        );
      if (!this.runLifecycle(this.env)?.authorizeAnswer)
        return json(
          {
            error: 'question answer authorization is not configured',
            reason: { code: 'ANSWER_AUTHORIZATION_UNCONFIGURED' },
          },
          403,
        );
      // A running leg holds the operation lock until it suspends.
      const summary = await runtime.authoritativeStatus(workflowId, runId);
      if (!summary) throw new UnknownRunError(workflowId, runId);
      if (isTerminalRunStatus(summary.status))
        throw new QuestionNotOpenError('question is not open');
      await runtime.assertExistingRunAllowed(workflowId, runId);
      const current = currentQuestions(workflowId, summary).find(
        (entry) => entry.questionId === questionId,
      );
      if (!current) {
        const retained = await retainEarlyAnswer(
          db,
          { workflowId, runId, questionId },
          principal,
          body?.answers,
          idempotencyKey,
        );
        return json(retained, 202);
      }
      if (await getQuestion(db, workflowId, runId, questionId))
        throw new QuestionNotOpenError(
          'question requires a suspension fingerprint',
        );
      expected = current;
    } else {
      if (!isQuestionFingerprint(body?.expected))
        throw new InvalidRunRequestError(
          'question answer requires a suspension fingerprint',
        );
      expected = body.expected;
    }
    return this.#withOperationLock(async () => {
      const summary = await runtime.authoritativeStatus(workflowId, runId);
      if (!summary) throw new UnknownRunError(workflowId, runId);
      const isCurrent = currentQuestions(workflowId, summary).some(
        (entry) =>
          entry.questionId === questionId &&
          sameQuestionSuspension(entry, expected),
      );
      if (isCurrent) {
        await runtime.assertExistingRunAllowed(workflowId, runId);
        await this.#reconcileQuestions(workflowId, summary);
      }
      const question = await getQuestion(
        db,
        workflowId,
        runId,
        questionId,
        expected,
      );
      if (
        !question ||
        (question.state !== 'answered' &&
          (question.state !== 'open' || !isCurrent))
      )
        throw new QuestionNotOpenError('question is not open');
      if (
        early &&
        (await this.runLifecycle(this.env)?.authorizeAnswer?.(
          question,
          principal,
        )) !== true
      )
        return json({ error: 'forbidden' }, 403);
      if (isCurrent) await this.#armQuestionRecovery(workflowId, runId);
      const stored = await answerQuestion(
        db,
        question,
        principal,
        body?.answers,
        idempotencyKey,
      );
      if (
        isCurrent &&
        (await this.#resumeSettledQuestion(
          runtime,
          db,
          stored,
          summary,
          false,
        )) === undefined
      )
        throw new SuspensionChangedError(workflowId, runId, question.stepKey);
      return json(stored);
    });
  }

  #trustedExecutionPrincipal(encoded: string | null): ExecutionPrincipal {
    const principal = encoded ? decodeExecutionPrincipal(encoded) : undefined;
    if (!principal) {
      throw new DurableObjectRunIdentityError(
        'run request carries no valid trusted execution principal',
      );
    }
    return principal;
  }

  async #finalizeTerminal(
    runtime: RunnerRuntime,
    workflowId: string,
    runId: string,
    owner: DurableObjectRunOwner,
    result: RunLifecycleTransitionResult,
    selected?: AuthoritativeStartState,
    originalClaim?: StartReservationReading,
  ): Promise<RunSummary> {
    const claim =
      originalClaim === undefined
        ? undefined
        : captureReservation(originalClaim, 'started');
    const assertQuiescent = (): void => {
      if (
        this.#startsInFlight.has(this.#inFlightKey(workflowId, runId)) ||
        runtime.isRunActive(workflowId, runId)
      )
        throw new RunStartPendingError();
    };
    assertQuiescent();
    const state =
      selected ??
      (await runtime.authoritativeStartState(workflowId, runId, {
        includeLegacy: true,
      }));
    if (
      !state ||
      state.kind === 'initial' ||
      !isTerminalRunStatus(state.snapshot.status) ||
      !isTerminalRunStatus(state.summary.status)
    )
      throw new RunStateUnreadableError(workflowId, runId);
    const cleanup = terminalCleanupFor(
      lifecycleFromRequestContext(state.snapshot.requestContext),
    );
    if (
      !cleanup ||
      state.summary.runId !== result.summary.runId ||
      state.summary.status !== result.summary.status ||
      cleanup.status !== result.cleanup.status ||
      cleanup.revision !== result.cleanup.revision ||
      cleanup.scheduleDispatch?.scheduleId !==
        result.cleanup.scheduleDispatch?.scheduleId ||
      cleanup.scheduleDispatch?.dispatchId !==
        result.cleanup.scheduleDispatch?.dispatchId ||
      (result.cleanup.cleanupCompleted && !cleanup.cleanupCompleted)
    )
      throw new RunStateUnreadableError(workflowId, runId);
    const stored = await this.state?.storage?.get(RUN_OWNER_RECOVERY_KEY);
    assertQuiescent();
    if (state.kind === 'legacy') {
      if (stored !== undefined || claim !== undefined)
        throw new RunStateUnreadableError(workflowId, runId);
    } else if (stored !== undefined) {
      const recovery = this.#runOwnerRecovery(stored);
      this.#assertRunIdentity(recovery.workflowId, recovery.runId);
      if (
        claim &&
        !sameRunRecovery(recovery, { ...recovery, startReservation: claim })
      )
        throw new RunStateUnreadableError(workflowId, runId);
      return this.#finishRunOwner(recovery, state.summary, state);
    } else {
      await runtime.settleStartExecution(state, claim);
    }
    const assertNoJournal = async (): Promise<void> => {
      assertQuiescent();
      if (
        (await this.state?.storage?.get(RUN_OWNER_RECOVERY_KEY)) !== undefined
      )
        throw new RunStateUnreadableError(workflowId, runId);
      assertQuiescent();
    };
    return this.#completeTerminalEffects(
      runtime,
      workflowId,
      runId,
      owner,
      { ...result, summary: state.summary, cleanup },
      assertNoJournal,
    );
  }

  async #finalizeAndPublishTerminal(
    runtime: RunnerRuntime,
    workflowId: string,
    runId: string,
    owner: DurableObjectRunOwner,
    result: RunLifecycleTransitionResult,
  ): Promise<RunSummary> {
    const summary = await this.#finalizeTerminal(
      runtime,
      workflowId,
      runId,
      owner,
      result,
    );
    await this.#settleClosedRunInvocationsBestEffort(workflowId, runId);
    await this.#reconcileSuspensionDeadlinesBestEffort(
      workflowId,
      runId,
      summary,
    );
    this.#broadcastRunSummary(summary);
    return summary;
  }

  async #resolveWorkflowRemoteReader(runtime: RunnerRuntime) {
    this.#workflowRemoteReader ??= await this.workflowRemoteSteps(
      this.env,
      runtime,
    );
    return this.#workflowRemoteReader;
  }

  #remoteStepCloseNotifier(): RemoteStepCloseNotifier | undefined {
    const host = this.workflowRemoteStepHost(this.env);
    return host?.notifyClosed?.bind(host);
  }

  async #stageRemoteStepClose(
    workflowId: string,
    runId: string,
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    try {
      if (!this.#remoteStepCloseNotifier()) return;
    } catch (error) {
      // Terminal cleanup awaits this method. The alarm calls the hook again.
      console.error(
        JSON.stringify({
          type: 'remote-step-close-host-error',
          workflowId,
          runId,
          error: errorMessageOf(error),
        }),
      );
    }
    if ((await storage.get(REMOTE_STEP_CLOSE_KEY)) !== undefined) return;
    const now = Date.now();
    const nextAttemptAt = now + SUSPENSION_DEADLINE_ARM_FLOOR_MS;
    // The wake settles and delivers if the object stops after writing the record.
    await this.#armNextAlarm(nextAttemptAt);
    await storage.put<RemoteStepCloseDelivery>(REMOTE_STEP_CLOSE_KEY, {
      workflowId,
      runId,
      startedAt: now,
      nextAttemptAt,
      attempts: 0,
      fenceRefusals: 0,
    });
  }

  async #sendRemoteStepCloseNotice(): Promise<void> {
    const storage = this.state?.storage;
    const delivery = await storage?.get<RemoteStepCloseDelivery>(
      REMOTE_STEP_CLOSE_KEY,
    );
    if (!storage || !delivery || delivery.nextAttemptAt > Date.now()) return;
    const { workflowId, runId } = delivery;
    this.#assertRunIdentity(workflowId, runId);
    const abandon = async (error?: unknown) => {
      await storage.delete(REMOTE_STEP_CLOSE_KEY);
      console.error(
        JSON.stringify({
          type: 'remote-step-close-notice-abandoned',
          workflowId,
          runId,
          ...(error === undefined ? {} : { error: errorMessageOf(error) }),
        }),
      );
    };
    let expiresAt = delivery.startedAt + REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS;
    try {
      const reader = await this.#resolveWorkflowRemoteReader(
        this.#ensureRuntime(),
      );
      if (!reader) {
        await storage.delete(REMOTE_STEP_CLOSE_KEY);
        return;
      }
      const notifyClosed = this.#remoteStepCloseNotifier();
      if (!notifyClosed)
        throw new Error('remote step close callback is not configured');
      if (
        !reader.settleClosedRunInvocations ||
        !reader.readCloseNotice ||
        !reader.acknowledgeCloseNotice
      )
        throw new Error('remote step reader cannot deliver close notices');
      await reader.settleClosedRunInvocations(workflowId, runId, {
        closeNotices: true,
      });
      const notice = await reader.readCloseNotice(workflowId, runId);
      if (!notice) {
        if (
          await reader.readCloseNotice(workflowId, runId, {
            includeExpired: true,
          })
        )
          await abandon();
        else await storage.delete(REMOTE_STEP_CLOSE_KEY);
        return;
      }
      expiresAt =
        Math.max(...notice.invocations.map(({ settledAt }) => settledAt)) +
        REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS;
      const now = Date.now();
      if (now >= expiresAt) {
        await abandon();
        return;
      }
      const signal = AbortSignal.timeout(
        Math.min(REMOTE_STEP_CLOSE_CALL_TIMEOUT_MS, expiresAt - now),
      );
      await waitForSignal(notifyClosed(notice, signal), signal);
      await reader.acknowledgeCloseNotice(notice);
      if (
        await reader.readCloseNotice(workflowId, runId, {
          includeExpired: true,
        })
      )
        await storage.put<RemoteStepCloseDelivery>(REMOTE_STEP_CLOSE_KEY, {
          ...delivery,
          attempts: 0,
          fenceRefusals: 0,
          nextAttemptAt: Date.now() + SUSPENSION_DEADLINE_ARM_FLOOR_MS,
        });
      else await storage.delete(REMOTE_STEP_CLOSE_KEY);
    } catch (error) {
      const now = Date.now();
      if (
        error instanceof RemoteStepSettlementFencedError ||
        isExecutionFenceRefusal(error)
      ) {
        const fenceRefusals = delivery.fenceRefusals + 1;
        await storage.put<RemoteStepCloseDelivery>(REMOTE_STEP_CLOSE_KEY, {
          ...delivery,
          startedAt: now,
          fenceRefusals,
          nextAttemptAt: childRunRetryAt(
            now,
            fenceRefusals,
            Number.POSITIVE_INFINITY,
          ),
        });
        return;
      }
      if (now >= expiresAt) {
        await abandon(error);
        return;
      }
      const attempts = delivery.attempts + 1;
      await storage.put<RemoteStepCloseDelivery>(REMOTE_STEP_CLOSE_KEY, {
        ...delivery,
        attempts,
        fenceRefusals: 0,
        nextAttemptAt: childRunRetryAt(now, attempts, expiresAt),
      });
      console.error('remote step close notice failed', error);
    }
  }

  async #settleClosedRunInvocationsBestEffort(
    workflowId: string,
    runId: string,
  ): Promise<void> {
    try {
      await this.#stageRemoteStepClose(workflowId, runId);
      const reader = await this.#resolveWorkflowRemoteReader(
        this.#ensureRuntime(),
      );
      if (this.#remoteStepCloseNotifier())
        await reader?.settleClosedRunInvocations?.(workflowId, runId, {
          closeNotices: true,
        });
      else await reader?.settleClosedRunInvocations?.(workflowId, runId);
    } catch (error) {
      const log = JSON.stringify({
        type: 'remote-step-run-close-settlement-error',
        workflowId,
        runId,
        error: errorMessageOf(error),
        ...(error instanceof DoStatusError ? { status: error.status } : {}),
      });
      if (
        error instanceof RemoteStepSettlementFencedError ||
        error instanceof ExecutionFencedError
      )
        console.warn(log);
      else console.error(log);
    }
  }

  async #completeTerminalEffects(
    runtime: RunnerRuntime,
    workflowId: string,
    runId: string,
    owner: DurableObjectRunOwner,
    result: RunLifecycleTransitionResult,
    validate?: () => Promise<void>,
  ): Promise<RunSummary> {
    if (validate) await validate();
    await this.#reconcileQuestions(workflowId, result.summary);
    if (result.cleanup.cleanupCompleted) {
      await this.#recordRunEnd(workflowId, result.summary);
      await this.#completeChildCascade();
      await this.#clearRunClose();
      return result.summary;
    }
    const hooks = this.runLifecycle(this.env);
    if (!hooks) {
      throw new Error('run termination requires lifecycle cleanup hooks');
    }
    await hooks.abandonApprovals(workflowId, runId, result.cleanup.status);
    if (validate) await validate();
    if (result.cleanup.scheduleDispatch) {
      if (!hooks?.discardScheduleDispatch) {
        throw new Error(
          'scheduled run termination requires a dispatch-settlement hook',
        );
      }
      await hooks.discardScheduleDispatch(
        result.cleanup.scheduleDispatch.scheduleId,
        result.cleanup.scheduleDispatch.dispatchId,
        runId,
      );
      if (validate) await validate();
    }
    const ownership = this.runOwnership(this.env);
    if (!ownership.release) {
      throw new Error('run termination requires ownership release support');
    }
    const released = await ownership.release('run', runId, owner);
    if (validate) await validate();
    if (!released) {
      const current = await ownership.owner('run', runId);
      if (validate) await validate();
      if (current) {
        throw new Error(`run '${runId}' ownership could not be released`);
      }
    }
    if (result.summary.parentRunId)
      await this.#stageParentNotice(workflowId, runId, result.cleanup.revision);
    await this.#stageRemoteStepClose(workflowId, runId);
    const summary = await runtime.completeTerminalCleanup(
      workflowId,
      runId,
      result.cleanup.revision,
    );
    if (validate) await validate();
    await this.#recordRunEnd(workflowId, summary);
    await this.#completeChildCascade();
    await this.#clearRunClose();
    return summary;
  }

  async #startSource(
    principal: ExecutionPrincipal,
    workflowId: string,
    runId: string,
    scheduleId: unknown,
    dispatchId: unknown,
  ): Promise<{
    owner: DurableObjectRunOwner;
    target?: ScheduleSourceWorkflowTarget;
  }> {
    if (scheduleId === undefined) {
      if (dispatchId !== undefined) {
        throw new InvalidRunRequestError(
          'dispatchId is only valid for a scheduled run',
        );
      }
      return {
        owner: Object.freeze({ kind: principal.kind, id: principal.id }),
      };
    }
    if (!isPathSafeId(scheduleId) || !isPathSafeId(dispatchId)) {
      throw new InvalidRunRequestError(
        'scheduleId and dispatchId are required path-safe identifiers',
      );
    }
    const schedules = this.scheduleSource(this.env);
    const source = schedules
      ? await resolveScheduleStartOwner(
          schedules,
          this.runOwnership(this.env),
          scheduleId,
          dispatchId,
          runId,
          { type: 'workflow', workflowId },
        )
      : undefined;
    if (!source) {
      throw new InvalidRunRequestError(
        'scheduled run source is missing or does not match the prepared workflow target',
      );
    }
    return source;
  }

  async #reserveRunOwner(
    runId: string,
    owner: DurableObjectRunOwner,
    token: string,
  ): Promise<void> {
    if (
      !(await this.runOwnership(this.env).reserveAll(
        [{ kind: 'run', resourceId: runId }],
        owner,
        token,
      ))
    ) {
      throw new Error(
        `run '${runId}' is unavailable or owned by another principal`,
      );
    }
  }

  async #withOperationLock<T>(operation: () => Promise<T>): Promise<T> {
    const previous = this.#operationTail;
    let release: () => void = () => undefined;
    this.#operationTail = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      return await operation();
    } finally {
      release();
    }
  }

  /**
   * The arming path for this object's one alarm, which independent duties
   * share: run-owner recovery and leg settlement (one cadence, kept while
   * either record exists) and the run's suspension deadlines. Every arm
   * that reflects CONVERGED state routes through here, or through the
   * #armAlarmFor it delegates to, because an alarm set for one duty from a
   * site that cannot see the other would silently drop the other's wake — a
   * suspended run's deadline is then lost until something else happens to
   * re-arm it, and nothing else has to. The unconditional watchdog arm
   * (#armAlarmWatchdog, and the retry wake a failed reconcile leaves behind)
   * is the deliberate exception: it is set before anything is read, when no
   * duty's state is known yet, and the body's own final arm replaces it.
   *
   * `recoveryDueAt` is the recovery time a caller is arming right now; without
   * it the stored recovery record supplies one. No duty pending at all is the
   * only case that deletes the alarm.
   */
  async #armNextAlarm(recoveryDueAt?: number): Promise<void> {
    await this.#armAlarmFor(
      await this.#readSuspensionDeadlines(),
      recoveryDueAt,
    );
  }

  /**
   * #armNextAlarm for a caller that already holds the record — the one it just
   * read to derive entries, or the one it just wrote. Re-reading it here would
   * charge every lifecycle boundary a second storage read for state the caller
   * is holding.
   */
  async #armAlarmFor(
    stored: SuspensionDeadlineRecord | undefined,
    recoveryDueAt?: number,
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    if (!storage.setAlarm) {
      throw new Error(
        'run owner recovery and suspension deadlines require Durable Object alarms',
      );
    }
    // A leg marker keeps the recovery cadence: it is the wake that finds a
    // leg which stopped without reaching a durable state.
    const recoveryDue =
      recoveryDueAt ??
      ((await storage.get<unknown>(RUN_OWNER_RECOVERY_KEY)) !== undefined ||
      (await storage.get<unknown>(RUN_LEG_KEY)) !== undefined ||
      (await storage.get(CHILD_START_RECOVERY_KEY)) !== undefined ||
      (await storage.get<unknown>(QUESTION_RECOVERY_KEY)) !== undefined
        ? Date.now() + RUN_OWNER_RECOVERY_DELAY_MS
        : undefined);
    // `now` is sampled AFTER the awaited recovery-key read above. Hoisting it
    // before the read would shrink the floor by the read's latency, and the
    // floor is the anti-spin guarantee for an entry that is already due.
    const noticeDue = (await storage.get<ParentNotice>(PARENT_NOTIFY_KEY))
      ?.nextAttemptAt;
    const cascadeDue = (await storage.get<ChildCascade>(CHILD_CASCADE_KEY))
      ?.nextAttemptAt;
    const remoteCloseDue = (
      await storage.get<RemoteStepCloseDelivery>(REMOTE_STEP_CLOSE_KEY)
    )?.nextAttemptAt;
    const runClose = await storage.get<RunClose>(RUN_CLOSE_KEY);
    const runCloseDue = runClose?.nextAttemptAt;
    const suspensionDueAt = nextSuspensionDeadlineAt(
      unblockedDeadlines(stored, runClose?.blockedSteps, Date.now()),
    );
    const recoveryTimes = [
      recoveryDue,
      noticeDue,
      cascadeDue,
      remoteCloseDue,
      runCloseDue,
    ].filter((time): time is number => time !== undefined);
    const due = nextDutyAlarmAt(
      suspensionDueAt,
      recoveryTimes.length === 0 ? undefined : Math.min(...recoveryTimes),
      Date.now(),
    );
    if (due === undefined) {
      await storage.deleteAlarm?.();
      return;
    }
    await storage.setAlarm(due);
  }

  /**
   * The unconditional watchdog wake every alarm() body opens with: set BEFORE
   * any read, so a body that dies mid-flight still leaves this object woken,
   * and never a delete, because no branch has converged yet. One recovery delay
   * out because that is the cadence of the duty that can only be retried, and
   * because it is the wake the object keeps if the body cannot get far enough
   * to compute a better one; the body's own final #armNextAlarm() replaces it
   * with the true next due time.
   *
   * A reconcile whose write failed leaves the same wake for the same reason:
   * it too knows only that something must wake this object, and nothing about
   * what is stored — which is precisely what it could not write.
   */
  async #armAlarmWatchdog(): Promise<void> {
    const storage = this.state?.storage;
    if (!storage?.setAlarm) {
      throw new Error(
        'run owner recovery and suspension deadlines require Durable Object alarms',
      );
    }
    await storage.setAlarm(Date.now() + RUN_OWNER_RECOVERY_DELAY_MS);
  }

  /**
   * Arming is advisory: on a host with no storage this returns having
   * journaled nothing. A host that journals nothing leaves no claim for a
   * wake to recover, so there is nothing to arm. Promoting a claim to
   * `prepared` (#prepareRunOwner) instead requires storage and refuses
   * without it — a prepared run whose journal cannot be written leaves a
   * claim no wake can find, so that path fails the start instead.
   */
  async #armRunOwnerRecovery(recovery: RunOwnerRecovery): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    // Arm BEFORE journaling, never after: an isolate that dies between the two
    // leaves a journal with no wake, and nothing else would recover the claim.
    // An alarm with no journal yet is harmless — that wake finds nothing to do.
    // One arm is enough, because a second one after the write would compute the
    // same time from the same two inputs.
    await this.#armNextAlarm(Date.now() + RUN_OWNER_RECOVERY_DELAY_MS);
    await storage.put(RUN_OWNER_RECOVERY_KEY, recovery);
  }

  /** The stored journal, after checking that it is still `recovery`. */
  async #assertRunOwnerRecoveryCurrent(
    recovery: RunOwnerRecovery,
  ): Promise<unknown> {
    const current = await this.state?.storage?.get(RUN_OWNER_RECOVERY_KEY);
    if (
      current === undefined ||
      !sameRunRecovery(this.#runOwnerRecovery(current), recovery)
    )
      throw new Error('run owner recovery changed');
    return current;
  }

  /**
   * Commit the start's run claim once its outcome was read from the run's row,
   * recording that read in the journal first: retention may remove a terminal
   * row once its claim commits, and a row missing after the read is then a run
   * that ended, never a start whose admission may yet land.
   */
  async #commitRunOwner(recovery: RunOwnerRecovery): Promise<void> {
    const storage = this.state?.storage;
    if (!storage)
      throw new Error('run owner recovery requires durable storage');
    if (recovery.outcomeRead !== true)
      await storage.put(RUN_OWNER_RECOVERY_KEY, {
        ...recoveryObject(await this.#assertRunOwnerRecoveryCurrent(recovery)),
        outcomeRead: true,
      });
    await this.runOwnership(this.env).settleReservation(recovery.token, []);
  }

  /**
   * Failed reconciliation can leave a retry wake without a stored deadline.
   * Keeping that wake avoids losing it when alarms are rebuilt from storage.
   */
  async #clearRunOwnerRecovery(
    recovery: RunOwnerRecovery,
    keepWake: boolean,
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    await this.#assertRunOwnerRecoveryCurrent(recovery);
    await storage.delete(RUN_OWNER_RECOVERY_KEY);
    if (keepWake) {
      await this.#armAlarmWatchdog();
      return;
    }
    await this.#armNextAlarm();
  }

  async #prepareRunOwner(
    recovery: RunOwnerRecovery,
    execution: RunExecutionIdentity,
  ): Promise<RunOwnerRecovery> {
    const identity = normalizeRunExecutionIdentity(execution);
    if (
      identity.runId !== recovery.runId ||
      identity.workflowId !== recovery.workflowId
    )
      throw new Error('prepared run identity mismatch');
    const prepared: RunOwnerRecovery = this.#ensureRuntime().executionFence
      ? {
          ...recovery,
          phase: 'prepared',
          execution: normalizeD1RunExecutionIdentity(identity),
        }
      : { ...recovery, phase: 'prepared-unfenced', execution: identity };
    const storage = this.state?.storage;
    if (!storage)
      throw new Error('run owner recovery requires durable storage');
    const current = this.#runOwnerRecovery(
      await storage.get(RUN_OWNER_RECOVERY_KEY),
    );
    if (sameRunRecovery(current, prepared)) return prepared;
    if (current.phase !== 'preparing' || !sameRunRecovery(current, recovery))
      throw new Error('run owner recovery changed');
    try {
      await storage.put(RUN_OWNER_RECOVERY_KEY, prepared);
    } catch (error) {
      const reread = await storage.get(RUN_OWNER_RECOVERY_KEY);
      if (
        reread === undefined ||
        !sameRunRecovery(this.#runOwnerRecovery(reread), prepared)
      )
        throw error;
    }
    return prepared;
  }

  async #recordStartPrincipal(
    execution: RunExecutionIdentity,
    owner: DurableObjectRunOwner,
    principal: ExecutionPrincipal,
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    const receipt = JSON.stringify({
      version: 1,
      execution: normalizeRunExecutionIdentity(execution),
      owner,
      principal,
    });
    try {
      const existing = await storage.get<unknown>(START_PRINCIPAL_RECEIPT_KEY);
      if (existing !== undefined && existing !== receipt) {
        console.error('start principal receipt conflicts with prepared start');
        return;
      }
      if (existing === undefined) {
        try {
          await storage.put(START_PRINCIPAL_RECEIPT_KEY, receipt);
        } catch {
          // A lost acknowledgment is resolved by the read below.
        }
      }
      if ((await storage.get(START_PRINCIPAL_RECEIPT_KEY)) !== receipt)
        console.error('start principal receipt could not be verified');
    } catch (error) {
      console.error('start principal receipt could not be verified', error);
    }
  }

  async #readStartPrincipalReceipt(workflowId: string, runId: string) {
    const storage = this.state?.storage;
    if (!storage || this.state?.id?.name !== `${workflowId}:${runId}`)
      return undefined;
    try {
      const raw = await storage.get<unknown>(START_PRINCIPAL_RECEIPT_KEY);
      if (typeof raw !== 'string') return undefined;
      const parsed: unknown = JSON.parse(raw);
      if (
        parsed === null ||
        typeof parsed !== 'object' ||
        Array.isArray(parsed)
      )
        return undefined;
      const receipt = parsed as Record<string, unknown>;
      if (
        receipt.version !== 1 ||
        receipt.owner === null ||
        typeof receipt.owner !== 'object' ||
        Array.isArray(receipt.owner) ||
        receipt.principal === null ||
        typeof receipt.principal !== 'object' ||
        Array.isArray(receipt.principal)
      )
        return undefined;
      const execution = normalizeD1RunExecutionIdentity(receipt.execution);
      const owner = receipt.owner as Record<string, unknown>;
      const principal = decodeExecutionPrincipal(
        JSON.stringify(receipt.principal),
      );
      if (
        !isExecutionPrincipalKind(owner.kind) ||
        !isExecutionPrincipalId(owner.id) ||
        !principal ||
        execution.workflowId !== workflowId ||
        execution.runId !== runId ||
        owner.kind !== principal.kind ||
        owner.id !== principal.id
      )
        return undefined;
      const canonical = {
        version: 1,
        execution,
        owner: { kind: owner.kind, id: owner.id },
        principal,
      };
      if (JSON.stringify(canonical) !== raw) return undefined;
      const state = await this.#ensureRuntime().authoritativeStartState(
        workflowId,
        runId,
      );
      const identity = state?.provenance.startIdentity;
      if (
        state?.storage !== 'd1' ||
        state.execution.tablePrefix !== execution.tablePrefix ||
        state.execution.workflowId !== execution.workflowId ||
        state.execution.runId !== execution.runId ||
        state.execution.startToken !== execution.startToken ||
        state.provenance.startToken !== execution.startToken ||
        identity?.target.kind !== 'workflow' ||
        identity.target.id !== workflowId ||
        identity.owner.kind !== owner.kind ||
        identity.owner.id !== owner.id ||
        state.provenance.agentStart !== undefined
      )
        return undefined;
      return canonical;
    } catch {
      return undefined;
    }
  }

  #matchingRunState(
    recovery: RunOwnerRecovery,
    state: AuthoritativeStartState | null,
  ): AuthoritativeStartState {
    const execution = recovery.execution;
    if (
      !state ||
      !execution ||
      state.execution.tablePrefix !== execution.tablePrefix ||
      state.execution.workflowId !== execution.workflowId ||
      state.execution.runId !== execution.runId ||
      state.execution.startToken !== execution.startToken
    )
      throw new RunStateUnreadableError(recovery.workflowId, recovery.runId);
    const identity = state.provenance.startIdentity;
    if (
      identity?.target.kind !== 'workflow' ||
      identity.target.id !== recovery.workflowId ||
      state.provenance.agentStart !== undefined
    )
      throw new RunStateUnreadableError(recovery.workflowId, recovery.runId);
    const claim = recovery.startReservation;
    if (
      claim &&
      (identity.owner.kind !== claim.owner.kind ||
        identity.owner.id !== claim.owner.id)
    )
      throw new RunStateUnreadableError(recovery.workflowId, recovery.runId);
    return state;
  }

  async #finishRunOwner(
    recovery: RunOwnerRecovery,
    summary: RunSummary,
    selected?: AuthoritativeStartState,
  ): Promise<RunSummary> {
    const runtime = this.#ensureRuntime();
    if (recovery.startReservation && !runtime.startIdempotency)
      throw new ExecutionFenceUnreadableError(
        'run start recovery is unresolved',
      );
    await this.#assertRunOwnerRecoveryCurrent(recovery);
    const state = this.#matchingRunState(
      recovery,
      selected ??
        (await runtime.authoritativeStartState(
          recovery.workflowId,
          recovery.runId,
        )),
    );
    if (state.kind === 'initial') throw new RunStartPendingError();
    await this.#assertRunOwnerRecoveryCurrent(recovery);
    if (isTerminalRunStatus(state.summary.status))
      await runtime.settleStartExecution(state, recovery.startReservation);
    await this.#commitRunOwner(recovery);
    const cleanup = terminalCleanupFor(
      lifecycleFromRequestContext(state.snapshot.requestContext),
    );
    if (cleanup)
      summary = await this.#completeTerminalEffects(
        runtime,
        recovery.workflowId,
        recovery.runId,
        recovery.owner,
        {
          summary: state.summary,
          transitioned: false,
          casMatched: true,
          cleanup,
        },
      );
    else await this.#recordRunEnd(recovery.workflowId, state.summary);
    const reconciled = await this.#reconcileSuspensionDeadlinesBestEffort(
      recovery.workflowId,
      recovery.runId,
      summary,
    );
    await this.#clearRunOwnerRecovery(recovery, !reconciled);
    return summary;
  }

  async #rearmRunOwnerRecovery(): Promise<void> {
    const storage = this.state?.storage;
    if (!storage?.setAlarm) {
      throw new Error(
        'run owner recovery and suspension deadlines require Durable Object alarms',
      );
    }
    await this.#armNextAlarm(Date.now() + RUN_OWNER_RECOVERY_DELAY_MS);
  }

  /**
   * Hydrate this run's armed deadlines. A record this instance cannot parse is
   * logged and deleted rather than thrown: the alarm has to converge, and a
   * record that throws on every wake would strand the run's remaining
   * deadlines forever.
   */
  async #readSuspensionDeadlines(): Promise<
    SuspensionDeadlineRecord | undefined
  > {
    const storage = this.state?.storage;
    if (!storage) return undefined;
    const stored = await storage.get<unknown>(SUSPENSION_DEADLINE_STORAGE_KEY);
    try {
      return parseSuspensionDeadlineRecord(stored);
    } catch (error) {
      console.error('stored suspension deadline discarded', error);
      await storage.delete(SUSPENSION_DEADLINE_STORAGE_KEY);
      return undefined;
    }
  }

  /**
   * Persist the run's armed deadlines and re-arm from what was just written.
   * `stored` is the record the caller read to compute `entries`: a boundary
   * with nothing stored that derives nothing writes nothing at all, because
   * every consumer that never arms a deadline would otherwise pay a delete and
   * an alarm write at each start, resume and termination. Nothing changed
   * there, so the alarm the recovery duty owns is left exactly as it was.
   */
  async #writeSuspensionDeadlines(
    workflowId: string,
    runId: string,
    stored: SuspensionDeadlineRecord | undefined,
    entries: readonly SuspensionDeadlineEntry[],
  ): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    if (stored === undefined && entries.length === 0) return;
    let written: SuspensionDeadlineRecord | undefined;
    if (entries.length === 0) {
      await storage.delete(SUSPENSION_DEADLINE_STORAGE_KEY);
    } else {
      written = { version: 1, workflowId, runId, entries: [...entries] };
      await storage.put<SuspensionDeadlineRecord>(
        SUSPENSION_DEADLINE_STORAGE_KEY,
        written,
      );
    }
    await this.#armAlarmFor(written);
  }

  /**
   * Re-derive this run's deadlines from an authoritative summary and re-arm.
   * Called at every lifecycle boundary that produces one, and at every wake
   * that ends without a resume: derivation is idempotent (an entry is keyed by
   * the suspension that created it), so a boundary that changed nothing
   * rewrites the same record, a run that is no longer suspended derives
   * nothing and clears it, and a suspension nothing has armed yet is armed
   * here. That last case is why this is the wake's own no-resume exit: a run
   * whose only remaining event is its own alarm has no other boundary coming.
   */
  async #reconcileSuspensionDeadlines(
    workflowId: string,
    runId: string,
    summary: RunSummary,
    stored?: SuspensionDeadlineRecord | null,
  ): Promise<void> {
    if (!this.state?.storage) return;
    const { entries: derived, rejected } = suspensionDeadlinesOf(summary);
    for (const rejection of rejected) {
      this.#logSuspensionDeadlineRejection(runId, rejection);
    }
    // `stored` is the record a wake already read this alarm; re-reading it
    // here would be the second storage read #armAlarmFor's JSDoc refuses to
    // pay. `null` is a wake that read and found NOTHING stored, which `??`
    // could not tell from a lifecycle boundary holding no record at all
    // (undefined) — the one that must read.
    const previous =
      stored === undefined
        ? await this.#readSuspensionDeadlines()
        : (stored ?? undefined);
    // The ledger belongs to a suspension of THIS run: a record stamped for
    // another run carries nothing this run may inherit. The merge matches on
    // the suspension's own keys and not on the record's ids, so without this a
    // foreign entry whose step, fence and deadline happened to coincide would
    // hand its spent budget to this run's live deadline, which would then be
    // born abandoned. `previous` still reaches the write below, whose
    // write-or-skip decision is about the key that is stored, not about whose
    // run it names.
    await this.#writeSuspensionDeadlines(
      workflowId,
      runId,
      previous,
      mergeSuspensionDeadlines(
        ownSuspensionDeadlines(previous, workflowId, runId),
        derived,
      ),
    );
  }

  /**
   * Report a deadline the run asked for and did not get, once. Derivation runs
   * at every boundary, so an unchanged suspension re-derives the identical
   * rejection: logging each one every time would bury the rest of the log
   * under a single author mistake. Bounded by the per-run entry cap so a
   * long-lived object with a churning set of steps cannot grow this set.
   */
  #logSuspensionDeadlineRejection(
    runId: string,
    rejection: RejectedSuspensionDeadline,
  ): void {
    const seen = `${rejection.step}\u0000${rejection.reason}`;
    if (this.#reportedSuspensionRejections.has(seen)) return;
    if (
      this.#reportedSuspensionRejections.size >=
      MAX_SUSPENSION_DEADLINES_PER_RUN
    ) {
      this.#reportedSuspensionRejections.clear();
    }
    this.#reportedSuspensionRejections.add(seen);
    console.error(
      `suspension deadline not armed for step '${rejection.step}' of run '${runId}': ${rejection.reason}`,
    );
  }

  /**
   * Without a scheduled wake nothing resumes a timer, so a timer this read
   * cannot vouch for gets an approval a person can resume.
   */
  async #withSuspensionTimers(
    workflowId: string,
    summary: RunSummary,
  ): Promise<RunSummary> {
    let timers: string[] = [];
    try {
      // Most suspensions ask for no timer; they pay no storage read.
      if (suspensionTimerSteps(summary, undefined).length > 0) {
        const storage = this.state?.storage;
        if (storage?.getAlarm && (await storage.getAlarm()) !== null) {
          timers = suspensionTimerSteps(
            summary,
            ownSuspensionDeadlines(
              parseSuspensionDeadlineRecord(
                await storage.get<unknown>(SUSPENSION_DEADLINE_STORAGE_KEY),
              ),
              workflowId,
              summary.runId,
            ),
          );
        }
      }
    } catch (error) {
      console.error('suspension timer read failed', error);
    }
    const suspensionKinds = suspensionKindsOf(summary, timers);
    if (suspensionKinds === undefined) return summary;
    return {
      ...summary,
      ...(timers.length > 0 ? { suspensionTimers: timers } : {}),
      suspensionKinds,
    };
  }

  /**
   * Reconciliation is bookkeeping ABOUT a transition that has already been
   * persisted by the runtime. Failing the caller's start, resume, or
   * termination over it would report a lifecycle failure that did not happen,
   * so the failure is logged instead — and, when there was something to arm,
   * answered with a retry wake, because a suspended run is guaranteed no other
   * boundary. That wake re-derives from `authoritativeStatus()` whether or not
   * a record exists (#reconcileFromAuthoritativeStatus); the record it holds is
   * only the identity fallback, with its ledger carried by the merge. Returns
   * whether the deadlines converged, so a caller that would otherwise re-arm
   * from storage can leave the retry wake alone (#clearRunOwnerRecovery's
   * `keepWake`).
   *
   * A failure to arm the retry wake itself loses the deadline. That is the
   * lost-alarm failure mode the design already owns, now narrowed to it.
   */
  async #reconcileSuspensionDeadlinesBestEffort(
    workflowId: string,
    runId: string,
    summary: RunSummary,
  ): Promise<boolean> {
    try {
      await this.#reconcileSuspensionDeadlines(workflowId, runId, summary);
      return true;
    } catch (error) {
      console.error('suspension deadline reconciliation failed', error);
      // Derivation is pure and never throws, so asking it what was at stake
      // costs nothing. Nothing derivable means nothing was lost: a stale
      // record that could not be deleted is healed by its own alarm.
      if (suspensionDeadlinesOf(summary).entries.length === 0) return true;
      try {
        await this.#armAlarmWatchdog();
      } catch (alarmError) {
        console.error('suspension deadline retry wake failed', alarmError);
      }
      return false;
    }
  }

  /**
   * Reconcile the approvals of this object's run, at a boundary the object
   * reached on its own, through the lifecycle's `reconcileApprovals`.
   * `known` is an authoritative summary already in hand; without one the run
   * is read. `ended` is the suspension a timeout resume just ended; the hook
   * then hears of it whatever the run did next. Never throws: the boundary has
   * already happened, and a host read with reconciliation files what a failure
   * here misses.
   */
  async #reconcileApprovalsBestEffort(
    workflowId: string,
    runId: string,
    known?: RunSummary,
    ended?: Parameters<
      NonNullable<DurableObjectRunLifecycleHooks['reconcileApprovals']>
    >[2],
  ): Promise<void> {
    // A foreign record names another object's run: nothing here to file.
    if (!this.#isOwnRun(workflowId, runId)) return;
    try {
      const hooks = this.runLifecycle(this.env);
      if (!hooks?.reconcileApprovals) return;
      const summary =
        known ??
        (await this.#authoritativeStatusOrUnreadable(
          this.#ensureRuntime(),
          workflowId,
          runId,
        ));
      if (!summary || !isReadableRunSummary(summary)) return;
      // A run that is not suspended has nothing to file; the hook still hears
      // of a suspension a timeout resume just ended, so it can close that
      // approval.
      if (summary.status !== 'suspended' && ended === undefined) return;
      await hooks.reconcileApprovals(
        workflowId,
        await this.#withSuspensionTimers(workflowId, summary),
        ended,
      );
    } catch (error) {
      console.error(
        JSON.stringify({
          type: 'reconcile-error',
          workflowId,
          runId,
          error: errorMessageOf(error),
        }),
      );
    }
  }

  // An entry is keyed by the DOT-JOINED suspended path, exactly as the summary
  // keys the two fence fields read below, so the path is joined here too. The
  // wake reads the rehydrated projection, which splits a stored key on every
  // dot: comparing a single segment instead would fail to recognize a top-level
  // step id containing a dot ([['a','b']] against 'a.b') and silently discard
  // its deadline. Nested paths never reach this point (suspension-deadline.ts
  // refuses them, having no fence of their own), so a joined match cannot be a
  // nested suspension wearing a top-level entry's key.
  #suspensionFenceMatches(
    summary: RunSummary,
    entry: SuspensionDeadlineEntry,
  ): boolean {
    return (
      summary.status === 'suspended' &&
      (summary.suspended ?? []).some((path) => path.join('.') === entry.step) &&
      summary.suspendedAt?.[entry.step] === entry.suspendedAt &&
      (summary.resumeCount?.[entry.step] ?? 0) === entry.resumeCount
    );
  }

  /**
   * Charge one failed wake to the retry ledger of the entry that wake was
   * working on, and abandon that entry once the budget is spent. Every failure
   * INSIDE the deadline duty that leaves its entry unconsumed comes through
   * here, because an entry that stays due would otherwise re-arm the alarm at
   * an already-past time, which Cloudflare fires immediately: the ledger is
   * what turns a persistent failure into a backoff rather than a wake loop.
   * A wake that fails before the duty runs at all cannot converge a ledger and
   * does not try to — it keeps the watchdog's recovery cadence instead.
   *
   * Abandonment keeps the entry as a TOMBSTONE (`attempts` at the budget, no
   * retry floor) rather than removing it: every reconcile re-derives the
   * still-armed suspend payload, so a removed entry would come back with a
   * clean ledger on the next boundary or wake — past due, armed at the floor —
   * and the budget would bound one burst instead of the suspension. The merge
   * carries the tombstone while the fence is unchanged and drops it when the
   * suspension moves on, so a later suspension of the same step starts fresh.
   * Answers whether this charge abandoned the entry.
   */
  async #chargeSuspensionDeadlineAttempt(
    stored: SuspensionDeadlineRecord,
    entry: SuspensionDeadlineEntry,
    now: number,
    error: unknown,
  ): Promise<boolean> {
    const { workflowId, runId } = stored;
    const remaining = entriesWithoutStep(stored.entries, entry.step);
    const attempts = (entry.attempts ?? 0) + 1;
    if (attempts >= MAX_SUSPENSION_DEADLINE_ATTEMPTS) {
      console.error(
        `suspension deadline for step '${entry.step}' of run '${runId}' dropped after ${attempts} failed wakes`,
        error,
      );
      await this.#writeSuspensionDeadlines(workflowId, runId, stored, [
        ...remaining,
        tombstoned(entry),
      ]);
      return true;
    }
    console.error(
      `suspension deadline wake for step '${entry.step}' of run '${runId}' failed (attempt ${attempts})`,
      error,
    );
    // Rebuilt field by field rather than spread from `entry`: the REBUILD is
    // what drops the unreadable-state stamp. Two wakes reach a charge: one
    // whose authoritative read SUCCEEDED — and a successful read is exactly
    // what clears that stamp — and the identity assert, the one charged
    // failure that read nothing.
    // Clearing the stamp there costs nothing: an entry a foreign record put in
    // front of this object's own name is charged every wake and tombstoned by
    // the fifth, which is how that record goes quiet.
    await this.#writeSuspensionDeadlines(workflowId, runId, stored, [
      ...remaining,
      {
        step: entry.step,
        deadlineAt: entry.deadlineAt,
        suspendedAt: entry.suspendedAt,
        resumeCount: entry.resumeCount,
        attempts,
        // attempts caps at 4 here, so the backoff tops out at 480s and needs
        // no ceiling of its own.
        nextAttemptAt: now + SUSPENSION_DEADLINE_RETRY_MS * 2 ** (attempts - 1),
      },
    ]);
    return false;
  }

  /**
   * Record that this wake could not read the run's authoritative state, and
   * abandon an entry once that has been true of it for a day.
   *
   * Stamps EVERY entry due at this wake, not just the one the wake selected: a
   * read that did not succeed is one fact about the whole run, and one clock
   * per due batch is what keeps an N-entry record's bound at a day rather than
   * N days (a serial clock would only start the second entry's day once the
   * first was abandoned). Entries not yet due are left byte-identical — their
   * day begins when they fall due, not when a sibling's did.
   *
   * Never a charge: a read that did not succeed is no evidence about any entry,
   * and the abandonment budget exists for failed resumes — spending it on a
   * fifteen-minute storage incident would permanently abandon every deadline
   * falling due inside one. The stamp is what still bounds the other side: a
   * run whose state became permanently unreadable (a deploy that dropped the
   * workflow registration for good) would otherwise keep a 60 s heartbeat
   * forever. Any successful read clears it — the merge rebuilds the entry from
   * the derived one, and a charge rebuilds it field by field. The bound is
   * therefore conditional on this write LANDING: it is best effort, and a
   * storage layer that cannot write this key converges nothing anyway, so the
   * failure is logged and the wake keeps its cadence.
   *
   * Writes the record and NOTHING else, deliberately not through
   * #writeSuspensionDeadlines: while the clock is merely running this wake has
   * converged nothing, so the watchdog armed at the top of alarm() is the
   * cadence it must keep. Arming from a still-due entry that no ledger backed
   * off would land on the one-second floor and spin this object for the length
   * of the incident.
   *
   * Answers whether anything was ABANDONED, which is a convergence: giving up
   * on an entry and then waking every minute for it forever is incoherent, so
   * the caller reports it as converged and the body's final arm re-reads what
   * is left — for a record holding nothing else, the delete that finally ends
   * the heartbeat this bound exists to end.
   */
  async #markSuspensionDeadlineUnreadable(
    stored: SuspensionDeadlineRecord,
    now: number,
  ): Promise<boolean> {
    const storage = this.state?.storage;
    if (!storage) return false;
    try {
      let abandoned = false;
      let changed = false;
      const entries = stored.entries.map((entry) => {
        if (!isSuspensionDeadlineDue(entry, now)) return entry;
        // Clamped to this wake: a stamp in the FUTURE — a clock that stepped
        // backwards between two wakes, or a hand-written record — would put
        // `now - since` permanently below the limit and pin an uncharged
        // heartbeat forever. Clamping alone would not end it either (the next
        // wake would clamp the same untouched stamp again), so the corrected
        // value is what gets written below: the day starts at this wake.
        const since = Math.min(entry.unreadableSince ?? now, now);
        if (now - since > SUSPENSION_DEADLINE_UNREADABLE_LIMIT_MS) {
          console.error(
            `suspension deadline for step '${entry.step}' of run '${stored.runId}' abandoned after 24 h of unreadable run state`,
          );
          abandoned = true;
          changed = true;
          return tombstoned(entry);
        }
        // Stamped once: the first unsuccessful read is what starts the clock,
        // and rewriting it every wake would push the bound out forever. A
        // stamp already at its clamped value is that first one; anything else
        // is the future stamp being corrected.
        if (entry.unreadableSince === since) return entry;
        changed = true;
        return { ...entry, unreadableSince: since };
      });
      if (!changed) return false;
      // The SECOND writer of a tombstone, and the one that deliberately does
      // not arm: the charge writer goes through #writeSuspensionDeadlines and
      // re-arms from what it wrote, while this one has converged nothing worth
      // arming for and leaves the alarm to alarm()'s own final arm on the
      // wakes that did converge.
      await storage.put<SuspensionDeadlineRecord>(
        SUSPENSION_DEADLINE_STORAGE_KEY,
        { ...stored, entries },
      );
      return abandoned;
    } catch (error) {
      console.error(
        'suspension deadline unreadable-state marker failed',
        error,
      );
      return false;
    }
  }

  /**
   * The authoritative read every alarm path makes, carrying the one conclusion
   * an alarm may draw from its failure: every way this read can fail —
   * Mastra's in-memory fallback, an unregistered workflow, a storage fault —
   * is a read that did not succeed, and nothing downstream of it may conclude
   * anything else. One helper rather than the same try/catch at each site so
   * that rule is structural: an alarm-path authoritative read that is NOT
   * classified is one that did not come through here.
   */
  async #authoritativeStatusOrUnreadable(
    runtime: RunnerRuntime,
    workflowId: string,
    runId: string,
  ): Promise<RunSummary | null> {
    try {
      return await runtime.authoritativeStatus(workflowId, runId);
    } catch (error) {
      if (isRunStartPendingError(error)) throw error;
      throw error instanceof RunStateUnreadableError
        ? error
        : new RunStateUnreadableError(workflowId, runId, { cause: error });
    }
  }

  /**
   * Resume the run for the ONE entry this wake selected. Bounded work per wake
   * keeps a run with many armed steps from executing an unbounded number of
   * workflow bodies in a single alarm; #armNextAlarm() schedules the next.
   *
   * Throws on every failure that leaves the entry unconsumed, so its caller can
   * charge the ledger of the entry it selected and no other. The runtime comes
   * from the caller because BUILDING one is not such a failure: a misconfigured
   * binding throws on every wake and says nothing about this entry, so that
   * throw must land before an entry is in hand to charge.
   */
  async #resumeDueSuspensionDeadline(
    runtime: RunnerRuntime,
    stored: SuspensionDeadlineRecord,
    entry: SuspensionDeadlineEntry,
    now: number,
  ): Promise<void> {
    const { workflowId, runId } = stored;
    // Enforce host-owned run ids at the boundary whose ids come from storage,
    // rather than from the trusted Worker. This wake is about to execute a
    // workflow body, so it must be this object's own run and serialization.
    // Charge it like any other duty failure: it is the one charged failure that
    // read nothing, and charging is what quiets a foreign record's entry
    // (five wakes to a tombstone). It stays here rather than moving up with the
    // runtime because the nothing-due path below deliberately prefers `id.name`
    // over a foreign record, which asserting early would break.
    this.#assertRunIdentity(workflowId, runId);
    // The fence is re-read from authoritative state inside the operation lock:
    // a real signal may have resumed this suspension since the entry was
    // armed, and resuming again would run the step twice.
    //
    // ONLY A READ THAT SUCCEEDED MAY CONCLUDE ANYTHING, which is why this read
    // goes through the classifier above rather than being taken at face value:
    // the caller can then keep the watchdog instead of spending an abandonment
    // budget on an incident, and nothing AFTER this fence can masquerade as
    // one.
    let summary = await this.#authoritativeStatusOrUnreadable(
      runtime,
      workflowId,
      runId,
    );
    // A read that succeeded and found NOTHING is not evidence that a signal got
    // there first either — a read replica may not yet show a snapshot this
    // object itself wrote — but it is evidence the store answered, and D1
    // staleness windows are sub-second against a 900 s budget. So it is charged
    // as a failed wake and terminates as a tombstone, which is what quietly
    // ends the record of a run whose state is genuinely gone. The predicate is
    // the second line of defence, for a self-inconsistent 'suspended'
    // projection from any cause; it must be applied BEFORE the fence check,
    // which such a summary would fail, sending the moved-on reconcile below on
    // to wipe every entry of a run that is still suspended.
    if (!summary || !isReadableRunSummary(summary)) {
      throw new Error(
        `run '${runId}' of workflow '${workflowId}' read back absent or self-inconsistent`,
      );
    }
    let matches = this.#suspensionFenceMatches(summary, entry);
    if (
      matches &&
      suspensionKindsOf(summary, [])?.[entry.step] === 'question'
    ) {
      await this.#reconcileQuestions(workflowId, summary);
      const question = currentQuestions(workflowId, summary).find(
        (candidate) => candidate.stepKey === entry.step,
      );
      const db = this.#questionDatabase();
      if (!question || !db)
        throw new Error('deadline has no valid question record');
      await runtime.assertExistingRunAllowed(workflowId, runId);
      await this.#armQuestionRecovery(workflowId, runId);
      const settled = await expireQuestion(db, question);
      if (settled?.state !== 'expired' && settled?.state !== 'answered')
        throw new QuestionNotOpenError('question is not open');
      // Once the question's outcome is durable, recovery owns its delivery.
      await this.#writeSuspensionDeadlines(workflowId, runId, stored, [
        ...entriesWithoutStep(stored.entries, entry.step),
        tombstoned(entry),
      ]);
      try {
        const resumed = await this.#resumeSettledQuestion(
          runtime,
          db,
          settled,
          summary,
          true,
        );
        if (resumed === undefined)
          await this.#reconcileFromAuthoritativeStatus();
      } catch (error) {
        console.error('question deadline resume failed', error);
      }
      return;
    }
    try {
      const recovered = await this.#recoverQuestionResumes(
        runtime,
        workflowId,
        summary,
        true,
      );
      if (recovered !== summary) return;
    } catch (error) {
      // A question recovery failure does not spend another step's deadline budget.
      console.error(
        'question recovery before suspension deadline failed',
        error,
      );
      const current = await this.#authoritativeStatusOrUnreadable(
        runtime,
        workflowId,
        runId,
      );
      if (!current || !isReadableRunSummary(current))
        throw new RunStateUnreadableError(workflowId, runId);
      summary = current;
      matches = this.#suspensionFenceMatches(summary, entry);
    }
    if (!matches) {
      // A discarded deadline must be visible: this is the branch a real signal
      // reaches, and also the one a projection disagreement would reach.
      console.error(
        `suspension deadline for step '${entry.step}' of run '${runId}' dropped: the suspension it was armed against has moved on`,
      );
      // Reconcile rather than merely drop the entry. The summary in hand is
      // authoritative, and it may show a NEW suspension — one this run's own
      // failed bookkeeping never armed. Dropping alone would leave a suspended
      // run with a derivable deadline, no record, and no further wake. The
      // record this wake read goes with it: re-reading it would be the second
      // storage read #armAlarmFor's JSDoc refuses to pay.
      await this.#reconcileSuspensionDeadlines(
        workflowId,
        runId,
        summary,
        stored,
      );
      // A timeout resume that stopped after persisting the next suspension
      // reaches here with no host request to file its approval.
      await this.#reconcileApprovalsBestEffort(workflowId, runId, summary);
      return;
    }
    if (hasInvalidChildAwait(summary)) {
      const failed = await this.#rejectInvalidChildAwait(workflowId, summary);
      await this.#recordRunEnd(workflowId, failed);
      await this.#reconcileSuspensionDeadlinesBestEffort(
        workflowId,
        runId,
        failed,
      );
      await this.#publishChildAwaitResume(workflowId, failed, entry);
      return;
    }
    if (childAwaitForStep(summary, entry.step)) {
      const resumed = await this.#attemptChildAwait(
        runtime,
        summary,
        stored,
        entry,
        true,
        now,
      );
      if (resumed) {
        await this.#reconcileSuspensionDeadlinesBestEffort(
          workflowId,
          runId,
          resumed,
        );
        await this.#publishChildAwaitResume(workflowId, resumed, entry);
      }
      return;
    }
    const next = await this.#withLeg(
      workflowId,
      runId,
      'deadline',
      () =>
        runtime.resume(workflowId, runId, {
          step: [entry.step],
          resumeData: suspensionTimeoutResumeData(entry, now),
          // A timeout is no principal's action, so the run keeps its recorded
          // requester and the next gate is filed against them: the runtime
          // inherits a complete pair. Legacy provenance without a kind takes
          // the approval bridge's legacy default, which the runtime will not
          // infer, and a run without a requester resumes under the reserved id.
          ...(summary.requestedBy === undefined
            ? {
                requestedBy: SUSPENSION_DEADLINE_PRINCIPAL_ID,
                requestedByKind: 'system' as const,
              }
            : summary.requestedByKind === undefined
              ? {
                  requestedBy: summary.requestedBy,
                  requestedByKind: 'human' as const,
                }
              : {}),
        }),
      true,
    );
    // EVERYTHING after this point is best effort, because the resume has
    // already run the step: charging a bookkeeping failure to the retry ledger
    // would record a failed resume that in fact succeeded, and could resume the
    // run a second time. The broadcast is one of those failures — its frame is
    // built by JSON.stringify OUTSIDE safeSend's per-socket tolerance, so a
    // step result JSON cannot encode (a bigint, a cycle, a throwing toJSON)
    // throws here rather than in the send it was meant to survive.
    try {
      this.#broadcastRunSummary(next);
    } catch (error) {
      console.error('suspension deadline broadcast failed', error);
    }
    await this.#reconcileSuspensionDeadlinesBestEffort(workflowId, runId, next);
    // From a fresh authoritative read, not `next`: a host status read files
    // against the stored projection, so filing from it keys a gate the way that
    // read does. The hook also receives the suspension this resume ended,
    // whatever the run did next, so it can close an approval still open for it.
    await this.#reconcileApprovalsBestEffort(workflowId, runId, undefined, {
      step: entry.step,
      suspendedAt: entry.suspendedAt,
      resumeCount: entry.resumeCount,
    });
  }

  /**
   * The shared end of every wake that will not resume AND holds no
   * authoritative summary of its own (the fence-moved branch above re-derives
   * directly from the one it read): re-derive this run's deadlines from
   * authoritative state. The set of wakes that land here with nothing due is
   * ordinary, not anomalous — the watchdog survivor whose duty already ran,
   * H1's retry wake after a failed reconcile, a recovery-armed wake that fell
   * due after its start leg returned, a workerd alarm redelivery or at-least-once retry after a rethrown recovery
   * error (up to 6 retries), and an entry still inside the 1 s arm floor. The
   * `authoritativeStatus()` read lands off the lifecycle hot path on exactly
   * those wakes — and it is the authoritative read, not `status()`, because
   * this path DELETES a record it derives nothing from, so Mastra's in-memory
   * fallback reaching it would silently wipe the wake state of a run that is
   * still suspended. It cannot be skipped when a record exists: the boundary
   * that should have armed this run's CURRENT suspension may have failed to
   * write, and the record in hand is then stale — its own fence check only
   * runs when its entry falls due, so re-arming to it would let a short
   * re-suspension deadline hide behind a far-future stale one. Accepted cost:
   * an interrupted-start recovery wake that DID arm pays a second
   * `authoritativeStatus()` and record write here after #recoverRunOwner's own
   * reconcile — a rare path.
   *
   * Identity, three ways: a valid `id.name` is the single source under
   * workerd — the trusted Worker addressed this instance as
   * idFromName(`${workflowId}:${runId}`), PATH_SAFE_ID_PATTERN excludes ':'
   * from both ids, and stored ids are never asserted against it (a foreign
   * record's entries are simply dropped by the merge). A name that is present
   * but does not split into two path-safe ids skips the step entirely. In
   * Node stubs without a name, the deadline record or question recovery
   * marker supplies the IDs.
   */
  async #reconcileFromAuthoritativeStatus(
    stored?: SuspensionDeadlineRecord | null,
  ): Promise<void> {
    const name = this.state?.id?.name;
    let workflowId: string;
    let runId: string;
    if (name !== undefined) {
      const parts = name.split(':');
      if (parts.length !== 2) return;
      const [namedWorkflowId, namedRunId] = parts;
      // isPathSafeId rejects the empty string and narrows both halves, so a
      // separate truthiness check would only restate it.
      if (!isPathSafeId(namedWorkflowId) || !isPathSafeId(namedRunId)) return;
      workflowId = namedWorkflowId;
      runId = namedRunId;
    } else if (stored) {
      workflowId = stored.workflowId;
      runId = stored.runId;
    } else {
      const pending = await this.state?.storage?.get<QuestionRecovery>(
        QUESTION_RECOVERY_KEY,
      );
      if (!isPathSafeId(pending?.workflowId) || !isPathSafeId(pending?.runId))
        return;
      ({ workflowId, runId } = pending);
    }
    // Built outside the wrap below on purpose: a runtime that cannot be BUILT
    // is a binding fault, not an unreadable run, and its throw belongs to the
    // caller's generic branch (which has no entry in hand here, so it keeps the
    // watchdog either way).
    const runtime = this.#ensureRuntime();
    // Through the same classifier the resume path uses, so a read that did not
    // succeed reaches the caller as one fact with one log line instead of the
    // charged-failure wording for a wake that charges nothing.
    const summary = await this.#authoritativeStatusOrUnreadable(
      runtime,
      workflowId,
      runId,
    );
    if (!summary) return;
    // The second line of defence, for a self-inconsistent 'suspended'
    // projection the marker does not cover: it converges exactly like an
    // absent read — without reconciling, so the record in hand stays and the
    // caller's re-arm keeps its wake — but it is logged, because unlike a
    // truly unknown run it means a suspended run's state could not be read.
    if (!isReadableRunSummary(summary)) {
      // Worded apart from the resume path's identical-looking refusal on
      // purpose: that one is CHARGED to the entry's budget and this one never
      // is, so an operator grepping the log can tell which consequence a line
      // carried.
      console.error(
        `run '${runId}' of workflow '${workflowId}' state read back self-inconsistent; keeping the record`,
      );
      return;
    }
    const checked = await this.#rejectInvalidChildAwait(workflowId, summary);
    const recovered = await this.#recoverQuestionResumes(
      runtime,
      workflowId,
      checked,
      true,
    );
    await this.#recordRunEnd(workflowId, recovered);
    const resumed = hasChildAwait(recovered)
      ? await this.#resumeReadyChildAwait(
          workflowId,
          runId,
          true,
          stored ?? null,
        )
      : undefined;
    if (resumed === null) return;
    await this.#reconcileSuspensionDeadlines(
      workflowId,
      runId,
      resumed?.summary ?? recovered,
      stored,
    );
    if (resumed)
      await this.#publishChildAwaitResume(
        workflowId,
        resumed.summary,
        resumed.ended,
      );
    else if (checked !== summary)
      await this.#publishChildAwaitResume(workflowId, checked);
  }

  /**
   * Never rethrows. workerd retries a thrown alarm(), which would re-run this
   * whole wake — including a resume that may have executed workflow steps — so
   * this branch owns its own retry ledger and reports failures instead.
   *
   * Answers whether the deadline duty CONVERGED, which is what tells the
   * caller its final arm is safe. It did not converge when nothing could be
   * charged or settled for a failure — the record unreadable, the runtime
   * unbuildable, the ledger write itself failing, or an authoritative read
   * that did not succeed (which is never charged at all) — because an arm
   * computed from a still-due entry that no ledger backed off lands on the
   * floor and wakes again a second later, forever. The one exception is the
   * 24 h abandonment of a continuously unreadable entry: that settles the
   * entry, so it converges. With no entry due, an unreadable run also converges
   * when `closeUnreadable` says the run-close record met the same fault: that
   * record's backoff then sets the next wake in place of the watchdog.
   */
  async #runDueSuspensionDeadline(
    now: number,
    notices: RemoteClosePendingNotice[],
    closeUnreadable: boolean,
  ): Promise<boolean> {
    let stored: SuspensionDeadlineRecord | undefined;
    let entry: SuspensionDeadlineEntry | undefined;
    try {
      const runClose = await this.state?.storage?.get<RunClose>(RUN_CLOSE_KEY);
      if (runClose?.blockedSteps === '*') return true;
      stored = await this.#readSuspensionDeadlines();
      if (!stored) {
        // `null`, not nothing: this wake HAS read the record key and found it
        // empty, so the reconcile below must not read it a second time.
        await this.#reconcileFromAuthoritativeStatus(null);
        return true;
      }
      // Built BEFORE an entry is selected, and passed down rather than built
      // where it is used. `build(env)` is the host's, and a misconfigured
      // binding throws from it on every wake — a fault that says nothing about
      // any entry, so charging it would tombstone a live deadline in five
      // wakes. Landing the throw with no entry in hand keeps it uncharged, on
      // the watchdog cadence, exactly like the identity failure one layer up.
      const runtime = this.#ensureRuntime();
      entry = dueSuspensionDeadline(stored, now);
      if (entry) {
        let resumable: SuspensionDeadlineRecord | undefined;
        try {
          resumable = await this.#resumableDeadlines(
            runtime,
            stored,
            now,
            notices,
          );
        } catch (error) {
          if (error instanceof RunStateUnreadableError) throw error;
          console.error('suspension deadline blockers are unreadable', error);
          return false;
        }
        if (!resumable) return false;
        entry = dueSuspensionDeadline(resumable, now);
      }
      if (!entry) {
        // Same end as the no-record wake: a wake that will not resume
        // re-derives from authoritative state, because the boundary that
        // should have armed this run's current suspension may have failed to
        // write, and the record in hand is then stale (its own fence check
        // only runs when it falls due).
        await this.#reconcileFromAuthoritativeStatus(stored);
        return true;
      }
      await this.#resumeDueSuspensionDeadline(runtime, stored, entry, now);
      return true;
    } catch (error) {
      if (isRunStartPendingError(error)) {
        if (
          stored?.entries.some(
            (deadlineEntry) => deadlineEntry.unreadableSince !== undefined,
          )
        ) {
          try {
            await this.state?.storage?.put(SUSPENSION_DEADLINE_STORAGE_KEY, {
              ...stored,
              entries: stored.entries.map(
                ({ unreadableSince: _unreadableSince, ...deadlineEntry }) =>
                  deadlineEntry,
              ),
            });
          } catch (resetError) {
            console.error(
              'suspension deadline pending stamp reset failed',
              resetError,
            );
          }
        }
        return false;
      }
      // The deployment is fenced (or its fence could not be read). Classified
      // with the same THREE outcomes as an unreadable read — uncharged,
      // unconverged, watchdog cadence — because a wake refused by an
      // operational control is no evidence about the entry it was working on.
      // Charging it would spend the abandonment budget in about sixteen
      // minutes of lock and tombstone a live deadline; converging would arm
      // from a still-due entry no ledger backed off, which lands on the
      // one-second floor and spins.
      //
      // What it deliberately does NOT do is stamp `unreadableSince`. That
      // clock exists to bound a run whose state became PERMANENTLY unreadable,
      // and abandons its entries after a day; a fence is a deliberate,
      // operator-visible, bounded state, and answering a long migration by
      // discarding every deadline due inside it would be the same fault the
      // no-charge rule above exists to prevent, one order of magnitude later.
      if (isExecutionFenceRefusal(error)) {
        console.error(
          'suspension deadline wake refused by the deployment execution fence',
          error,
        );
        return false;
      }
      // Classified FIRST, or every degraded wake would also log the generic
      // failure below. A read that did not succeed converges nothing and
      // charges nothing: it keeps the watchdog cadence until it heals, and the
      // entry it was working on carries the clock that bounds that.
      if (error instanceof RunStateUnreadableError) {
        console.error(
          'suspension deadline wake could not read authoritative state',
          error,
        );
        // Converged only where the marker ABANDONS an entry: that is the one
        // outcome here that settles anything, and leaving the alarm armed for
        // an entry just given up on would keep the heartbeat forever.
        //
        // `entry` is the gate, not the target: it is what proves this wake had
        // duty work due at all (a wake whose nothing-due re-derivation could
        // not read has no clock to run), and the marker then covers every entry
        // due at the same moment, because one failed read is one fact about
        // them all.
        return stored && entry
          ? await this.#markSuspensionDeadlineUnreadable(stored, now)
          : closeUnreadable;
      }
      console.error('suspension deadline wake failed', error);
      // The charge names the entry this wake had in hand, never one re-selected
      // afterwards: with two entries due, re-selecting would push the second
      // one out and spend a fifth of a budget it never used. A failure with no
      // entry in hand — the record itself unreadable, or the re-derivation
      // above — has nothing to charge, so it keeps the watchdog cadence.
      if (!stored || !entry) return false;
      let abandoned: boolean;
      try {
        abandoned = await this.#chargeSuspensionDeadlineAttempt(
          stored,
          entry,
          now,
          error,
        );
      } catch (ledgerError) {
        console.error('suspension deadline ledger update failed', ledgerError);
        return false;
      }
      // A step whose timer this object gave up on gets the approval a person
      // can resume it with.
      if (abandoned)
        await this.#reconcileApprovalsBestEffort(
          stored.workflowId,
          stored.runId,
        );
      return true;
    }
  }

  async #recoverRunOwner(
    recovery: RunOwnerRecovery,
    ownFrame?: RunStartFrame,
    ownFailure?: unknown,
  ): Promise<RunSummary | null> {
    this.#assertRunIdentity(recovery.workflowId, recovery.runId);
    const runtime = this.#ensureRuntime();
    if (recovery.startReservation && !runtime.startIdempotency)
      throw new ExecutionFenceUnreadableError(
        'run start recovery is unresolved',
      );
    const key = this.#inFlightKey(recovery.workflowId, recovery.runId);
    const quiescent = (): boolean => {
      const active = this.#startsInFlight.get(key);
      return (
        active === undefined ||
        (active === ownFrame &&
          ownFrame.unwound &&
          ownFrame.token === recovery.token)
      );
    };
    if (
      !quiescent() ||
      runtime.isRunActive(recovery.workflowId, recovery.runId)
    )
      throw new RunStartPendingError();
    await this.#assertRunOwnerRecoveryCurrent(recovery);
    let recovered: RecoveredStart | null = null;
    if (recovery.phase === 'prepared') {
      recovered = await runtime.recoverStartAttempt(recovery.execution, {
        attemptToken: recovery.token,
        isOwnerQuiescent: quiescent,
        startReservation: recovery.startReservation,
        expectedTarget: { kind: 'workflow' },
        startLeg: ownFrame?.unwound === true ? 'unwound' : 'touched',
      });
    } else if (recovery.phase === 'prepared-unfenced') {
      const read = await runtime.authoritativeStartState(
        recovery.workflowId,
        recovery.runId,
      );
      // A row missing after the outcome was read is handled below as a run
      // that ended.
      if (read !== null || recovery.outcomeRead !== true) {
        const state = this.#matchingRunState(recovery, read);
        if (state.kind === 'initial') throw new RunStartPendingError();
        return this.#finishRunOwner(recovery, state.summary, state);
      }
    }
    await this.#assertRunOwnerRecoveryCurrent(recovery);
    if (recovered) {
      // Runtime already strictly settled the single selected recovery observation.
      await this.#commitRunOwner(recovery);
      const completed =
        recovered.kind === 'ordinary'
          ? recovered.summary
          : recovered.transition.cleanup.cleanupCompleted
            ? recovered.transition.summary
            : await this.#completeTerminalEffects(
                runtime,
                recovery.workflowId,
                recovery.runId,
                recovery.owner,
                recovered.transition,
              );
      if (recovered.kind === 'lifecycle')
        await this.#settleClosedRunInvocationsBestEffort(
          recovery.workflowId,
          recovery.runId,
        );
      if (
        recovered.kind === 'ordinary' ||
        recovered.transition.cleanup.cleanupCompleted
      )
        await this.#recordRunEnd(recovery.workflowId, completed);
      const reconciled = await this.#reconcileSuspensionDeadlinesBestEffort(
        recovery.workflowId,
        recovery.runId,
        completed,
      );
      await this.#clearRunOwnerRecovery(recovery, !reconciled);
      return completed;
    }
    const localZero = (): boolean =>
      recovery.phase === 'prepared' &&
      ownFrame !== undefined &&
      this.#startsInFlight.get(key) === ownFrame &&
      ownFrame.unwound &&
      ownFrame.token === recovery.token &&
      isDefinitiveInitialAdmissionRefusal(ownFailure, recovery.execution);
    await this.runOwnership(this.env).settleReservation(recovery.token, [
      { kind: 'run', resourceId: recovery.runId },
    ]);
    // A row gone after the start read it is a run that ended and that
    // retention removed, not a start whose admission may yet land.
    if (
      recovery.phase === 'prepared' &&
      recovery.outcomeRead !== true &&
      !localZero()
    ) {
      await this.#rearmRunOwnerRecovery();
      throw new ExecutionFenceUnreadableError(
        'run start recovery is unresolved',
      );
    }
    await this.#assertRunOwnerRecoveryCurrent(recovery);
    await this.#clearRunOwnerRecovery(recovery, false);
    return null;
  }

  #runOwnerRecovery(value: unknown): RunOwnerRecovery {
    const stored = recoveryObject(value);
    const owner = recoveryObject(stored.owner);
    if (
      stored.version !== 2 ||
      !isPathSafeId(stored.workflowId) ||
      !isPathSafeId(stored.runId) ||
      !isPathSafeId(stored.token) ||
      !isExecutionPrincipalKind(owner.kind) ||
      !isExecutionPrincipalId(owner.id) ||
      (stored.outcomeRead !== undefined && stored.outcomeRead !== true)
    )
      throw new Error('stored run owner recovery is malformed');
    const rawClaim =
      stored.startReservation === undefined
        ? undefined
        : recoveryObject(stored.startReservation);
    const claim =
      rawClaim === undefined
        ? undefined
        : captureReservation(
            {
              ...rawClaim,
              owner: recoveryObject(rawClaim.owner),
              binding: recoveryObject(rawClaim.binding),
            } as unknown as StartReservationReading,
            'started',
          );
    if (
      claim &&
      (claim.targetKind !== 'workflow' ||
        claim.targetId !== stored.workflowId ||
        claim.runId !== stored.runId ||
        claim.threadId !== undefined)
    )
      throw new Error('stored run owner recovery is malformed');
    const base = {
      version: 2 as const,
      workflowId: stored.workflowId,
      runId: stored.runId,
      token: stored.token,
      owner: { kind: owner.kind, id: owner.id },
      ...(claim ? { startReservation: claim } : {}),
      ...(stored.outcomeRead === true ? { outcomeRead: true as const } : {}),
    };
    if (stored.phase === 'preparing' && !Object.hasOwn(stored, 'execution'))
      return { ...base, phase: 'preparing' };
    if (stored.phase !== 'prepared' && stored.phase !== 'prepared-unfenced')
      throw new Error('stored run owner recovery is malformed');
    const raw = recoveryObject(stored.execution);
    const execution =
      stored.phase === 'prepared'
        ? normalizeD1RunExecutionIdentity(raw)
        : normalizeRunExecutionIdentity(raw);
    if (
      execution.tablePrefix !== raw.tablePrefix ||
      execution.workflowId !== base.workflowId ||
      execution.runId !== base.runId
    )
      throw new Error('stored run owner recovery is malformed');
    return stored.phase === 'prepared'
      ? {
          ...base,
          phase: 'prepared',
          execution: normalizeD1RunExecutionIdentity(execution),
        }
      : { ...base, phase: 'prepared-unfenced', execution };
  }

  /** The recovered run's summary, or undefined when none was recovered. */
  async #recoverPendingRunOwner(): Promise<
    { workflowId: string; summary: RunSummary } | undefined
  > {
    const stored = await this.state?.storage?.get<unknown>(
      RUN_OWNER_RECOVERY_KEY,
    );
    if (stored === undefined) return undefined;
    const recovery = this.#runOwnerRecovery(stored);
    const summary = await this.#recoverRunOwner(recovery);
    return summary ? { workflowId: recovery.workflowId, summary } : undefined;
  }

  /**
   * Drive one execution leg under a durable marker and an in-memory frame.
   *
   * The marker is written before the engine runs and removed once the leg is
   * known to have left the run in a durable state (suspended or terminal). A
   * leg that throws is not such evidence: when a platform limit cancels the
   * invocation, the engine's promise rejects mid-step and this frame still
   * unwinds, so a throw clears the marker only when an authoritative read then
   * shows a durable run — the read a cancelled invocation cannot make. A kept
   * marker is the next wake's to settle.
   *
   * While the leg runs, the runtime marks its run row live in D1 every
   * RUN_LEG_TOUCH_MS (RunnerRuntime.start and resume). The marker says a leg
   * began; the touch says one is still running, from whichever instance runs
   * it — during a deploy an outgoing instance keeps executing a leg that never
   * touches this object's storage, while the next wake already runs on the new
   * instance.
   *
   * `armed` is true where the caller already holds a wake within the recovery
   * delay: the start journal's, or the watchdog an alarm body opens with.
   * Clearing never arms: each caller's own boundary re-arms from what is left.
   * Everything after `body` is best effort, because the leg has already run.
   */
  async #withLeg(
    workflowId: string,
    runId: string,
    trigger: RunLegTrigger,
    body: () => Promise<RunSummary>,
    armed: boolean,
    queueChildAwait = true,
  ): Promise<RunSummary> {
    const runtime = this.#ensureRuntime();
    const frame: RunLegFrame = {
      token: crypto.randomUUID(),
      startedAt: Date.now(),
    };
    this.#legs.add(frame);
    const clearIfDurable = async (
      summary: RunSummary | null,
      completed: boolean,
    ) => {
      try {
        if (summary && isDurableRunStatus(summary.status)) {
          const current =
            currentQuestions(workflowId, summary).length > 0
              ? await runtime.authoritativeStatus(workflowId, runId)
              : summary;
          if (!current || (!completed && hasInvalidChildAwait(current))) return;
          await this.#reconcileQuestions(workflowId, current);
          if (trigger !== 'start')
            await this.#recordRunEnd(workflowId, current);
          await this.#clearLegMarker(frame.token);
          if (completed && queueChildAwait && hasChildAwait(current))
            this.#queueChildAwait(workflowId, runId);
        }
      } catch (error) {
        console.error('run leg finalization failed', error);
      }
    };
    try {
      const storage = this.state?.storage;
      if (storage) {
        if (!armed)
          await this.#armNextAlarm(Date.now() + RUN_OWNER_RECOVERY_DELAY_MS);
        await storage.put<RunLegMarker>(RUN_LEG_KEY, {
          version: 1,
          workflowId,
          runId,
          token: frame.token,
          trigger,
          startedAt: frame.startedAt,
        });
      }
      if (trigger !== 'start') {
        try {
          await this.#reconcileChildStarts(workflowId, runId);
        } catch (error) {
          console.error('child start reconciliation failed', error);
        }
      }
      let summary: RunSummary;
      try {
        summary = await withChildRunHost(
          workflowId,
          runId,
          {
            start: (request) => this.#startChild(workflowId, runId, request),
            result: (key) => this.#childResult(workflowId, runId, key),
          },
          body,
        );
        summary = await this.#rejectInvalidChildAwait(workflowId, summary);
      } catch (error) {
        let current: RunSummary | null = null;
        try {
          current = await runtime.authoritativeStatus(workflowId, runId);
        } catch {
          // Unreadable: the marker stays for the next wake.
        }
        await clearIfDurable(current, false);
        throw error;
      }
      await clearIfDurable(summary, true);
      return summary;
    } finally {
      this.#legs.delete(frame);
    }
  }

  /** Remove the leg marker unless a later leg has replaced it. */
  async #clearLegMarker(token: string): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    const stored = await storage.get<unknown>(RUN_LEG_KEY);
    if (stored === undefined) return;
    let current: RunLegMarker | undefined;
    try {
      current = runLegMarker(stored);
    } catch {
      current = undefined;
    }
    if (current !== undefined && current.token !== token) return;
    await storage.delete(RUN_LEG_KEY);
  }

  /**
   * The alarm's check before it queues behind the operation lock, which a leg
   * holds for its whole run. It reads only this isolate's frames, so the
   * watchdog it may arm is still the wake's first storage operation.
   *
   * A leg in this isolate is executing as far as the isolate can tell: the
   * wake has nothing to do while it runs (the run is not suspended, and its
   * start journal cannot be recovered while it is live), so it keeps the
   * recovery cadence instead of waiting out the leg — which can outlast the
   * alarm's own wall-time limit.
   *
   * A frame older than RUN_LEG_MAX_AGE_MS is reset instead. Its promise still
   * holds the operation and run locks, so nothing in this isolate can settle
   * the run; the interrupted alarm retries on a fresh instance, which settles
   * through #settleInterruptedLeg. Writing the snapshot from here would race a
   * promise that could still write it. Returns whether this wake stops here.
   */
  async #deferToLiveLeg(): Promise<boolean> {
    const frames = [...this.#legs];
    if (frames.length === 0) return false;
    const now = Date.now();
    if (frames.some((frame) => now - frame.startedAt >= RUN_LEG_MAX_AGE_MS)) {
      console.error(
        JSON.stringify({ type: 'run-leg-reset', legs: frames.length }),
      );
      this.state?.abort?.('flowsafe: run leg outlived its invocation');
    }
    await this.#armAlarmWatchdog();
    return true;
  }

  /**
   * Settle the run a leg marker names once no leg of this object drives it.
   *
   * The first duty of every alarm body, ahead of start recovery: a stranded
   * start settled here reaches the journal duty as a terminal run, whose
   * terminal branch settles the start reservation and clears the journal.
   *
   * The marker is this object's own record, written only after its run's
   * identity was asserted, so its ids are asserted against `id.name` like the
   * start journal's. No leg of this object can be executing here: each one
   * drops its frame before it releases the operation lock this duty runs
   * under. A leg on an instance being replaced still touches the run row, and
   * the runtime settles nothing while it does (`live`).
   *
   * A refused or `live` settlement keeps the marker, so the recovery cadence
   * retries it, for at most RUN_LEG_UNSETTLED_LIMIT_MS after the leg began;
   * past that the marker is dropped with a log line rather than waking the
   * object forever.
   */
  async #settleInterruptedLeg(): Promise<void> {
    const storage = this.state?.storage;
    if (!storage) return;
    const stored = await storage.get<unknown>(RUN_LEG_KEY);
    if (stored === undefined) return;
    let marker: RunLegMarker;
    try {
      marker = runLegMarker(stored);
    } catch (error) {
      console.error('stored run leg marker discarded', error);
      await storage.delete(RUN_LEG_KEY);
      return;
    }
    const { workflowId, runId } = marker;
    const dropIfStale = async (cause?: unknown): Promise<boolean> => {
      if (Date.now() - marker.startedAt < RUN_LEG_UNSETTLED_LIMIT_MS)
        return false;
      console.error(
        `run leg marker for run '${runId}' of workflow '${workflowId}' dropped without settlement`,
        cause,
      );
      await this.#clearLegMarker(marker.token);
      return true;
    };
    let settled: InterruptedRunSettlement;
    let runtime: RunnerRuntime;
    try {
      this.#assertRunIdentity(workflowId, runId);
      runtime = this.#ensureRuntime();
      const closeGuard = await this.#remoteCloseGuard(
        runtime,
        workflowId,
        runId,
      );
      if (closeGuard)
        await this.#armRunClose(workflowId, runId, { required: true });
      settled = await runtime.settleInterruptedRun(
        workflowId,
        runId,
        undefined,
        (status, commitIntent) =>
          this.#cascadeChildren(workflowId, runId, status, commitIntent),
        closeGuard,
      );
    } catch (error) {
      if (await dropIfStale(error)) return;
      throw error;
    }
    if (settled.kind === 'live') {
      await dropIfStale();
      return;
    }
    if (settled.kind === 'transition' && settled.transition.closePending) {
      await this.#publishPendingClose(
        workflowId,
        runId,
        settled.transition.summary,
      );
      await this.#clearLegMarker(marker.token);
      return;
    }
    let summary: RunSummary | undefined;
    if (settled.kind === 'paused') {
      summary = settled.summary;
    } else if (settled.kind === 'interrupted') {
      summary = settled.summary;
      console.error(
        JSON.stringify({
          type: 'run-leg-interrupted',
          workflowId,
          runId,
          trigger: marker.trigger,
        }),
      );
      await this.#settleClosedRunInvocationsBestEffort(workflowId, runId);
    } else if (settled.kind === 'transition') {
      const owner = await this.runOwnership(this.env).owner('run', runId);
      summary = await this.#finalizeTerminal(
        runtime,
        workflowId,
        runId,
        owner ?? settled.replayPrincipal,
        settled.transition,
      );
      await this.#settleClosedRunInvocationsBestEffort(workflowId, runId);
    }
    if (summary) {
      await this.#reconcileQuestions(workflowId, summary);
      if (marker.trigger !== 'start')
        await this.#recordRunEnd(workflowId, summary);
      else await this.#cascadeAfterRunEnd(workflowId, summary);
      try {
        this.#broadcastRunSummary(summary);
      } catch (error) {
        console.error('interrupted run broadcast failed', error);
      }
      await this.#reconcileSuspensionDeadlinesBestEffort(
        workflowId,
        runId,
        summary,
      );
    } else if (settled.kind === 'durable') {
      const current = await this.#authoritativeStatusOrUnreadable(
        runtime,
        workflowId,
        runId,
      );
      if (current) {
        if (isTerminalRunStatus(current.status))
          await this.#settleClosedRunInvocationsBestEffort(workflowId, runId);
        await this.#reconcileQuestions(workflowId, current);
        if (marker.trigger !== 'start')
          await this.#recordRunEnd(workflowId, current);
        else await this.#cascadeAfterRunEnd(workflowId, current);
      }
      // A leg that stopped after persisting a suspension reached it with no
      // host request to file its approval.
      await this.#reconcileApprovalsBestEffort(
        workflowId,
        runId,
        current ?? undefined,
      );
    }
    await this.#clearLegMarker(marker.token);
  }

  async alarm(): Promise<void> {
    if (await this.#deferToLiveLeg()) return;
    const notices: RemoteClosePendingNotice[] = [];
    try {
      await this.#runAlarmDuties(notices);
    } finally {
      await this.#deliverClosePending(notices);
    }
  }

  async #runAlarmDuties(notices: RemoteClosePendingNotice[]): Promise<void> {
    await this.#withOperationLock(async () => {
      await this.#armAlarmWatchdog();
      // The watchdog arm above is deliberately the ONLY arm on the path where
      // this throws. A misbound namespace fails verification on every wake, so
      // the deadline duty below never runs and its retry ledger can never
      // converge; arming at an already-due deadline here (floored one second
      // out) would then wake every suspended run's object every second for as
      // long as the misbinding lasts. Failing with the watchdog in place keeps
      // the recovery cadence this object woke at before it served deadlines.
      await verifyDurableObjectDeploymentIdentity(this.state, this.env);
      const [workflowId, runId] = this.state?.id?.name?.split(':') ?? [];
      if (isPathSafeId(workflowId) && isPathSafeId(runId)) {
        try {
          await this.#reconcileChildStarts(workflowId, runId);
        } catch (error) {
          console.error('child start reconciliation failed', error);
        }
      }
      // The duties are failure-isolated: none that throws may skip the
      // others (or their re-arm), and none may leave the object with no wake.
      // A leg settlement that fails keeps its marker, which the final arm
      // reads back into the recovery cadence; it is never rethrown, because a
      // retried alarm would repeat the other duties' work.
      try {
        await this.#settleInterruptedLeg();
      } catch (error) {
        console.error('interrupted run leg settlement failed', error);
      }
      try {
        await this.#retryChildCascade();
      } catch (error) {
        console.error('child cascade recovery failed', error);
      }
      let closeUnreadable = false;
      try {
        closeUnreadable = await this.#finishRunClose(notices);
      } catch (error) {
        console.error('run close recovery failed', error);
      }
      let recoveryError: unknown;
      try {
        const recovered = await this.#recoverPendingRunOwner();
        // Only the alarm files: its recovery has no host request behind it.
        if (recovered)
          await this.#reconcileApprovalsBestEffort(
            recovered.workflowId,
            recovered.summary.runId,
            recovered.summary,
          );
      } catch (error) {
        recoveryError = error;
      }
      try {
        await this.#sendParentNotice();
      } catch (error) {
        console.error('child settlement notice recovery failed', error);
      }
      try {
        await this.#sendRemoteStepCloseNotice();
      } catch (error) {
        console.error('remote step close notice recovery failed', error);
      }
      const converged = await this.#runDueSuspensionDeadline(
        Date.now(),
        notices,
        closeUnreadable,
      );
      // A duty that converged nothing has no arm to compute: the watchdog set
      // at the top of this body IS the cadence it falls back to, and re-arming
      // here would min it against an entry no ledger could back off — the same
      // treatment, for the same reason, as the identity failure above.
      if (recoveryError !== undefined) {
        if (recoveryError instanceof RunStateUnreadableError) {
          // Never rethrown: workerd retries a thrown alarm() up to six times,
          // which would be a retry storm during the exact storage incident
          // that caused it. Nothing was settled, so the journal survives and
          // #armNextAlarm below reads it and arms the 60 s recovery cadence —
          // the published rule for a wake that cannot read what it needs. The
          // held reservation degrades owner() reads until the read heals or
          // the isolate is evicted, which clears the in-memory run the marker
          // comes from.
          console.error(
            'run owner recovery could not read authoritative state',
            recoveryError,
          );
        } else if (isRunStartPendingError(recoveryError)) {
          // Not rethrown either: a start whose leg may still run, or whose
          // row the touch rule does not yet read as silent, settled nothing.
          // The journal survives, and the arm below keeps the 60 s cadence
          // without workerd's immediate retries.
        } else {
          if (converged) await this.#rearmRunOwnerRecovery();
          throw recoveryError;
        }
      }
      if (converged) await this.#armNextAlarm();
    });
  }

  async #route(
    request: Request,
    encodedPrincipal: string | null,
    mutationEpoch: number | undefined,
  ): Promise<Response> {
    const segments = new URL(request.url).pathname.split('/').filter(Boolean);
    if (segments[0] !== 'runs') return json({ error: 'not found' }, 404);
    const [, workflowId, runId, action] = segments;

    const childStart = segments.length === 4 && action === 'start-child';
    if (request.method === 'POST' && (segments.length === 1 || childStart)) {
      const principal = childStart
        ? undefined
        : this.#trustedExecutionPrincipal(encodedPrincipal);
      const encodedRequester = childStart
        ? null
        : request.headers.get(RUN_REQUESTER_HEADER);
      const runRequester =
        encodedRequester === null
          ? undefined
          : decodeRunRequester(encodedRequester);
      if (encodedRequester !== null && runRequester === undefined)
        throw new InvalidRunRequestError('runRequester is malformed');
      const body = await readJson<StartBody>(request);
      let acknowledge: (() => void) | undefined;
      let acknowledged = false;
      const admission = childStart
        ? new Promise<Response>((resolve) => {
            acknowledge = () => {
              acknowledged = true;
              resolve(new Response(null, { status: 202 }));
            };
          })
        : undefined;
      const operation = this.#withOperationLock(async () => {
        if (
          body &&
          [
            'mutationEpoch',
            'startIdentity',
            'agentStart',
            'execution',
            'tablePrefix',
            'startToken',
            'attemptToken',
            'runOwnerGuard',
            'onPreparedStartIdentity',
            'onAdmittedStartIdentity',
          ].some((key) => Object.hasOwn(body, key))
        ) {
          throw new InvalidRunRequestError(
            'start authority is derived from trusted provenance',
          );
        }
        const {
          workflowId: bodyWorkflowId,
          runId: bodyRunId,
          inputData,
          initialState,
          requestContext,
          scheduleId,
          dispatchId,
          deadlineMs,
          idempotencyKey: rawIdempotencyKey,
          startReservation: suppliedReservation,
        } = body ?? {};
        const startWorkflowId = childStart ? workflowId : bodyWorkflowId;
        const startRunId = childStart ? runId : bodyRunId;
        if (typeof startWorkflowId !== 'string') {
          return json({ error: 'workflowId is required' }, 400);
        }
        // The caller supplies the ID it used to address this object.
        if (typeof startRunId !== 'string') {
          return json(
            { error: 'runId is required (server-minted by the run router)' },
            400,
          );
        }
        if (!isPathSafeId(startWorkflowId) || !isPathSafeId(startRunId)) {
          throw new InvalidRunRequestError(
            'workflowId and runId must be URL-path-safe identifiers',
          );
        }
        this.#assertRunIdentity(startWorkflowId, startRunId);
        let child: ChildAdmission | undefined;
        let childEntry: ChildRunLedgerEntry | undefined;
        if (childStart) {
          if (
            !body ||
            typeof body !== 'object' ||
            Array.isArray(body) ||
            Object.keys(body).some(
              (key) =>
                key !== 'inputData' &&
                key !== 'requestContext' &&
                key !== 'deadlineMs',
            )
          ) {
            throw new InvalidRunRequestError('invalid child start body');
          }
          if (requestContext !== undefined) {
            if (
              requestContext === null ||
              typeof requestContext !== 'object' ||
              Array.isArray(requestContext)
            ) {
              throw new InvalidRunRequestError(
                'child requestContext must be an object',
              );
            }
            assertNoReservedExecutionContext(requestContext);
          }
          childEntry = await this.#childStartEntry(
            startWorkflowId,
            startRunId,
            body,
          );
          const childRuntime = this.#ensureRuntime();
          if (
            startWorkflowId === DURABLE_AGENTIC_LOOP_WORKFLOW_ID ||
            !childRuntime.workflowIds().includes(startWorkflowId)
          ) {
            const code =
              startWorkflowId === DURABLE_AGENTIC_LOOP_WORKFLOW_ID ||
              childEntry.versionPin === undefined
                ? 'HOST_REFUSED'
                : 'VERSION_UNAVAILABLE';
            await this.#childRunLedger().markRefused(
              startRunId,
              Date.now(),
              code,
            );
            throw new ChildRunRefusedError(code);
          }
          await this.#recoverPendingRunOwner();
          const selected = await childRuntime.authoritativeStartState(
            startWorkflowId,
            startRunId,
          );
          if (selected?.kind === 'result') {
            const lineage = parseRunLineage(
              selected.snapshot.requestContext?.[RUN_LINEAGE_CONTEXT_KEY],
            );
            if (!matchesChildLineage(childEntry, lineage)) {
              throw new Error(
                'child run identity does not match its reservation',
              );
            }
            await this.#childRunLedger().resolveStarting(
              startRunId,
              'admitted',
            );
            await this.#recordRunEnd(startWorkflowId, selected.summary);
            await this.#reconcileApprovalsBestEffort(
              startWorkflowId,
              startRunId,
              selected.summary,
            );
            return new Response(null, { status: 202 });
          }
          if (selected?.kind === 'initial') throw new RunStartPendingError();
          child = await this.#childAdmission(childEntry);
        }
        const requester = child?.owner ?? principal;
        if (!requester) throw new ChildRunRefusedError('HOST_REFUSED');
        // The key rides the internal channel and nothing else. Validated here
        // rather than trusted because this body is JSON: an unvalidated value
        // would reach the fence's proof-only comparison and the runtime's
        // reservation as whatever the parser produced.
        const idempotencyKey = this.#startIdempotencyKey(rawIdempotencyKey);
        const startReservation =
          suppliedReservation === undefined
            ? undefined
            : captureReservation(
                suppliedReservation as StartReservationReading,
                'started',
              );
        if (
          startReservation &&
          (startReservation.key !== idempotencyKey ||
            startReservation.runId !== startRunId ||
            startReservation.targetKind !== 'workflow' ||
            startReservation.targetId !== startWorkflowId ||
            startReservation.threadId !== undefined ||
            startReservation.owner.kind !== requester.kind ||
            startReservation.owner.id !== requester.id ||
            !this.#ensureRuntime().startIdempotency)
        )
          throw new InvalidRunRequestError(
            'start reservation does not match the trusted start',
          );
        const startIdentity = normalizeStartIdentity({
          owner: { kind: requester.kind, id: requester.id },
          target: { kind: 'workflow', id: startWorkflowId },
        });
        // Only this local preflight can release the captured claim. Admission
        // and proof binding belong to Runtime after durable preparation.
        let startEpoch = mutationEpoch;
        try {
          const startFence = await this.#readExecutionFence();
          if (!admitsRunStart(startFence, idempotencyKey))
            throw new ExecutionFencedError(startFence.state, 'run start');
          if (childStart) startEpoch = startFence.mutationEpoch;
        } catch (error) {
          if (startReservation) {
            try {
              await this.#ensureRuntime().startIdempotency?.releaseReservation(
                startReservation,
              );
            } catch (releaseError) {
              console.error(
                'start reservation preflight release failed',
                releaseError,
              );
            }
          }
          throw error;
        }
        const source = principal
          ? await this.#startSource(
              principal,
              startWorkflowId,
              startRunId,
              scheduleId,
              dispatchId,
            )
          : { owner: requester, target: undefined };
        const rawOwner = source.owner;
        const owner = Object.freeze({ kind: rawOwner.kind, id: rawOwner.id });
        const target = source.target;
        const resolvedInput = target ? target.inputData : inputData;
        const resolvedState = target ? target.initialState : initialState;
        const storedRequestContext = target
          ? target.requestContext
          : requestContext;
        const runtime = this.#ensureRuntime();
        if (!childEntry) await this.#recoverPendingRunOwner();
        const existing = await runtime.status(startWorkflowId, startRunId);
        if (existing) {
          const registered = await this.runOwnership(this.env).owner(
            'run',
            startRunId,
          );
          if (
            !registered ||
            registered.kind !== owner.kind ||
            registered.id !== owner.id
          ) {
            throw new Error(
              `existing run '${startRunId}' has no matching committed owner`,
            );
          }
          throw new RunAlreadyExistsError(
            startWorkflowId,
            startRunId,
            existing.status,
          );
        }
        let recovery: RunOwnerRecovery = {
          version: 2,
          phase: 'preparing',
          workflowId: startWorkflowId,
          runId: startRunId,
          token: crypto.randomUUID(),
          owner,
          ...(startReservation ? { startReservation } : {}),
        };
        const frame: RunStartFrame = {
          token: recovery.token,
          owner,
          unwound: false,
          childLineage: child?.lineage,
        };
        const frameKey = this.#inFlightKey(startWorkflowId, startRunId);
        this.#startsInFlight.set(frameKey, frame);
        const startRunRequester = child ? child.runRequester : runRequester;
        const childOptions: StartRunOptions['child'] = child;
        const startPrincipal = child?.owner ?? principal;
        let receiptAttempted = false;
        const recordStartReceipt = async (execution: RunExecutionIdentity) => {
          if (receiptAttempted || !startPrincipal || scheduleId !== undefined)
            return;
          receiptAttempted = true;
          await this.#recordStartPrincipal(execution, owner, startPrincipal);
        };
        try {
          await this.#armRunOwnerRecovery(recovery);
          await this.#reserveRunOwner(startRunId, owner, recovery.token);
          let summary: RunSummary;
          try {
            summary = await this.#withLeg(
              startWorkflowId,
              startRunId,
              'start',
              () =>
                runtime.start(startWorkflowId, {
                  runId: startRunId,
                  inputData: resolvedInput,
                  initialState: resolvedState,
                  ...(storedRequestContext !== undefined
                    ? { storedRequestContext }
                    : {}),
                  requestedBy: requester.id,
                  requestedByKind: requester.kind,
                  ...(startRunRequester === undefined ||
                  scheduleId !== undefined
                    ? {}
                    : { runRequester: startRunRequester }),
                  attemptToken: recovery.token,
                  ...(startEpoch === undefined
                    ? {}
                    : { mutationEpoch: startEpoch }),
                  startIdentity,
                  ...(childOptions === undefined
                    ? {}
                    : { child: childOptions }),
                  startReservation,
                  runOwnerGuard: { owner, reservationToken: recovery.token },
                  pendingTerminal: () => frame.pendingTerminal,
                  onPreparedStartIdentity: async (execution) => {
                    if (childEntry && childOptions) {
                      const current = await this.#childAdmission(childEntry);
                      if (
                        !isOwnedBy(current.owner, requester) ||
                        (current.parentDeadlineAt !== undefined &&
                          (childOptions.parentDeadlineAt === undefined ||
                            current.parentDeadlineAt <
                              childOptions.parentDeadlineAt))
                      ) {
                        throw new ChildRunRefusedError('HOST_REFUSED');
                      }
                    }
                    recovery = await this.#prepareRunOwner(recovery, execution);
                  },
                  onAdmittedStartIdentity: async (execution) => {
                    await recordStartReceipt(execution);
                    if (childEntry) {
                      try {
                        await this.#childRunLedger().resolveStarting(
                          startRunId,
                          'admitted',
                        );
                      } catch (error) {
                        console.error(
                          'child admission could not update its ledger',
                          error,
                        );
                      }
                      acknowledge?.();
                    }
                  },
                  ...(idempotencyKey === undefined ? {} : { idempotencyKey }),
                  ...(deadlineMs === undefined
                    ? {}
                    : { deadlineMs: deadlineMs as number }),
                }),
              true,
            );
          } finally {
            frame.unwound = true;
          }
          summary = await this.#finishRunOwner(recovery, summary);
          const preparedExecution = preparedRunExecution(recovery);
          if (preparedExecution) await recordStartReceipt(preparedExecution);
          if (childEntry) {
            await this.#reconcileApprovalsBestEffort(
              startWorkflowId,
              startRunId,
              summary,
            );
          }
          this.#broadcastRunSummary(summary);
          if (childEntry) return new Response(null, { status: 202 });
          return json(
            await this.#withSuspensionTimers(startWorkflowId, summary),
          );
        } catch (error) {
          frame.unwound = true;
          try {
            const stored = await this.state?.storage?.get(
              RUN_OWNER_RECOVERY_KEY,
            );
            if (stored !== undefined) {
              const current = this.#runOwnerRecovery(stored);
              if (!sameRunRecovery(current, recovery))
                throw new Error('run owner recovery changed');
              const recovered = await this.#recoverRunOwner(
                current,
                frame,
                error,
              );
              if (recovered) {
                if (childEntry) {
                  await this.#reconcileApprovalsBestEffort(
                    startWorkflowId,
                    startRunId,
                    recovered,
                  );
                  return new Response(null, { status: 202 });
                }
                return json(
                  await this.#withSuspensionTimers(startWorkflowId, recovered),
                );
              }
            }
          } catch (recoveryError) {
            console.error('interrupted start recovery failed', recoveryError);
            await this.#rearmRunOwnerRecovery();
          }
          throw error;
        } finally {
          if (this.#startsInFlight.get(frameKey) === frame)
            this.#startsInFlight.delete(frameKey);
        }
      });
      if (!admission) return operation;
      this.state?.waitUntil?.(
        operation.catch((error) => {
          if (acknowledged) console.error('child start leg failed', error);
        }),
      );
      return Promise.race([admission, operation]);
    }
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      action === 'cascade-terminate' &&
      workflowId &&
      runId
    )
      return this.#receiveChildCascade(request, workflowId, runId);
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      action === 'child-settled' &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const current = await this.#ensureRuntime().authoritativeStartState(
        workflowId,
        runId,
        { includeLegacy: true },
      );
      if (!current) return json({ error: 'run not found' }, 404);
      if (
        !isTerminalRunStatus(current.summary?.status) &&
        !lifecycleFromRequestContext(current.snapshot.requestContext)
          ?.transitionIntent
      )
        this.#queueChildAwait(workflowId, runId);
      return new Response(null, { status: 204 });
    }
    // The liveness probe, answered OUTSIDE #withOperationLock on purpose: the
    // start it is asking about holds that lock for the whole first leg, so a
    // probe that queued behind it would block for exactly as long as the run it
    // was trying to describe — and time out reporting nothing.
    if (
      request.method === 'GET' &&
      segments.length === 4 &&
      action === 'start-liveness' &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      return json({ live: this.#isStartLive(workflowId, runId) });
    }
    if (
      request.method === 'GET' &&
      segments.length === 4 &&
      action === 'start-principal' &&
      workflowId &&
      runId
    ) {
      if (!isPathSafeId(workflowId) || !isPathSafeId(runId))
        return json({ error: 'run not found' }, 404);
      const receipt = await this.#readStartPrincipalReceipt(workflowId, runId);
      return receipt ? json(receipt) : json({ error: 'run not found' }, 404);
    }
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      action === 'resolve-child-start' &&
      isPathSafeId(workflowId) &&
      isPathSafeId(runId)
    ) {
      this.#assertRunIdentity(workflowId, runId);
      await this.#resolveChildStart(workflowId, runId);
      return new Response(null, { status: 204 });
    }
    if (
      request.method === 'GET' &&
      segments.length === 3 &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const runtime = this.#ensureRuntime();
      if (new URL(request.url).searchParams.get('replay') === '1') {
        const state = await runtime.authoritativeStartState(workflowId, runId);
        if (!state) return json({ error: 'run not found' }, 404);
        const identity = state.provenance.startIdentity;
        if (
          identity?.target.kind !== 'workflow' ||
          identity.target.id !== workflowId
        )
          throw new RunStateUnreadableError(workflowId, runId);
        const execution = normalizeStartExecutionIdentity({
          ...state.execution,
          ...identity,
        });
        return json(
          state.kind === 'initial'
            ? { kind: 'initial', execution }
            : {
                kind: 'result',
                execution,
                value: await this.#withSuspensionTimers(
                  workflowId,
                  await this.#reconcileQuestionsOnRead(
                    workflowId,
                    state.summary,
                  ),
                ),
              },
        );
      }
      const summary = await runtime.status(workflowId, runId);
      if (!summary) return json({ error: 'run not found' }, 404);
      const current = await this.#reconcileQuestionsOnRead(workflowId, summary);
      return json(await this.#withSuspensionTimers(workflowId, current));
    }
    if (
      request.method === 'GET' &&
      segments.length === 4 &&
      action === 'authoritative-status' &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const summary = await this.#authoritativeStatusOrUnreadable(
        this.#ensureRuntime(),
        workflowId,
        runId,
      );
      return summary === null
        ? new Response(null, { status: 204 })
        : json(await this.#reconcileQuestionsOnRead(workflowId, summary));
    }
    if (
      request.method === 'GET' &&
      segments.length === 4 &&
      action === 'dispatch-status' &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      return this.#withOperationLock(async () => {
        const runtime = this.#ensureRuntime();
        await this.#recoverPendingRunOwner();
        let summary = await runtime.status(workflowId, runId);
        if (!summary) return json({ error: 'run not found' }, 404);
        if (currentQuestions(workflowId, summary).length > 0) {
          const current = await runtime.authoritativeStatus(workflowId, runId);
          if (current)
            summary = await this.#recoverQuestionResumes(
              runtime,
              workflowId,
              current,
              false,
            );
        }
        return json(await this.#withSuspensionTimers(workflowId, summary));
      });
    }
    if (
      request.method === 'GET' &&
      segments.length === 4 &&
      action === 'stream' &&
      workflowId &&
      runId
    ) {
      const isUpgrade =
        request.headers.get('upgrade')?.toLowerCase() === 'websocket';
      const state = this.state;
      if (!isUpgrade || !state?.acceptWebSocket) {
        // The per-run WS stream needs an Upgrade handshake AND the workerd
        // Hibernatable-WebSocket API; off workerd (node/vitest) or on a plain
        // GET, poll `GET /runs/:workflowId/:runId` instead. Fail with 426
        // (Upgrade Required), never a 500 — the WS path is proven by the spike.
        return json(
          {
            error:
              'websocket upgrade required for run streaming (workerd-only; poll GET /runs/:workflowId/:runId as the fallback)',
          },
          426,
        );
      }
      // The trusted Worker already verified the run ticket and routed by
      // ticket.runId to idFromName; re-bind to this instance's identity
      // before accepting so a mis-routed upgrade is refused.
      this.#assertRunIdentity(workflowId, runId);
      const runtime = this.#ensureRuntime();
      const snapshot = await runtime.status(workflowId, runId);
      if (!snapshot) return json({ error: 'run not found' }, 404);
      const { 0: client, 1: server } = newWebSocketPair();
      state.acceptWebSocket(server);
      // On-connect snapshot: seed the new subscriber with the current
      // authoritative summary so it need not wait for the next
      // lifecycle transition. Nothing to send if the run is not yet queryable.
      safeSend(server, runFrame(snapshot));
      return new Response(null, {
        status: 101,
        webSocket: client,
      } as unknown as ResponseInit);
    }
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      action === 'remote-step-close' &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const principal = this.#trustedExecutionPrincipal(encodedPrincipal);
      const body = await readBoundedBody(request, MAX_CLOSE_SETTLEMENT_BYTES);
      const parsed =
        body.ok && !new URL(request.url).search
          ? parseCloseSettlement(body.text)
          : undefined;
      if (!parsed) return json({ error: 'invalid request body' }, 400);
      return this.#withOperationLock(() =>
        this.#settleRemoteStepClose(
          workflowId,
          runId,
          parsed.invocationId,
          parsed.settlement,
          principal,
        ),
      );
    }
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      action === 'remote-step-resume' &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const principal = this.#trustedExecutionPrincipal(encodedPrincipal);
      const body = await readBoundedBody(request, 1_024);
      if (!body.ok) return json({ error: 'invalid request body' }, 400);
      let parsed: unknown;
      try {
        parsed = JSON.parse(body.text);
      } catch {
        return json({ error: 'invalid request body' }, 400);
      }
      if (
        parsed === null ||
        typeof parsed !== 'object' ||
        Array.isArray(parsed) ||
        Object.keys(parsed).length !== 1 ||
        !('invocationId' in parsed) ||
        !isPathSafeId(parsed.invocationId) ||
        new URL(request.url).search
      )
        return json({ error: 'invalid request body' }, 400);
      const invocationId = parsed.invocationId;
      return this.#withOperationLock(async () => {
        const runtime = this.#ensureRuntime();
        const reader = await this.#resolveWorkflowRemoteReader(runtime);
        if (!reader)
          return json({ error: 'remote steps are unavailable' }, 503);
        const authorized = await this.#authorizeRemoteStep(
          runtime,
          reader,
          { workflowId, runId, invocationId },
          principal,
        );
        if ('refusal' in authorized) return authorized.refusal;
        const { invocation, owner } = authorized;
        if (
          invocation.status === 'settled' &&
          invocation.settlementOutcome === 'applied'
        ) {
          if (!owner && !(await this.#startedBy(workflowId, runId, principal)))
            return json({ error: 'run not found' }, 404);
          return json({ kind: 'already-applied', invocationId });
        }
        if (!owner) return json({ error: 'run not found' }, 404);
        if (invocation.status === 'resuming')
          return json(
            { error: 'remote step resume outcome is unresolved' },
            503,
          );
        if (invocation.status !== 'result-retained')
          return json({ error: 'remote step result is unavailable' }, 409);
        await runtime.assertExistingRunAllowed(workflowId, runId);
        const leaseOwner = await reader.claimWorkflowResume(
          invocationId,
          60_000,
          mutationEpoch,
        );
        const retained = await reader.readRetainedResult(invocationId);
        if (!retained || retained.invocationId !== invocationId)
          return json({ error: 'remote step result is unreadable' }, 503);
        const resumeData: WorkflowRemoteStepResumeData = {
          [WORKFLOW_REMOTE_STEP_RESULT_KEY]: {
            version: 1,
            invocationId,
            requestDigest: invocation.requestDigest,
            resultJson: retained.resultJson,
            resultDigest: retained.resultDigest,
          },
        };
        const summary = await this.#withLeg(
          workflowId,
          runId,
          'resume',
          () =>
            runtime.resume(workflowId, runId, {
              step: [...invocation.stepPath],
              resumeData,
              requestedBy: principal.id,
              requestedByKind: principal.kind,
              expectedSuspension: {
                suspendedAt: invocation.suspendedAt,
                ...(invocation.resumeCount === undefined
                  ? {}
                  : { resumeCount: invocation.resumeCount }),
              },
            }),
          false,
        );
        const outcome = await reader.settleWorkflowAfterResume(
          invocationId,
          leaseOwner,
          summary,
        );
        await this.#reconcileApprovalsBestEffort(workflowId, runId);
        if (
          await this.#reconcileSuspensionDeadlinesBestEffort(
            workflowId,
            runId,
            summary,
          )
        ) {
          try {
            await this.#armNextAlarm();
          } catch (error) {
            console.error('remote step resume boundary re-arm failed', error);
          }
        }
        this.#broadcastRunSummary(summary);
        if (outcome === 'unresolved')
          return json(
            { error: 'remote step resume outcome is unresolved' },
            503,
          );
        if (outcome !== 'applied')
          return json({ error: 'remote step result was not applied' }, 409);
        return json({
          kind: 'applied',
          invocationId,
          summary: await this.#withSuspensionTimers(workflowId, summary),
        });
      });
    }
    if (
      action === 'questions' &&
      workflowId &&
      runId &&
      (request.method === 'GET' || request.method === 'POST')
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const questionId = segments[4];
      const db = this.#questionDatabase();
      if (segments.length === 4 && request.method === 'GET') {
        return json(db ? await listQuestions(db, workflowId, runId) : []);
      }
      if (!isQuestionId(questionId))
        return json({ error: 'question not found' }, 404);
      if (!db) return json({ error: 'question not found' }, 404);
      if (segments.length === 5 && request.method === 'GET') {
        const params = new URL(request.url).searchParams;
        const stepKey = params.get('stepKey');
        const expected =
          stepKey === null
            ? undefined
            : {
                stepKey,
                suspendedAt: Number(params.get('suspendedAt') || Number.NaN),
                resumeCount: Number(params.get('resumeCount') || Number.NaN),
              };
        if (expected && !isQuestionFingerprint(expected)) {
          throw new InvalidRunRequestError(
            'invalid question suspension fingerprint',
          );
        }
        const readQuestion = () =>
          getQuestion(db, workflowId, runId, questionId, expected);
        const question = expected
          ? await this.#withOperationLock(async () => {
              const found = await readQuestion();
              if (found) return found;
              const current = await this.#ensureRuntime().authoritativeStatus(
                workflowId,
                runId,
              );
              if (
                !current ||
                !currentQuestions(workflowId, current).some(
                  (entry) =>
                    entry.questionId === questionId &&
                    sameQuestionSuspension(entry, expected),
                )
              ) {
                return null;
              }
              await this.#reconcileQuestions(workflowId, current);
              return readQuestion();
            })
          : await readQuestion();
        return question
          ? json(question)
          : json({ error: 'question not found' }, 404);
      }
      if (
        segments.length === 6 &&
        segments[5] === 'answer' &&
        request.method === 'POST'
      ) {
        return this.#answerQuestion(
          request,
          db,
          workflowId,
          runId,
          questionId,
          encodedPrincipal,
        );
      }
    }
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      (action === 'resume' || action === 'resume-paused') &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      let resume: (runtime: RunnerRuntime) => Promise<RunSummary>;
      let resumeStep: ResumeBody['step'];
      if (action === 'resume-paused') {
        const principal = this.#trustedExecutionPrincipal(encodedPrincipal);
        const body = await readJson<{ expectedGeneration?: unknown }>(request);
        const expectedGeneration = parsePauseGeneration(
          body?.expectedGeneration,
        );
        const cleared = await this.#ensureRuntime().clearPendingPause(
          workflowId,
          runId,
          expectedGeneration,
        );
        if (cleared) {
          this.#broadcastRunSummary(cleared);
          return json(await this.#withSuspensionTimers(workflowId, cleared));
        }
        resume = (runtime) =>
          runtime.restartPaused(
            workflowId,
            runId,
            principal,
            { expectedGeneration },
            (summary) => {
              try {
                this.#broadcastRunSummary(summary);
              } catch (error) {
                console.error('restart state broadcast failed', error);
              }
            },
          );
      } else {
        const body = (await readJson<ResumeBody>(request)) ?? {};
        const requestedBy = this.#requestedBy(body.requestedBy);
        const requestedByKind = this.#requestedByKind(body.requestedByKind);
        const resumeData = this.#resumeData(body.resumeData);
        resumeStep = body.step;
        resume = (runtime) =>
          runtime.resume(workflowId, runId, {
            step: body.step,
            resumeData,
            requestedBy,
            requestedByKind,
            ...(body.deadlineMs === undefined
              ? {}
              : { deadlineMs: body.deadlineMs as number }),
            // The runtime validates it.
            ...(body.expectedSuspension === undefined
              ? {}
              : {
                  expectedSuspension:
                    body.expectedSuspension as ResumeRunOptions['expectedSuspension'],
                }),
          });
      }
      return this.#withOperationLock(async () => {
        const runtime = this.#ensureRuntime();
        // Refused here as well as inside resume(), so a fenced deployment
        // answers before it takes the per-run lock. A drain still admits
        // resumes — the suspended runs it is draining are waiting for exactly
        // these — and proof-only admits its one nominated run.
        await runtime.assertExistingRunAllowed(workflowId, runId);
        if (action === 'resume') {
          const blockers = await this.#resumeBlockers(
            runtime,
            workflowId,
            runId,
          );
          if (blockers.some((blocker) => blocksResume(blocker, resumeStep)))
            throw new RunCloseRefusedError('REMOTE_STEP_HELD');
        }
        let summary: RunSummary;
        try {
          summary = await this.#withLeg(
            workflowId,
            runId,
            'resume',
            () => resume(runtime),
            false,
          );
        } catch (error) {
          // The step moved on to another suspension: file that suspension's
          // approval now rather than at the next host read.
          if (error instanceof SuspensionChangedError)
            await this.#reconcileApprovalsBestEffort(workflowId, runId);
          throw error;
        }
        // The leg armed a recovery-cadence wake for its marker. A boundary
        // that converged re-arms from what is left, which drops that wake
        // when nothing is pending; one that did not keeps its retry wake.
        if (
          await this.#reconcileSuspensionDeadlinesBestEffort(
            workflowId,
            runId,
            summary,
          )
        ) {
          try {
            await this.#armNextAlarm();
          } catch (error) {
            console.error('resume boundary re-arm failed', error);
          }
        }
        if (action === 'resume-paused')
          await this.#reconcileApprovalsBestEffort(workflowId, runId, summary);
        // Broadcast the post-resume authoritative summary.
        this.#broadcastRunSummary(summary);
        return json(await this.#withSuspensionTimers(workflowId, summary));
      });
    }
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      action === 'pause' &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const principal = this.#trustedExecutionPrincipal(encodedPrincipal);
      const options = parsePauseRunOptions(await readJson<unknown>(request));
      // The active leg holds the operation lock until it sees the pause.
      const summary = await this.#ensureRuntime().requestPause(
        workflowId,
        runId,
        principal,
        options,
      );
      this.#broadcastRunSummary(summary);
      return json(await this.#withSuspensionTimers(workflowId, summary));
    }
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      (action === 'terminate' || action === 'terminate-replay') &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const principal = this.#trustedExecutionPrincipal(encodedPrincipal);
      const runtime = this.#ensureRuntime();
      const frameKey = this.#inFlightKey(workflowId, runId);
      if (action === 'terminate-replay') {
        const frame = this.#startsInFlight.get(frameKey);
        if (frame?.unwound === false || runtime.isRunActive(workflowId, runId))
          throw new UnknownRunError(workflowId, runId);
      }
      let closeGuard: RunCloseGuard | undefined;
      if (action === 'terminate') {
        const preflightOwner = await this.runOwnership(this.env).owner(
          'run',
          runId,
        );
        closeGuard = await this.#remoteCloseGuard(runtime, workflowId, runId);
        await this.#armRunClose(workflowId, runId, {
          required: closeGuard !== undefined,
        });
        const frame = this.#startsInFlight.get(frameKey);
        const replayPrincipals = [
          principal,
          preflightOwner ?? frame?.owner ?? principal,
        ];
        try {
          await runtime.cancelActiveExecution(
            workflowId,
            runId,
            'cancelled',
            replayPrincipals,
            undefined,
            undefined,
            closeGuard !== undefined,
          );
        } catch (error) {
          if (
            !(error instanceof UnknownRunError) ||
            !frame ||
            frame.unwound ||
            this.#startsInFlight.get(frameKey) !== frame
          )
            throw error;
          frame.pendingTerminal ??= { status: 'cancelled', replayPrincipals };
        }
      }
      return this.#withOperationLock(async () => {
        const owner = await this.runOwnership(this.env).owner('run', runId);
        if (action === 'terminate-replay') {
          // The in-memory fallback has no requestContext for lifecycle
          // projection, and core's statuses include neither cancelled nor
          // timed_out. It cannot authorize a terminal replay during a degraded
          // read.
          const summary = await runtime.status(workflowId, runId);
          if (
            summary?.status !== 'cancelled' &&
            summary?.status !== 'timed_out'
          ) {
            throw new UnknownRunError(workflowId, runId);
          }
        }
        const result = await runtime.terminateAsPrincipal(
          workflowId,
          runId,
          principal,
          owner ?? principal,
          undefined,
          (status, commitIntent) =>
            this.#cascadeChildren(workflowId, runId, status, commitIntent),
          closeGuard,
        );
        if (result.closePending)
          return json(
            await this.#publishPendingClose(workflowId, runId, result.summary),
            202,
          );
        const summary = await this.#finalizeAndPublishTerminal(
          runtime,
          workflowId,
          runId,
          owner ?? principal,
          result,
        );
        return json(summary);
      });
    }
    if (
      request.method === 'POST' &&
      segments.length === 4 &&
      action === 'deadline' &&
      workflowId &&
      runId
    ) {
      this.#assertRunIdentity(workflowId, runId);
      const principal = this.#trustedExecutionPrincipal(encodedPrincipal);
      const body = (await readJson<DeadlineBody>(request)) ?? {};
      const cas: RunLifecycleCas = {
        expectedRevision: body.expectedRevision as number,
        ...(body.expectedDeadlineAt === undefined
          ? {}
          : { expectedDeadlineAt: body.expectedDeadlineAt as number }),
      };
      const runtime = this.#ensureRuntime();
      const preflightOwner = await this.runOwnership(this.env).owner(
        'run',
        runId,
      );
      // The sweep selects rows without checking that their workflow is still
      // registered, and a run this object cannot read must not leave a record.
      await runtime.authoritativeStartState(workflowId, runId, {
        includeLegacy: true,
      });
      const closeGuard = await this.#remoteCloseGuard(
        runtime,
        workflowId,
        runId,
      );
      await this.#armRunClose(workflowId, runId, {
        required: closeGuard !== undefined,
      });
      await runtime.cancelActiveExecution(
        workflowId,
        runId,
        'timed_out',
        [principal, preflightOwner ?? principal],
        cas,
      );
      return this.#withOperationLock(async () => {
        const owner = await this.runOwnership(this.env).owner('run', runId);
        if (!owner) {
          // The in-memory fallback has no lifecycle requestContext and core
          // has no timed_out status, so it cannot authorize this ownerless
          // deadline route. A degraded read fails the maintenance sweep pass,
          // which retries on the next interval.
          const summary = await runtime.status(workflowId, runId);
          if (summary?.status !== 'timed_out') {
            throw new UnknownRunError(workflowId, runId);
          }
        }
        const result = await runtime.timeOutAsPrincipal(
          workflowId,
          runId,
          cas,
          principal,
          owner ?? principal,
          undefined,
          (status, commitIntent) =>
            this.#cascadeChildren(workflowId, runId, status, commitIntent),
          closeGuard,
        );
        if (result.closePending)
          return json(
            await this.#publishPendingClose(workflowId, runId, result.summary),
            202,
          );
        if (!result.casMatched || result.cleanup.cleanupCompleted) {
          // The only terminal path that returns without finalizing, so it is
          // also the only one that would leave a record armed for a run that
          // can never suspend again. It reconciles from `result.summary` — a
          // post-transition read of a run this call has just settled or found
          // already settled or CAS-stale, taken after #loadSnapshot succeeded
          // on the same store — so it is an ordinary re-derivation, not a
          // conclusion drawn from a read that might not have reached storage.
          await this.#settleClosedRunInvocationsBestEffort(workflowId, runId);
          await this.#reconcileSuspensionDeadlinesBestEffort(
            workflowId,
            runId,
            result.summary,
          );
          return json(result.summary);
        }
        const summary = await this.#finalizeAndPublishTerminal(
          runtime,
          workflowId,
          runId,
          owner ?? principal,
          result,
        );
        return json(summary);
      });
    }
    return json({ error: 'not found' }, 404);
  }

  /**
   * Fan the authoritative RunSummary out to every subscribed run-channel
   * socket after start, resume, terminate, or deadline expiry, plus the
   * on-connect snapshot. No-op when the DO exposes no getWebSockets
   * (node/vitest, or any host without the Hibernatable-WebSocket API), so the
   * HTTP surface is unchanged off workerd.
   */
  #broadcastRunSummary(summary: RunSummary): void {
    const sockets = this.state?.getWebSockets?.();
    if (!sockets) return;
    const frame = runFrame(summary);
    for (const ws of sockets) {
      safeSend(ws, frame);
    }
  }

  // Hibernation wake handlers — workerd invokes these BY NAME on the instance
  // when a hibernated run-channel socket receives a frame, closes, or errors,
  // so they must exist for a live socket to survive DO eviction. The run
  // channel is broadcast-only (progress flows server->client via
  // #broadcastRunSummary), so there is no client->server protocol beyond a
  // keepalive and no per-socket state to release — a closed socket simply
  // drops out of getWebSockets(). Only exercised under workerd (the spike).
  webSocketMessage(ws: WebSocketLike, message: string | ArrayBuffer): void {
    // Lightweight keepalive: answer a client 'ping' with 'pong'.
    if (message === 'ping') {
      ws.send('pong');
    }
  }

  webSocketClose(_ws: WebSocketLike, _code: number, _reason: string): void {
    // Nothing to reconcile; the closed socket leaves getWebSockets() on its own.
  }

  webSocketError(_ws: WebSocketLike, _error: unknown): void {
    // Nothing to reconcile on a broadcast-only channel.
  }
}

/**
 * The one decision behind every converged-state arm: the earlier of the two
 * duties' due times, floored SUSPENSION_DEADLINE_ARM_FLOOR_MS out so an
 * already-due entry cannot re-arm at its own past time (which Cloudflare
 * fires immediately). `undefined` means no duty is pending and the caller
 * deletes the alarm. Pure so it can be pinned in isolation; exported from
 * this module only, never from the package barrel. Callers must sample `now`
 * AFTER their last await — under workerd's I/O-frozen clock an earlier sample
 * would shrink the floor by that await's latency and weaken the anti-spin
 * guarantee.
 */
export function nextDutyAlarmAt(
  suspensionDueAt: number | undefined,
  recoveryDueAt: number | undefined,
  now: number,
): number | undefined {
  const due =
    suspensionDueAt === undefined
      ? recoveryDueAt
      : recoveryDueAt === undefined
        ? suspensionDueAt
        : Math.min(suspensionDueAt, recoveryDueAt);
  if (due === undefined) return undefined;
  return Math.max(due, now + SUSPENSION_DEADLINE_ARM_FLOOR_MS);
}

function suspendedOnRemoteStep(summary: RunSummary | undefined): boolean {
  const payloads = summary?.suspendPayload;
  if (payloads === null || typeof payloads !== 'object') return false;
  return Object.values(payloads).some(
    (payload: { remoteStep?: { marker?: unknown } | null } | null) =>
      payload?.remoteStep?.marker === WORKFLOW_REMOTE_STEP_MARKER,
  );
}

/**
 * Whether any step of a stored run has suspended on a workflow remote step. A
 * permit is consumed only against such a stored suspension. A resumed parallel
 * leg leaves the run running with its siblings' suspensions in `context`, which
 * the run summary omits.
 */
function mayHoldRemoteStep({
  context,
}: {
  readonly context?: unknown;
}): boolean {
  return (
    JSON.stringify(context)?.includes(WORKFLOW_REMOTE_STEP_MARKER) ?? false
  );
}

/** Without held close, only an external hold stops a step resuming. */
async function resumeBlockers(
  reader: WorkflowRemoteReader | undefined,
  workflowId: string,
  runId: string,
): Promise<RemoteStepCloseBlocker[]> {
  const blockers = (await reader?.readCloseBlockers?.(workflowId, runId)) ?? [];
  return reader?.hostHeldClose === true
    ? blockers
    : blockers.filter((blocker) => blocker.externallyHeld);
}

/** The due entries of `stored` whose step one of `blockers` names. */
function blockedDeadlines(
  stored: SuspensionDeadlineRecord,
  blockers: readonly RemoteStepCloseBlocker[],
  now: number,
): SuspensionDeadlineEntry[] {
  const steps = new Set(blockers.map(({ stepPath }) => stepPath.join('.')));
  return stored.entries.filter(
    (entry) => steps.has(entry.step) && isSuspensionDeadlineDue(entry, now),
  );
}

/**
 * `stored` without the entries nothing may act on. A listed step that is not
 * due has suspended again since it was listed, so its deadline still arms.
 */
function unblockedDeadlines(
  stored: SuspensionDeadlineRecord | undefined,
  blockedSteps: RunClose['blockedSteps'],
  now: number,
): SuspensionDeadlineRecord | undefined {
  if (!stored || blockedSteps === undefined) return stored;
  if (blockedSteps === '*') return undefined;
  return {
    ...stored,
    entries: stored.entries.filter(
      (entry) =>
        !blockedSteps.includes(entry.step) ||
        !isSuspensionDeadlineDue(entry, now),
    ),
  };
}

function stepNotices(
  { workflowId, runId }: SuspensionDeadlineRecord,
  entries: readonly SuspensionDeadlineEntry[],
  blockers: readonly RemoteStepCloseBlocker[],
  lifecycle: RunLifecycleState | undefined,
  now: number,
): RemoteClosePendingNotice[] {
  return entries.flatMap(({ step, deadlineAt }) =>
    blockers
      .filter(({ stepPath }) => stepPath.join('.') === step)
      .map((blocker) => ({
        workflowId,
        runId,
        revision: lifecycle?.revision ?? 0,
        status: 'timed_out' as const,
        requestedAt: deadlineAt,
        ...(lifecycle?.deadlineAt === undefined
          ? {}
          : { runDeadlineAt: lifecycle.deadlineAt }),
        stepDeadlineAt: deadlineAt,
        invocations: [
          {
            invocationId: blocker.invocationId,
            permitGeneration: blocker.permitGeneration,
            dispatchEpoch: blocker.dispatchEpoch,
            deadlineAt: blocker.deadlineAt,
            expired: blocker.deadlineAt <= now,
          },
        ],
      })),
  );
}

/** Whether a resume of `step`, or of the run's only suspended step, reaches a blocked one. */
function blocksResume(
  { stepPath }: RemoteStepCloseBlocker,
  step: ResumeBody['step'],
): boolean {
  if (step === undefined) return true;
  const path = stepPath.join('.');
  const named = Array.isArray(step) ? step.join('.') : step;
  return path === named || path.startsWith(`${named}.`);
}

function hasExactKeys(
  value: unknown,
  keys: readonly string[],
): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    Object.keys(value).length === keys.length &&
    keys.every((key) => Object.hasOwn(value, key))
  );
}

/** The settlement a request carries, or undefined when its body is malformed. */
function parseCloseSettlement(
  text: string,
): { invocationId: string; settlement: RemoteCloseSettlement } | undefined {
  let body: unknown;
  try {
    body = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (
    !hasExactKeys(body, ['invocationId', 'digest', 'invocations']) ||
    !isSettlementDigest(body.digest) ||
    !Array.isArray(body.invocations)
  )
    return undefined;
  const { invocationId: selected, digest } = body;
  const invocations: RemoteCloseSettlement['invocations'][number][] = [];
  const ids = new Set<string>();
  for (const entry of body.invocations as unknown[]) {
    if (!hasExactKeys(entry, ['invocationId', 'permitGeneration', 'outcome']))
      return undefined;
    const { invocationId, permitGeneration, outcome } = entry;
    if (
      !isPathSafeId(invocationId) ||
      ids.has(invocationId) ||
      !Number.isSafeInteger(permitGeneration) ||
      (permitGeneration as number) < 1 ||
      (outcome !== 'expire-no-effect' &&
        outcome !== 'expire-settled-effect' &&
        outcome !== 'cancel')
    )
      return undefined;
    ids.add(invocationId);
    invocations.push({
      invocationId,
      permitGeneration: permitGeneration as number,
      outcome,
    });
  }
  return isPathSafeId(selected) && ids.has(selected)
    ? { invocationId: selected, settlement: { digest, invocations } }
    : undefined;
}

// One entry per suspended step is the stored record's key, so settling an entry
// is "drop this step". Matching on the step id rather than on object identity
// lets a caller settle an entry it read back separately from the record.
function entriesWithoutStep(
  entries: readonly SuspensionDeadlineEntry[],
  step: string,
): SuspensionDeadlineEntry[] {
  return entries.filter((entry) => entry.step !== step);
}

function hasChildAwait(summary: RunSummary): boolean {
  return Object.values(suspensionKindsOf(summary, []) ?? {}).includes(
    'children',
  );
}

function matchesChildLineage(
  entry: ChildRunLedgerEntry,
  lineage: RunLineage | undefined,
): boolean {
  return (
    lineage?.parentWorkflowId === entry.parentWorkflowId &&
    lineage.parentRunId === entry.parentRunId &&
    lineage.rootRunId === entry.rootRunId &&
    lineage.depth === entry.depth &&
    lineage.childKey === entry.childKey
  );
}

function childRunRetryAt(
  now: number,
  attempts: number,
  expiresAt: number,
): number {
  return Math.min(
    expiresAt,
    now + SUSPENSION_DEADLINE_RETRY_MS * 2 ** Math.min(attempts - 1, 3),
  );
}

function logChildRunRetryAbandoned(workflowId: string, runId: string): void {
  console.error(
    JSON.stringify({ type: 'child-run-retry-abandoned', workflowId, runId }),
  );
}

async function waitForChildCall<T>(
  call: Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  return signal ? waitForSignal(call, signal) : call;
}

/** The run-channel wire frame containing the authoritative RunSummary. */
function runFrame(summary: RunSummary): string {
  return JSON.stringify({ type: 'run', summary });
}

async function readJson<T>(request: Request): Promise<T | null> {
  try {
    return (await request.json()) as T;
  } catch {
    return null;
  }
}

function json(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}
