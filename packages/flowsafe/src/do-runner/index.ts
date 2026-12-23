// SPDX-License-Identifier: Apache-2.0
// Cloudflare Durable Objects workflow runner — the Cloudflare-native
// counterpart of @mastra/inngest / @mastra/temporal. init() returns DO-bound
// createWorkflow/createStep (import-swap); DurableObjectRunner hosts
// execution; D1 holds run snapshots so suspend/resume survives restarts.

export type {
  D1DatabaseBinding,
  DurableKeyValueStorage,
  DurableObjectRunnerState,
  HubDurableObjectState,
  WebSocketLike,
} from './cf-types.js';
export {
  type ChildRunOutcome,
  type ChildRunRefusalCode,
  ChildRunRefusedError,
  type ChildRunStartDispatch,
  type ChildRunStartRequest,
  type ChildRunStartResult,
  type ChildRuns,
  type ChildRunTerminalStatus,
  type ChildRunTopology,
  type ChildrenResumeData,
  childRuns,
} from './child-runs.js';
export {
  APPROVAL_ANSWERS_RESUME_KEY,
  CHILDREN_RESUME_KEY,
  SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY,
  SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY,
} from './constants.js';
export type {
  D1StorageOptions,
  PurgeExpiredBackgroundTasksOptions,
  PurgeExpiredBackgroundTasksResult,
  PurgeExpiredNotificationsOptions,
  PurgeExpiredRunsOptions,
  PurgeExpiredScheduleTriggersOptions,
  PurgeExpiredThreadStateOptions,
  PurgeExpiredThreadsOptions,
  PurgeExpiredThreadsResult,
  RunArtifactPurger,
  RunDeadlineCandidate,
  RunDeadlineCursor,
  RunRetentionCursor,
  RunRetentionScanPosition,
  SnapshotDatabase,
  SnapshotStatement,
  SweepExpiredRunDeadlinesOptions,
  UnreadableRunDeadlineCursor,
} from './d1-storage.js';
export {
  BACKGROUND_TASK_TTL_PURGE_TABLES,
  countUnreadableExpiredRunDeadlines,
  createD1Storage,
  d1Changes,
  NOTIFICATION_TTL_PURGE_TABLES,
  purgeAbandonedStartReservations,
  purgeExpiredBackgroundTasks,
  purgeExpiredNotifications,
  purgeExpiredScheduleTriggers,
  purgeExpiredThreadState,
  purgeExpiredThreads,
  purgeExpiredWorkflowRuns,
  RUN_TTL_FLOWSAFE_PURGE_TABLES,
  RUN_TTL_PURGE_TABLES,
  SCHEDULE_TRIGGER_TTL_PURGE_TABLES,
  sweepExpiredRunDeadlines,
  THREAD_STATE_TTL_PURGE_TABLES,
  THREAD_TTL_PURGE_TABLES,
} from './d1-storage.js';
// Deployment identity (docs/security-threat-model.md, "The provisioning
// boundary"): the env-tag + D1-sentinel guard every entry surface asserts.
export type {
  DeploymentIdentityDatabase,
  DeploymentIdentityEnv,
  DeploymentIdentityStatement,
  InitialExecutionFenceState,
} from './deployment-identity.js';
export {
  assertDeploymentIdentity,
  assertDeploymentIdentitySecret,
  DEPLOYMENT_IDENTITY_HEADER,
  DEPLOYMENT_TAG_PATTERN,
  DeploymentIdentityError,
  deploymentIdentityHeaders,
  ensureDeploymentIdentity,
  ensureDeploymentIdentityBindings,
  readDeploymentIdentity,
  seedDeploymentIdentity,
  stampDeploymentIdentityRequest,
  verifyDurableObjectDeploymentIdentity,
  verifyDurableObjectDeploymentRequest,
} from './deployment-identity.js';
// The DO error taxonomy and its extension point: a host DO's own route states a
// status by extending DoStatusError (see do-error-response.ts).
export type { DoRefusalReason } from './do-error-response.js';
export { DoStatusError, doErrorResponse } from './do-error-response.js';
export {
  type BeforeStartChild,
  type ChildRunStartParent,
  type DurableObjectRunLifecycleHooks,
  DurableObjectRunner,
  type DurableObjectRunOwner,
  type DurableObjectRunOwnershipStore,
  type WorkflowVersion,
} from './durable-object.js';
export {
  assertMutationEpoch,
  type D1RunExecutionIdentity,
  type D1StartExecutionIdentity,
  InvalidExecutionIdentityError,
  InvalidMutationEpochError,
  isMutationEpochMismatchError,
  isRunStartPendingError,
  MUTATION_EPOCH_HEADER,
  type MutationEpochContext,
  MutationEpochMismatchError,
  mutationEpochFromHeader,
  normalizeD1RunExecutionIdentity,
  normalizeMutationEpoch,
  normalizeRunExecutionIdentity,
  normalizeStartExecutionIdentity,
  normalizeStartIdentity,
  type ProofEntryExpectation,
  type RunAdmissionConflictClassification,
  RunAdmissionConflictError,
  type RunExecutionIdentity,
  RunStartPendingError,
  type StartExecutionIdentity,
  type StartIdentity,
  stampMutationEpoch,
} from './execution-admission.js';
export {
  assertNoReservedExecutionContext,
  findReservedExecutionContextKey,
  isPausedLegFinish,
  isReservedExecutionContextKey,
  RESERVED_EXECUTION_CONTEXT_KEYS,
  ReservedExecutionContextError,
  stripReservedExecutionContext,
} from './execution-context.js';
// The deployment execution fence (docs/do-runner-design.md): the operational
// control that stops a deployment minting work while its state is migrated,
// plus the four admission predicates the semantics matrix is written as.
//
// The RAW constants behind it — EXECUTION_FENCE_TABLE, EXECUTION_FENCE_STATES,
// EXECUTION_FENCE_ROW_ID, EXECUTION_FENCE_DDL — are deliberately absent: they
// are the provisioning protocol's, shipped on
// `@proofoftech/flowsafe/deployment-identity-protocol` where the provisioning
// CLI and a provisioning control plane can reach them too. Publishing them twice would let a
// consumer pin the table name from one subpath and the DDL from the other and
// never learn they had drifted.
export type {
  ExecutionFenceDatabase,
  ExecutionFenceReading,
  ExecutionFenceRefusal,
  ExecutionFenceState,
  ExecutionFenceStatement,
  ExecutionFenceStoreOptions,
  ExecutionFenceTransition,
  ExecutionFenceVersionedReading,
  ExecutionFenceWiring,
  // One arm of ExecutionFenceRefusal, published because that union is: a
  // consumer that catches a fence refusal on the far side of a Durable Object
  // boundary is handed THIS shape, and a union arm it cannot name is a surface
  // it cannot write a handler's type against.
  WireExecutionFenceRefusal,
} from './execution-fence.js';
export {
  admitsDrainableExecution,
  admitsExistingRun,
  admitsRunStart,
  admitsWorkAuthoring,
  assertExecutionFenceState,
  ExecutionFencedError,
  ExecutionFenceStore,
  ExecutionFenceUnreadableError,
  executionFencedResponse,
  // The one memo every host composes its fence through — see executionFenceFor.
  executionFenceFor,
  executionFenceReadingPayload,
  FenceTransitionConflictError,
  InvalidExecutionFenceRequestError,
  isExecutionFenceRefusal,
  // OPEN_EXECUTION_FENCE is deliberately NOT exported: `readExecutionFence`
  // is the only supported way to resolve an absent fence, so no consumer can
  // hand-roll a ternary that gets the open case subtly wrong.
  // EXECUTION_FENCE_SUSPEND_KEY is deliberately NOT exported here; it is
  // published only from `./background-tasks`, whose host stamps and reads it.
  readExecutionFence,
} from './execution-fence.js';
export { EXECUTION_PRINCIPAL_HEADER } from './execution-principal-header.js';
export {
  FENCED_WORKFLOW_STORAGE,
  type FencedWorkflowAdmissionCapability,
  type InitialAdmissionDatabase,
  type InitialAdmissionWitness,
  type InitialRunAdmission,
  type InitialTerminalizationRequest,
  type InitialTerminalizationResult,
} from './fenced-workflow-capability.js';
export { FencedWorkflowsStorageD1 } from './fenced-workflows-d1.js';
export type { HubStreamEvent, PresenceMember } from './hub-do.js';
export { HUB_INSTANCE_NAME, HubDurableObject } from './hub-do.js';
export type {
  DORunnerEnv,
  InitOptions,
  InitResult,
  InitSource,
  StorageInitOptions,
} from './init.js';
export { init } from './init.js';
export { isDefinitiveInitialAdmissionRefusal } from './initial-admission-refusal.js';
// The drain inventory: the read-only surface an operator proves a deployment
// empty with, and the table census that keeps that proof complete as new
// tables arrive.
export type {
  DeploymentInventoryOptions,
  DrainProofContract,
  FlowsafeTableEntry,
  InventoryCategory,
  InventoryCategoryClass,
  InventoryCategoryDescriptor,
  InventoryDatabase,
  InventoryEntry,
  InventoryIndex,
  InventoryPage,
  InventoryReadOptions,
  InventoryStatement,
  InventoryTableAccounting,
  UnenumerableState,
} from './inventory.js';
export {
  DeploymentInventory,
  FLOWSAFE_TABLES,
  INVENTORY_CATEGORIES,
  INVENTORY_CATEGORY_DESCRIPTORS,
  INVENTORY_DEFAULT_LIMIT,
  INVENTORY_DRAIN_PROOF,
  INVENTORY_INDEX,
  INVENTORY_MAX_LIMIT,
  INVENTORY_UNENUMERABLE,
  InvalidInventoryRequestError,
  isInventoryCategory,
} from './inventory.js';
export {
  classifyLegacyDrainRow,
  LEGACY_DRAIN_CLASSIFIER_SOURCE_VERSIONS,
  LEGACY_DRAIN_EXPIRY_MARGIN_MS,
} from './legacy-drain-classifier.js';
// Agent-memory id chokepoint: mint server-owned thread ids and validate trusted
// host business keys used as resource ids (clients never supply either).
export { mintThreadId, resourceIdFromKey } from './memory-id.js';
export { isPathSafeId, PATH_SAFE_ID_PATTERN } from './path-safe-id.js';
export type { HostPubSub } from './pubsub.js';
export { createHostPubSub } from './pubsub.js';
export {
  type AuthorizeAnswer,
  type EarlyQuestionAnswer,
  isQuestionAnswerResumeData,
  QUESTION_ANSWER_RESUME_KEY,
  type QuestionAnswerResumeData,
  type QuestionRecord,
  questionSuspendPayload,
} from './questions.js';
export {
  REMOTE_STEP_CLOSE_NOTICE_TABLE,
  REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS,
  type RemoteStepClosedInvocation,
  type RemoteStepCloseNotice,
  type RemoteStepCloseNotifier,
  type WorkflowRemoteStepHost,
} from './remote-step-close-notice.js';
export {
  type HeldCloseInvocation,
  MAX_REMOTE_STEP_DISPATCH_EPOCHS,
  REMOTE_STEP_CONTROL_REFUSALS,
  REMOTE_STEP_CUSTODY_TRIGGER,
  REMOTE_STEP_EPOCH_TABLE,
  REMOTE_STEP_HELD_WORKFLOW_TABLE,
  REMOTE_STEP_HOLD_TABLE,
  type RemoteClosePendingNotice,
  type RemoteClosePendingNotifier,
  type RemoteCloseSettlement,
  type RemoteCloseSettlementResult,
  type RemoteStepCloseBlocker,
  type RemoteStepCloseReader,
  type RemoteStepControlRefusalCode,
  type RemoteStepDispatchEpoch,
  type RemoteStepHold,
  type RemoteStepHoldOutcome,
  type RemoteStepSettlingOutcome,
  type RunClosePending,
} from './remote-step-control.js';
export { createRemoteStepExpirySweep } from './remote-step-expiry.js';
export {
  type RemoteStepAddress,
  type RemoteStepAwaitingHostListener,
  type RemoteStepExpirySettlement,
  type RemoteStepExpirySweepResult,
  type RemoteStepInvocation,
  RemoteStepJournal,
  type RemoteStepNotificationOperation,
  type RemoteStepPermit,
  WORKFLOW_REMOTE_STEP_RESULT_KEY,
  type WorkflowRemoteStepAddress,
  type WorkflowRemoteStepContinuationReader,
  type WorkflowRemoteStepResumeData,
  type WorkflowRemoteStepResumeResult,
} from './remote-step-journal.js';
export type {
  RunCloseHold,
  RunEconomicOperation,
  RunLifecyclePrincipal,
  RunLifecycleState,
  RunScheduleDispatch,
  RunTerminalCleanup,
  RunTerminalErrorEnvelope,
  RunTerminalStatus,
} from './run-lifecycle.js';
export { RunCloseRefusedError } from './run-lifecycle.js';
export { RUN_LINEAGE_CONTEXT_KEY } from './run-lineage.js';
export { RUN_REQUESTER_HEADER, type RunRequester } from './run-requester.js';
export type {
  AuthoritativeStartState,
  ChildRunLimits,
  ChildRunParent,
  PauseRunOptions,
  RecoveredStart,
  RequestContextProvider,
  ResumeRunOptions,
  RunCloseGuard,
  RunLeg,
  RunLifecycleBlockedReason,
  RunLifecycleCas,
  RunLifecycleTransitionResult,
  RunnerRuntimeOptions,
  RunStatus,
  RunSummary,
  StartRunOptions,
} from './runtime.js';
export {
  InvalidRunRequestError,
  PauseConflictError,
  PauseGenerationStaleError,
  PauseHoldsScheduleError,
  PauseInProgressError,
  PauseUnsupportedError,
  RunAlreadyExistsError,
  RunLifecycleBlockedError,
  RunNotPausedError,
  RunNotSuspendedError,
  RunnerRuntime,
  RunSettledConflictError,
  RunStateNotStorableError,
  RunStateUnreadableError,
  RunTerminalConflictError,
  SuspensionChangedError,
  UnknownRunError,
  UnknownWorkflowError,
} from './runtime.js';
export type {
  ResolvedScheduleStart,
  ScheduleSourceAgentTarget,
  ScheduleSourceOwner,
  ScheduleSourceOwnershipStore,
  ScheduleSourceStore,
  ScheduleSourceTarget,
  ScheduleSourceWorkflowTarget,
  ScheduleStartTarget,
} from './schedule-source.js';
export { resolveScheduleStartOwner } from './schedule-source.js';
// Owner-bound idempotent start (docs/do-runner-design.md): the reservation that
// makes a retried start converge onto the run it already made instead of paying
// for a second one. Its eight structured reasons are five decision refusals —
// IDEMPOTENT_START_OWNER_MISMATCH (403), IDEMPOTENT_START_TARGET_MISMATCH
// (409), IDEMPOTENT_START_PENDING (503), IDEMPOTENT_START_UNRESOLVABLE (409),
// and IDEMPOTENT_START_ALREADY_SETTLED (409) — plus
// IDEMPOTENT_START_UNSUPPORTED (503), INVALID_START_IDEMPOTENCY_REQUEST (400),
// and IDEMPOTENT_START_UNREADABLE (503).
//
// START_IDEMPOTENCY_DDL and the two index statements are exported for the drain
// inventory and for a host that owns its own migrations; the table NAME rides
// with them because — unlike the fence's — this table is created by the store
// itself, so there is only ever one definition of it to import.
export type {
  BoundReservationSettlementCursor,
  IdempotentStartDecision,
  IdempotentStartSurface,
  PersistedStartResult,
  StartIdempotencyDatabase,
  StartIdempotencyStatement,
  StartIdempotencyStoreOptions,
  StartIdempotencyWiring,
  StartReservation,
  StartReservationBinding,
  StartReservationOutcome,
  StartReservationOwner,
  StartReservationReading,
  StartReservationRefusal,
  StartReservationRequest,
  StartReservationState,
  StartTargetKind,
} from './start-idempotency.js';
export {
  BOUND_RESERVATION_SETTLEMENT_AGE_MS,
  beginIdempotentStart,
  IdempotentStartAbortedError,
  IdempotentStartAlreadySettledError,
  IdempotentStartPendingError,
  IdempotentStartUnresolvableError,
  InvalidStartIdempotencyRequestError,
  isAbandonedReservation,
  isStartReservationRefusal,
  requireStartIdempotency,
  START_IDEMPOTENCY_DDL,
  START_IDEMPOTENCY_RUN_INDEX_DDL,
  START_IDEMPOTENCY_STATE_INDEX_DDL,
  START_IDEMPOTENCY_TABLE,
  START_RESERVATION_STATES,
  START_TARGET_KINDS,
  StartIdempotencyStore,
  StartIdempotencyUnsupportedError,
  StartReservationOwnerMismatchError,
  StartReservationTargetMismatchError,
  StartReservationUnreadableError,
  // The one memo every host composes its reservation store through — same
  // reasoning as executionFenceFor: two stores over two bindings are two tables
  // answering the same key.
  startIdempotencyFor,
  UNBOUND_RESERVATION_EXPIRY_MS,
} from './start-idempotency.js';
export type {
  RejectedSuspensionDeadline,
  SuspensionDeadlineEntry,
  SuspensionTimeoutEnvelope,
  SuspensionTimeoutResumeData,
} from './suspension-deadline.js';
export {
  isArmableSuspensionDeadlineMs,
  isSuspensionTimeoutResumeData,
  MAX_SUSPENSION_DEADLINE_MS,
  MAX_SUSPENSION_DEADLINES_PER_RUN,
  MIN_SUSPENSION_DEADLINE_MS,
  SUSPENSION_DEADLINE_PAYLOAD_KEY,
  SUSPENSION_DEADLINE_PRINCIPAL_ID,
  SUSPENSION_TIMEOUT_RESUME_KEY,
  SUSPENSION_TIMER_PAYLOAD_KEY,
  suspensionDeadlinesOf,
} from './suspension-deadline.js';
export type { ThreadScope } from './thread-do.js';
export { ThreadDurableObject, ThreadIdentityError } from './thread-do.js';
export type {
  D1RunAddress,
  RawWorkflowSnapshot,
} from './workflow-snapshot-row.js';
