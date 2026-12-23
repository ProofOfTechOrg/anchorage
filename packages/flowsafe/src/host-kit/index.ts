// SPDX-License-Identifier: Apache-2.0
// host-kit — workflow-agnostic host glue shared by the showcase Worker, the
// reference deploy template, and the dev backend. It is intentionally NOT a
// generic host: the two resume topologies (DO-stub fetch vs in-process) stay in
// their hosts, injected as thunks. What lives here is everything a host must
// not re-derive — the auth seam, the run routes and their RBAC gate order, and
// the security-critical approval bridge (the (suspendedAt, resumeCount) capture
// and the separation-of-duties re-queue).
//
// This barrel is deliberately breakwater-free, so `@proofoftech/flowsafe/host-kit`
// typechecks for a consumer that mounts routes without authoring workflow
// modules. The module-authoring contract (WorkflowModule, WorkflowModuleContext)
// carries a breakwater AuditLogger, so it ships under its own subpath —
// `@proofoftech/flowsafe/host-kit/module` — which only authors (who already
// depend on breakwater for their connectors) need to reach for. See module.ts.

export type {
  HumanNotificationApproval,
  HumanNotificationDeliver,
  HumanNotificationIntent,
} from '../approval-api/human-notifications.js';
export {
  assertMutationEpoch,
  type D1RunExecutionIdentity,
  type D1StartExecutionIdentity,
  ExecutionFenceUnreadableError,
  InvalidExecutionIdentityError,
  InvalidMutationEpochError,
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
} from '../do-runner/execution-admission.js';
export {
  type ExecutionFenceReading,
  type ExecutionFenceTransition,
  type ExecutionFenceVersionedReading,
  executionFenceReadingPayload,
} from '../do-runner/execution-fence.js';
export {
  FENCED_WORKFLOW_STORAGE,
  type FencedWorkflowAdmissionCapability,
  type InitialAdmissionDatabase,
  type InitialAdmissionWitness,
  type InitialRunAdmission,
  type InitialTerminalizationRequest,
  type InitialTerminalizationResult,
} from '../do-runner/fenced-workflow-capability.js';
export { isDefinitiveInitialAdmissionRefusal } from '../do-runner/initial-admission-refusal.js';
export {
  type AuthorizeAnswer,
  type EarlyQuestionAnswer,
  isQuestionAnswerResumeData,
  QUESTION_ANSWER_RESUME_KEY,
  type QuestionAnswerResumeData,
  type QuestionRecord,
  questionSuspendPayload,
} from '../do-runner/questions.js';
export type {
  RemoteStepClosedInvocation,
  RemoteStepCloseNotice,
  RemoteStepCloseNotifier,
  WorkflowRemoteStepHost,
} from '../do-runner/remote-step-close-notice.js';
export type {
  RemoteClosePendingNotice,
  RemoteClosePendingNotifier,
  RemoteCloseSettlement,
  RemoteCloseSettlementResult,
  RunClosePending,
} from '../do-runner/remote-step-control.js';
export { createRemoteStepExpirySweep } from '../do-runner/remote-step-expiry.js';
export type { RunTerminalCleanup } from '../do-runner/run-lifecycle.js';
export {
  RUN_REQUESTER_HEADER,
  type RunRequester,
} from '../do-runner/run-requester.js';
export type {
  D1RunAddress,
  RawWorkflowSnapshot,
} from '../do-runner/workflow-snapshot-row.js';
export {
  type BoundedBodyResult,
  readBoundedBody,
} from '../http-body.js';
export {
  abandonApprovalsForRun,
  queueApprovalForSuspension,
  type ReconcileApprovalsOptions,
  type ResumeRunFn,
  reconcileApprovalsForSummary,
  reconcileApprovalsOnStatus,
  resumeRunWithRequeue,
} from './approval-bridge.js';
export { bearerActorAuthenticator, parseActorTokens } from './bearer-auth.js';
export {
  type DoResponseLike,
  doSummary,
  type StartPrincipalReceipt,
} from './do-response.js';
export {
  createDoRunTopology,
  type DoRunLifecycleTopology,
  type DoRunRemoteStepTopology,
  type DoRunStartInput,
  type DoRunTopology,
  type RunnerNamespaceLike,
  type RunnerStubLike,
} from './do-run-topology.js';
export { boolVar, type NumberVarOptions, numberVar } from './env-vars.js';
export type {
  AgentRouter,
  BackgroundTasksCleanupConfig,
  FlowsafeRunnerLifecycleConfig,
  FlowsafeRunnerLifecycleOptions,
  FlowsafeWorker,
  FlowsafeWorkerConfig,
  FlowsafeWorkerContext,
  FlowsafeWorkerEnv,
  MaintenanceDurableObjectConstructor,
  MaintenanceDurableObjectState,
  MaintenanceDuty,
  MaintenanceDutyContext,
  MaintenanceHealth,
  MaintenanceNamespaceLike,
  MaintenancePurgeDutyContext,
  MaintenanceStorage,
  MaintenanceStorageTransaction,
  MaintenanceStubLike,
} from './flowsafe-worker.js';
export {
  createFlowsafeMaintenanceDurableObject,
  createFlowsafeRunnerLifecycle,
  createFlowsafeWorker,
  ensureRemoteStepNotificationRecoveryDuty,
  MAINTENANCE_INSTANCE_NAME,
} from './flowsafe-worker.js';
// hostAuditSink stays module-internal for the same reason as
// requestedConnectors below: it is the primitive beneath
// buildHostApprovalService / runSlaSweepMaintenance, and no host consumes it
// directly.
export {
  type ApprovalRetentionPurgeOptions,
  approvalStoreFactoryFor,
  buildHostApprovalService,
  type HostApprovalServiceOptions,
  type MaintenanceOutcome,
  maintenancePrincipal,
  reconcileApprovalsOnStatusDetached,
  runApprovalRetentionPurge,
  runSlaSweepMaintenance,
  type SlaSweepMaintenanceOptions,
} from './host-approval-service.js';
export {
  createHubTopology,
  type HubNamespaceLike,
  type HubStubLike,
  type HubTopology,
} from './hub-topology.js';
export type {
  MaintenanceCapabilityClaims,
  MaintenanceCapabilityJwk,
  MaintenanceCapabilityOperation,
  MintAsymmetricMaintenanceCapabilityOptions,
  MintMaintenanceCapabilityOptions,
  VerifyAsymmetricMaintenanceCapabilityOptions,
  VerifyMaintenanceCapabilityOptions,
  VerifyMaintenanceReceiptOptions,
} from './maintenance-capability.js';
export {
  MAINTENANCE_RECEIPT_HEADER,
  mintAsymmetricMaintenanceCapability,
  mintMaintenanceCapability,
  mintMaintenanceReceipt,
  verifyAsymmetricMaintenanceCapability,
  verifyMaintenanceCapability,
  verifyMaintenanceReceipt,
} from './maintenance-capability.js';
// The agent-memory host boundary every memory-touching route calls.
export {
  assertNoClientMemoryIds,
  requireMemoryId,
  TCB_ONLY_MEMORY_FIELDS,
  type TcbOnlyMemoryField,
} from './memory-boundary.js';
export type { WorkflowIdSource } from './registration.js';
export { assertWorkflowsRegistered } from './registration.js';
export { requireResourceAccess } from './resource-access.js';
export { RunRouteError, runRouteReason } from './run-route-error.js';
export type {
  RunRequesterResolver,
  RunResumeAction,
  RunRouter,
  RunRouterOptions,
  // The type of RunRouterOptions.startIdempotency, published because that
  // option is required: a host has to be able to name the shape it is being
  // asked to supply.
  RunRouterStartIdempotency,
  RunStartInput,
} from './run-router.js';
export { createRunRouter } from './run-router.js';
export type {
  StateEgressBinding,
  StateEgressCommonContext,
  StateEgressCommonEnv,
  StateEgressContext,
  StateEgressEnv,
} from './state-egress.js';
export {
  createStateEgressFetch,
  STATE_EGRESS_ACTIVATION_KIND_HEADER,
  STATE_EGRESS_ACTIVATION_VERSION_HEADER,
  STATE_EGRESS_CREDENTIAL_HEADER,
  STATE_EGRESS_DISPATCH_KEY_HEADER,
  STATE_EGRESS_ENVIRONMENT_HEADER,
  STATE_EGRESS_HEADERS,
  STATE_EGRESS_POLICY_ID_HEADER,
  STATE_EGRESS_PRIVATE_HEADERS,
  STATE_EGRESS_RESERVED_HEADERS,
  STATE_EGRESS_RESOURCE_GROUP_HEADER,
  STATE_EGRESS_ROUTE_HOSTNAME_HEADER,
  STATE_EGRESS_SCRIPT_HEADER,
  STATE_EGRESS_TENANT_HEADER,
  stateEgressCredentialMatches,
  validateStateEgressEnv,
} from './state-egress.js';
export type { StreamRouter, StreamRouterOptions } from './stream-router.js';
export { createStreamRouter } from './stream-router.js';
export type {
  MintStreamTicketOptions,
  StreamChannel,
  StreamTicketClaims,
  VerifyStreamTicketOptions,
} from './stream-ticket.js';
export { mintStreamTicket, verifyStreamTicket } from './stream-ticket.js';
// The sanctioned way to reach a thread DO: it mints the principal header the
// ThreadDurableObject verifies, so a route never forwards a client's own.
export {
  type BoundThreadTarget,
  type BoundThreadTargetValidator,
  createThreadTopology,
  type ThreadNamespaceLike,
  type ThreadPrincipalContext,
  type ThreadRequestInit,
  type ThreadStubLike,
  type ThreadTopology,
} from './thread-topology.js';
export type {
  HmacVerifierOptions,
  MintHmacTokenOptions,
  TokenVerifier,
} from './verifier.js';
export {
  base64UrlEncode,
  hmacSign,
  hmacVerifier,
  mintHmacToken,
  staticTokenVerifier,
  toApprovalActor,
} from './verifier.js';
export type { WorkflowMeta } from './workflow-meta.js';
