// SPDX-License-Identifier: Apache-2.0

import { agentGateGrantRequest } from '../agent-runner/approval-shapes.js';
import {
  type ActorContext,
  type AnswerSchema,
  type ApprovalActor,
  type ApprovalAuditSink,
  type ApprovalDecision,
  type ApprovalRecord,
  type ApprovalResumeTarget,
  type ApprovalService,
  approvalCursor,
  InvalidAnswerSchemaError,
  MAX_APPROVAL_LIST_LIMIT,
  OPEN_STATUSES,
  principalActor,
  principalAuditFields,
  stepKeyOf,
  type TrustedAutomationPrincipal,
  trustAutomationPrincipal,
  validateAnswerSchema,
} from '../approval-api/index.js';
import { SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY } from '../do-runner/constants.js';
import type {
  DurableObjectRunLifecycleHooks,
  RunSummary,
} from '../do-runner/index.js';
import { isTerminalRunStatus } from '../do-runner/run-terminal-state.js';
import { isSuspensionKind } from '../do-runner/suspension-kinds.js';

function errorMessage(error: unknown): string {
  try {
    return String(error instanceof Error ? error.message : error);
  } catch {
    return 'unreadable error';
  }
}

/**
 * Resumes a run after a decision and returns the post-resume RunSummary so the
 * re-queue wrapper can inspect status. An implementation sends
 * `expectedSuspensionFor(record)` with the resume, so a decision for an earlier
 * suspension of the step is refused; without it the resume is unchecked.
 */
export type ResumeRunFn = (
  record: ApprovalRecord,
  decision: ApprovalDecision,
) => Promise<RunSummary>;

/**
 * The connector ids a suspended step's decision should mint. A workflow STEP
 * gate declares them explicitly in a `connectors` array. An agent gate
 * declares none — it names the tool the model called by `toolName` in both
 * durable suspend shapes). For automatic grant derivation, that provider-visible
 * name MUST already be the breakwater connector's provider-safe id
 * (`[A-Za-z0-9_-]+`); providers can rewrite punctuation-bearing ids and the
 * suspend payload carries no reversible original-id field. agentGateConnectors
 * derives [toolName] so an approved agent gate mints exactly that connector's
 * grant. A valid agent identity wins over a co-present `connectors` array:
 * otherwise an ambiguous payload could downgrade exact tool-call authority to
 * workflow suspension scope. Workflow gates remain on their explicit array
 * because they do not carry both valid agent identities.
 *
 * ACCEPTED RISK (narrow): the agent fallback is a workflow-agnostic shape sniff —
 * a suspend payload has no workflowId to prove it came from the durable loop. A
 * workflow author who both omits `connectors` AND independently shapes a gate as
 * `{type:'approval', toolName, toolCallId}` (all three, the second discriminator
 * that agentGateConnectors demands) would derive [toolName] where earlier
 * behavior returned []. It is inert unless that toolName also names a real connector
 * the run calls; the shipped/showcase workflows all declare `connectors`, so none
 * collide today. The right convention for workflow gates remains the explicit
 * `connectors` array.
 */
export function requestedConnectors(stepPayload: unknown): string[] {
  return requestedGrantIdentity(stepPayload).connectors;
}

function requestedGrantIdentity(stepPayload: unknown): {
  connectors: string[];
  toolCallId?: string;
} {
  if (stepPayload === null || typeof stepPayload !== 'object') {
    return { connectors: [] };
  }
  const agentGrant = agentGateGrantRequest(stepPayload);
  if (agentGrant) {
    return {
      connectors: [agentGrant.connectorId],
      toolCallId: agentGrant.toolCallId,
    };
  }
  const connectors = (stepPayload as Record<string, unknown>).connectors;
  if (
    Array.isArray(connectors) &&
    connectors.every((c): c is string => typeof c === 'string')
  ) {
    return { connectors };
  }
  return { connectors: [] };
}

/**
 * One purpose string for every audit event this module emits — filing a
 * suspension's gates, re-filing them after a decision, and reporting a re-queue
 * failure are the same duty, so they must not drift into different provenances.
 */
const RECONCILE_PURPOSE = 'approval-suspension-reconcile';
const ABANDON_PURPOSE = 'run-lifecycle-abandonment';

/**
 * The platform's own bookkeeping identity for one service. Minted here rather
 * than taken from the caller: every in-repo user files under a system principal
 * with a fixed purpose, so requiring hosts to construct and vouch for one only
 * spread `trustAutomationPrincipal` into host
 * code — and into the sample every consumer copies.
 */
function bookkeepingPrincipal(
  systemPrincipalId: string,
  purpose: string,
): TrustedAutomationPrincipal {
  return trustAutomationPrincipal({
    kind: 'system',
    id: systemPrincipalId,
    purpose,
  });
}

/**
 * Parallel branches can suspend together. A gate that never reaches the queue
 * cannot be decided, so its connector denies every resume. The store's partial
 * unique open-step index makes re-queuing safe.
 * Capturing each step's (suspendedAt, resumeCount) pair binds its approval to
 * THAT suspension exactly (clock-free grant minting), and each suspend
 * payload's `connectors` declares what a decision should mint.
 *
 * `requestedBy` is the principal who advanced the run to this suspension — the
 * initiating human or automation, or the reviewer whose decision caused a
 * re-suspension at the next gate. It must not be invented by reconciliation:
 * the library's self-decision separation-of-duties check compares it to the
 * deciding actor.
 * `systemPrincipalId` names only the record's creator. The bridge mints its own
 * automated principal from it, so a host
 * never performs the trust assertion for the platform's own bookkeeping.
 */
export async function queueApprovalForSuspension(
  service: ApprovalService,
  workflowId: string,
  summary: RunSummary,
  requestedBy: string,
  systemPrincipalId: string,
  resumeTarget?: ApprovalResumeTarget,
): Promise<ApprovalRecord[]> {
  const { records, failure } = await fileApprovalsForSuspension(
    service,
    workflowId,
    summary,
    requestedBy,
    bookkeepingPrincipal(systemPrincipalId, RECONCILE_PURPOSE),
    resumeTarget,
  );
  if (failure) throw failure;
  return records;
}

async function fileApprovalsForSuspension(
  service: ApprovalService,
  workflowId: string,
  summary: RunSummary,
  requestedBy: string,
  systemPrincipal: TrustedAutomationPrincipal,
  resumeTarget?: ApprovalResumeTarget,
): Promise<{ records: ApprovalRecord[]; failure?: Error }> {
  const timers = Array.isArray(summary.suspensionTimers)
    ? summary.suspensionTimers
    : [];
  const kinds = summary.suspensionKinds;
  const suspended = (summary.suspended ?? []).filter((stepPath) => {
    const stepKey = stepKeyOf(stepPath);
    const kind =
      kinds && Object.hasOwn(kinds, stepKey) ? kinds[stepKey] : undefined;
    return !timers.includes(stepKey) && !isSuspensionKind(kind);
  });
  const records: ApprovalRecord[] = [];
  const failures: Array<{ stepKey: string; message: string }> = [];
  for (const stepPath of suspended) {
    const stepKey = stepPath.join('.');
    const stepPayload =
      summary.suspendPayload !== null &&
      typeof summary.suspendPayload === 'object'
        ? (summary.suspendPayload as Record<string, unknown>)[stepKey]
        : undefined;
    const grantIdentity = requestedGrantIdentity(stepPayload);
    const { connectors } = grantIdentity;
    try {
      let answersSchema: AnswerSchema | undefined;
      let answersSchemaError: InvalidAnswerSchemaError | undefined;
      if (
        stepPayload !== null &&
        typeof stepPayload === 'object' &&
        Object.hasOwn(stepPayload, SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY)
      ) {
        try {
          answersSchema = validateAnswerSchema(
            (stepPayload as Record<string, unknown>)[
              SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY
            ],
          );
        } catch (error) {
          if (!(error instanceof InvalidAnswerSchemaError)) throw error;
          answersSchemaError = error;
        }
      }
      const { record } = await service.createAsPrincipal(
        {
          workflowId,
          runId: summary.runId,
          stepPath,
          suspendedAt: summary.suspendedAt?.[stepKey],
          resumedAt: summary.resumedAt?.[stepKey],
          resumeCount: summary.resumeCount?.[stepKey],
          title: `Approve '${workflowId}' run`,
          payload: summary.suspendPayload,
          ...(answersSchema === undefined ? {} : { answersSchema }),
          connectors: connectors.length > 0 ? connectors : undefined,
          toolCallId: grantIdentity.toolCallId,
          requestedBy,
          requestedByKind:
            summary.requestedBy === requestedBy
              ? (summary.requestedByKind ?? 'human')
              : 'human',
          onBehalfOf: summary.runRequester?.id,
        },
        systemPrincipal,
        resumeTarget,
        answersSchemaError ? { answersSchemaError } : undefined,
      );
      records.push(record);
    } catch (error) {
      // Isolate per path (the purge loops' convention): the run is ALREADY
      // suspended by the time this files, and a client retry of POST /runs
      // mints a fresh runId rather than re-filing this one — so a transient
      // store failure on one gate must not abandon its siblings' filings.
      // File every path that can file, then re-throw aggregated so the
      // caller still surfaces the failure. Filed records persist (create is
      // idempotent under the open-step unique index), and the next
      // decision's re-queue re-files any gate still missing.
      failures.push({
        stepKey,
        message: errorMessage(error),
      });
    }
  }
  if (failures.length > 0) {
    return {
      records,
      failure: new Error(
        `queueApprovalForSuspension: ${failures.length} of ${suspended.length} gate filing(s) failed, the rest were queued (${failures
          .map((failure) => `${failure.stepKey}: ${failure.message}`)
          .join('; ')})`,
      ),
    };
  }
  return { records };
}

/**
 * Wrap a base resume fn so a run that re-suspends at a LATER gate auto-queues
 * its next approval(s) — the multi-gate flow (product-launch's two gates); every
 * suspended path re-queues, not just the first. The base
 * resume (see ResumeRunFn) omits re-queue; this adds it without coupling to the
 * host's resume topology.
 *
 * The reviewer whose decision advanced the run becomes the next gate's
 * `requestedBy`, so they cannot also decide it (SoD across gates). Guard
 * fail-CLOSED: refuse to re-queue without a requester rather than fall back to
 * the system id.
 *
 * `getService` is a thunk because the service references this closure at its own
 * construction (`service = new ApprovalService({ resumeRun: resumeRunWithRequeue(base, () => service, sys) })`);
 * the closure only runs on a later decision, so the reference is resolved by then.
 *
 * `audit` is optional and should be the SAME sink the service itself uses
 * (buildHostApprovalService wires it that way): the base resume above has
 * already durably advanced the run by the time the re-queue below can fail,
 * so a throw here leaves a gate suspended with no approval record and no
 * other signal that happened. reconcileApprovalsForSummary is the recovery;
 * this event is what tells an operator it was needed.
 */
export function resumeRunWithRequeue(
  base: ResumeRunFn,
  getService: () => ApprovalService,
  systemPrincipalId: string,
  audit?: ApprovalAuditSink,
): ResumeRunFn {
  return async (record, decision) => {
    const summary = await base(record, decision);
    if (summary.status === 'suspended') {
      if (!record.decidedBy) {
        throw new Error(
          'resumeRunWithRequeue: decidedBy unset — refusing to re-queue an approval without a requester',
        );
      }
      const requestedBy = summary.requestedBy ?? record.decidedBy;
      // Declared out here, minted INSIDE the try. Vouching validates and can
      // throw on the same inputs the re-queue throws on (a blank or over-long
      // systemPrincipalId), so minting outside any handler
      // would lose the audit event entirely for exactly that class — the event
      // is the only signal that names the suspended step paths. Minting inside
      // and reporting with whatever identity we managed to derive keeps the
      // event unconditional, which is what it was before principals existed.
      let principal: TrustedAutomationPrincipal | undefined;
      try {
        principal = bookkeepingPrincipal(systemPrincipalId, RECONCILE_PURPOSE);
        await queueApprovalForSuspension(
          getService(),
          record.workflowId,
          summary,
          requestedBy,
          systemPrincipalId,
          record.resumeTarget,
        );
      } catch (error) {
        // Best-effort: a crashing sink must not mask the resume failure it is
        // reporting (same "availability over export reliability" posture as
        // ApprovalService's own #record).
        try {
          // The platform's own principal, not a hand-shaped viewer actor: this
          // event is emitted by automation, so it carries the same
          // principalKind/principalId/purpose provenance every other automated
          // audit event carries, and its role is derived rather than asserted.
          // If the mint itself was what failed there is no identity to derive,
          // and an unattributed event beats no event — `#authorizeAutomated`
          // records a null actor for the same reason.
          const outcome = audit?.({
            actor: principal ? principalActor(principal) : null,
            action: 'approval.requeue',
            resource: `approval:${record.id}`,
            decision: 'error',
            reason: errorMessage(error),
            detail: {
              workflowId: record.workflowId,
              runId: record.runId,
              suspended: summary.suspended,
              ...(principal ? principalAuditFields(principal) : {}),
            },
          });
          if (outcome instanceof Promise) {
            outcome.catch(() => {
              // ignore — see comment above
            });
          }
        } catch {
          // ignore — see comment above
        }
        throw error;
      }
    }
    return summary;
  };
}

/**
 * Pages service.list() to completion via an explicit cursor instead of one
 * unbounded call (`filter.limit` unset otherwise means "no limit" —
 * types.ts's clampApprovalLimit). reconcileApprovalsForSummary needs a
 * suspended run's FULL approval history — every status, every past
 * suspension — to tell a stale fingerprint from a current one; a truncated
 * read could hide a stale open record (so it never gets superseded) or a
 * decided-current one (so a fresh record double-files over it).
 */
async function listAllApprovals(
  service: ApprovalService,
  filter: { workflowId: string; runId: string },
  actor: ApprovalActor,
): Promise<ApprovalRecord[]> {
  const all: ApprovalRecord[] = [];
  let after: string | undefined;
  for (;;) {
    const page = await service.list(
      { ...filter, limit: MAX_APPROVAL_LIST_LIMIT, after },
      actor,
    );
    all.push(...page);
    const last = page.at(-1);
    if (page.length < MAX_APPROVAL_LIST_LIMIT || !last) break;
    after = approvalCursor(last);
  }
  return all;
}

/**
 * Idempotently closes every open approval for a terminal run. This is
 * lifecycle bookkeeping, not a reviewer decision: it uses the service's
 * rejected CAS path, never calls resume, and an abandoned record can never
 * participate in grant minting.
 */
export async function abandonApprovalsForRun(
  service: ApprovalService,
  workflowId: string,
  runId: string,
  terminalStatus: 'cancelled' | 'timed_out',
  systemPrincipalId: string,
): Promise<ApprovalRecord[]> {
  return supersedeOpenApprovals(
    service,
    workflowId,
    runId,
    bookkeepingPrincipal(systemPrincipalId, ABANDON_PURPOSE),
    `abandoned: run ${terminalStatus}`,
  );
}

/**
 * Supersedes the run's open approvals that `filter` accepts. A record whose
 * compare-and-set loses to a real decision keeps that decision and is left out
 * of the result.
 */
async function supersedeOpenApprovals(
  service: ApprovalService,
  workflowId: string,
  runId: string,
  principal: TrustedAutomationPrincipal,
  reason: string,
  filter: (record: ApprovalRecord) => boolean = () => true,
): Promise<ApprovalRecord[]> {
  const records = await listAllApprovals(
    service,
    { workflowId, runId },
    principalActor(principal),
  );
  const superseded: ApprovalRecord[] = [];
  for (const record of records) {
    if (!OPEN_STATUSES.includes(record.status) || !filter(record)) continue;
    const updated = await service.supersedeStaleAsPrincipal(
      record.id,
      principal,
      reason,
    );
    if (updated) superseded.push(updated);
  }
  return superseded;
}

/**
 * The body of the run object's `reconcileApprovals` hook. It reconciles
 * `summary` like `reconcileApprovalsForSummary`. When `ended` names a
 * suspension a timeout resume ended, it then closes the approvals nothing can
 * decide any more: the open ones bound to exactly that suspension, which leaves
 * a record filed for another suspension of the step alone, or every open one of
 * the run once `summary` is terminal, because a finished run's sibling gates
 * cannot be decided either. A first suspension's record carries no
 * resumeCount; the entry's 0 matches it. The close runs even when the
 * reconcile fails, and a failure is thrown once both ran: the one that
 * occurred, or one error carrying both messages.
 */
export async function reconcileApprovalsForSummaryAndEndedSuspension(
  service: ApprovalService,
  workflowId: string,
  summary: RunSummary,
  systemPrincipalId: string,
  ended?: Parameters<
    NonNullable<DurableObjectRunLifecycleHooks['reconcileApprovals']>
  >[2],
): Promise<ApprovalRecord[]> {
  let filed: ApprovalRecord[] = [];
  const failures: unknown[] = [];
  try {
    filed = await reconcileApprovalsForSummary(
      service,
      workflowId,
      summary,
      systemPrincipalId,
    );
  } catch (error) {
    failures.push(error);
  }
  if (ended) {
    const runFinished = isTerminalRunStatus(summary.status);
    try {
      await supersedeOpenApprovals(
        service,
        workflowId,
        summary.runId,
        bookkeepingPrincipal(systemPrincipalId, RECONCILE_PURPOSE),
        runFinished
          ? 'superseded: run ended after a timeout resume'
          : 'superseded: suspension ended by its timeout',
        runFinished
          ? undefined
          : (record) =>
              stepKeyOf(record.stepPath) === ended.step &&
              record.suspendedAt === ended.suspendedAt &&
              (record.resumeCount ?? 0) === ended.resumeCount,
      );
    } catch (error) {
      failures.push(error);
    }
  }
  const [first, second] = failures;
  if (failures.length === 2) {
    throw new Error(
      `reconcileApprovalsForSummaryAndEndedSuspension: reconciling the summary failed (${errorMessage(first)}) and closing the ended suspension failed (${errorMessage(second)})`,
      { cause: first },
    );
  }
  if (failures.length === 1) throw first;
  return filed;
}

export interface ReconcileApprovalsOptions {
  /** Read persisted state, returning null for confirmed absence. Throw if the state is unreadable. */
  readCurrentSummary?(
    workflowId: string,
    runId: string,
  ): Promise<RunSummary | null>;
}

/**
 * Recovery primitive: given a run's suspended RunSummary, heals every
 * CURRENTLY suspended step whose exact (suspendedAt, resumeCount)
 * fingerprint has no approval record of ANY status, and that has no record
 * of a later suspension, then files it fresh.
 * Safe to call on every status() read of a suspended run, rather than only
 * after a confirmed bridge failure, because per step:
 *
 *  - any record (any status) already bound to the CURRENT fingerprint means
 *    nothing to do — a matching pending/claimed/escalated record makes
 *    queueApprovalForSuspension's own idempotent create() a no-op anyway
 *    (this skips the round-trip), and a matching DECIDED record means the
 *    decision landed but its resume has not (yet, or ever, on the wedge path
 *    this exists for) re-queued the next gate — re-filing would double-file
 *    a gate correctly waiting on its own resume, the decide -> resume
 *    in-flight window;
 *  - a record with a greater resume count, or the same count and a later
 *    suspension time, takes precedence over a summary read outside the run lock;
 *  - otherwise, every STALE OPEN record for that step (pending/claimed/
 *    escalated, bound to a suspension the step has since moved past —
 *    produced e.g. by the raw grant-free resume route re-suspending the step
 *    while an earlier request still sits open) is SUPERSEDED first
 *    (ApprovalService.supersedeStaleAsPrincipal: a CAS transition straight to
 *    'rejected', attributed to principalActor(principal), audited as
 *    approval.supersede, never through decide() — so it never touches the run)
 *    before the fresh file, closing the loop where a stale-but-open record
 *    otherwise never heals (every poll re-lists, finds the same open record via
 *    the open-step uniqueness index, and re-files nothing). A stale DECIDED
 *    record needs no supersede — it is already terminal and excluded from
 *    grant derivation by its own (non-'approved', or fingerprint-mismatched)
 *    status.
 *  - if a supersede loses its CAS (a real decision won the race between the
 *    list() above and the supersede), this step is left alone for this
 *    round entirely — no fresh file — rather than clobbering or
 *    double-filing over a decision that just landed; the next status() read
 *    re-evaluates against a fresh summary and a fresh list().
 *
 * Shares the filing path with queueApprovalForSuspension, so superseding stale
 * records leaves run-object-owned suspensions without replacement approvals.
 * The shared helper returns successful filings alongside errors so an
 * authoritative reader can recheck them against persisted state even when
 * another path fails. The result omits records found stale.
 *
 * Using the system principal as a fallback requester would erase an unknown
 * human initiator and weaken separation of duties. Agent hosts may pass an
 * explicit trusted requester.
 */
export async function reconcileApprovalsForSummary(
  service: ApprovalService,
  workflowId: string,
  summary: RunSummary,
  systemPrincipalId: string,
  resumeTarget?: ApprovalResumeTarget,
  requestedBy?: string,
  options?: ReconcileApprovalsOptions,
): Promise<ApprovalRecord[]> {
  const systemPrincipal = bookkeepingPrincipal(
    systemPrincipalId,
    RECONCILE_PURPOSE,
  );
  const suspended = summary.suspended ?? [];
  if (suspended.length === 0) return [];
  const requester = requestedBy ?? summary.requestedBy;
  if (!requester) {
    throw new Error(
      'reconcileApprovalsForSummary: suspended run has no durable requester provenance',
    );
  }
  const existing = await listAllApprovals(
    service,
    { workflowId, runId: summary.runId },
    principalActor(systemPrincipal),
  );
  const toFile: string[][] = [];
  for (const stepPath of suspended) {
    const stepKey = stepKeyOf(stepPath);
    const suspendedAt = summary.suspendedAt?.[stepKey];
    const resumeCount = summary.resumeCount?.[stepKey];
    const stepRecords = existing.filter(
      (record) => stepKeyOf(record.stepPath) === stepKey,
    );
    const boundToCurrent = stepRecords.some(
      (record) =>
        record.suspendedAt === suspendedAt &&
        record.resumeCount === resumeCount,
    );
    if (boundToCurrent) continue;
    const summaryResumeCount = resumeCount ?? 0;
    if (
      stepRecords.some((record) => {
        const recordResumeCount = record.resumeCount ?? 0;
        return (
          recordResumeCount > summaryResumeCount ||
          (recordResumeCount === summaryResumeCount &&
            suspendedAt !== undefined &&
            record.suspendedAt !== undefined &&
            record.suspendedAt > suspendedAt)
        );
      })
    ) {
      continue;
    }

    let lostRace = false;
    for (const record of stepRecords) {
      if (!OPEN_STATUSES.includes(record.status)) continue;
      const superseded = await service.supersedeStaleAsPrincipal(
        record.id,
        systemPrincipal,
        'superseded: stale suspension fingerprint',
      );
      // null = a real decision won the CAS between the list() above and this
      // supersede — back off THIS step for THIS round rather than clobber or
      // double-file; the next status() read re-evaluates fresh.
      if (!superseded) lostRace = true;
    }
    if (lostRace) continue;
    toFile.push(stepPath);
  }
  if (toFile.length === 0) return [];
  const { records, failure } = await fileApprovalsForSuspension(
    service,
    workflowId,
    { ...summary, suspended: toFile },
    requester,
    systemPrincipal,
    resumeTarget,
  );
  let filed = records;
  if (records.length > 0 && options?.readCurrentSummary) {
    let current: RunSummary | null | undefined;
    try {
      current = await options.readCurrentSummary(workflowId, summary.runId);
    } catch (error) {
      console.error(
        JSON.stringify({
          type: 'approval-reconcile-reread-failed',
          workflowId,
          runId: summary.runId,
          error: errorMessage(error),
        }),
      );
    }
    // A live leg's summary can omit steps that are still suspended in parallel.
    // A cooperative pause settles at an entry boundary with no suspended steps.
    if (
      current === null ||
      isTerminalRunStatus(current?.status) ||
      current?.status === 'suspended' ||
      (current?.status === 'paused' && current.pausedAt !== undefined)
    ) {
      const suspendedSteps = new Set(current?.suspended?.map(stepKeyOf));
      filed = [];
      for (const record of records) {
        const stepKey = stepKeyOf(record.stepPath);
        if (
          current?.status === 'suspended' &&
          suspendedSteps.has(stepKey) &&
          current.suspendedAt?.[stepKey] === record.suspendedAt &&
          current.resumeCount?.[stepKey] === record.resumeCount
        ) {
          filed.push(record);
        } else if (OPEN_STATUSES.includes(record.status)) {
          await service.supersedeStaleAsPrincipal(
            record.id,
            systemPrincipal,
            'superseded: filed from a stale read',
          );
        }
      }
    }
  }
  if (failure) throw failure;
  return filed;
}

/**
 * Adapts reconcileApprovalsForSummary to RunRouterOptions.reconcileApprovals's
 * per-request shape, where the approval service comes from `context.service()`.
 */
export function reconcileApprovalsOnStatus(
  systemPrincipalId: string,
  options?: ReconcileApprovalsOptions,
): (
  context: ActorContext,
  workflowId: string,
  summary: RunSummary,
) => Promise<void> {
  return async (context, workflowId, summary) => {
    await reconcileApprovalsForSummary(
      context.service(),
      workflowId,
      summary,
      systemPrincipalId,
      undefined,
      undefined,
      options,
    );
  };
}
