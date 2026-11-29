// SPDX-License-Identifier: Apache-2.0
// Grant derivation — how a decision becomes an in-run capability.
//
// Grants NEVER travel in HTTP bodies. The runner's public resume route stays
// grant-free (a proxying Worker cannot forward what does not exist), and the
// requestContext the resumed leg executes under is minted server-side by
// approvalGrantProvider on EVERY start/resume.
//
// Grants are STRUCTURED and SUSPENSION-SCOPED: a step-keyed approval unlocks
// its connectors only for the leg that resumes THAT step, and only when the decision binds
// to the step's CURRENT suspension. The preferred binding is clock-free and
// exact on the (suspendedAt, resumeCount) fingerprint: the creating bridge
// captures both into the record (CreateApprovalInput), and minting requires
// record.suspendedAt === leg.suspendedAt AND
// record.resumeCount === leg.resumeCount, so a decision bound to any other
// suspension of the step never mints. resumeCount is the categorical
// tie-breaker: it is the runtime-owned monotonic per-(run,step) resume
// ordinal — undefined on a step's FIRST suspension, 1,2,… on successive
// RE-suspensions — that the runtime increments on EVERY resume, so even two
// same-step suspensions whose suspendedAt collide within a millisecond
// (possible only on the synchronous in-process path — production round-trips
// make them seconds apart) stay distinguishable, and unlike Mastra's
// payload-conditional resumedAt no no-payload resume can erase it. That closes
// both leak shapes: approving connector X at one approval point never unlocks
// X at another point of the run, and when the SAME step suspends again later,
// the earlier approval is spent — the new suspension needs its own decision,
// and a rejected re-request never falls back to the old approval. Because the
// ordinal strictly increments, a chain of three+ re-suspensions compares two
// distinct counts and never collides — closing the depth-3+ residual the
// prior (suspendedAt, resumedAt) binding deferred. The runtime persists the
// ordinal in the run snapshot's trusted provenance, so a Durable Object
// restart reads the same count from D1. Missing or malformed provenance never
// broadens a grant: a re-suspension record's defined count cannot match an
// undefined leg count, so derivation denies until a fresh decision binds the
// current suspension.
// Records created without observing the suspension are legacy capability
// records and mint nothing.
//
// Run-scoped standing grants are EXPLICIT: a step-less record mints on every
// leg only when it also carries runScoped === true. A step-less record without
// the flag mints nothing. The opt-out must be named, never inferred from a
// missing field — "absent stepPath implies run-wide privilege" was an inverted
// default that let any record whose stepPath was merely omitted (including one
// authored over the create route) become a standing capability. Neither field
// is settable over HTTP (router.ts, TCB_ONLY_CREATE_FIELDS);
// suspend-observation bridges always set stepPath and never runScoped.
//
// The provider always returns the structured grant key — an empty list when
// nothing applies — because Mastra merges provided context over the persisted
// snapshot: overwriting each leg retires the previous leg's grants instead
// of letting them leak forward. A resume that bypasses decide() (or targets
// a suspension nothing was decided for) therefore finds no grant — fail
// closed.

import { APPROVAL_ANSWERS_RESUME_KEY } from '../do-runner/constants.js';
import type {
  RequestContextProvider,
  ResumeRunOptions,
  RunLeg,
  RunnerRuntime,
  RunSummary,
} from '../do-runner/index.js';
import { BREAKWATER_CONNECTOR_GRANTS_KEY } from './contract.js';
import {
  type ApprovalStore,
  listAllApprovedForRun,
  stepKeyOf,
} from './store.js';
import type {
  ApprovalDecision,
  ApprovalRecord,
  ConnectorApprovalGrant,
} from './types.js';

// Whether a step-keyed approval is bound to the resumed step's CURRENT
// suspension. Legacy records without a captured suspendedAt fail closed.
function boundToCurrentSuspension(
  record: ApprovalRecord,
  suspendedAt: number | undefined,
  resumeCount: number | undefined,
): boolean {
  // Unknown suspension time (snapshot without step timestamps, or an
  // unresolvable resume target) — fail closed for step-keyed grants.
  if (suspendedAt === undefined) return false;
  // Clock-free binding on the (suspendedAt, resumeCount)
  // fingerprint. suspendedAt comes from the core clock; resumeCount is the
  // runtime's monotonic per-(run,step) resume ordinal (undefined on a first
  // suspension, 1,2,… on re-suspensions), captured by the bridge at create
  // time. Both must match EXACTLY. resumeCount — NOT the payload-conditional
  // resumedAt (informational only) — is the tie-breaker: because the runtime
  // increments it on every resume regardless of payload, a first-suspension
  // approval (resumeCount undefined) can never mint into a re-suspension leg
  // (resumeCount defined) even when their suspendedAt collide within one ms,
  // and successive re-suspensions carry strictly increasing counts that never
  // collide. A first-suspension record has no resumeCount and only matches a
  // first-suspension leg (`undefined === undefined`); it fails closed on every
  // re-suspension leg, which always carries a positive count.
  return (
    record.suspendedAt !== undefined &&
    record.suspendedAt === suspendedAt &&
    record.resumeCount === resumeCount
  );
}

/**
 * Structured grants across approved records that apply to this leg. Every
 * capability-bearing record must carry an explicit persisted grantScope;
 * legacy or malformed records make the whole derivation empty.
 */
export async function connectorGrantsForLeg(
  store: ApprovalStore,
  workflowId: string,
  runId: string,
  leg: RunLeg,
): Promise<ConnectorApprovalGrant[]> {
  // Retrieve ALL approved records for the run via the shared complete-reader —
  // its docstring carries the load-bearing workflowId/runId-predicate and
  // fail-closed paging rationale grants.test.ts pins with a spy store. Grant
  // derivation MUST see the complete history: the record matching the current
  // leg may be the newest, which a single bounded FIFO page would drop past the
  // cap and fail the grant closed.
  const approved = await listAllApprovedForRun(store, workflowId, runId);
  const targetKey =
    leg.kind === 'resume' && leg.step !== undefined
      ? stepKeyOf(leg.step)
      : undefined;
  const suspendedAt = leg.kind === 'resume' ? leg.suspendedAt : undefined;
  const resumeCount = leg.kind === 'resume' ? leg.resumeCount : undefined;
  const grants: ConnectorApprovalGrant[] = [];
  for (const record of approved) {
    const recordKey = stepKeyOf(record.stepPath);
    if (record.connectors.length === 0) continue;
    if (
      record.workflowId !== workflowId ||
      record.runId !== runId ||
      !record.connectors.every(
        (connector) => typeof connector === 'string' && connector.length > 0,
      )
    ) {
      return [];
    }

    if (record.grantScope === 'run') {
      if (
        record.runScoped !== true ||
        recordKey !== '' ||
        record.suspendedAt !== undefined ||
        record.resumeCount !== undefined ||
        record.toolCallId !== undefined
      ) {
        return [];
      }
      for (const connectorId of record.connectors) {
        grants.push({
          scope: 'run',
          connectorId,
          workflowId,
          runId,
        });
      }
      continue;
    }

    if (
      (record.grantScope !== 'suspension' &&
        record.grantScope !== 'tool-call') ||
      record.runScoped === true ||
      recordKey === ''
    ) {
      return [];
    }
    if (
      record.stepPath === undefined ||
      record.suspendedAt === undefined ||
      (record.grantScope === 'tool-call'
        ? record.connectors.length !== 1 ||
          typeof record.toolCallId !== 'string' ||
          record.toolCallId.length === 0
        : record.toolCallId !== undefined)
    ) {
      return [];
    }
    if (
      targetKey === undefined ||
      recordKey !== targetKey ||
      !boundToCurrentSuspension(record, suspendedAt, resumeCount)
    ) {
      continue;
    }
    const suspension = {
      stepPath: [...record.stepPath],
      suspendedAt: record.suspendedAt,
      ...(record.resumeCount === undefined
        ? {}
        : { resumeCount: record.resumeCount }),
    };
    for (const connectorId of record.connectors) {
      grants.push(
        record.grantScope === 'tool-call'
          ? {
              scope: 'tool-call',
              connectorId,
              workflowId,
              runId,
              suspension,
              toolCallId: record.toolCallId as string,
            }
          : {
              scope: 'suspension',
              connectorId,
              workflowId,
              runId,
              suspension,
            },
      );
    }
  }
  const unique = new Map(grants.map((grant) => [JSON.stringify(grant), grant]));
  return [...unique.values()];
}

/**
 * RequestContextProvider wiring the approval store into the DO runner:
 * pass as init()'s / RunnerRuntimeOptions' requestContextForRun. Part of the
 * trusted computing base — it writes the breakwater grant key.
 *
 * The store is deployment-scoped. Per-run workflowId/runId predicates remain
 * load-bearing because a deployment contains many runs.
 */
export function approvalGrantProvider(
  store: ApprovalStore,
): RequestContextProvider {
  return async (workflowId, runId, leg) => {
    const grants = await connectorGrantsForLeg(store, workflowId, runId, leg);
    // Always return the key (even empty) — see the header: overwrite, don't
    // inherit, so stale grants from earlier legs cannot survive the merge.
    return { [BREAKWATER_CONNECTOR_GRANTS_KEY]: grants };
  };
}

/**
 * Accept this shape in the step's resume schema or supply a builder to
 * `resumeViaRuntime`.
 */
export function defaultResumeData(
  record: ApprovalRecord,
  decision: ApprovalDecision,
): Record<string, unknown> {
  const data: Record<string, unknown> = { approved: decision === 'approve' };
  if (record.comment !== undefined) data.comment = record.comment;
  if (record.decidedBy !== undefined) data.decidedBy = record.decidedBy;
  if (record.answers !== undefined)
    data[APPROVAL_ANSWERS_RESUME_KEY] = record.answers;
  return data;
}

/**
 * The suspension a decided record resumes, as
 * `ResumeRunOptions.expectedSuspension`, for a resumer that builds its own
 * resume call or request body. Spread it into the resume options or body: a
 * record without a step or without a captured `suspendedAt` (run-scoped, from
 * an earlier version, or a step record trusted code filed without one) names
 * none and resumes unchecked.
 */
export function expectedSuspensionFor(record: ApprovalRecord): {
  expectedSuspension?: NonNullable<ResumeRunOptions['expectedSuspension']>;
} {
  if (!record.stepPath?.length || record.suspendedAt === undefined) return {};
  return {
    expectedSuspension: {
      suspendedAt: record.suspendedAt,
      ...(record.resumeCount === undefined
        ? {}
        : { resumeCount: record.resumeCount }),
    },
  };
}

/**
 * ApprovalServiceOptions.resumeRun for same-process deployments: resumes the
 * decided run on a RunnerRuntime (rejects are resumed too — the workflow
 * learns the outcome from resumeData.approved) with the record's
 * `expectedSuspensionFor(record)`, so a decision for an earlier suspension of
 * the step is refused. Cross-Worker deployments resume through the run's DO
 * stub instead, with createDoRunTopology(...).resumeRecord or with a request
 * body that spreads `expectedSuspensionFor(record)`; a resume without it is
 * unchecked.
 */
export function resumeViaRuntime(
  runtime: RunnerRuntime,
  options: {
    resumeData?: (
      record: ApprovalRecord,
      decision: ApprovalDecision,
    ) => unknown;
  } = {},
): (record: ApprovalRecord, decision: ApprovalDecision) => Promise<RunSummary> {
  const buildResumeData = options.resumeData ?? defaultResumeData;
  return (record, decision) => {
    if (!record.decidedBy) {
      return Promise.reject(
        new Error('decided approval is missing its reviewer identity'),
      );
    }
    return runtime.resume(record.workflowId, record.runId, {
      step: record.stepPath,
      resumeData: buildResumeData(record, decision),
      requestedBy: record.decidedBy,
      requestedByKind: 'human',
      ...expectedSuspensionFor(record),
    });
  };
}
