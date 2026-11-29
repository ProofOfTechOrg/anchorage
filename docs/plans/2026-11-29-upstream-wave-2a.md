# Upstream wave 2a: run requester identity, one-off schedules, schedule origin, fire admission, and schedule semantics

Three asks from a consumer that runs Flowsafe 0.31.0 in production, each
restated here generically. The consumer's identifiers (deployments, runs,
organizations, accounts, incident dates) are in the requester's private briefs
and must never appear in this repository.

1. **Run requester identity.** A trusted host that starts runs with an
   operator credential can name the human who asked for the run, so approvals
   filed for that run refuse that human as decider.
2. **Schedule fire admission.** One-off schedules (`at`), the schedule's
   origin (owner, metadata, scheduled time) delivered to the start seams and
   kept on the trigger, and a host admission hook that can refuse a due fire
   before the claim consumes it.
3. **Schedule semantics.** Overlap policy, bounded catch-up after downtime,
   deterministic jitter, a next-N fire preview, and a run cap that knows which
   schedule is firing.

**Public-repository rule.** This repository is public. Nothing in this plan,
and nothing a writer commits from it (code, comments, tests, changesets,
commit messages, pull request text), may name the requesting host or its
products, tenants, organizations, runs, intents, invocations, accounts, URLs,
incident dates or secrets. Call it "a host" or "a consumer". Every checkpoint
below repeats this rule.

## Baseline

| Item | Value |
| --- | --- |
| Integration branch | `dev` (feature and fix pull requests target it; `main` is the release branch) |
| Base SHA | `58e3e500a3c2e3686c61300bf71326430ab6685e` (`origin/dev`, fetched 2026-11-29) |
| Published versions the asks are against | `@proofoftech/flowsafe@0.31.0` (latest tag), `@proofoftech/breakwater@0.18.0`. Flowsafe 0.32.0 (wave 1) is in release: `Version Packages` pull request #147 is open against `dev`, and wave 1's classifier pull request #148 is open. `packages/flowsafe/package.json` on `dev` still reads `0.31.0`; `.changeset/` holds four pending wave 1 Flowsafe changesets. |
| Already on `dev` | Nothing for any ask. `git grep` on `origin/dev` finds no host-supplied requester, no `at`/one-off schedule, no admission hook, no overlap/catch-up/jitter/preview. Every ask is planned in full. |
| Mastra | `@mastra/core` 1.73.0 (exact pin). `Schedule`, `ScheduleTrigger`, `ScheduleStatus` (`'active' \| 'paused'`), `ScheduleUpdate`, `toScheduleView` and `computeNextFireAt` are Mastra's; `computeNextFireAt` wraps `croner` 10.0.1 (`new Cron(cron, { timezone }).nextRun(after)`). |
| Line numbers | As of the base SHA. Writers re-confirm each anchor in their worktree before editing. |

Environment quirks (unchanged from wave 1):

- Writers work one per checkpoint, each in its own git worktree created from
  `origin/dev`, and run no checks locally; CI verifies each push.
- Root `pnpm test` runs one Vitest workspace that includes every package
  config and the workerd configs, so workerd tests run in CI's `Test` step.
- Every new source file starts with `// SPDX-License-Identifier: Apache-2.0`;
  `spdx.test.ts` enforces it.
- The briefs quote `dist/*.js` line numbers from the 0.31.0 tarball; the
  source anchors below supersede them.
- The briefs also ask for a matching release of a consumer-owned fleet
  package. That package's source is not in this repository; its release is
  the consumer's own step after repinning and is out of scope here.

## Releases

| Release | Package and bump | Checkpoints | Why grouped this way |
| --- | --- | --- | --- |
| R1 | `@proofoftech/flowsafe` 0.32.0 → 0.33.0 | CP-R1a, CP-R1b | Ask 1 is an authorization fix in the run-start and approval path, touches no schedule file, and is two checkpoints of about two hours each. The consumer keeps a compensating check in its own run index until it ships, so it should not wait for the scheduler work. |
| R2 | `@proofoftech/flowsafe` 0.33.0 → 0.34.0 | CP-S1 to CP-S6 | Asks 2 and 3 both change the fire path in `schedules/tick.ts`, the schedule row in `schedules/schedules-d1.ts` and the router in `schedules/router.ts`. Ask 2's brief requires that a fire pass "one ordered chain of checks" across both asks, so they are designed and released together: one schema extension, one chain (D-S1), one release note about new columns. |

Merge order. No wave 2a checkpoint merges into `dev` until the 0.32.0
`Version Packages` pull request (#147) has merged, so no wave 2a changeset is
folded into 0.32.0. If R1 and R2 are both ready at the same time they may be
versioned together as 0.33.0 (decision D-R1); otherwise R1 is versioned and
promoted first.

## Evidence and edit anchors

Short anchors are inline; long verbatim snippets are in
[Appendix: current-state anchors](#appendix-current-state-anchors).

### Ask 1: run requester identity

Generic restatement of the evidence: a host starts runs through the
authenticated run router with an operator credential and acts on approvals
as the signed-in human. The approval bridge copies the run's requester, which
is the operator, so the human who asked for the run can decide its approval;
the host keeps its own compensating check until Flowsafe can do this.

- **Every HTTP caller is a human principal.** `createActorResolver`
  (`approval-api/actor-context.ts:306`) first refuses inbound internal headers
  (`EXECUTION_PRINCIPAL_HEADER`, `x-flowsafe-actor`, `x-flowsafe-role`, …,
  `:311-321`), then `const principal = humanPrincipal(actor);` (`:332`).
  `RUN_START_ROLES = ['admin', 'operator', 'builder']`
  (`approval-api/contract.ts:60-64`); deciders are `['reviewer', 'admin']`
  (`:76`).
- **`POST /runs`** (`host-kit/run-router.ts`): role gate `:433`; a forbidden
  field list answers `400` (`:439-453`, appendix R1); only `workflowId,
  idempotencyKey, deadlineMs, inputData, requestContext, runId` are read
  (`:454-468`), so a body `requestedBy` is silently dropped today;
  `assertNoReservedExecutionContext(requestContext)` (`:504`) keeps callers
  off `flowsafe.runProvenance`; `beforeStart` host hook (`:514-519`);
  `RunStartInput` (`:190-211`) carries `principal` and no requester. After a
  suspended start the router files the first approval with
  `queueApprovalForSuspension(context.service(), startTarget, summary,
  actor.id, systemPrincipalId)` (`:577-583`).
- **Topology → run object.** `host-kit/do-run-topology.ts` `start`
  (`:211-264`) stamps `[EXECUTION_PRINCIPAL_HEADER]:
  encodeExecutionPrincipal(principal)` (`:249`) and posts `http://do/runs`.
  The run object decodes the header (`do-runner/durable-object.ts:497`,
  `#trustedExecutionPrincipal` `:630-638`), refuses start-body authority keys
  (`:2588-2604`, "start authority is derived from trusted provenance"),
  derives `startIdentity.owner` from the principal (`:2661-2664`) and calls
  `runtime.start(…, requestedBy: principal.id, requestedByKind:
  principal.kind, startIdentity, …)` (`:2750-2758`). A test already pins that
  forged body requester fields are ignored (`durable-object.test.ts:2409`).
- **Requester is bound to the owner in three places.**
  `runtime.ts:1174-1182` throws `startIdentity owner does not match
  requester`; `do-runner/run-provenance.ts:207-213` throws `initial requester
  disagrees with start identity` (called from `fenced-workflows-d1.ts`);
  `agent-runner/durable-agent-runner.ts:244-251` (agent starts) throws the
  same. The run's terminal-lifecycle replay principal falls back to the
  recorded requester (`runtime.ts:2599-2605`). Appendix R2.
- **Where the requester lives.** Provenance v2 written at start
  (`runtime.ts:1846-1862`: `requestedBy`, `requestedByKind`, `startIdentity`,
  tokens) is stored in the workflow snapshot's `requestContext` under
  `flowsafe.runProvenance` (`#requestContextFor`, `:3590-3604`).
  `RunSummary.requestedBy` / `requestedByKind` (`runtime.ts:323-329`) are
  projected from it.
- **Resume moves attribution to the decider.** `do-run-topology.ts:334-348`
  resumes a decided record with `record.decidedBy, 'human'`; the runtime then
  writes `requester = requestedBy ?? storedProvenance?.requestedBy`
  (`runtime.ts:3698-3716`, appendix R3). A suspension-deadline resume passes
  no requester and keeps the stored pair (`durable-object.ts:1814-1830`).
- **Approval attribution.** `queueApprovalForSuspension`
  (`host-kit/approval-bridge.ts:147-222`) sets `requestedBy` from its
  argument and `requestedByKind` from the summary only when the ids match
  (`:189-193`, appendix R4); `resumeRunWithRequeue` uses `summary.requestedBy
  ?? record.decidedBy` (`:261`); `reconcileApprovalsForSummary` uses
  `requestedBy ?? summary.requestedBy` (`:529`); `reconcileApprovalsOnStatus`
  (`:594-609`) and the keyed-replay path (`run-router.ts:559-561`) use the
  summary's.
- **Separation of duties.** `ApprovalService.decide`
  (`approval-api/service.ts:548-570`) refuses when `existing.requestedBy ===
  authorized.id && (existing.requestedByKind ?? 'human') === 'human'`; the
  cross-gate check (`:604-632`) refuses a decider who approved an earlier
  gate of the run. The decider's identity is the authenticated actor id with
  kind `human`.
- **Principal kinds.** `EXECUTION_PRINCIPAL_KINDS = ['human', 'service',
  'agent', 'system']`, `isExecutionPrincipalKind`, `isExecutionPrincipalId`
  (non-blank, at most 200 characters, no control characters) in
  `approval-api/principal-identity.ts`.
- **Idempotent start.** The reservation holds owner and target only
  (`do-runner/start-reservation-contract.ts:211-225`); a replay returns the
  persisted run's summary (`run-router.ts:358-359`), which carries the
  original snapshot's provenance. A replay therefore keeps the original
  requester without new code.
- **Agent thread starts** refuse body `requestedBy`
  (`agent-host/thread-host.ts:2988-3006`) and start through
  `durable-agent-runner.ts`; the brief names the run-router start path only.
- **No existing "on behalf of" option.** `delegatedBy` exists only on agent
  principals and is audit-only (`approval-api/principal.ts:89-90`).

### Ask 2 and ask 3: the schedule fire path (`packages/flowsafe/src/schedules/`)

Generic restatement of the evidence: a host building a customer-facing run API over
the schedules router and tick cannot express "run once at 09:00 tomorrow",
cannot see at run start who created the schedule or what policy tag it
carries, cannot refuse a due fire under its own admission rules (a suspended
account, a per-agent run cap, a trigger policy) before the fire is consumed,
and has no overlap, catch-up, jitter or preview policy.

- **Storage.** `D1SchedulesStorage` (`schedules-d1.ts:558`) owns table
  `mastra_schedules` with Mastra's columns plus two Flowsafe columns,
  `creatorRole` and `deletionRequestedAt`, added lazily by
  `#ensureScheduleColumns` (`schedules-d1.ts:796-818`, appendix S1). The
  `cron` column is `TEXT NOT NULL` (`:732`). Rows map through `captureSchedule`
  (`:378`), `captureSchedulePatch` (`:414`), `mutationScheduleRow` (`:347`,
  which validates the column types of every mutation's `RETURNING *` row) and
  `rowToSchedule` (`:493`, which surfaces `creatorRole` as an extension field,
  the pattern this plan reuses). `SCHEDULE_COLUMNS` (`:210`) feeds the insert.
- **Due list.** `listDueSchedules` (`:999-1013`) selects
  `status = 'active' AND deletionRequestedAt IS NULL AND nextFireAt <= ?
  ORDER BY nextFireAt ASC LIMIT ?`.
- **Claim.** `claimScheduleFire(claim)` (`:1213-1270`, appendix S2) is one
  D1 batch: a fenced CAS `UPDATE … SET nextFireAt, lastFireAt, lastRunId,
  updatedAt WHERE id = ? AND nextFireAt = ? AND status = 'active' AND
  deletionRequestedAt IS NULL AND <fence guard>` and an
  `INSERT INTO triggers … WHERE changes() = 1` of the `deferred` trigger.
- **Trigger writes.** `recordTrigger` (`:1587-1612`) is
  `INSERT OR REPLACE` of the whole row including `metadata`, so every
  settle write in the tick replaces the claim's metadata.
  `getClaimedScheduleDispatch` (`:1786-1818`) returns a trigger only while it
  is `deferred` with a live `dispatchState`; after settlement nothing reads
  one trigger by id.
- **Tick.** `createScheduleTick` (`tick.ts:867`). Per pass: one fence read
  (`:1793-1815`), `listDueSchedules(at, limit)`, deferred reconciliation, then
  `fireOne` per due schedule (`:1370-1773`, appendix S3). `fireOne` order
  today: compute `newNextFireAt = computeNextFireAt(cron, { timezone, after:
  at })` → mint `runId` → **claim** (advances `nextFireAt`) → target policy
  (`options.targetPolicy.authorize`, `:1517`) → depth check → target
  normalization → agent seam availability → `runCap()` (`:1652`, `:1719`) →
  `prepareDispatch` → `start`/`startAgent`/`signalAgent`. Every refusal after
  the claim consumes the occurrence.
- **Catch-up today.** After downtime the tick fires the stored `nextFireAt`
  once and advances to the first occurrence after `at`; the occurrences in
  between are dropped silently (no trigger row, no audit).
- **Run cap.** `ScheduleTickRunCap = () => boolean | Promise<boolean>`
  (`tick.ts:331`); skipped fires use reason `run-capped`.
- **Start inputs.** `ScheduleTickStartInput` (`tick.ts:134-144`) and
  `ScheduleTickStartAgentInput` (`:163-181`) carry `scheduleId`, `dispatchId`
  and the target; nothing from the schedule row.
- **Target-side source.** `createScheduleStartSource` (`tick.ts:759-803`)
  resolves the claimed target from the trigger's `dispatchRef`;
  `ScheduleSourceWorkflowTarget`/`ScheduleSourceAgentTarget`
  (`do-runner/schedule-source.ts:11-32`) carry no schedule metadata, and
  `resolveScheduleStartOwner` (`:120-199`) compares target fields exactly.
- **Run record.** `RunScheduleDispatch` (`do-runner/run-lifecycle.ts:169-172`)
  is `{ scheduleId, dispatchId }`; `dispatchId` is the trigger id.
- **Router.** `createScheduleRouter` (`router.ts:797`). Operations
  `create | get | list | update | delete | pause | resume | triggers`
  (`:142-150`, `resolveOperation` `:1233-1253`). `buildCreateRow` (`:566`)
  requires `cron` (`:582-587`), validates it and its fire rate (`checkFireRate`
  `:370-396`, default floor `minFireIntervalMs` 60 000). Field allowlists
  `WORKFLOW_CREATE_FIELDS`/`AGENT_CREATE_FIELDS`/`*_UPDATE_FIELDS`
  (`:401-450`). Resume recomputes `nextFireAt` from `existing.cron`
  (`:1086-1124`). Views come from Mastra's `toScheduleView` (`toView`,
  `:1438-1447`), which copies only Mastra's fields.
- **Owner.** The schedule's creator is its registered resource owner
  (`createOwnedSchedule` writes `RESOURCE_OWNERSHIP_TABLE`, `schedules-d1.ts:866-941`);
  Mastra's `ownerType`/`ownerId` on the row are a target classification the
  router never sets. The creator's role is the row's `creatorRole`.
- **DST.** croner 10.0.1's README states: "Jobs scheduled during DST gaps are
  skipped; jobs in DST overlaps run once at first occurrence" (confidence
  moderate: README, not code; CP-S5's tests pin it). croner also accepts an
  ISO 8601 local date-time as a one-shot pattern evaluated in `timezone`.
- **Inventory.** `do-runner/inventory.ts:578-583` classifies
  `mastra_schedules` as `standing` (carried by a migration, never drained);
  new columns ride the same table. The trigger TTL purge
  (`purgeExpiredScheduleTriggers`, `do-runner/d1-storage.ts:2186`) deletes
  non-`deferred` triggers by `actualFireAt`; it needs no change.

## Decisions

### Releases

- **D-R1.** Two releases (table above). If CP-R1a, CP-R1b and the R2 checkpoints are
  all merged before R1's `Version Packages` pull request is merged, version
  them together as 0.33.0 rather than holding R1's pull request: one repin
  for the consumer, nothing lost. Rejected: one release for all three asks
  regardless of timing, because it would hold an authorization fix behind six
  scheduler checkpoints.

### Ask 1 (run requester)

- **D-1.1. A separate provenance field, not a relaxed `requestedBy`.** The
  run keeps `requestedBy`/`requestedByKind` equal to the operator (the start
  identity's owner), so the three equality checks of the evidence, the
  start-reservation owner checks, run ownership and the terminal replay
  principal are untouched. The host's principal is a new write-once
  provenance field `runRequester: { id, kind }`, set only at start, carried
  unchanged by every resume, and exposed as `RunSummary.runRequester`.
  Rejected: letting `requestedBy` differ from the owner, which needs the
  provenance decoder's and runtime's owner checks loosened and changes who
  the terminal lifecycle replays as; that is a larger security change than
  the ask.
- **D-1.2. Approvals use `runRequester` when present, on every gate.** One
  helper `approvalRequesterFor(summary, fallbackId)` in `approval-bridge.ts`
  returns `summary.runRequester` when set, else today's derivation; every
  filing path uses it (call sites in CP-R1b). Because `runRequester` survives
  a decider's resume, gate B is filed with the human requester too: the
  human is refused by the self-decision check, and gate A's decider is
  refused by the existing cross-gate check. This is the brief's "including
  approvals filed after a resume". Today's rule (a later gate is attributed
  to the decider who resumed the run) still applies to runs without
  `runRequester`. The run's own `requestedBy` still moves to the decider on
  resume as today; only approval attribution reads `runRequester`.
- **D-1.3. Trust boundary: a router option, a refused body field, an internal
  header.** `createRunRouter` gains `resolveRunRequester?: (context:
  ActorContext, request: Request, target: { workflowId: string }) =>
  RunRequester | undefined | Promise<RunRequester | undefined>`, called for
  `POST /runs` after authentication, the start-role gate and body parsing,
  before `beforeStart`. Only an actor whose role is in `runRequesterRoles`
  (default `['admin', 'operator']`) may receive a requester; otherwise the
  start answers `403` with reason `run-requester-not-permitted`. A resolver
  that throws answers `503` and starts nothing. A body carrying
  `runRequester`, `requestedBy` or `requestedByKind` answers `400` (added to
  the forbidden list), so a caller cannot set it, and `requestContext`
  remains barred from `flowsafe.runProvenance` as today. From the router to
  the run object the value travels in a new internal header
  `x-flowsafe-run-requester` beside the execution-principal header; the
  actor resolver adds it to the inbound headers it refuses, so an external
  request cannot inject it. The host derives the value from its own
  authenticated caller (the docs say so and say it must never come from
  workflow input or caller metadata).
- **D-1.4. Accepted kinds.** `kind` is `human`, `service` or `agent`
  (`system` is Flowsafe's own and is refused, `400` from the resolver
  contract check, `run-requester-invalid`); `id` passes
  `isExecutionPrincipalId`. A host uses kind `human` and the same id its
  reviewers authenticate with, which is what the decider comparison reads.
- **D-1.5. Replays and schedules.** An idempotent replay returns the original
  run's summary, so the original `runRequester` stands even if the replay
  resolves a different one (no refusal: replays are body-insensitive today).
  Schedule starts and agent thread starts never pass one, so they behave as
  today. Extending thread starts is out of scope (the brief names the run
  start path).
- **D-1.6. Rollback.** A runner downgraded to 0.32.0 reads snapshots that
  carry `runRequester` in provenance. CP-R1a's writer reads the 0.32.0
  decoders (`decodeProgressRunProvenance`, the initial decoder in
  `run-provenance.ts`, and `runProvenance` in `runtime.ts:441-480`): if any
  refuses unknown provenance keys, the changeset states that runs started
  with a requester are unreadable after a downgrade; otherwise it states that
  a downgrade ignores the field and files later approvals as the operator.

### Asks 2 and 3 (schedules)

- **D-S1. One ordered chain per fire.** `fireOne` becomes, in order:
  1. pass-level fence read (unchanged; a fenced pass calls neither the hook
     nor the claim);
  2. **plan** the occurrence (`planScheduleFire`, D-S9): which scheduled time
     fires now, which earlier occurrences catch-up drops, the successor
     `nextFireAt` with jitter; an invalid cron stays the existing
     `invalid-cron` failure with no claim;
  3. **target preflight**, pure and before the claim: target policy, depth
     check, target normalization. A refusal here keeps today's outcome
     (claim, then `failed` with the same reason), so existing tests hold;
  4. **catch-up skip write** when the plan drops occurrences (D-S10);
  5. **overlap** check for workflow and threadless agent targets (D-S7);
  6. **admission hook** (D-S6), only when preflight passed;
  7. **claim** (CAS), unchanged in shape, plus one-off completion (D-S3);
  8. post-claim exactly as today: preflight failure record, agent seam
     availability, `runCap(input)` (D-S12), `prepareDispatch`, start with the
     `schedule` origin field (D-S5).
  Rationale: every check that can refuse without starting work runs before
  the claim, so a refusal is recorded as a deliberate `skipped` occurrence
  instead of a consumed fire, while the claim stays the single dedup gate.
  Overlap runs before admission because it is Flowsafe's own deterministic
  rule and saves a host call for a fire that would be skipped anyway.
  Rejected: moving target policy before the claim with a new outcome, because
  it changes the recorded outcome of existing refusals for no gain.
- **D-S2. Extend Mastra's types by intersection, not by fork.** Flowsafe
  exports `FlowsafeSchedule = Schedule & ScheduleExtensions` and
  `FlowsafeScheduleUpdate = ScheduleUpdate & …`, exactly as `creatorRole`
  rides today. No `@mastra/core` release is needed. New state lives in new
  nullable columns added by `#ensureScheduleColumns` (no D1 migration file;
  the first `init()` adds them, as it did for `deletionRequestedAt`).
  Columns: `at INTEGER`, `completedAt INTEGER`, `admissionRefusals INTEGER
  NOT NULL DEFAULT 0`, `heldFireAt INTEGER`, `nominalFireAt INTEGER`,
  `firePolicy TEXT` (JSON `{ overlapPolicy?, catchUp?, jitterMs? }`). Scalar
  columns hold the state the CAS predicates read; the policy is one JSON
  column because no SQL predicate reads it and one column needs one `ALTER`.
- **D-S3. A completed one-off is `paused` plus `completedAt`, not a new
  `ScheduleStatus` member.** The brief suggests a `completed` status.
  `ScheduleStatus` is Mastra's `'active' | 'paused'` union; widening it needs
  a Mastra release or an unsound cast, and every consumer `switch` over it
  would break. `paused` already means "will not fire"; `completedAt` (epoch
  ms of the claim) distinguishes retired from user-paused. The claim of a
  one-off sets `status = 'paused', completedAt = actualFireAt` in the same CAS
  `UPDATE`, so a duplicate delivery or a second pass cannot claim it again.
  `resume` of a row with `completedAt` answers `409` reason
  `schedule-completed`; `update` with a new `at` or `cron` clears
  `completedAt`, sets `status = 'active'` and recomputes `nextFireAt`; an
  `update` of metadata alone leaves it completed; `update` with `status:
  'active'` and no new timing answers `409` `schedule-completed`. Views gain
  `completedAt`. Rejected: deleting the row after the fire (loses trigger
  history, races the next claim, which is the brief's complaint).
- **D-S4. `at` accepts an absolute instant, or a local date-time resolved by
  croner.** `at` is epoch milliseconds (safe integer), an ISO 8601 string with
  `Z` or an offset (`Date.parse`), or an ISO 8601 local date-time without an
  offset, which requires `timezone` and is resolved with
  `computeNextFireAt(at, { timezone, after: now })` from `@mastra/core/workflows`
  (croner's one-shot ISO pattern). Flowsafe does not convert time zones itself.
  A local time that croner cannot resolve (a DST gap) is refused `400`
  `at-nonexistent-local-time`; a repeated local time resolves to croner's
  first occurrence (the earlier instant). Exactly one of `cron` and `at`
  (`400` `schedule-timing-ambiguous` for both or neither). `at - now <
  minFireIntervalMs` → `400` `at-too-soon`; `at <= now` → `400` `at-in-past`;
  `at - now > SCHEDULE_AT_MAX_HORIZON_MS` (366 days) → `400`
  `at-beyond-horizon`. A one-off row stores `cron = ''` (the column is
  `NOT NULL`; an empty string is Mastra-type-valid and no cron path reads it
  for a row with `at`), `at`, `nextFireAt = at`, and its `timezone` only when
  given. `jitterMs` and `catchUp` with `at` are refused (`400`
  `jitter-not-applicable`, `catch-up-not-applicable`); `overlapPolicy` is
  allowed. A one-off whose `at` passed during downtime fires once, late, on
  the next pass.
- **D-S5. Schedule origin snapshot.** At claim time the tick builds
  `ScheduleOrigin = { id, owner?: { kind, id }, creatorRole?, metadata?,
  scheduledFireAt, timing: 'cron' | 'at' }`. `owner` is the schedule's
  registered resource owner, read through an optional
  `ownership?: Pick<ResourceOwnershipStore, 'owner'>` tick option (absent:
  `owner` omitted; Mastra's unused `ownerType`/`ownerId` are copied as
  `ownerType`/`ownerId` when set). `metadata` is the row's metadata, already
  bounded at create. The snapshot is written once into the claimed trigger's
  `metadata.scheduleOrigin`, passed read-only as `schedule` on
  `ScheduleTickStartInput`, `ScheduleTickStartAgentInput` and (by extension)
  `ScheduleTickSignalAgentInput`, and to the admission hook and run cap.
  **Write-once in storage:** `recordTrigger` keeps an existing row's
  `metadata.scheduleOrigin` over whatever the new metadata carries (B/A-S2),
  so every tick settle path keeps it without each call site remembering, and
  a later schedule `update` cannot alter an earlier fire's record. **Run →
  origin:** `RunScheduleDispatch` is not extended (its strict lifecycle parser
  would need a stored-shape change and rollback handling); instead
  `D1SchedulesStorage.getTrigger(scheduleId, triggerId)` reads one trigger by
  id in any outcome, and the docs say: a run's `scheduleDispatch.dispatchId`
  is its trigger id. The target side gets an optional
  `ScheduleStartSource.resolveScheduleOrigin(scheduleId, dispatchId, runId)`
  that returns the claimed trigger's snapshot, rather than adding `metadata`
  to `ScheduleSource*Target`, because `resolveScheduleStartOwner` compares
  target fields and a target is not where schedule metadata lives. The key
  `scheduleOrigin` is tick-owned trigger metadata; no caller writes trigger
  metadata, and `requestContext` stays stripped of reserved keys as today.
- **D-S6. Admission hook.** `ScheduleTickOptions.admit?: (input:
  ScheduleAdmissionInput) => ScheduleAdmission | Promise<ScheduleAdmission>`
  with `admitTimeoutMs?` (default 5 000, positive safe integer). Called after
  preflight and overlap, before the claim. Refusal `{ admit: false, reason,
  pause?, retryAt? }` (reason: 1–64 chars of `[a-z0-9._:-]`, else treated as
  `admission-invalid-reason`) → one `skipScheduleFire` write: trigger
  `skipped`, `runId: null`, metadata `{ reason: 'admission-refused',
  admissionReason, refusedAt, retryAt?, paused?, scheduleOrigin }`; audit
  `schedule.fire` `skipped` with `reason: 'admission-refused:<reason>'`;
  counted in `skipped`; `runCap` and the start seams are not called. Effects
  on the row, in the same CAS write: cron → `nextFireAt` = plan successor,
  `admissionRefusals = 0`; one-off → `status = 'paused'`, `completedAt =
  at` (retired with the refusal recorded); `pause: true` → `status = 'paused'`
  (cron and one-off; a one-off paused this way is not completed);
  `retryAt` (number, `> at` and `<= at + 86 400 000`, and for cron `<` the
  plan successor's nominal time, else ignored and treated as a plain refusal)
  → `nextFireAt = retryAt`, `admissionRefusals + 1`; when that would exceed
  `SCHEDULE_ADMISSION_MAX_RETRIES` (10) the row is paused instead and the
  trigger metadata says `retryExhausted: true`. A hook that throws, times out
  or returns a malformed value → the same write with `admissionReason:
  'admission-unavailable'` and `retryAt = at + 60 000` (bounded by the same
  retry limit and cron successor rule), so a host outage defers a one-off
  instead of retiring it. An admitted claim resets `admissionRefusals` to 0.
  Rejected: running the hook after the claim (the brief's point: the claim
  consumes the fire); a refusal recorded as `failed` (it is deliberate).
- **D-S7. Overlap policy.** `overlapPolicy: 'allow' | 'skip' | 'queue_one'`.
  **Absent means `allow`**, today's behavior. The brief says both "default
  `skip`" and "absent fields keep today's behavior exactly"; today the tick
  starts regardless of an active run, so a `skip` default would silently
  change every existing schedule on upgrade. Views show the effective value.
  Applies to workflow and threadless agent targets; a threaded agent target
  already has Mastra's `ifActive` policy, so a non-`allow` value on one is
  refused `400` `overlap-policy-not-applicable`. Active-run test: the store's
  newest trigger of the schedule whose outcome is `published` or `deferred`
  (new `latestDispatchedTrigger(scheduleId)`), its `metadata.dispatchRef`
  (kept on `published` rows from this release on, B/A-S3), then
  `options.status(ref)`: a status in `running | suspended | waiting | pending
  | paused` is active; `undefined` is not active; a `deferred` trigger or a
  throwing lookup counts as active (fail closed). A `published` row from an
  earlier version has no `dispatchRef`; it counts as not active (documented).
  `skip` + active → `skipScheduleFire` with reason `overlap`, row advances.
  `queue_one` + active + `heldFireAt` null → `holdScheduleFire`: CAS
  `nextFireAt` to the successor and `heldFireAt = scheduledFireAt`, no trigger
  row yet. `queue_one` + active + held already → `skip` with reason `overlap`.
  `listDueSchedules` also returns active rows with `heldFireAt IS NOT NULL`
  (B/A-S4); for such a row the tick re-checks the active run; when it has
  ended it claims the held fire with a CAS on `heldFireAt` (`claimScheduleFire`
  with `held: true`: `SET heldFireAt = NULL … WHERE heldFireAt = ?`) whose
  trigger has `scheduledFireAt = heldFireAt` and `metadata.heldFrom`, then
  dispatches normally. A held fire is released (`heldFireAt = NULL`) by
  `pause`, `update` of timing, and delete. The previous run's status read is
  one lookup per due or held schedule per pass, bounded by `limit`.
- **D-S8. Jitter.** `jitterMs` integer, `0 <= jitterMs <=
  SCHEDULE_JITTER_MAX_MS` (900 000) and strictly below the cron's sampled
  interval from `checkFireRate`, else `400` `jitter-out-of-range`. Offset =
  FNV-1a 32-bit of `${scheduleId}\u0000${nominalFireAt}` modulo `jitterMs`
  (`scheduleJitterOffset`, exported; not a security primitive, so a plain
  hash is fine). The claim stores `nextFireAt = nominal + offset` and
  `nominalFireAt = nominal` for an on-time successor; a catch-up replay
  successor (already late) gets no jitter. The offset is also clamped below
  the next nominal occurrence. The trigger's `scheduledFireAt` is the nominal
  time; `metadata.jitterOffsetMs` records the offset.
- **D-S9. One pure planner.** New module `schedules/fire-plan.ts` with
  `planScheduleFire(schedule, at)` (tick) and `previewScheduleFires(schedule,
  { after, count })` (router and hosts), both over `computeNextFireAt`, so
  the preview and the tick agree by construction. The DST rule is croner's:
  a cron occurrence in a gap is skipped, one in an overlap fires once at the
  first occurrence; the docs state it and CP-S5's tests pin it in two zones.
- **D-S10. Catch-up.** `catchUp: { maxMissed, windowMs }`, `0 <= maxMissed
  <= 10`, `60 000 <= windowMs <= 86 400 000`, else `400`
  `catch-up-out-of-range`. Absent: today's behavior exactly (fire the stored
  occurrence once, advance past now, record nothing for the gap). Present:
  the planner enumerates occurrences from the stored nominal time to `at`
  (at most 1 500 steps; beyond that the row is planned as absent catch-up and
  logged `schedule-catch-up-enumeration-capped`); keeps the latest
  `maxMissed + 1` occurrences newer than `at - windowMs`; the oldest kept one
  fires now. Every older occurrence is recorded by one `skipScheduleFire`
  write (one trigger row, reason `catch-up-exceeded`, metadata
  `{ skippedCount, firstScheduledFireAt, lastScheduledFireAt }`) that moves
  `nextFireAt` to the first kept occurrence, then the normal chain fires it.
  The claim's successor is the next kept occurrence (so the next pass replays
  it) or the first occurrence after `at`. One fire per schedule per pass;
  each replay has its own trigger, its own `scheduledFireAt`, and the CAS on
  `nextFireAt` is the dedup for a duplicate delivery. Replays pass the whole
  chain, so `overlapPolicy: 'skip'` drops a replay while the previous replay
  runs (documented). The window is measured at each pass.
- **D-S11. Preview.** `GET {basePath}/:id/preview?count=N` (`N` 1–50,
  default 10, else `400` `count-invalid`), same read authorization as `get`.
  Response `{ scheduleId, status, completed, fires: [{ scheduledFireAt,
  fireAt }] }`; a paused or completed schedule returns `fires: []`; a one-off
  returns its single `at`; `fireAt` includes the deterministic jitter.
  `previewScheduleFires` is exported for hosts.
- **D-S12. Run cap input.** `ScheduleTickRunCap = (input:
  ScheduleRunCapInput) => boolean | Promise<boolean>` where the input is
  `{ schedule: ScheduleOrigin, target: ScheduleAdmissionTarget, dispatchId }`.
  A zero-argument function stays assignable. Reason stays `run-capped` (the
  brief's `run_cap` would break consumers matching today's string). Rejected:
  `maxUnattendedRuns` on the tick, because Flowsafe has no deployment-wide
  count of active unattended runs and building one is a second run index.

## Before → after

### B/A-1. Start provenance (`runtime.ts:1846-1862` and resume `:3698-3716`)

Before (start): `provenance = { version: 2, startToken, attemptToken,
resumeCounts: [], requestedBy?, requestedByKind?, startIdentity? }`.

After (start): the same plus `...(options.runRequester ? { runRequester: {
id, kind } } : {})`; `captureStartRunOptions` validates it (D-1.4) and does
**not** compare it with `startIdentity` (the owner checks stay on
`requestedBy`).

Before (resume): new provenance = stored fields with `requestedBy:
requester, requestedByKind: requesterKind`.

After (resume): the same, plus `runRequester` copied from the stored
provenance whatever the resume's requester. No resume input can set it.

### B/A-2. Approval attribution (`approval-bridge.ts:189-193`, `:261`, `:529`)

Before: `requestedBy` (argument), `requestedByKind: summary.requestedBy ===
requestedBy ? (summary.requestedByKind ?? 'human') : 'human'`.

After: `const requester = approvalRequesterFor(summary, requestedBy)` and
`requestedBy: requester.id, requestedByKind: requester.kind`, where
`approvalRequesterFor` returns `summary.runRequester` when present and the
existing derivation otherwise. `resumeRunWithRequeue` and
`reconcileApprovalsForSummary` read the same helper ahead of their own
fallbacks.

### B/A-S1. `fireOne` order (`tick.ts:1370-1773`)

Before: compute successor → mint ids → claim → target policy → depth →
normalize → seam availability → `runCap()` → prepare → start.

After:

```
plan = planScheduleFire(schedule, at)            // invalid cron: failed, return (as today)
preflight = targetPreflight(schedule)            // pure; no write
if plan.dropped: skipScheduleFire(catch-up-exceeded) → expected = plan.fire.nominal (or lost)
origin = buildOrigin(schedule, plan.fire)        // reads ownership.owner when wired
if preflight.ok && policy != allow && unthreaded:
    active = previousRunActive(schedule)
    if active: skip → skipScheduleFire(overlap); queue_one → hold or skip; return
if preflight.ok && options.admit:
    decision = await withDeadline(admit(input), admitTimeoutMs)
    if refused/unavailable: skipScheduleFire(admission-refused, …); return
claim (one-off: status paused + completedAt; held: clear heldFireAt; reset admissionRefusals)
if !preflight.ok: record failed with preflight.reason (as today); return
… seam availability, runCap(input), prepareDispatch, start({ …, schedule: origin })
```

Every pre-claim write is a CAS on the same `nextFireAt` (and `heldFireAt`
for a held claim) the claim uses; a lost CAS counts `lost` and audits
`lost: concurrent-claim` as today.

### B/A-S2. `recordTrigger` keeps `scheduleOrigin` (`schedules-d1.ts:1587-1612`)

Before: `INSERT OR REPLACE … SELECT ?, …, ?10 WHERE EXISTS (schedule)`.

After: the metadata expression is
`CASE WHEN prior.origin IS NOT NULL THEN json_set(COALESCE(?10, '{}'),
'$.scheduleOrigin', json(prior.origin)) ELSE ?10 END` with `prior` a scalar
subquery `(SELECT CASE WHEN json_valid(metadata) THEN json_extract(metadata,
'$.scheduleOrigin') END FROM triggers WHERE id = ?1)`. A new row keeps the
caller's metadata as given.

### B/A-S3. `recordPublished` keeps `dispatchRef` (`tick.ts:1487-1508`)

Before: `metadata: triggerMetadata()`. After: `metadata: triggerMetadata({
dispatchRef: dispatch })` for workflow and threadless agent publishes (the
ref built before `prepareDispatch`), so D-S7 can read the run it started.

### B/A-S4. `listDueSchedules` (`schedules-d1.ts:999-1013`)

Before: `WHERE status = 'active' AND deletionRequestedAt IS NULL AND
nextFireAt <= ? ORDER BY nextFireAt ASC`.

After: `WHERE status = 'active' AND deletionRequestedAt IS NULL AND
(nextFireAt <= ?1 OR heldFireAt IS NOT NULL) ORDER BY CASE WHEN nextFireAt <=
?1 THEN nextFireAt ELSE heldFireAt END ASC`. The existing `(status,
nextFireAt)` index still serves the common case; held rows are few.

### B/A-S5. One-off claim (`claimScheduleFire`, `schedules-d1.ts:1213-1270`)

Before: `SET nextFireAt = ?13, lastFireAt = ?14, lastRunId = ?15, updatedAt =
?16 WHERE id = ?17 AND nextFireAt = ?18 AND status = 'active' …`.

After: `ScheduleFireClaim` gains `complete?: true` and `held?: true`. With
`complete`, the `SET` adds `status = 'paused', completedAt = ?14`; with
`held`, the `SET` is `heldFireAt = NULL, lastFireAt, lastRunId, updatedAt`
and the predicate is `heldFireAt = ?18` instead of `nextFireAt = ?18`. Every
claim adds `admissionRefusals = 0`. The trigger insert is unchanged.

## Public API

All additive; Flowsafe is pre-1.0, so each is a minor bump.

Run requester (`@proofoftech/flowsafe/host-kit` and `/do-runner`, where
their `index.ts` files export the neighbouring types):

```ts
export interface RunRequester {
  readonly id: string;                                  // isExecutionPrincipalId
  readonly kind: Exclude<ExecutionPrincipalKind, 'system'>;
}
export type RunRequesterResolver = (
  context: ActorContext,
  request: Request,
  target: { readonly workflowId: string },
) => RunRequester | undefined | Promise<RunRequester | undefined>;
// CreateRunRouterOptions gains:
//   resolveRunRequester?: RunRequesterResolver;
//   runRequesterRoles?: readonly ApprovalRole[];        // default ['admin', 'operator']
// RunStartInput gains:   runRequester?: RunRequester;
// StartRunOptions gains: runRequester?: RunRequester;
// RunSummary gains:      runRequester?: RunRequester;
export const RUN_REQUESTER_HEADER = 'x-flowsafe-run-requester';
```

Behavior change: a `POST /runs` body with `runRequester`, `requestedBy` or
`requestedByKind` now answers `400` instead of being ignored (changeset
states it).

Schedules (`@proofoftech/flowsafe/schedules`, re-exported where `index.ts`
re-exports today):

```ts
export type ScheduleOverlapPolicy = 'allow' | 'skip' | 'queue_one';
export interface ScheduleCatchUp { readonly maxMissed: number; readonly windowMs: number }
export interface ScheduleExtensions {
  readonly at?: number;
  readonly completedAt?: number;
  readonly overlapPolicy?: ScheduleOverlapPolicy;
  readonly catchUp?: ScheduleCatchUp;
  readonly jitterMs?: number;
  readonly heldFireAt?: number;
  readonly nominalFireAt?: number;
  readonly admissionRefusals?: number;
}
export type FlowsafeSchedule = Schedule & ScheduleExtensions;
export type FlowsafeScheduleUpdate = ScheduleUpdate & {
  at?: number | null; completedAt?: null; heldFireAt?: null;
  overlapPolicy?: ScheduleOverlapPolicy | null; catchUp?: ScheduleCatchUp | null; jitterMs?: number | null;
};
export interface ScheduleOrigin {
  readonly id: string;
  readonly owner?: { readonly kind: ExecutionPrincipalKind; readonly id: string };
  readonly creatorRole?: ApprovalRole;
  readonly ownerType?: string;
  readonly ownerId?: string;
  readonly metadata?: Readonly<Record<string, unknown>>;
  readonly scheduledFireAt: number;
  readonly timing: 'cron' | 'at';
}
export type ScheduleAdmissionTarget =
  | { readonly kind: 'workflow'; readonly workflowId: string }
  | { readonly kind: 'agent'; readonly agentId: string; readonly threadId?: string };
export interface ScheduleAdmissionInput {
  readonly schedule: ScheduleOrigin;
  readonly target: ScheduleAdmissionTarget;
  readonly dispatchId: string;
  readonly deploymentTag?: string;
}
export type ScheduleAdmission =
  | { readonly admit: true }
  | { readonly admit: false; readonly reason: string; readonly pause?: boolean; readonly retryAt?: number };
export type ScheduleAdmissionHook = (input: ScheduleAdmissionInput) => ScheduleAdmission | Promise<ScheduleAdmission>;
export interface ScheduleRunCapInput { readonly schedule: ScheduleOrigin; readonly target: ScheduleAdmissionTarget; readonly dispatchId: string }
export type ScheduleTickRunCap = (input: ScheduleRunCapInput) => boolean | Promise<boolean>; // widened
export interface ScheduleFirePreview { readonly scheduledFireAt: number; readonly fireAt: number }
export function previewScheduleFires(schedule: FlowsafeSchedule, options: { after: number; count: number }): ScheduleFirePreview[];
export function planScheduleFire(schedule: FlowsafeSchedule, at: number): ScheduleFirePlan; // shape in CP-S5
export function scheduleJitterOffset(scheduleId: string, nominalFireAt: number, jitterMs: number): number;
export const SCHEDULE_AT_MAX_HORIZON_MS = 31_622_400_000; // 366 days
export const SCHEDULE_JITTER_MAX_MS = 900_000;
export const SCHEDULE_CATCH_UP_MAX_MISSED = 10;
export const SCHEDULE_CATCH_UP_MAX_WINDOW_MS = 86_400_000;
export const SCHEDULE_ADMISSION_MAX_RETRIES = 10;
```

Changed members: `ScheduleTickOptions` gains `admit?`, `admitTimeoutMs?`,
`ownership?`; `ScheduleTickStartInput` and `ScheduleTickStartAgentInput` gain
`readonly schedule: ScheduleOrigin`; `ScheduleTickStore.listDueSchedules`
returns `FlowsafeSchedule[]` and gains optional `skipScheduleFire`,
`holdScheduleFire`, `latestDispatchedTrigger` (a store without them refuses a
fire that needs them with `skipped` reason `<feature>-unsupported`, fail
closed); `ScheduleFireClaim` gains `complete?` and `held?`;
`ScheduleStartSource` gains optional `resolveScheduleOrigin`;
`D1SchedulesStorage` gains `getTrigger`, `skipScheduleFire`,
`holdScheduleFire`, `latestDispatchedTrigger`; `ScheduleOperation` gains
`'preview'` (a consumer `switch` over it must add the member: called out in
the changeset). No type is removed; `ScheduleStatus` is unchanged.

## Reuse map

| Need | Reuse | Path |
| --- | --- | --- |
| Extension columns and fields | `creatorRole`/`deletionRequestedAt` pattern: `#ensureScheduleColumns`, `rowToSchedule` extension, `mutationScheduleRow` type lists | `schedules/schedules-d1.ts` |
| Fenced CAS writes | `#prepareMutation`, `#executeMutation`, `scheduleMutationGuard` with operation `'fire'` | same |
| Trigger settle + audit + counters | `settleTrigger`, `recordUndispatched`, `auditOrLog`, `triggerMetadata` | `schedules/tick.ts` |
| Next fire, cron validation, DST | `computeNextFireAt`, `validateCron` (`@mastra/core/workflows`), `nextFireOrReject`, `checkFireRate` | `schedules/router.ts` |
| Run status | `options.status` (`ScheduleTickStatus`) and the non-terminal set in `do-runner/run-terminal-state.ts:72` | — |
| Registered owner | `ResourceOwnershipStore.owner('schedule', id)` | `approval-api/resource-ownership.ts` |
| Numeric option validation | `positiveSafeInteger`, `nonnegativeSafeInteger` | `numeric-config.ts` |
| Metadata bounds | `metadataOrReject` | `schedules/router.ts:463` |
| Deadline on a host call | the timeout helper the tick or host-kit already uses for host seams; if none exists, `Promise.race` with a cleared `setTimeout` inside `tick.ts` | — |

| Requester id and kind validation | `isExecutionPrincipalId`, `isExecutionPrincipalKind` | `approval-api/principal-identity.ts` |
| Internal header channel and inbound refusal | `EXECUTION_PRINCIPAL_HEADER` stamping and the refused-header list | `host-kit/do-run-topology.ts:249`, `approval-api/actor-context.ts:311-321` |
| Provenance capture and carry | `captureStartRunOptions`, `#requestContextFor`, resume provenance build | `do-runner/runtime.ts` |
| Self-decision and cross-gate checks | unchanged; tests extend them | `approval-api/service.ts:548-632` |

## Out of scope

- The consumer-owned fleet package release: its source is not in this repository.
- A `completed` member of `ScheduleStatus` (D-S3) and any `@mastra/core`
  change (D-S2).
- Extending `RunScheduleDispatch` with the origin (D-S5 gives the read path).
- `maxUnattendedRuns` and any deployment-wide active-run count (D-S12).
- Converting local times in Flowsafe's own code (D-S4 delegates to croner).
- Multiple replays per schedule in one pass (D-S10 replays one per pass).
- Changing the outcome of today's post-claim refusals (D-S1 step 3).

## Verification

CI on every pull request to `dev`: workflow `.github/workflows/ci.yml`, job
`verify-core` (Install, `.github` checks, Lint, Typecheck, Test, Build, Node
tools, documentation checks, API docs, release order and publish invocation
checks, packed surfaces, `spike:verify`) and the aggregate required job
`verify`; `mastra-compat` is a non-blocking canary (it failed throughout wave
1; do not treat its failure as this wave's). Every test below runs inside
`verify-core`'s `Test` step. No checkpoint needs a command CI does not run.

Risk lane (independent risk review before merge): CP-R1a and CP-R1b (authorization:
separation of duties and a new trust boundary on run start), CP-S3
(authorization: a host refusal must never start a run, and a failing hook
must fail closed). The other checkpoints change scheduling state but delete
nothing, settle nothing and touch no secret.

### Acceptance → test map

File paths under `packages/flowsafe/src/`.

| Brief item | Test (file → what it asserts) |
| --- | --- |
| Operator starts on behalf of a human; human refused; another eligible principal decides | `host-kit/run-router.test.ts` (`createRunRouter — POST /runs`, beside "the starting actor cannot decide the approval their own start queued") → resolver returns `{ id: 'member-1', kind: 'human' }` for an `operator` actor; the suspended start files an approval with `requestedBy: 'member-1'`, `requestedByKind: 'human'`; `member-1` (role `reviewer`) gets `403` with the separation-of-duties error; `reviewer-2` approves; the operator, not the member, owns the run (status read as the member answers `404`) |
| Approvals filed after a resume | same file or `host-kit/approval-bridge.test.ts` → a two-gate workflow: gate B is filed with the same `runRequester`; `member-1` refused at B; gate A's decider refused at B by the cross-gate check; a third reviewer decides B |
| Timeout resume keeps it | `do-runner/durable-object.test.ts` beside `:4978` → after a suspension-deadline resume the summary still has `runRequester` |
| Start without a requester | `run-router.test.ts` → no resolver, and a resolver returning `undefined`: approval `requestedBy` is the starting actor, as the existing test asserts |
| Override without host authorization | `run-router.test.ts` → body `requestedBy`, `requestedByKind` or `runRequester`: `400`, nothing started; an inbound `x-flowsafe-run-requester` header: refused by the actor resolver (`approval-api/actor-context.test.ts`); a `builder` actor whose resolver returns a requester: `403` `run-requester-not-permitted`; resolver returning kind `system` or a 201-character id: `400` `run-requester-invalid`; resolver throwing: `503`, nothing started |
| Idempotent replay | `run-router.test.ts` (`createRunRouter — idempotent start`) → second call with the same key and a different resolved requester returns the original run with the original `runRequester` |
| Schedule start unchanged | `durable-object.test.ts` beside `:2434` → a scheduled start has no `runRequester` |
| Provenance and owner checks | `do-runner/runtime.test.ts` → start with `runRequester` different from `startIdentity.owner` succeeds; `requestedBy` still equals the owner; resume with a decider keeps `runRequester` and moves `requestedBy` (beside `:4108`); `do-runner/run-provenance.test.ts` → decoders accept the field and refuse a malformed one |

| Brief item | Test (file → what it asserts) |
| --- | --- |
| One-off create, workflow and agent | `schedules/router.test.ts` (`createScheduleRouter — create`) → `at` as epoch ms, ISO with offset, and local ISO + `timezone` accepted; view has `at`, `nextFireAt === at`, `cron === ''`; both/neither/past/too-soon/beyond-horizon refused `400` with `schedule-timing-ambiguous`, `at-in-past`, `at-too-soon`, `at-beyond-horizon`; local ISO without `timezone` refused |
| One-off DST, two zones | same file, `now` fixed at `2027-01-01T00:00:00Z` → `America/New_York` `2027-03-14T02:30` and `Europe/Berlin` `2027-03-28T02:30` refused `at-nonexistent-local-time`; `America/New_York` `2027-11-07T01:30` resolves to `2027-11-07T05:30:00.000Z`, `Europe/Berlin` `2027-10-31T02:30` to `2027-10-31T00:30:00.000Z` (first occurrence) |
| One-off fires once, retires, keeps history | `schedules/schedules-d1.test.ts` and `schedules/tick.test.ts` → one start; row `status: 'paused'`, `completedAt` set; `listTriggers` returns the `published` trigger; second pass `due: 0` |
| One-off duplicate delivery and crash | `tick.test.ts` → two ticks over one store claiming the same `at`: one claim, one trigger, one `start`; claim then `start` throwing an indeterminate error: trigger stays `deferred`, reconciled as for cron, no second claim |
| One-off update and resume | `router.test.ts` (`mutations`) → completed row + `PATCH { at }` → `active`, fires once more; `POST resume` on completed → `409` `schedule-completed`; `PATCH { metadata }` keeps it completed |
| Origin on start, trigger and run | `tick.test.ts` → `start` input `schedule` equals the trigger's `metadata.scheduleOrigin` (id, owner from an `ownership` stub, creatorRole, metadata, scheduledFireAt, timing); `getTrigger(scheduleId, dispatchId)` after `published` returns it; `resolveScheduleOrigin` returns it while deferred |
| Origin is write-once | `schedules-d1.test.ts` → `recordTrigger` with metadata lacking or replacing `scheduleOrigin` keeps the stored one; `updateSchedule` of metadata after a fire leaves the earlier trigger unchanged |
| Oversized/too-deep metadata | existing create refusals still pass (no new test) |
| Admission refusal on cron | `tick.test.ts` (new `describe('schedule admission')`) → one `skipped` trigger with `admissionReason` and `refusedAt`, one audit event `skipped` / `admission-refused:<reason>`, `start` and `runCap` spies not called, row `active` with `nextFireAt` advanced, next admitted pass starts normally |
| `pause: true` | same → row `paused`, next pass does not list it |
| `retryAt` and the retry limit | same → `nextFireAt === retryAt`, `admissionRefusals` increments; the eleventh consecutive refusal pauses the row with `retryExhausted: true`; an admitted claim resets the count |
| Hook throws / times out | same with fake timers → `admission-unavailable`, `retryAt = at + 60000`, no start, the other due schedules in the pass still fire |
| One-off refused | same → row retired (`completedAt`) with the refusal trigger; with `retryAt`, stays active and due at `retryAt` |
| Run cap interaction | same → refused fire: `runCap` not called; admitted fire with `runCap` returning false: `skipped` / `run-capped` as today; `runCap` receives `{ schedule, target, dispatchId }` |
| Fence | `tick.test.ts` (`createScheduleTick and the deployment execution fence`) → fenced pass: `admit` and claim spies never called |
| Overlap `skip` / `queue_one` / `allow` | `tick.test.ts` (new `describe('schedule overlap policy')`) with a `status` stub per run → previous run active, completed during hold, failed; `skip` records `overlap`; `queue_one` holds then fires the held time with `metadata.heldFrom`, and a further due occurrence while held is `skipped` / `overlap`; `allow` starts; duplicate pass over one scheduled time yields one start under each policy; threaded agent target with `skip` refused at create |
| Catch-up | `schedules/fire-plan.test.ts` and `tick.test.ts` → 15-minute cron, 3-hour outage (12 missed): `maxMissed` 0 fires the latest only and records one `catch-up-exceeded` row with `skippedCount: 11`; `maxMissed` 2 replays three distinct scheduled times over three passes; `maxMissed` 20 refused at create (bound 10); each replay has its own trigger id and run id; absent `catchUp` matches today's single fire with no skip row |
| Jitter | `fire-plan.test.ts` → same id and time give the same offset across calls; offsets in `[0, jitterMs)`; 1 000 ids spread over at least 8 of 10 equal buckets; tick stores `nominalFireAt` and `scheduledFireAt` is nominal |
| Preview and DST | `fire-plan.test.ts` and `router.test.ts` → next 10 fires of `30 2 * * *` in `America/New_York` and `Europe/Berlin` across the March 2027 change skip the gap day's 02:30; `30 1 * * *` in `America/New_York` on 2027-11-07 fires once at `05:30Z`; paused and completed return `fires: []`; `count` 0 and 51 refused |
| Validation | `router.test.ts` → invalid `overlapPolicy`, `catchUp` out of range, `jitterMs` above bound or not below the interval refused with their reasons; an untouched schedule reads `overlapPolicy: 'allow'` with no `catchUp` and no `jitterMs` |
| Compatibility | every existing `tick.test.ts`, `router.test.ts` and `schedules-d1.test.ts` case passes unchanged (a zero-argument `runCap` included) |

## Checkpoints

Each checkpoint is one writer, one worktree from `origin/dev`, one branch, one
pull request to `dev`, one changeset. Writer-facing rule repeated in each:
**Public repository: never name the requesting host, its products, tenants,
organizations, runs, intents, invocations, accounts, URLs, incident dates or
secrets in code, comments, tests, changesets, commits or pull request text;
say "a host" or "a consumer".**

Order and parallelism: CP-R1a, then CP-R1b; both are independent of every
schedule checkpoint and may run at the same time as them. CP-S1 first among the schedule checkpoints. CP-S2 after
CP-S1. CP-S3 and CP-S5 after CP-S2, in parallel (CP-S3 touches `tick.ts`,
CP-S5 touches `router.ts` and the new `fire-plan.ts`). CP-S4 after CP-S3.
CP-S6 after CP-S4 and CP-S5. Docs: each checkpoint adds its own subsection
under `docs/durable-agents.md` "Add schedules"; a later checkpoint rebases
over an earlier one's subsection (restack by rebasing its own branch and
`git push --force-with-lease`).

### CP-R1a: Run requester in provenance and the run object (R1)

- Package `@proofoftech/flowsafe`. Risk lane: **yes** (authorization).
  Parallel-safe: yes with every schedule checkpoint (no shared file).
- Files: new `do-runner/run-requester.ts` (`RunRequester`,
  `RUN_REQUESTER_HEADER`, `encodeRunRequester`, `decodeRunRequester`,
  `isRunRequester`), `do-runner/runtime.ts` (`StartRunOptions.runRequester`,
  capture/validate, provenance write, resume carry, summary projection,
  `RunSummary.runRequester`), `do-runner/run-provenance.ts` (decoders accept
  the optional field), `do-runner/durable-object.ts` (read the header on
  `POST /runs` only after the principal header decodes; pass to
  `runtime.start`; never read it from the body), `host-kit/do-run-topology.ts`
  (stamp the header from `RunStartInput.runRequester`), `host-kit/run-router.ts`
  (`RunStartInput.runRequester` type only), `approval-api/actor-context.ts`
  (refuse the header inbound), `do-runner/index.ts`, tests in
  `runtime.test.ts`, `run-provenance.test.ts`, `durable-object.test.ts`,
  `actor-context.test.ts`.
- Implements D-1.1, D-1.4, D-1.5 (schedule part), D-1.6, B/A-1.
- Changeset `.changeset/flowsafe-run-requester-provenance.md`, `minor`:
  "Runs record an optional `runRequester` (principal id and kind) supplied by
  the trusted host on start and carried unchanged across resumes; the run's
  owner and `requestedBy` stay the starting principal. `RunSummary` exposes
  it." plus D-1.6's rollback sentence.
- PR: `feat(flowsafe): record a host-supplied run requester in run provenance`.

### CP-R1b: Router option and approval attribution (R1)

- Risk lane: **yes** (authorization). Parallel-safe: no (after CP-R1a).
- Files: `host-kit/run-router.ts` (`resolveRunRequester`,
  `runRequesterRoles`, the forbidden fields, passing `runRequester` into
  `start` on keyed and unkeyed paths, the approval filing call at
  `:577-583`), `host-kit/approval-bridge.ts` (`approvalRequesterFor` and
  B/A-2), `host-kit/index.ts`, tests in `run-router.test.ts` and
  `approval-bridge.test.ts`, docs `docs/approval-system.md` (§ Create records
  at the trusted boundary, line 54, and § Enforce separation of duties) and
  `packages/flowsafe/README.md` if it documents `createRunRouter` options.
- Call-site enumeration for approval attribution (each classified):
  `run-router.ts:577-583` first filing — needs-same-fix (pass
  `approvalRequesterFor(summary, actor.id).id` or let the bridge decide);
  `run-router.ts:559-561` keyed replay — needs-same-fix through the helper;
  `approval-bridge.ts:189-193` `queueApprovalForSuspension`, `:261`
  `resumeRunWithRequeue`, `:529` `reconcileApprovalsForSummary`, `:594-609`
  `reconcileApprovalsOnStatus` — needs-same-fix (helper);
  `agent-host/thread-host.ts:1772-1791` — safe-as-is (agent summaries carry
  no `runRequester`; the helper falls through to today's value);
  `durable-object.ts:1814-1830` deadline resume — safe-as-is (runtime carries
  the field, CP-R1a). The writer runs `git grep -n "requestedBy" -- packages/flowsafe/src`
  and classifies any other filing site the same way in the PR description.
- Implements D-1.2, D-1.3, D-1.5 (replay), B/A-2.
- Changeset `.changeset/flowsafe-run-requester-router.md`, `minor`:
  "`createRunRouter` takes `resolveRunRequester` and `runRequesterRoles`
  (default admin and operator), so a host that starts runs with an operator
  credential can name the human who asked for the run. Approvals for that run
  are filed with that requester on every gate, so the separation-of-duties
  check refuses that human. A start body naming `runRequester`,
  `requestedBy` or `requestedByKind` is now refused with `400`."
- PR: `feat(flowsafe): let a trusted host name the run requester for approvals`.

### CP-S1: Schedule storage extensions (R2)

- Package `@proofoftech/flowsafe`. Risk lane: no. Parallel-safe: yes with
  CP-R1a and CP-R1b; first schedule checkpoint.
- Files: `schedules/schedules-d1.ts` (columns of D-S2 in `CREATE TABLE` and
  `#ensureScheduleColumns`; `ScheduleRow`, `SCHEDULE_COLUMNS`,
  `mutationScheduleRow` type lists, `captureSchedule`, `captureSchedulePatch`
  accepting `FlowsafeScheduleUpdate`, `rowToSchedule` surfacing the
  extensions, `firePolicy` JSON encode/decode with validation that drops a
  malformed value to absent and logs `schedule-fire-policy-malformed`;
  B/A-S2, B/A-S4, B/A-S5; new `getTrigger`, `skipScheduleFire(skip)`,
  `holdScheduleFire(hold)`, `latestDispatchedTrigger(scheduleId)`; `pause`
  and timing `update` clear `heldFireAt`), `schedules/mutation-contract.ts`
  (`updateSchedule` takes `FlowsafeScheduleUpdate`), new
  `schedules/schedule-extensions.ts` (the types and constants of Public API
  that are not tick- or planner-specific), `schedules/index.ts`, tests in
  `schedules/schedules-d1.test.ts`.
- `skipScheduleFire(skip: { mutationEpoch?, scheduleId, expectedNextFireAt,
  newNextFireAt, status?: 'paused', completedAt?, admissionRefusals: number,
  trigger: ScheduleTrigger & { id; outcome: 'skipped' } }): Promise<boolean>`
  — one fenced batch, CAS like `claimScheduleFire`, insert the `skipped`
  trigger `WHERE changes() = 1`. `holdScheduleFire({ mutationEpoch?,
  scheduleId, expectedNextFireAt, newNextFireAt, heldFireAt, nominalFireAt?
  }): Promise<boolean>` — CAS with `AND heldFireAt IS NULL`, no trigger.
- Implements D-S2, D-S3 (storage part), D-S5 (storage part), B/A-S2, B/A-S4,
  B/A-S5.
- Changeset `.changeset/flowsafe-schedule-extensions.md`, `minor`: "The D1
  schedules domain adds nullable columns for one-off timing, completion,
  admission retries, held fires, jittered fire times and a fire policy, added
  on first use like `creatorRole`; no migration file is needed. A trigger's
  `metadata.scheduleOrigin` is write-once, `getTrigger` reads one trigger in
  any outcome, and `FlowsafeSchedule` extends Mastra's `Schedule` without
  changing `ScheduleStatus`."
- PR: `feat(flowsafe): extend schedule storage for one-off, held and policy state`.

### CP-S2: One-off schedules and schedule origin (R2)

- Risk lane: no. Parallel-safe: no (after CP-S1; touches `router.ts`,
  `tick.ts`).
- Files: `schedules/router.ts` (`at` in create and update allowlists and
  `buildCreateRow`/`buildUpdatePatch` per D-S4; resume of completed and of a
  past `at`, which answers `400` `at-in-past`; `toView` appends `at` and
  `completedAt` after Mastra's projection), `schedules/tick.ts`
  (`ScheduleOrigin` build, `ownership?` option, `schedule` on the start
  inputs, one-off branch in successor computation with `complete: true`,
  B/A-S3, `resolveScheduleOrigin` on `createScheduleStartSource`),
  `do-runner/schedule-source.ts` only if the structural interface needs the
  optional method, tests in `router.test.ts`, `tick.test.ts`,
  `schedules-d1.test.ts`; docs `docs/durable-agents.md` (one-off, origin,
  "run → trigger: `scheduleDispatch.dispatchId` is the trigger id").
- Implements D-S3, D-S4, D-S5, B/A-S3.
- Changeset `.changeset/flowsafe-one-off-schedules.md`, `minor`: "Schedules
  accept `at` instead of `cron` and fire once, then read `paused` with
  `completedAt`; `resume` refuses a completed schedule and `update` with new
  timing reactivates it. Start inputs carry a read-only `schedule` origin
  (id, registered owner, creator role, metadata, scheduled time, timing),
  which the claimed trigger keeps under `metadata.scheduleOrigin`."
- PR: `feat(flowsafe): one-off schedules and schedule origin at run start`.

### CP-S3: Admission hook before a schedule fire (R2)

- Risk lane: **yes** (authorization; fail-closed host refusal). Parallel-safe:
  with CP-S5 only.
- Files: `schedules/tick.ts` (`admit`, `admitTimeoutMs`, B/A-S1 steps 3 and
  6, `skipScheduleFire` use, reason validation, retry limit, the
  preflight split), `schedules/index.ts`, tests in `tick.test.ts` (new
  `describe('schedule admission')`), docs `docs/durable-agents.md`.
- Implements D-S1 (steps 3, 6, 7), D-S6.
- Changeset `.changeset/flowsafe-schedule-admission.md`, `minor`: "The
  schedule tick takes an optional `admit` hook that runs before a due fire is
  claimed. A refusal records one `skipped` trigger and audit event without
  starting a run or consulting the run cap, and can pause the schedule or ask
  for a bounded retry; a hook that throws or times out refuses with
  `admission-unavailable` and retries."
- PR: `feat(flowsafe): admit or refuse a schedule fire before its claim`.

### CP-S4: Overlap policy (R2)

- Risk lane: no. Parallel-safe: no (after CP-S3; `tick.ts`).
- Files: `schedules/tick.ts` (D-S7 check, hold and held-claim paths, held
  release on lost CAS), tests in `tick.test.ts` (new `describe('schedule
  overlap policy')`; seed `overlapPolicy` through the store until CP-S5's
  router validation lands), docs.
- Implements D-S7.
- Changeset `.changeset/flowsafe-schedule-overlap.md`, `minor`: "A schedule's
  `overlapPolicy` (`allow`, the default and today's behavior, `skip` or
  `queue_one`) decides a fire while the schedule's previous run is active,
  read from the run authority. Published triggers keep their `dispatchRef`."
- PR: `feat(flowsafe): schedule overlap policy`.

### CP-S5: Fire planner, preview and policy validation (R2)

- Risk lane: no. Parallel-safe: with CP-S3 and CP-S4 (no shared file).
- Files: new `schedules/fire-plan.ts` (`planScheduleFire`,
  `previewScheduleFires`, `scheduleJitterOffset`; `ScheduleFirePlan = {
  fire: { nominal: number }, dropped?: { count, first, last }, successor: {
  nominal: number, fireAt: number } | undefined }`, where `successor` is
  undefined for a one-off), new `schedules/fire-plan.test.ts`,
  `schedules/router.ts` (`overlapPolicy`, `catchUp`, `jitterMs` on create and
  update with D-S7/D-S8/D-S10 validation; `preview` operation and route;
  `toView` appends the effective policy), `router.test.ts`,
  `schedules/index.ts`, docs (preview, DST rule, jitter, catch-up).
- Implements D-S8 (offset), D-S9, D-S10 (planning), D-S11, router validation
  of D-S7.
- Changeset `.changeset/flowsafe-schedule-preview.md`, `minor`: "Schedules
  accept `overlapPolicy`, `catchUp` and `jitterMs`, and `GET
  /schedules/:id/preview?count=N` returns the next fire times with their
  deterministic jitter; `previewScheduleFires` is exported. Cron times follow
  croner's DST rule: an occurrence in a gap is skipped and one in a repeated
  hour fires once. `ScheduleOperation` gains `preview`."
- PR: `feat(flowsafe): schedule fire planner, preview and policy validation`.

### CP-S6: Catch-up, jitter and run-cap input in the tick (R2)

- Risk lane: no. Parallel-safe: no (after CP-S4 and CP-S5).
- Files: `schedules/tick.ts` (use `planScheduleFire` for successor and
  `nominalFireAt`; catch-up skip write; `runCap(input)`), tests in
  `tick.test.ts`, docs, `README.md` of the package only if it documents
  `runCap`.
- Implements D-S1 steps 2 and 4, D-S8 (tick part), D-S10 (tick part), D-S12.
- Changeset `.changeset/flowsafe-schedule-catch-up.md`, `minor`: "After
  downtime a schedule with `catchUp` replays at most `maxMissed` missed fires
  inside its window, one per pass, and records the rest as one skipped
  trigger; `jitterMs` delays each on-time fire by a deterministic offset. The
  run cap receives the firing schedule's origin, target and dispatch id."
- PR: `feat(flowsafe): schedule catch-up, jitter and run-cap context`.

## Release section

Steps from `docs/maintainer-guide.md` § Release flow, per release. The
version, release and API documentation workflows were enabled during wave 1
and stay enabled; check with `gh workflow list -R ProofOfTechOrg/anchorage`
before step 1 and enable any that is disabled. `release.yml` publishes
through the `npm` environment's `NPM_TOKEN`; no owner step is needed to
publish.

### R1: Flowsafe 0.33.0

1. After #147 (0.32.0) has merged, merge CP-R1a and then CP-R1b into `dev`,
   each after CI and its risk review. Hold the `Version Packages` pull
   request until both have merged.
2. The version workflow opens or updates `Version Packages` against `dev`.
3. Review the version (0.33.0, or per D-R1) and changelog; merge it.
4. CI runs the full gate on the versioned `dev` commit; it must be green.
5. Open the promotion pull request `dev` → `main`.
6. Confirm the promotion contains no pending `.changeset/*.md` file.
7. Confirm publish credentials as in the guide.
8. Merge to `main`.
9. `release.yml` publishes with provenance, tags
   `@proofoftech/flowsafe@0.33.0`, and creates the GitHub release.
10. Confirm the tarball, packed-consumer smoke, release notes and Pages API
    docs.

### R2: Flowsafe 0.34.0

Same ten steps. Step 1 merges CP-S1 to CP-S6. Step 2 hold: leave the
`Version Packages` pull request unmerged until all six have merged, so no
release carries half the fire chain. Release notes (the changesets carry
them; step 3 checks they say all of this): new nullable columns on
`mastra_schedules`, added on first `init()`, no migration file; a host whose
migration copies schedule rows by column list must include them;
`ScheduleStatus` is unchanged and a completed one-off reads `paused` with
`completedAt`; overlap default is `allow`; `ScheduleOperation` gains
`preview`; `ScheduleTickRunCap` takes an input argument; rollback to 0.33.0
ignores the new columns (a one-off row then has `cron = ''` and is
`paused`, so it does not fire; an `active` one-off that has not fired would
fail `invalid-cron` every pass until removed — documented).

## Remaining

Items this plan could not settle by reading, each with the writer step that
does:

- croner's answer for a one-shot ISO local date-time in a DST gap and in a
  repeated hour (confidence moderate, from its README). CP-S2's tests assert
  D-S4's rule; if CI shows croner resolves a gap time to an instant instead
  of refusing, CP-S2 detects the gap by comparing the resolved instant's
  local wall time (from `Intl.DateTimeFormat` with the same `timezone`) with
  the requested one, and refuses on a mismatch. That comparison reads a
  formatted time; it converts nothing.
- Whether the 0.32.0 provenance decoders refuse unknown keys (D-1.6). CP-R1a
  reads them and writes the matching changeset sentence.
- Ask 1 line numbers come from a delegated research pass over the base SHA;
  CP-R1a and CP-R1b re-confirm each before editing.

## Owner rulings

Dubai time (GST, UTC+4).

- 2026-11-29, about 12:4x GST, Guru Charan Gupta: "You send subagents and do
  the anchorage work as well."
- 2026-11-28, about 19:5x GST, Guru Charan Gupta: "continue, finish all the
  work Are all the plans in the docs and all the work in Anchorage, all the
  pending planned work, is everything done? Check all of it and tell me."

What they changed: the requesting session's subagents execute this
repository's pending asks, wave 2 after wave 1.

## Appendix: current-state anchors

Ask 1 snippets were read from the base SHA through a delegated research
pass; writers re-confirm each against their worktree before editing.

### R1. `POST /runs` forbidden fields — `packages/flowsafe/src/host-kit/run-router.ts:439-453`

```ts
  const forbidden = ['startReservation','mutationEpoch','startIdentity','agentStart','execution',
    'tablePrefix','startToken','attemptToken','runOwnerGuard','onPreparedStartIdentity',
  ].find((field) => Object.hasOwn(parsed, field));
```

### R2. Requester bound to owner — `do-runner/runtime.ts:1174-1182`, `do-runner/run-provenance.ts:207-213`

```ts
  if (
    startIdentity &&
    (startIdentity.owner.id !== requestedBy ||
      startIdentity.owner.kind !== requestedByKind)
  ) {
    throw new InvalidRunRequestError(
      'startIdentity owner does not match requester',
    );
```

```ts
    if (
      (requestedBy !== undefined && start.startIdentity === undefined) ||
      (start.startIdentity !== undefined &&
        (start.startIdentity.owner.id !== requestedBy ||
          start.startIdentity.owner.kind !== requestedByKind))
    )
      throw new Error('initial requester disagrees with start identity');
```

### R3. Resume requester — `do-runner/runtime.ts:3698-3716`

```ts
    const requester = requestedBy ?? storedProvenance?.requestedBy;
    const requesterKind = requestedBy === undefined ? storedProvenance?.requestedByKind : requestedByKind;
    // …
      ...(requester === undefined ? {} : { requestedBy: requester, requestedByKind: requesterKind }),
```

### R4. Approval bridge attribution — `host-kit/approval-bridge.ts:189-193`

```ts
          requestedBy,
          requestedByKind:
            summary.requestedBy === requestedBy
              ? (summary.requestedByKind ?? 'human')
              : 'human',
```

### R5. Self-decision check — `approval-api/service.ts:548-570`

```ts
      if (
        existing.requestedBy === authorized.id &&
        (existing.requestedByKind ?? 'human') === 'human'
      ) {
        // …
        throw new ApprovalAuthzError(
          'the requester cannot decide their own approval (separation of duties; set allowSelfDecision to permit)',
```

### S1. `#ensureScheduleColumns` — `packages/flowsafe/src/schedules/schedules-d1.ts:796-818`

```ts
  async #ensureScheduleColumns(): Promise<void> {
    const { results } = await this.#db
      .prepare(`PRAGMA table_info(${this.#schedules})`)
      .all<{ name: string }>();
    const names = new Set(results.map((column) => column.name));
    if (!names.has('creatorRole')) {
      await this.#db
        .prepare(
          `ALTER TABLE ${this.#schedules}
           ADD COLUMN creatorRole TEXT
           CHECK (creatorRole IN ('admin', 'builder', 'operator', 'reviewer', 'viewer'))`,
        )
        .run();
    }
    if (!names.has('deletionRequestedAt')) {
      await this.#db
        .prepare(
          `ALTER TABLE ${this.#schedules}
           ADD COLUMN deletionRequestedAt INTEGER`,
        )
        .run();
    }
  }
```

### S2. `claimScheduleFire` — `schedules-d1.ts:1213-1270`

```ts
  async claimScheduleFire(claim: ScheduleFireClaim): Promise<boolean> {
    const epoch = normalizeMutationEpoch(claim.mutationEpoch);
    const captured = { ...claim, trigger: { ...claim.trigger } };
    const triggerMetadata = jsonOrNull(
      epoch === undefined
        ? captured.trigger.metadata
        : { ...captured.trigger.metadata, mutationEpoch: epoch },
    );
    const prepared = await this.#prepareMutation(epoch, 'fire');
    const { trigger } = captured;
    const results = await this.#executeMutation(
      prepared,
      [
        ...this.#mutationDiagnostics(),
        this.#db
          .prepare(
            `UPDATE ${this.#schedules}
         SET nextFireAt = ?13, lastFireAt = ?14, lastRunId = ?15, updatedAt = ?16
         WHERE id = ?17 AND nextFireAt = ?18 AND status = 'active'
           AND deletionRequestedAt IS NULL AND ${scheduleMutationGuard(prepared)}
         RETURNING id`,
          )
          // …binds…
        this.#db
          .prepare(
            `INSERT INTO ${this.#triggers} (
           id, scheduleId, runId, scheduledFireAt, actualFireAt, outcome,
           error, triggerKind, parentTriggerId, metadata
         ) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE changes() = 1
         RETURNING id`,
          )
          // …binds…
      ],
      [2, 3],
    );
    return results[2].rows.length === 1;
  }
```

### S3. `fireOne` claim and post-claim cap — `packages/flowsafe/src/schedules/tick.ts:1386-1436`, `:1644-1655`, `:1717-1723`

```ts
    let newNextFireAt: number;
    try {
      newNextFireAt = computeNextFireAt(schedule.cron, {
        ...(schedule.timezone !== undefined
          ? { timezone: schedule.timezone }
          : {}),
        after: at,
      });
    } catch {
      result.failed += 1;
      await auditOrLog(
        { scheduleId: schedule.id, target: targetType, outcome: 'failed', reason: 'invalid-cron' },
        undefined,
      );
      return;
    }
    const runId = mintPathSafeId('scheduleTick');
    const claimTrigger: ScheduleFireClaim['trigger'] = {
      id: mintPathSafeId('scheduleTrigger'),
      scheduleId: schedule.id,
      runId,
      scheduledFireAt: schedule.nextFireAt,
      actualFireAt: at,
      outcome: 'deferred',
      error: 'dispatch has not reached an authoritative target state',
      metadata: triggerMetadata({
        ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
        reason: 'dispatch-preparing',
        reconcileAttempts: 0,
        reconcileAfter: at,
      }),
    };
    const claimed = await store.claimScheduleFire({ /* … */ });
```

```ts
      const allowed = options.runCap ? await options.runCap() : true;
      if (!allowed) {
        await recordUndispatched('agent', 'skipped', 'run-capped');
        return;
      }
```

```ts
    // 5. Workflow target: consult the run cap.
    const allowed = options.runCap ? await options.runCap() : true;
    if (!allowed) {
      // Capped: the schedule stays healthy (already advanced) and is audited.
      await recordUndispatched('workflow', 'skipped', 'run-capped');
      return;
    }
```

### S4. `recordPublished` drops `dispatchRef` — `tick.ts:1487-1508`

```ts
    const recordPublished = (
      auditTarget: ScheduleTickAuditEvent['target'],
      dispatchedRunId: string,
    ): Promise<boolean> =>
      settleTrigger(
        result,
        () =>
          store.recordTrigger({
            ...claimTrigger,
            runId: dispatchedRunId,
            outcome: 'published',
            error: undefined,
            metadata: triggerMetadata(),
          }),
        'fired',
        // …
      );
```

### S5. Mastra `Schedule` and `ScheduleStatus` — `@mastra/core@1.73.0` `dist/storage/domains/schedules/base.d.ts`

```ts
export type ScheduleStatus = 'active' | 'paused';
export type Schedule = {
    id: string;
    target: ScheduleTarget;
    cron: string;
    timezone?: string;
    status: ScheduleStatus;
    nextFireAt: number;
    lastFireAt?: number;
    lastRunId?: string;
    createdAt: number;
    updatedAt: number;
    metadata?: Record<string, unknown>;
    ownerType?: ScheduleOwnerType;
    ownerId?: string;
};
```
