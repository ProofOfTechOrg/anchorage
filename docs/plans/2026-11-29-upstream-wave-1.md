# Upstream wave 1: expired remote steps, abandoned start reservations, legacy drain classifier, redirect credential stripping, first-leg terminate

Six asks from a consumer that runs Flowsafe 0.31.0 and Breakwater 0.17.1 in
production. Each is restated here generically. The consumer's identifiers
(deployments, runs, invocations, accounts, incident dates) are in the
requester's private brief and must never appear in this repository.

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
| Base SHA | `6c2c8985e9ac479843ce1164f96ec7454bf339a6` (`origin/dev`, fetched 2026-11-29) |
| Published versions the asks are against | `@proofoftech/flowsafe@0.31.0` (tag commit `2412f10b`, equal to `origin/main`), `@proofoftech/breakwater@0.17.1` (tag commit `4973f8f7`) |
| Already on `dev` since those releases | Nothing for any ask. `git log @proofoftech/flowsafe@0.31.0..origin/dev` is empty (`dev` is an ancestor of the release merge); since `breakwater@0.17.1` only `7941464 docs: remove retired conformance navigation` touched `packages/breakwater/src`, and `egress-fetch.ts` is unchanged. Every ask is planned in full. |
| `.changeset/` on `dev` | Only `config.json`; no pending changesets. Base branch `dev`; `onlyUpdatePeerDependentsWhenOutOfRange` is on. Flowsafe's peer range for Breakwater is `>=0.17.0 <1.0.0`, so a Breakwater minor does not force a Flowsafe version. |
| Line numbers | All line numbers below are as of the base SHA. Writers re-confirm each anchor in their worktree before editing. |

Environment quirks:

- Writers work one per checkpoint, each in its own git worktree created from
  `origin/dev`, and run no checks locally; CI verifies each push.
- Root `pnpm test` runs one Vitest workspace that includes
  `packages/*/vitest.config.ts`, every root `vitest.*-workers.config.*`,
  `vitest.flowsafe-harness.config.ts` and `vitest.workerd-lifecycle.config.ts`
  (root `vitest.config.ts`). Workerd tests therefore run in CI's `Test` step.
- CI (`.github/workflows/ci.yml`, job `verify-core`, gated by job `verify`)
  also runs `pnpm --filter @proofoftech/flowsafe spike:verify`. No check in
  this plan needs a command CI does not run.
- Every public source file carries an SPDX header
  (`// SPDX-License-Identifier: Apache-2.0`); `spdx.test.ts` in each package
  enforces it for new files.
- The source tree is TypeScript under `packages/<pkg>/src`; the briefs quote
  `dist/*.js` line numbers from the published tarball. The source anchors
  below supersede those.

## Releases

| Release | Package and bump | Checkpoints | Why grouped this way |
| --- | --- | --- | --- |
| R1 (ship first) | `@proofoftech/breakwater` 0.17.1 → 0.18.0 | CP-B1 | Security fix (a secret bound to a custom header is re-sent on redirect, including over `http:`). It touches only `packages/breakwater`, has no dependency on the Flowsafe work, and Flowsafe's peer range accepts 0.18.0, so nothing holds it. It is promoted alone so no Flowsafe change rides on it. |
| R2 | `@proofoftech/flowsafe` 0.31.0 → 0.32.0 | CP-F1, CP-F2, CP-F3, CP-F4, CP-F5 | The expired-remote-step settlement (asks 1 and 4, which the brief for ask 1 says ship as one change), the abandoned-start-reservation work (ask 2) and the legacy drain classifier (ask 3) must ship together: the deployed 0.31.0 runner serves the drain inventory, so the classifier is what lets a drain pass over old rows, and the new runner's first maintenance pass settles them. First-leg terminate (ask 6) joins R2: it is a Flowsafe change with no security urgency, it shares `durable-object.ts` with CP-F2, and a separate Flowsafe release a few days later would make the consumer repin and roll out its runners twice. If CP-F5 is not mergeable when CP-F1 to CP-F4 are, R2 ships without it and CP-F5 becomes R3 (decision D-R2). |

Merge order on `dev`: CP-B1 merges and R1 is versioned and promoted before
any R2 checkpoint merges, so the R1 promotion carries only Breakwater. R2
checkpoints may be written, pushed and CI-verified in parallel with R1; they
merge after R1's promotion pull request lands on `main`.

## Evidence and edit anchors

Short anchors are inline; long verbatim snippets are in
[Appendix: current-state anchors](#appendix-current-state-anchors).

### Ask 1 and ask 4: expired remote-step invocations (`packages/flowsafe/src/do-runner/remote-step-journal.ts`)

Generic restatement of the evidence: a host's 0.31.0 runner holds remote-step
rows of one workflow in `pending` (permit generation 0) and `dispatched`
(permit generation 1, permit consumed, no retained result), all past their
`deadline_at`, with their runs terminal. Nothing closes them, the
`remote-steps` inventory counts them as work, and every fenced migration drain
of that deployment times out.

What the source shows (re-confirm):

- Status set and outcome set already include what the settlement writes:
  `validLifecycle` (`remote-step-journal.ts:414-451`) accepts status `failed`
  with `settlement_outcome` in `applied | terminal-not-success |
  deadline-expired | advanced-without-proof` and a positive `settled_at`, and
  does not require `result_json` for `failed`. No new status, no new outcome,
  no schema change. (Appendix A1.)
- `decode` and `decodeWorkflow` already project `status` and
  `settlementOutcome` (`remote-step-journal.ts:471-557`, `:559-631`), and
  `get()` / `getWorkflow()` (`:1690-1700`) return them. Exposure (ask 1 item 5,
  ask 4 "getWorkflow exposes") needs no code; it needs a test.
- `issuePermit` (`:1826-1923`) refuses when `invocation.status === 'failed'`
  and its `UPDATE` requires `status IN ('pending', 'dispatched')` and
  `deadline_at > ?now`. (Appendix A2.)
- `consumePermit` (`:1925-2005`) requires `status = 'dispatched'` and
  `deadline_at > ?now` in its `UPDATE`. (Appendix A3.)
- `recordResult` (`:2007-2103`) does not check the deadline or the fence. It
  calls the host verifier (`#verifyCompletion` / `#verifyWorkflowCompletion`)
  before its `UPDATE ... WHERE ... status = 'dispatched' AND result_json IS
  NULL`. After a lost update it falls into `replay(after)`, which throws
  `409 remote step result conflicts` for a row with no result. (Appendix A4.)
- `failed` is written today only by `settleAfterResume` (`:2738-2856`) and
  `settleWorkflowAfterResume` (`:2598-2684`), both from `resuming`, which
  needs a retained result.
- `#admission` (`:1792-1824`) reads the run's start state through
  `#execution` (`:1748-1790`), which answers `503 remote step run identity is
  unreadable` when retention has removed the run. An expired invocation's run
  is often terminal and may be purged, so the settlement cannot use
  `#admission` (decision D-1.3).
- The invocation deadline is `Math.min(hostDeadlineAt, summary.deadlineAt ??
  hostDeadlineAt)` (`register` `:1502-1505`, `registerWorkflow` `:1611-1614`),
  so an invocation never outlives its run's deadline; a `timed_out` run's open
  invocations are always past their own deadline.
- `claimWorkflowResume` (`:2505-2596`) refuses past `state.summary.deadlineAt
  ?? invocation.deadlineAt`; the run deadline can be later than the
  invocation's, so a late `recordResult` on a workflow invocation is still
  usable while the run deadline holds. The settlement does not change
  `recordResult`'s deadline behavior (decision D-1.4).
- The Durable Object runner never holds a `RemoteStepJournal`; it holds the
  `WorkflowRemoteStepContinuationReader` a host returns from
  `workflowRemoteSteps(env, runtime)` (`durable-object.ts:448`, `:465-470`;
  type at `remote-step-journal.ts:308-316`). The journal is constructed by the
  host and handed to the Worker through `preRoutes`
  (`host-kit/flowsafe-worker.ts:1720-1784`) and to the notification recovery
  tick (`agent-host/thread-topology.ts:1124-1180`).
- Run lifecycle routes: `/deadline` (`durable-object.ts:3190-3260`) calls
  `runtime.cancelActiveExecution(..., 'timed_out', ...)`, then under
  `#withOperationLock` calls `runtime.timeOutAsPrincipal` and
  `#finalizeTerminal`, then `#reconcileSuspensionDeadlinesBestEffort`. The
  `/terminate` route has the same shape with `'cancelled'` (see Appendix F
  and CP-F5). (Appendix A5.)

### Ask 1 item 4: `remote-steps` inventory predicate (`packages/flowsafe/src/do-runner/inventory.ts`)

- `#queryFor('remote-steps')` (`inventory.ts:1085-1103`) and
  `#remoteStepQuery()` (`:982-1004`). The base predicate counts as work every
  row with `settlement_outcome IN ('advanced-without-proof',
  'deadline-expired')` and every row with `permit_consumed_at IS NOT NULL AND
  executor_quiescent_at IS NULL`. A row settled by the new operation would
  therefore stay work forever unless the predicate changes. (Appendix A6.)
- Categories and classes: `INVENTORY_CATEGORIES` (`:128-139`),
  `InventoryCategoryClass = 'work' | 'standing'` (`:122`),
  `INVENTORY_CATEGORY_DESCRIPTORS` (`:515-584`). The census
  `FLOWSAFE_TABLES` (`:298-382`) maps each table to one category, and
  `mastra-schema-guard.test.ts:510-541` asserts the claimed categories equal
  `INVENTORY_CATEGORIES`.
- The 0.31.0 `remote-steps` `detail` carries `workflow_id`, `run_id`,
  `agent_id`, `thread_id`, `status`, `deadline_at`, `permit_generation`,
  `permit_consumed_at`, and on the v5 schema also `operation_state`,
  `resume_admitted_at`, `settlement_outcome`; `key` is `[invocation_id]`.
  `detailOf` omits null columns.

### Ask 2: abandoned unbound start reservations

Generic restatement of the evidence: a host calls `beginIdempotentStart`
under its own admission budget. The budget expired and the host answered 503
while `beginIdempotentStart` was still running; about half a second later it
committed a `started` row with `start_token = ''` and NULL
`start_table_prefix` / `start_workflow_id` (an unbound claim). The host never
called `topology.start`, so no run exists. Nothing settles the row, a
same-key retry waits on a run that does not exist, and the
`start-reservations` inventory counts it as work forever, so the fence stays
`draining` and the deployment refuses every start.

Anchors (`packages/flowsafe/src/do-runner/`; re-confirm):

- `beginIdempotentStart` (`start-idempotency.ts:1207-1314`): takes `(store,
  request, surface, fence?, mutationEpoch?)`, no signal. The `started` writes
  are `store.claimReservation` at `:1258` (creator path) and inside
  `resolveExistingReservation` at `:1401`; `resolveLostClaim` (`:1412-1421`)
  calls `resolveExistingReservation(..., false)` and never claims.
  (Appendix C1.)
- `reserve` (`:591-653`, `INSERT OR IGNORE ... 'reserved' ... start_token
  ''`), `claimReservation` (`:655-701`), `releaseReservation` (`:703-752`,
  exact inverse with the unbound guards), `settleExecution` (`:910-966`,
  `SET state = 'terminal'` keyed by a bound token). (Appendix C2.)
- `resolveExistingReservation` (`:1357-1410`): an unbound `started` row with
  no persisted start falls through to `surface.live` and then
  `IdempotentStartUnresolvableError` (409). (Appendix C1.)
- States and schema (`start-reservation-contract.ts`):
  `START_RESERVATION_STATES = ['reserved', 'started', 'terminal']` (`:17-21`),
  enforced by a SQL `CHECK (state IN (...))` built into the `CREATE TABLE IF
  NOT EXISTS` DDL (`:163-215`); the comment at `:167-175` records that an
  existing table's CHECK is never updated. The schema stage is the column
  count minus 10 (`reservationSchemaStage`, `:440-463`), it throws `unexpected
  columns` when the table has more columns than `START_IDEMPOTENCY_COLUMNS`,
  and stage 3 is hard-coded in `start-idempotency.ts:559, :918, :991, :1096,
  :1153` and contract `:394, :437, :467`. A 0.31.0 runner therefore refuses a
  reservation table with a fourteenth column.
- Binding decode (`start-reservation-contract.ts:291-299`): `token === ''`
  with NULL prefix and workflow id reads `{ kind: 'unbound' }`. No 0.31.0
  statement writes `state = 'terminal'` on an unbound row: `settleExecution`
  requires a bound token, and retention's terminal settlement in
  `retentionSnapshotGroup` (`d1-storage.ts:1012-1025`) requires the bound
  `pair` predicate.
- Retention: `purgeExpiredWorkflowRuns` (`d1-storage.ts:1216-1669`) deletes
  only terminal rows that its `pair` / orphan predicates match
  (`:1012-1025`, `:1167-1171`, orphan classification `:1500-1503`); unbound
  rows are never reached. Key horizon `keyCutoff = now - Math.max(ttlMs,
  startIdempotencyTtlMs ?? ttlMs)` (`:1275`).
- Inventory `start-reservations` (`inventory.ts:1181-1207`): `state IN
  (<every state except terminal>)`, detail `state, owner_kind, owner_id,
  target_kind, target_id, run_id, thread_id, updated_at`. **The detail does
  not carry `start_token`, `start_table_prefix` or `start_workflow_id`**, so
  a 0.31.0 inventory row cannot show whether a reservation is unbound
  (consequence for ask 3: decision D-3.2).
- Callers: `host-kit/run-router.ts` `startIdempotently` (`:318-377`, called at
  `:535-543` with `request` in scope but not passed) and
  `agent-host/thread-topology.ts` (`:903-944`, `AgentThreadStartInput` has no
  signal).
- Maintenance: the maintenance Durable Object answers only `POST /ensure` and
  `GET /status`; the Worker's admin routes are `/admin/ensure-maintenance`,
  `/admin/maintenance-status` (`maintenanceAdminResponse`,
  `flowsafe-worker.ts:976-1038`), `/admin/execution-fence`
  (`:1087-1162`) and `/admin/inventory` (`:1207-1265`), all behind
  `authorizeAdminCredential` (`:910-969`). No route invokes a duty on demand.
  `runPurgeMaintenance` (`:1350-1550`) runs each sub-purge in its own
  try/catch and does not read the fence; the schedule tick
  (`schedules/tick.ts:1792-1815`) and notification dispatch
  (`signals/notification-dispatch.ts:630-645`) read the fence and idle when
  it does not admit work.
- Audit: start reservations and retention emit only structured
  `console.*` JSON lines; the only audit queue user is the SLA sweep.

### Ask 3: legacy drain classifier

Generic restatement of the evidence: a host's 0.31.0 runner holds a
`dispatched` remote-step row with a consumed permit and no retained result,
past its deadline; another holds a `started` start reservation with an empty
start token and no bound workflow or table prefix. The deployed 0.31.0 runner
serves `GET /admin/inventory` during the drain that precedes promotion, so
settlement code in the new runner cannot help that drain.

What the 0.31.0 inventory `detail` proves (the classifier's evidence):

- `remote-steps`: in 0.31.0, `status` is `pending` or `dispatched` only while
  `result_json IS NULL`: `recordResult` moves `dispatched` to
  `result-retained` in the same `UPDATE` that writes `result_json`, and no
  statement moves a row with a result back to `pending` or `dispatched`
  (`issuePermit` requires `permit_consumed_at IS NULL`; `settleAfterResume`'s
  retry writes `result-retained`). So `status` in `pending | dispatched` is
  sufficient proof of "no retained result"; `deadline_at` gives expiry;
  `permit_consumed_at` distinguishes consumed rows; `operation_state` must be
  absent (agent notification operations exist only from `result-retained`).
  The row's `key` (`[invocation_id]`) and `workflow_id` / `run_id` identify
  it for audit. Existing details suffice; no new inventory surface is needed
  (decision D-3.2).
- `start-reservations`: see ask 2's anchors for the detail fields and whether
  an unbound row is provable from them.

### Ask 5: redirect credential stripping (`packages/breakwater/src/connector-sdk/egress-fetch.ts`)

Generic restatement of the evidence: a host builds an MCP transport whose
request headers carry a registry credential and an agent-bound secret under a
custom header name (for example `X-API-Key`), and sends it through
`egressFetch` and through a connector's `runtime.fetch`. The redirect loop
strips only `authorization`, `cookie` and `proxy-authorization`, only when
the origin changes. A same-origin redirect keeps the custom header; a
same-host redirect to another port, or an `https:` to `http:` downgrade,
forwards it (in cleartext for the downgrade).

- `CREDENTIAL_HEADER_NAMES` (`egress-fetch.ts:308-315`), `checkUrl`
  (`:408-446`), the redirect loop in `guardedFetch` (`:503-557`),
  `EgressFetchOptions` (`:237-252`), `UrlLike` (`:262-267`, no `port`).
  (Appendix B1, B2.)
- Connector path: `createConnector` builds one guard per connector at
  construction, `egressFetch(egress, { fetch: policies.fetch })`
  (`connector-sdk/index.ts:929-933`). (Appendix B3.)
- Decision codes: `CONNECTOR_DECISIONS` (`connector-decision.ts:38-...`),
  `ConnectorDenialCode` (`:108-...`), `denialDetails` (`:199-...`).
- Docs that state the redirect behavior: `packages/breakwater/README.md:587-594`
  and `packages/breakwater/CONNECTORS.md:528-567`.
- Tests beside it: `connector-sdk/egress-fetch.test.ts` (Node) and
  `worker-tests/egress-fetch.workers.test.ts` (workerd).

### Ask 6: first-leg terminate

Generic restatement of the evidence: an operator confirmed Terminate about a
second after a run started; the first leg kept running, made its remaining
capability and model calls, and succeeded; the terminate request returned
HTTP 404 about 38 seconds after confirmation.

Control flow on `dev` (re-confirm; Appendix F):

1. The start handler (`durable-object.ts:2539-2771`) holds
   `#withOperationLock` (`:833-845`) for the whole first leg, records the
   start in `#startsInFlight`, and calls `#reserveRunOwner` (`:815-831`),
   which writes the owner row with `reservation_token = <token>`. The owner
   is committed only after the leg, in `#finishRunOwner` (`:1180-1227`) →
   `#commitRunOwner` (`:970-980`) → `settleReservation`.
2. The router's ownership check (`host-kit/run-router.ts:603-633`) calls
   `requireResourceAccess` → `context.canAccessResource` →
   `resources.owner('run', runId)` (`approval-api/actor-context.ts:188-193`).
   `owner()` filters `AND reservation_token IS NULL`
   (`approval-api/resource-ownership.ts:324-340`; in-memory `:435`), so it
   returns nothing during the first leg. The router converts that 404 into
   `replayOnly = true` (`:631`), and the topology posts to
   `terminate-replay` (`host-kit/do-run-topology.ts:306-319`).
3. The DO's terminate handler (`durable-object.ts:3134-3190`) calls
   `runtime.cancelActiveExecution` outside the lock only for `terminate`;
   `terminate-replay` skips it and queues on the operation lock behind the
   start.
4. After the leg succeeds and the lock releases, replay reads `success`,
   fails its `cancelled`/`timed_out` check and throws `UnknownRunError`
   (`runtime.ts:167-175`, status 404).
5. `RunTerminalConflictError` (`runtime.ts:249-279`) is a plain `Error` with
   status 409 and no `reason`; `refusalReason`
   (`do-runner/do-error-response.ts:44-92`) returns a reason only for
   `RunLifecycleBlockedError` and `DoStatusError`, so today's 409 reaches the
   client without a code. The class comment at `do-status-error.ts:39-45`
   records why run refusals are not `DoStatusError` (thread signal routes
   treat that class differently).
6. Already outside the lock: the liveness probe (`durable-object.ts:2772-2785`)
   answers from `#isStartLive` (`:571-576`), which reads `#startsInFlight`
   and `runtime.isRunActive`.
7. Nothing in `resource-ownership.ts` reads a reserved owner; the interfaces
   `ResourceOwnershipStore` (`:38-55`) and `RecoverableResourceOwnershipStore`
   (`:57-70`) have no such method.

## Decisions

### Releases

- **D-R1. Breakwater ships alone, first.** It is a security fix in a
  different package with no dependency on the Flowsafe work. Holding it for
  R2 would keep the leak open for the length of the slowest Flowsafe
  checkpoint. Rejected: one combined release (delays the fix); merging
  CP-B1 into `dev` while R2 checkpoints also merge (the promotion would carry
  unfinished Flowsafe changesets).
- **D-R2. First-leg terminate joins R2, with a cut line.** Reason above. If
  CP-F5's risk review is still open when CP-F1 to CP-F4 are merged, R2 is
  versioned without it and CP-F5 ships as R3, because asks 1 to 3 unblock
  drains on live deployments and must not wait on it.
- **D-R3. Breakwater bumps minor (0.18.0), Flowsafe bumps minor (0.32.0).**
  Breakwater widens the public `ConnectorDenialCode` union and changes
  redirect behavior a connector can observe; Flowsafe adds public methods,
  an inventory class and categories, a start-reservation state and a schema
  column. Pre-1.0 policy (`docs/maintainer-guide.md` § Changesets): behavior
  and surface changes are minor.
- **D-R4. No `@proofoftech/fleet-control` release.** The ask 2 brief asks for
  one, but that package is no longer in this repository (`packages/` holds
  `breakwater`, `flowsafe`, `showcase`, `agent-starter`); the consumer owns
  it and repins it.

### Ask 1 and ask 4 (settlement)

- **D-1.1. One operation covers both asks.** `settleExpiredInvocation`
  settles `pending`, unconsumed `dispatched` and consumed `dispatched` rows
  alike; ask 4 (consumed only) is the consumed case of ask 1. Rejected: two
  methods (same write, same races, double the surface).
- **D-1.2. Outcome `deadline-expired`, status `failed`, keep permit
  columns.** Both literals already exist in `validLifecycle` and the
  decoders, so older readers decode settled rows. The permit columns
  (`permit_generation`, `permit_epoch`, `permit_digest`,
  `permit_consumed_at`) are kept as the audit of what was issued and
  consumed. `settled_at` is the runner clock at settlement.
- **D-1.3. Fence-only admission, not run admission.** The settlement must
  work after the run's rows are purged, so it cannot call `#execution`. It
  joins a fence predicate built with the same
  `executionFenceAdmissionSql` helper `#admission` uses, with
  `statePredicate` `f.state IN ('open', 'draining')`: it refuses under
  `migration-locked` and `proof-only` (a migration copy must not see a
  concurrent write, and `proof-only` admits only one named run), and it
  stays race-safe against fence transitions because the fence row is read in
  the same statement. The run identity is instead joined from the stored
  row: `start_token`, `principal_json`, `permit_generation`, `permit_epoch
  IS ?`, `write_revision`, `write_generation` must equal what the method read.
- **D-1.4. `recordResult` keeps its deadline behavior; it gains an early
  refusal for a settled row.** A late result can still be used on the
  workflow path while the run deadline holds (anchor above), so adding a
  deadline check to `recordResult` would change unrelated behavior. The race
  is closed by the shared predicate instead: the settlement requires
  `status IN ('pending', 'dispatched') AND result_json IS NULL`, and
  `recordResult` requires `status = 'dispatched' AND result_json IS NULL`;
  D1 serializes the two statements, so exactly one matches. The new early
  refusal (status `failed` or `settled` with no result → `409 remote step
  invocation is settled`) runs before the host verifier, so a settled row
  never reaches host verification code, and replaces the misleading
  `remote step result conflicts` a lost race would otherwise report.
- **D-1.5. Run close settles the run's open invocations best-effort after
  the run closes, with the maintenance duty as the guarantee.** The runner's
  terminal transition is a Mastra snapshot write; putting a
  `flowsafe_remote_step_invocations` update into that write would thread
  journal SQL through Mastra storage. Instead the Durable Object calls the
  reader's optional `settleClosedRunInvocations(workflowId, runId)` after
  `#finalizeTerminal` on `/terminate` and `/deadline`, catching and logging
  failures as `#reconcileSuspensionDeadlinesBestEffort` does, and the
  maintenance duty settles anything a failed call left. Outcome per row:
  `deadline-expired` when `deadline_at <= now`, else `terminal-not-success`
  (the run ended; a late result can never be applied because
  `claimWorkflowResume` requires a suspended run). Both are `failed`.
  Rejected: atomic settlement inside the runtime's terminal write (invasive,
  crosses the Mastra storage boundary); settling only on the deadline path
  (a cancelled run would keep open invocations until their deadline).
- **D-1.6. The maintenance duty is an injected tick duty.** It mirrors
  `remoteStepRecovery` in `INJECTED_TICK_DUTIES`
  (`host-kit/flowsafe-worker.ts:847-864`): config
  `remoteStepExpiryTick?: (env) => () => Promise<unknown>` and
  `maintenance.remoteStepExpiryIntervalMs`, duty name `remoteStepExpiry`,
  log type `remote-step-expiry`, health fields `nextRemoteStepExpiryAt`,
  `lastRemoteStepExpiryAt`, `lastRemoteStepExpiryAttemptAt`,
  `lastRemoteStepExpiryError`, appended to `DUTY_ORDER` after
  `remoteStepRecovery`. Flowsafe ships the tick factory
  `createRemoteStepExpirySweep({ journal, limit })` because the journal is
  host-constructed. Rejected: a built-in duty that constructs its own journal
  (the Worker cannot build one: it needs the host's verifiers and allowed tool
  ids).
- **D-1.7. The sweep selects by `deadline_at <= now` or a terminal run
  snapshot, filtered to the journal's `deployment_id` and `table_prefix`,
  with no new index.** Adding an index means a schema stage and changes the
  strict `validV5` schema check (`remote-step-journal.ts:1103-...`); the
  table holds one row per remote-step invocation and the duty reads at most
  `limit` ids per pass. Rejected: a partial index on open rows (schema stage
  for a bounded scan).
- **D-1.8. Inventory: settled result-less rows and expired open result-less
  rows leave `remote-steps` and appear in a new informational category
  `expired-remote-steps`.** A row with `result_json IS NULL` and either
  `status = 'failed' AND settlement_outcome IN ('deadline-expired',
  'terminal-not-success')` or `status IN ('pending', 'dispatched') AND
  deadline_at <= ?now` cannot be applied by this runner after the
  settlement ships (open expired rows are settled by the duty; a late
  `recordResult` on an open expired workflow row is still possible until the
  duty runs, which is why the expired-open case is informational and not
  silently dropped). Rows with a retained result keep today's predicate,
  including `deadline-expired` and `advanced-without-proof` rows with a
  result. Rejected: reusing class `standing` (it means configuration a
  migration carries, which an operator reconciles on the far side; expired
  residue is not configuration); reporting only a `totals` count (the brief
  asks that an operator can still see the rows).
- **D-1.9. New inventory class `informational`.** `InventoryCategoryClass`
  becomes `'work' | 'standing' | 'informational'`. The drain proof text
  (`INVENTORY_DRAIN_PROOF`) already says only `work` categories must be
  empty; it stays as is. The census entry for a table gains an optional
  `informational` list so the census test can account for the second
  category on the same table.

### Ask 2 (start reservations)

- **D-2.1. No schema change: "abandoned" is a terminal unbound row, and
  expiry is derived from `updated_at`.** The brief proposes an `expires_at`
  column and a new `abandoned` state. Both break deployed runners: the state
  `CHECK` on existing tables cannot be changed without a table rebuild, and a
  0.31.0 runner throws `unexpected columns` on a fourteenth column, so a
  rollback after promotion would fail every start. Instead:
  - An unbound row (`start_token = ''`, NULL prefix and workflow id) in state
    `terminal` means abandoned. No 0.31.0 statement produces that shape
    (anchor above), so it is unambiguous, and a 0.31.0 reader decodes it as
    an unbound terminal reservation and refuses a same-key retry as already
    settled instead of failing.
  - An unbound `reserved` or `started` row whose `updated_at <= now -
    UNBOUND_RESERVATION_EXPIRY_MS` is expired. `UNBOUND_RESERVATION_EXPIRY_MS
    = 300_000` (the brief's 5-minute default). The claim writes `updated_at`,
    so the age is time since the claim. A start that takes more than five
    minutes between claim and `bindPreparedStart` is treated as abandoned;
    its later bind fails its `state = 'started'` guard and the start fails
    without creating a run.
  - `START_RESERVATION_STATES` stays `['reserved', 'started', 'terminal']`;
    the reading gains `abandoned: boolean` (true for the terminal unbound
    shape) and the contract exports `isAbandonedReservation(reading)`.
  Rejected: the brief's column and state (rollback hazard above); a table
  rebuild migration (copies a live table on every deployment for a fact the
  existing columns already encode).
- **D-2.2. Abort signal on `beginIdempotentStart`.** A sixth optional
  parameter `options?: { signal?: AbortSignal }`. Checks: before
  `store.reserve`; before each `claimReservation` (creator path and
  `resolveExistingReservation`); and after a claim succeeds, where an aborted
  signal triggers `releaseReservation(claimed)` before throwing. The thrown
  error is a new `IdempotentStartAbortedError`, added to the
  `StartReservationRefusal` union and `isStartReservationRefusal`
  (`start-idempotency.ts:300-344`), with status 503 and reason code
  `IDEMPOTENT_START_ABORTED`, following `IdempotentStartPendingError`'s
  shape. An abort after `reserve` leaves at most an unbound `reserved` row,
  which a retry can already claim and which expires under D-2.1. The run
  router passes `request.signal` through `startIdempotently`;
  `AgentThreadStartInput` gains an optional `signal` that
  `thread-topology.ts` passes through. Rejected: an absolute `deadlineAt`
  parameter (a signal composes with `AbortSignal.timeout` and
  `AbortSignal.any`, and the run router already has one).
- **D-2.3. Same-key resolution revives an expired or abandoned unbound row.**
  In `resolveExistingReservation`, before the terminal refusal: when the row
  is unbound, `surface.persisted` found no start, `surface.live` is false, and
  the row is expired (D-2.1) or abandoned, call a new store method
  `reviveUnboundReservation(observed)` (exact-match `UPDATE ... SET state =
  'reserved', updated_at = <next stamp>` over the observed key, run id,
  owner, target, thread, created/updated stamps and state, with the unbound
  guards), log `start-reservation-revived`, then claim it as a fresh
  `reserved` row (only when `mayClaim`). The run id is kept: no run exists
  for it. Before expiry the current behavior is unchanged.
- **D-2.4. `abandonUnboundReservations({ olderThanMs, key?, fence })` on
  `StartIdempotencyStore`.** One exact-guard `UPDATE ... SET state =
  'terminal', updated_at = ?now WHERE state IN ('reserved', 'started') AND
  start_token = '' AND start_table_prefix IS NULL AND start_workflow_id IS
  NULL AND updated_at <= ?cutoff [AND key = ?] AND <fence predicate> RETURNING
  *`. `olderThanMs` must be a safe integer `>= UNBOUND_RESERVATION_EXPIRY_MS`
  (`TypeError` otherwise), so an operator cannot abandon a start in flight.
  The fence predicate is the same `executionFenceAdmissionSql` composition as
  D-1.3 (`f.state IN ('open', 'draining')`); under `migration-locked` or
  `proof-only` the write matches nothing and the method throws a typed fence
  refusal. One `start-reservation-abandoned` log line per row: key, owner
  kind and id, target kind and id, age in ms, and the acting principal
  (`maintenance` for the duty, the admin surface name for the route).
  Idempotent: a repeat finds no matching row. Audit is a structured log line
  because no audit table exists for reservations (anchor above); the brief's
  "audit event" is met by that line.
- **D-2.5. Where abandonment runs.** Inside `runPurgeMaintenance` as its own
  try/catch step `start-reservation-abandon` before the retention purges
  (no new duty or config: the store is built from `env.DB` through
  `startIdempotencyForEnv`), and through one new admin route (D-2.6). A fence
  refusal in the duty is logged and counted as an idle step, not a failure,
  as the tick does.
- **D-2.6. One on-demand admin route for both settlements.** `POST
  /admin/settle-unprogressable`, behind `authorizeAdminCredential(request,
  env, { surface: 'unprogressable settlement', delegateCapability: false })`
  like `/admin/inventory`, dispatched beside it. Body (optional JSON):
  `{ olderThanMs?: number, key?: string }`. It runs
  `abandonUnboundReservations` and, when the host configured
  `remoteStepExpiryTick`, one pass of it, and answers `{ abandoned: number,
  remoteSteps?: unknown }`. A fence refusal answers 503 with the fence
  refusal body. Rejected: a maintenance Durable Object operation (would need
  a new capability operation in `maintenance-capability.ts` and nonce
  handling for a route an operator calls rarely).
- **D-2.7. Retention purges abandoned rows on the terminal window.** A new
  `purgeAbandonedStartReservations(db, { table, keyCutoff, limit })` in
  `d1-storage.ts` deletes terminal unbound rows with `updated_at <
  keyCutoff`; `runPurgeMaintenance` calls it after `purgeExpiredWorkflowRuns`
  with the same `keyCutoff` rule, in its own try/catch
  (`recordFailure('start-reservation-abandoned-purge', error)`). The existing
  orphan path must skip a terminal unbound row without throwing (test).
- **D-2.8. Inventory.** `start-reservations` (work) becomes `state IN
  ('reserved', 'started') AND NOT (<unbound> AND updated_at <= ?cutoff)`,
  keeping the derived state list for future states. New informational
  category `abandoned-start-reservations` selects `<unbound> AND (state =
  'terminal' OR updated_at <= ?cutoff)` with the same detail plus
  `created_at`. On a table below stage 3 (no `start_token` column) both fall
  back to today's predicate and an empty informational category, detected
  with `pragma_table_xinfo` as `#remoteStepQuery` does. A bound non-terminal
  row always stays work.

### Ask 3 (classifier)

- **D-3.1. A pure function with an explicit source version, exported from an
  import-safe entry.** `classifyLegacyDrainRow(input)` in a new module
  `packages/flowsafe/src/do-runner/legacy-drain-classifier.ts` that imports
  types only. It is exported from `@proofoftech/flowsafe/do-runner` and from
  `@proofoftech/flowsafe/host-kit/maintenance-capability` (control-plane
  consumers already import that entry in Node, where `do-runner`'s
  Cloudflare-bound modules are unwanted). `input.sourceVersion` must be
  `'0.31.0'`; any other value returns `blocking`, so a consumer cannot apply
  0.31.0 reasoning to another runner's inventory.
- **D-3.2. Existing `detail` fields are the evidence; no new public inventory
  surface.** The alternative (expose new fields through a supported surface
  before promotion) cannot help: the surface would have to ship in the
  deployed runner, which is 0.31.0. The 0.31.0 details prove the remote-step
  case (anchor above). They do **not** prove the start-reservation case: the
  detail has no `start_token`, prefix or workflow id, so "unbound" is not
  visible. The classifier therefore takes one more input, `liveRunIds`, the
  set of `run_id` values from the same sweep's complete `runs` category
  (every page). A `start-reservations` row is `expired-unprogressable` only
  when `state === 'started'`, `updated_at <= now - margin`, and its `run_id`
  is not in `liveRunIds`. Such a row is either unbound (no run was ever
  created) or bound to a run that is no longer live (its settlement is
  bookkeeping that retention completes); neither is execution a drain must
  wait for. A start still preparing its first snapshot row is covered by the
  margin, which is fifteen times the 60-second Durable Object journal window
  `INVENTORY_DRAIN_PROOF` names. Without `liveRunIds` every
  `start-reservations` row is `blocking`. This is a weaker proof than the
  brief asked for, and the consumer must know it (summary, owner item).
- **D-3.3. Margins.** `LEGACY_DRAIN_EXPIRY_MARGIN_MS` is a frozen record:
  `remote-steps: 900_000` (15 minutes past `deadline_at`) and
  `start-reservations: 900_000` (15 minutes since `updated_at`). The margin covers clock skew between the
  classifying caller and the runner (the row times are the runner's
  `Date.now()`) and a request that passed a runner-side deadline check just
  before the deadline. Pending and unconsumed dispatched rows cannot progress
  on 0.31.0 after `deadline_at` (`issuePermit` and `consumePermit` both
  require `deadline_at > now`). A consumed dispatched row can still move to
  `result-retained` through a late `recordResult` on 0.31.0, which checks
  neither deadline nor fence. The classifier's documentation states this, and
  the consumer's drain proof must classify every sweep including the
  post-`migration-locked` re-sweep `INVENTORY_DRAIN_PROOF.note` already
  describes: a row that a late result moved to `result-retained` leaves
  `pending`/`dispatched` and classifies `blocking` on that sweep.
- **D-3.4. Return shape.** `{ classification: 'expired-unprogressable' |
  'blocking'; reason: string; key?: readonly string[] }`, where `key` is the
  row's inventory key copied for the consumer's audit record, and `reason`
  is a fixed string per branch (never a value from the row).
- **D-3.5. "Settle on the new runner's first maintenance pass" is delivered by
  the new duties, not by classifier code.** After promotion the new runner's
  `remoteStepExpiry` duty (D-1.6) and the start-reservation abandon duty
  (ask 2) settle the classified rows; the integration test proves it.

### Ask 5 (Breakwater)

- **D-5.1. Strip on every followed hop, same-origin included.** On each
  followed redirect the loop deletes every name in a per-guard strip set
  before calling the transport, whatever the origins. The strip set is the
  built-in `authorization`, `cookie`, `proxy-authorization` plus every name
  the caller declares, lower-cased once at construction. Because headers are
  deleted from the one `headers` object reused across hops, a stripped header
  stays absent for the rest of the chain, including a hop back to the
  original origin. This changes same-origin behavior for the built-in names
  too (the fetch specification keeps `Authorization` on same-origin hops):
  the guard cannot tell whether an `Authorization` value came from a secret,
  and the brief's requirement is to strip connector credentials on every
  followed redirect. Documented consequence: a connector whose final endpoint
  needs credentials configures that endpoint directly.
- **D-5.2. Callers declare credential header names; no forwarding
  allowlist.** New option `EgressFetchOptions.credentialHeaders?: readonly
  string[]` and connector policy `policies.credentialHeaders?: readonly
  string[]`, passed into the guard `createConnector` builds. Names are
  validated as HTTP token strings at construction (`TypeError` otherwise).
  Rejected: forwarding only an explicit non-credential allowlist on redirect.
  It fails closed for a forgotten secret, but it strips protocol headers a
  same-origin redirect must keep (for example MCP's `mcp-session-id` and
  `mcp-protocol-version`, `accept`, a caller's `x-request-id`), so it breaks
  existing connectors in ways the guard cannot predict.
- **D-5.3. Refuse a scheme downgrade and an effective-port change before the
  hop, with two new codes.** After `checkUrl` resolves the next URL, the loop
  computes the effective port of the current and next URL (`url.port` or the
  scheme default, 80 for `http:`, 443 for `https:`). It refuses with
  `EGRESS_REDIRECT_SCHEME_DOWNGRADE` when the current hop is `https:` and the
  next is `http:`, and with `EGRESS_REDIRECT_PORT_CHANGED` when the effective
  ports differ, except an `http:` → `https:` upgrade from port 80 to port 443
  (an upgrade to TLS on default ports leaks nothing, and refusing it would
  break connectors configured with an `http:` URL that upgrades). The
  comparison is hop to hop, so a chain cannot step through an allowed
  intermediate port. Refusals go through `denied({ code, host, reason, hop
  })`, the structured path that produces `EgressDeniedError` (or the caller's
  mapper), with `reason` naming schemes and ports only. Rejected: reusing
  `EGRESS_REDIRECT_SCHEME_NOT_ALLOWED` (a consumer could not tell "not
  http(s)" from "downgrade", and a port change is not a scheme problem);
  comparing each hop with the initial URL only (an allowed host could
  redirect through a third port and back).
- **D-5.4. `redirect: 'manual'` and `'error'` are unchanged.** Neither follows
  a hop, so neither reaches the new code.

### Ask 6 (first-leg terminate)

- **D-6.1. Authorize the exact reserved owner; do not commit the owner
  early.** Committing before the engine starts would remove what the
  reservation token protects: run-owner recovery releases a reserved owner
  when an isolate dies before the outcome is read, and a committed owner
  would survive for a run that may never have been written. Instead the
  ownership stores gain `reservedOwner(kind, resourceId)` (D1: `SELECT
  owner_kind, owner_id ... WHERE resource_kind = ? AND resource_id = ? AND
  reservation_token IS NOT NULL`; in-memory: the reservation map), optional on
  `ResourceOwnershipStore` so custom stores still type-check, and
  `ActorContext` gains optional `canAccessReservedResource(kind, id, access)`
  with the same `principalMayAccess` rule as `canAccessResource`.
- **D-6.2. Router: a reserved owner's terminate is a live terminate.** In the
  ownership block (`run-router.ts:603-633`), when `requireResourceAccess`
  answers 404 for a terminate, call `context.canAccessReservedResource?.('run',
  runId, 'write')`; true → `replayOnly = false` (dispatch `terminate`);
  false or absent → `replayOnly = true` as today. Everyone other than the
  exact reserved owner keeps the opaque 404 path.
- **D-6.3. DO: the live terminate already works once it is dispatched.** With
  `preflightOwner` undefined it cancels with replay principals `[principal,
  principal]` outside the lock; the leg ends cancelled; the start's
  `#finishRunOwner` runs terminal effects; the queued
  `terminateAsPrincipal` takes the `lifecycle.terminal` branch and returns
  the summary. No change in that branch.
- **D-6.4. A run that ended before the cancel applied answers a typed 409.**
  `RunTerminalConflictError` gains `readonly reason = { code:
  'RUN_TERMINAL_CONFLICT', conflict, runStatus }` (still a plain `Error`, per
  `do-status-error.ts:39-45`), and `refusalReason` returns it. Thrown today
  from `cancelActiveExecution` (`runtime.ts:2267`) and
  `#transitionTerminalLocked` (`:2501`) when the run is no longer terminable.
  The caller can read the terminal status afterwards because the start
  commits it as owner. Chosen over 200 with the terminal summary because the
  brief says the consumer classifies a 2xx terminal summary as terminated.
- **D-6.5. Replay answers before the lock when a start is live.** In the
  `terminate-replay` branch, before `#withOperationLock`: if
  `this.#isStartLive(workflowId, runId)`, throw `UnknownRunError` (404).
  A replay is only for runs already cancelled or timed out, which are not
  live, so the opaque 404 is correct and immediate. Replay after owner
  cleanup is unchanged.
- **D-6.6. The capability layer is not touched.** Stopping new capability
  calls after abort is host code (out of scope).

## Before → after

### B/A-1. `RemoteStepJournal.settleExpiredInvocation` (new)

Before: no transition from `pending` or `dispatched` to a terminal status
without a retained result.

After (behavior contract):

```ts
async settleExpiredInvocation(invocationId: string): Promise<
  | { kind: 'settled'; invocation: RemoteStepInvocation | WorkflowRemoteStepInvocation }
  | { kind: 'replay'; invocation: RemoteStepInvocation | WorkflowRemoteStepInvocation }
>
```

1. `#getRow(invocationId)` (400 on a malformed id); absent → `404
   invocation not found`; `decodeAny(row)` (503 on an unreadable row).
2. Replay: `status = 'failed'`, `result_json IS NULL`, `settlement_outcome`
   in `deadline-expired | terminal-not-success` → return `{ kind: 'replay' }`
   with the decoded row. (A row settled by run close is a replay for this
   method too: the invocation is closed and the caller's goal is met.)
3. Refusals before the write, all `RemoteStepRefusal(409, …)`:
   `result_json !== null` or `status` in `result-retained | resuming |
   settled` → `remote step result is retained`; any other `failed` row →
   `remote step invocation is settled`; `deadline_at > now` → `remote step
   deadline has not elapsed`; row's `deployment_id`/`table_prefix` differ
   from the journal's → `404 invocation not found`.
4. One conditional write (bindings numbered after the fence predicate's, as
   `#admission` does with `priorBindings`):

```sql
UPDATE flowsafe_remote_step_invocations
SET status = 'failed', settlement_outcome = 'deadline-expired', settled_at = ?now,
    write_revision = write_revision + 1, write_generation = write_generation + 1
WHERE invocation_id = ? AND status IN ('pending', 'dispatched') AND result_json IS NULL
  AND deadline_at <= ?now AND operation_state IS NULL
  AND deployment_id = ? AND table_prefix = ?
  AND start_token = ? AND principal_json = ? AND permit_generation = ? AND permit_epoch IS ?
  AND write_revision = ? AND write_generation = ?
  AND <fence predicate, state IN ('open','draining')>
RETURNING *
```

5. Zero rows → re-read: a row now in the replay shape returns `replay`; a row
   with a result returns `409 remote step result is retained`; otherwise
   `409 remote step settlement changed` (a concurrent `issuePermit` /
   `consumePermit` moved the generation or revision; the caller retries).
   A fence refusal is distinguished by re-reading the fence the way
   `#admission` callers do and answering `503 remote step execution is
   fenced`.

Race outcomes (each is a test): `issuePermit` after settlement refuses (its
early `status === 'failed'` check, and its SQL `status IN (...)`);
`consumePermit` after settlement refuses (`status = 'dispatched'` fails;
`already-consumed` is not returned because the generation check passes but
`after.permitConsumedAt` may be set: the writer must make `consumePermit`
return `already-consumed` only when `after.status === 'dispatched'`, else
throw `409 remote step permit is unavailable`); `recordResult` after
settlement refuses with the new early `409 remote step invocation is
settled`; settlement after `recordResult` refuses with `409 remote step
result is retained`.

### B/A-2. `recordResult` early refusal

Before (`remote-step-journal.ts:2029-2036`): after decoding, it checks the
permit digest and consumption, then calls the verifier.

After: immediately after `const invocation = decodeAny(stored);` add

```ts
if (stored.result_json === null && (stored.status === 'failed' || stored.status === 'settled'))
  throw new RemoteStepRefusal(409, 'remote step invocation is settled');
```

Nothing else in `recordResult` changes.

### B/A-3. `settleClosedRunInvocations(workflowId, runId)` (new) and the Durable Object call

After: one statement settles every open result-less invocation of that run
whose run snapshot is terminal:

```sql
UPDATE flowsafe_remote_step_invocations
SET status = 'failed',
    settlement_outcome = CASE WHEN deadline_at <= ?now THEN 'deadline-expired' ELSE 'terminal-not-success' END,
    settled_at = ?now, write_revision = write_revision + 1, write_generation = write_generation + 1
WHERE deployment_id = ? AND table_prefix = ? AND workflow_id = ? AND run_id = ?
  AND status IN ('pending', 'dispatched') AND result_json IS NULL AND operation_state IS NULL
  AND EXISTS (SELECT 1 FROM "<prefix>mastra_workflow_snapshot"
              WHERE workflow_name = ? AND run_id = ? AND (<RUN_TERMINAL_SNAPSHOT_SQL>))
  AND <fence predicate, state IN ('open','draining')>
RETURNING invocation_id, settlement_outcome
```

`RUN_TERMINAL_SNAPSHOT_SQL` and `RUN_TERMINAL_STATUSES` come from
`do-runner/d1-storage.ts:139-160` (the inventory binds the statuses the same
way, `inventory.ts:1075-1083`). Returns `{ settled: number }`.

Durable Object, `/deadline` (`durable-object.ts:3190-3260`) and `/terminate`
(Appendix F): after `#finalizeTerminal(...)` returns, and also on the
`!result.casMatched || result.cleanup.cleanupCompleted` early-return branch,
call a new private `#settleClosedRunInvocationsBestEffort(workflowId, runId)`
that resolves the reader (`this.#workflowRemoteReader ?? await
this.workflowRemoteSteps(this.env, runtime)`, the same resolution the
`remote-step-resume` action uses at `:2920-2926`), calls
`reader?.settleClosedRunInvocations?.(workflowId, runId)` and catches every
error into one structured `console.error` log line (type
`remote-step-run-close-settlement-error`, no ids beyond workflow and run).
The route's response does not change.

Type: `WorkflowRemoteStepContinuationReader` becomes
`Pick<RemoteStepJournal, …existing…> & Partial<Pick<RemoteStepJournal,
'settleClosedRunInvocations'>>`, so a host-implemented reader without the
method still type-checks.

### B/A-4. `remote-steps` predicate

Before (`inventory.ts:1099-1101`, base `where`):

```sql
status NOT IN ('failed', 'settled')
OR settlement_outcome IN ('advanced-without-proof', 'deadline-expired')
OR (status = 'settled' AND (settlement_outcome IS NOT 'applied' OR result_json IS NULL OR result_digest IS NULL OR executor_quiescent_at IS NULL))
OR (permit_consumed_at IS NOT NULL AND executor_quiescent_at IS NULL)
```

After: `(<before>) AND NOT (<expired-unprogressable>)`, where

```sql
-- expired-unprogressable
result_json IS NULL AND operation_state IS NULL AND (
  (status = 'failed' AND settlement_outcome IN ('deadline-expired', 'terminal-not-success'))
  OR (status IN ('pending', 'dispatched') AND deadline_at <= ?now))
```

On a v4 table (no `operation_state` column, `#remoteStepQuery` returns the
base query) the `operation_state IS NULL` term is omitted. `?now` is
`this.#now()` bound once per read. The v5 extension in `#remoteStepQuery`
(`OR (operation_state IN ('resume-admitted','unresolved') AND …)`) is kept
outside the `AND NOT`, because those rows carry a result. The new category
`expired-remote-steps` (class `informational`, same table, same key and
detail columns as `remote-steps` plus `settlement_outcome` and `settled_at`)
selects exactly `<expired-unprogressable>`.

### B/A-5. Breakwater redirect loop

Before (`egress-fetch.ts:545-547`):

```ts
if (nextUrl.origin !== url.origin) {
  for (const name of CREDENTIAL_HEADER_NAMES) headers.delete(name);
}
```

After (order inside the loop: `checkUrl` → downgrade/port check → build
`headers` → method/body handling → strip → transport):

```ts
const nextUrl = checkUrl(location, hop, url);
refuseUnsafeHop(url, nextUrl, hop); // throws denied({ code: 'EGRESS_REDIRECT_SCHEME_DOWNGRADE' | 'EGRESS_REDIRECT_PORT_CHANGED', host: nextUrl.hostname, reason, hop })
headers ??= new Headers(requestInit.headers);
// …unchanged method/body handling…
for (const name of strippedHeaderNames) headers.delete(name); // every hop, no origin condition
```

`UrlLike` gains `readonly port: string`. `effectivePort(u)` is `u.port ===
'' ? (u.protocol === 'https:' ? 443 : 80) : Number(u.port)`.
`strippedHeaderNames` is computed once in `egressFetch` from
`CREDENTIAL_HEADER_NAMES` plus `options.credentialHeaders` lower-cased and
de-duplicated. `Headers.delete` is case-insensitive, which covers mixed-case
caller headers.

### B/A-6. Start reservations

Before: `beginIdempotentStart(store, request, surface, fence?, mutationEpoch?)`
→ `reserve` → `claimReservation` (writes `started`), with no way for the
caller to stop it; an unbound `started` row is permanent and always work.

After:

```ts
beginIdempotentStart(store, request, surface, fence?, mutationEpoch?, options?: { signal?: AbortSignal })
  throwIfAborted(signal)                       // nothing written
  reserve(...)
  throwIfAborted(signal)                       // at most an unbound 'reserved' row
  claimed = claimReservation(...)              // creator path, and inside resolveExistingReservation
  if (claimed && signal?.aborted) { await store.releaseReservation(claimed); throw new IdempotentStartAbortedError(...) }
```

`resolveExistingReservation`, new branch placed after the persisted-start
handling and before `if (observed.state === 'terminal') throw ...AlreadySettled`:

```ts
if (observed.binding.kind === 'unbound' && value === undefined &&
    (isAbandonedReservation(observed) || isExpiredUnbound(observed, now)) &&
    !(await surface.live(observed))) {
  const revived = await store.reviveUnboundReservation(observed); // exact match or undefined
  if (revived === undefined) return resolveLostClaim(store, observed, surface);
  if (!mayClaim) throw new IdempotentStartUnresolvableError(revived);
  const claimed = await store.claimReservation(revived);
  if (claimed !== undefined) return { kind: 'start', reservation: claimed };
  return resolveLostClaim(store, revived, surface);
}
```

Inventory before (`inventory.ts:1185-1205`): `where: state IN (<all but
terminal>)`. After: D-2.8.

### B/A-7. First-leg terminate

Router before (`run-router.ts:620-632`): any 404 from the ownership check on a
terminate sets `replayOnly = true`.

After:

```ts
} catch (error) {
  if (!isTerminate || !(error instanceof RunRouteError) || error.status !== 404) throw error;
  replayOnly = !(await context.canAccessReservedResource?.('run', runId, 'write'));
}
```

DO before (`durable-object.ts:3134-3167`): `terminate-replay` queues on the
operation lock, then throws `UnknownRunError` unless the run is
`cancelled`/`timed_out`.

After: in the `terminate-replay` branch, before `#withOperationLock`:

```ts
if (action === 'terminate-replay' && this.#isStartLive(workflowId, runId))
  throw new UnknownRunError(workflowId, runId);
```

`RunTerminalConflictError` before: no `reason`. After: `readonly reason`
(D-6.4); `refusalReason` gains `if (error instanceof RunTerminalConflictError)
return error.reason;`. Update the existing expectation in
`run-router.test.ts:1590` ('maps a direct terminal conflict to 409'), which
asserts a body without a reason.

## Reuse map

| Need | Reuse | Path |
| --- | --- | --- |
| Fence predicate inside a journal write | `executionFenceAdmissionSql`, `executionFenceAdmissionValues`, `captureExecutionFenceAdmissionSchema`, `this.#fence.readForAdmission()`, exactly as `#admission` composes them | `do-runner/remote-step-journal.ts:1792-1824`, `do-runner/execution-fence.ts` |
| Conditional settlement write with full identity join | `settleWorkflowAfterResume`'s `UPDATE … RETURNING` | `do-runner/remote-step-journal.ts:2650-2683` |
| Terminal-run SQL | `RUN_TERMINAL_SNAPSHOT_SQL`, `RUN_TERMINAL_STATUSES` | `do-runner/d1-storage.ts:139-160` |
| Injected maintenance tick | `INJECTED_TICK_DUTIES.remoteStepRecovery`, `MaintenanceHealth` fields, `DUTY_ORDER` | `host-kit/flowsafe-worker.ts:802-864`, `:178-202`, `:1984-1991` |
| Host-journal tick factory shape | `createRemoteStepNotificationRecoveryTick` | `agent-host/thread-topology.ts:1124-1180` |
| Best-effort post-terminal hook in the DO | `#reconcileSuspensionDeadlinesBestEffort` | `do-runner/durable-object.ts` (called at `:3180-3184`, `:3237`) |
| Inventory category plumbing | `#queryFor`, `#remoteStepQuery`, `INVENTORY_CATEGORY_DESCRIPTORS`, `FLOWSAFE_TABLES` census | `do-runner/inventory.ts` |
| Journal test fixtures | the D1 fixtures in `remote-step-journal.test.ts` | `do-runner/remote-step-journal.test.ts` |
| Egress denial path | `denied({ code, host, reason, hop })`, `EgressDeniedError` | `connector-sdk/egress-fetch.ts:382-383`, `:175-211` |
| New decision codes | `CONNECTOR_DECISIONS`, `ConnectorDenialCode`, `denialDetails` (`egressDetails`) | `connector-decision.ts` |
| Exact-guard reservation update | `releaseReservation`'s `UPDATE` and `reservationMutationResult` | `do-runner/start-idempotency.ts:703-752` |
| Staged-schema and reservation fixtures | `harness(now)`, `rows(sqlite)`, `schemaHarness(stage)` | `do-runner/start-idempotency.test.ts:1338-1378`; `test-support/sqlite.ts` |
| Inventory seeded fixture | `seeded()` (reservations at `:226-255`) | `do-runner/inventory.test.ts:166` |
| Admin route template | `inventoryAdminResponse`, `authorizeAdminCredential` | `host-kit/flowsafe-worker.ts:1207-1265`, `:910-969` |
| Fence idle pattern for a maintenance step | schedule tick fence guard | `schedules/tick.ts:1792-1815` |
| Held first leg in a DO test | `holdingRuntime` with `deferredSignal` on one `TestRunner`; terminate/replay/stranger test | `do-runner/durable-object.test.ts:729-735`, `:9735-…`, `:3298` |
| Live-start probe | `#isStartLive` | `do-runner/durable-object.ts:571-576` |
| Coded 409 shape | `RunNotSuspendedError` (`reason = { code }`) | `do-runner/runtime.ts:181-191` |

## Out of scope

- **Making `recordResult` refuse after the deadline.** Changes the workflow
  path where the run deadline is later than the invocation's (D-1.4).
- **A remote-step index or schema stage.** D-1.7.
- **Settling rows with a retained result past their deadline.** The asks say
  the settlement refuses a retained result; such rows go through the existing
  resume and `settleAfterResume` paths.
- **Agent-target invocations on run close.** Agent runs close through the
  thread Durable Object, which this plan does not touch; the maintenance duty
  settles their expired rows. Agent rows with an `operation_state` (a
  notification operation) are excluded from every new write.
- **Clearing rows on deployments still running 0.31.0.** This release cannot
  run code there. The classifier lets the consumer's drain pass over them;
  the new runner settles them after promotion. Any re-provision decision is
  the consumer's.
- **`@proofoftech/fleet-control`.** Not in this repository (D-R4).
- **Passing the engine's abort signal into a host's capability layer.** The
  ask 6 brief names it as something the host could do; it is host code.
- **Breakwater credential detection by header-name pattern.** Callers
  declare names (D-5.2); guessing from names such as `*-token` is a heuristic
  that would strip non-secret headers and still miss others.
- **An `expires_at` column, an `abandoned` state value, or a reservation table
  rebuild.** D-2.1.
- **Committing the run owner before the engine starts.** D-6.1.
- **Re-parenting `RunTerminalConflictError` onto `DoStatusError`.** Thread
  signal routes treat that class differently (`do-status-error.ts:39-45`).

## Verification

CI on every pull request to `dev`: workflow `.github/workflows/ci.yml`, job
`verify-core` (Install, `.github` checks, Lint, Typecheck, Test, Build, Node
tools, docs checks, API docs, release order and invocation checks, packed
Breakwater and Flowsafe surfaces, signals client export, react-18 typecheck,
React Doctor, `spike:verify`) and the aggregate job `verify`; job
`mastra-compat` re-typechecks and re-tests both packages against the newest
Mastra 1.x. Every check below runs inside `verify-core`'s `Test` step unless
named otherwise. No checkpoint needs a command CI does not run.

Risk lane (independent risk review before merge, beyond CI): CP-B1
(secrets), CP-F1 (settlement and terminal state changes), CP-F2 (run-close
settlement on terminate and deadline), CP-F3 (moves reservations to a
terminal state and purges them: data loss if the bound/unbound guard is
wrong), CP-F5 (terminate/cancel). CP-F4 (pure classifier and its integration
test) is not in the risk lane, but its classifier decides what a consumer's
drain may ignore, so its reviewer reads D-3.3.

### Acceptance → test map

Each line is a new test that must pass in CI's `Test` step. File paths are
under `packages/<pkg>/src/` unless stated.

| Brief item | Test (file → what it asserts) |
| --- | --- |
| Ask 1/4: settles pending, unconsumed dispatched, consumed dispatched expired rows | `flowsafe: do-runner/remote-step-journal.test.ts` → each returns `settled`, row reads `failed` / `deadline-expired` with `settled_at`; `getWorkflow()` and `get()` expose `status` and `settlementOutcome` |
| Refuses before deadline; retained, resuming, settled; unconsumed is settled (ask 1) | same file → 409 `deadline has not elapsed`; 409 `result is retained` for `result-retained`/`resuming`/`settled` |
| Idempotent replay | same file → second call returns `replay` with the same row and does not bump `write_revision` |
| Races: `recordResult` after settlement refuses; settlement after `recordResult` refuses | same file → 409 `invocation is settled` without calling the verifier (spy asserts zero calls); 409 `result is retained` |
| `issuePermit` / `consumePermit` after settlement refuse | same file → both 409 |
| Fence: refuses under `migration-locked` and `proof-only` | same file → 503 `execution is fenced`, row unchanged |
| Works after the run's rows are purged | same file → delete the run snapshot and start rows, settlement still succeeds |
| Run terminate and run deadline settle the run's open invocations | `flowsafe: do-runner/durable-object.test.ts` → a reader with `settleClosedRunInvocations` spy and a real journal fixture: after `/terminate` the open invocation is `failed` / `terminal-not-success`; after `/deadline` it is `failed` / `deadline-expired`; a throwing reader still returns the route's normal response |
| Maintenance duty settles leftovers | `flowsafe: host-kit/flowsafe-worker.test.ts` (`createFlowsafeWorker maintenance duties`) → `remoteStepExpiry` runs only when configured, records health fields, idles under `migration-locked` |
| Inventory: after settlement `remote-steps` is empty and the rows show as informational; fence draining → migration-locked proof completes | `flowsafe: do-runner/inventory.test.ts` → seeded expired rows: work category empty, `expired-remote-steps` lists them; a result-retained row stays work; plus a two-sweep proof over the seeded database then a fence CAS to `migration-locked` |
| Census accounts for informational categories | `flowsafe: do-runner/mastra-schema-guard.test.ts` → claimed categories (primary plus informational) equal `INVENTORY_CATEGORIES` |
| Ask 2: signal fires during `reserve`, and between claim and return | `flowsafe: do-runner/start-idempotency.test.ts` (`beginIdempotentStart`) → typed `IdempotentStartAbortedError`; no unbound `started` row remains; the same key claims afterwards |
| Expired unbound `started` row: same-key call revives and claims, with a log line; before expiry unchanged | same file → clock fixture past 300 000 ms; `console.error`/`console.log` spy sees `start-reservation-revived` |
| `abandonUnboundReservations` over unbound reserved, unbound started, bound started | same file → only unbound rows become terminal; repeat is a no-op; refused under a locked fence; one `start-reservation-abandoned` line per row; `olderThanMs` below 300 000 throws |
| Drain after an abandoned reservation | `flowsafe: do-runner/inventory.test.ts` → `start-reservations` non-empty before expiry, empty after; `abandoned-start-reservations` lists it; a bound `started` row in the same database still counts; then the fence leaves `draining` and a new start is admitted |
| Legacy rows and pre-stage-3 tables | `start-idempotency.test.ts` and `inventory.test.ts` → `schemaHarness(2)`: reads without error, today's predicate |
| Retention purges abandoned rows on the terminal window | `flowsafe: do-runner/d1-storage.test.ts` → abandoned row kept before `keyCutoff`, deleted after; the existing orphan path skips it without throwing |
| Admin route | `flowsafe: host-kit/flowsafe-worker.test.ts` → `/admin/settle-unprogressable` refuses without the admin credential (same shape as `/admin/inventory`), runs both settlements, 503 under a locked fence |
| Ask 3: classify real 0.31.0 details | `flowsafe: do-runner/legacy-drain-classifier.test.ts` → details produced by today's `DeploymentInventory.read` over a seeded database (not hand-written) for an expired `pending` step, an expired consumed `dispatched` step, an old `started` reservation whose run is absent from `liveRunIds`: each `expired-unprogressable` after its margin |
| Blocking cases | same file → step before margin; `result-retained` step; recent reservation; reservation whose run is in `liveRunIds`; `liveRunIds` omitted; unknown category; missing `status` or `deadline_at`; `sourceVersion` other than `'0.31.0'` |
| First maintenance pass after promotion settles classified rows | `flowsafe: do-runner/legacy-drain-classifier.test.ts` (integration block) → seed the 0.31.0 shapes, run the `remoteStepExpiry` tick and the abandon step once, re-read: both rows in informational categories, work categories empty |
| Ask 5: initial request carries both credentials; same-origin and allowed cross-origin redirects omit both (mixed case); later hop back to the origin still omits | `breakwater: connector-sdk/egress-fetch.test.ts` with an injected transport recording headers per hop, `credentialHeaders: ['X-API-Key', 'X-Registry-Token']` and placeholder values |
| HTTPS→HTTP same effective port refused; same-host port change refused; transport saw only the first request | same file → `EgressDeniedError` with codes `EGRESS_REDIRECT_SCHEME_DOWNGRADE` / `EGRESS_REDIRECT_PORT_CHANGED`, `details.hop === 1`, error text contains no credential value; transport call count 1 |
| Relative same-origin redirect works; explicit default port equals omitted; undeclared host still fails before the transport | same file; plus the `http:80` → `https:443` upgrade is followed |
| Connector `runtime.fetch` path | `breakwater: connector-sdk/connector-sdk.test.ts` → `policies.credentialHeaders` strips on redirect; invalid names throw at construction |
| Workerd parity | `breakwater: worker-tests/egress-fetch.workers.test.ts` → the strip and the two refusals under workerd |
| Decision code table | `breakwater: connector-decision.test.ts` → new codes are `egress-fetch`, not retryable, with `egressDetails` |
| Ask 6: terminate during a held first leg cancels before the gate opens; run ends cancelled; next step never starts | `flowsafe: do-runner/durable-object.test.ts` beside `:3298`, `holdingRuntime` + `deferredSignal`, one `TestRunner`; plus `host-kit/run-router.test.ts` (`POST terminate`) → reserved owner dispatches with `replayOnly = false` |
| Terminate held until the leg succeeds → typed 409, status readable by the same caller, run stays succeeded | `durable-object.test.ts` → body `reason.code === 'RUN_TERMINAL_CONFLICT'`; then `GET` status as the caller reads `success` |
| Replay while a leg holds the lock answers before the gate opens; stranger and missing run get 404 | `durable-object.test.ts` and `run-router.test.ts` → response resolves while the gate is still held; a different principal with the same permissions and a missing run both get the opaque 404 and do not cancel |
| Replay after owner cleanup | existing `:3298` test stays green; add a timed-out variant if absent |

## Checkpoints

Each checkpoint is one writer, one worktree from `origin/dev`, one branch, one
pull request to `dev`, one changeset. Writer-facing rule repeated in each:
**Public repository: never name the requesting host, its products, tenants,
organizations, runs, intents, invocations, accounts, URLs, incident dates or
secrets in code, comments, tests, changesets, commits or pull request text;
say "a host" or "a consumer".**

Order and parallelism: CP-B1 is independent of everything. CP-F1 first among
the Flowsafe checkpoints. CP-F2 and CP-F3 start after CP-F1 merges (both
touch files CP-F1 changes). CP-F4 after CP-F1 and CP-F3. CP-F5 may be written
in parallel with CP-F2 and CP-F3 but shares `durable-object.ts` with CP-F2
and `run-router.ts` with CP-F3, so it merges last and rebases (restack by
rebasing its own branch and `git push --force-with-lease`).

### CP-B1: Breakwater redirect credential stripping and hop refusals (R1)

- Package: `@proofoftech/breakwater`. Risk lane: yes (secrets). Parallel-safe:
  yes (no Flowsafe file).
- Files: `packages/breakwater/src/connector-sdk/egress-fetch.ts`,
  `connector-decision.ts`, `connector-sdk/index.ts` (pass
  `policies.credentialHeaders` into the guard), `connector-sdk/contracts.ts`
  and the policy validation it uses (`assertSingleTenantConnectorPolicies`,
  locate with `git grep`), tests `connector-sdk/egress-fetch.test.ts`,
  `connector-sdk/connector-sdk.test.ts`, `connector-decision.test.ts`,
  `worker-tests/egress-fetch.workers.test.ts`; docs
  `packages/breakwater/README.md` (`:587-594`), `packages/breakwater/CONNECTORS.md`
  (`:528-567`), and `docs/connector-interface.md` if it lists decision codes.
- Implements: D-5.1 to D-5.4, B/A-5.
- Changeset `.changeset/breakwater-redirect-credentials.md`:
  `"@proofoftech/breakwater": minor` — "The guarded fetch strips
  `Authorization`, `Cookie`, `Proxy-Authorization` and every header named in
  the new `credentialHeaders` option (connector `policies.credentialHeaders`)
  on every followed redirect, same-origin included, and refuses an `https:` to
  `http:` redirect or a change of effective port with
  `EGRESS_REDIRECT_SCHEME_DOWNGRADE` or `EGRESS_REDIRECT_PORT_CHANGED` before
  the hop is sent. Security: a credential bound to a custom header was re-sent
  on redirect, including in cleartext after a downgrade. Migration: declare
  every secret-bearing header name; a connector whose final endpoint needs
  credentials configures that endpoint directly instead of relying on a
  redirect."
- PR: `fix(breakwater): strip declared credentials on every redirect and refuse downgrades and port changes`.

### CP-F1: Remote-step expiry settlement, maintenance duty and inventory (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes (settlement, terminal
  state). Parallel-safe: no (first Flowsafe checkpoint; later ones build on
  it).
- Files: `packages/flowsafe/src/do-runner/remote-step-journal.ts`
  (`settleExpiredInvocation`, `settleExpiredInvocations({ limit })`,
  `#settlementAdmission`, `recordResult` early refusal, `consumePermit`
  `already-consumed` tightening), `do-runner/inventory.ts` (class
  `informational`, category `expired-remote-steps`, predicate B/A-4, census
  `informational` list), `do-runner/index.ts` (exports),
  `agent-host/thread-topology.ts` or a new `do-runner/remote-step-expiry.ts`
  for `createRemoteStepExpirySweep` (prefer the new file: it has no agent
  dependency), `host-kit/flowsafe-worker.ts` (`remoteStepExpiry` duty per
  D-1.6), `host-kit/index.ts` (export the factory if `ensureRemoteStepNotificationRecoveryDuty`
  is exported there), tests `remote-step-journal.test.ts`,
  `inventory.test.ts`, `mastra-schema-guard.test.ts`,
  `host-kit/flowsafe-worker.test.ts`; docs `docs/do-runner-design.md`
  (inventory classes and categories), `docs/deployment-reference.md`
  (new maintenance config key), `packages/flowsafe/README.md` where the
  journal API is listed.
- Implements: D-1.1 to D-1.4, D-1.6 to D-1.9, B/A-1, B/A-2, B/A-4.
  `settleExpiredInvocations({ limit })`: `limit` 1-100 (same bound as
  `nextNotificationRecoveryBatch`); selects ids with `deployment_id = ? AND
  table_prefix = ? AND status IN ('pending','dispatched') AND result_json IS
  NULL AND operation_state IS NULL AND deadline_at <= ?now ORDER BY
  deadline_at, invocation_id LIMIT ?`, settles each with
  `settleExpiredInvocation`, counts `settled`, `replayed`, `refused`
  (409/503 refusals are counted, not thrown; any other error is rethrown
  after the loop, as `createRemoteStepNotificationRecoveryTick` does).
- Changeset `.changeset/flowsafe-remote-step-expiry.md`:
  `"@proofoftech/flowsafe": minor` — "Add `RemoteStepJournal.settleExpiredInvocation` and
  `settleExpiredInvocations`, which settle a `pending` or `dispatched`
  remote-step invocation with no retained result, after its deadline, to
  `failed` / `deadline-expired`, and the `remoteStepExpiry` maintenance duty
  (`remoteStepExpiryTick`, `maintenance.remoteStepExpiryIntervalMs`,
  `createRemoteStepExpirySweep`). `recordResult` refuses a settled
  invocation before calling the host verifier. The drain inventory adds the
  `informational` class and the `expired-remote-steps` category; such rows no
  longer count as `remote-steps` work. Code that switches over
  `InventoryCategoryClass` or `InventoryCategory` must handle the new members."
- PR: `feat(flowsafe): settle expired remote-step invocations and report them outside drain work`.

### CP-F2: Run close settles open remote-step invocations (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes (terminate and deadline
  paths). Parallel-safe: no (after CP-F1; shares `durable-object.ts` with
  CP-F5).
- Files: `do-runner/remote-step-journal.ts` (`settleClosedRunInvocations`,
  reader type), `do-runner/durable-object.ts`
  (`#settleClosedRunInvocationsBestEffort`, calls in `/terminate` and
  `/deadline`), tests `remote-step-journal.test.ts`, `durable-object.test.ts`;
  docs `docs/do-runner-design.md`.
- Implements: D-1.5, B/A-3.
- Changeset `.changeset/flowsafe-run-close-remote-steps.md`:
  `"@proofoftech/flowsafe": minor` — "Terminating a run or timing it out
  settles its open remote-step invocations without a retained result:
  `deadline-expired` past their deadline, otherwise `terminal-not-success`.
  The settlement runs after the run closes through the optional
  `settleClosedRunInvocations` member of `WorkflowRemoteStepContinuationReader`;
  the `remoteStepExpiry` duty settles any it misses."
- PR: `feat(flowsafe): settle a closed run's open remote-step invocations`.

### CP-F3: Abandoned unbound start reservations (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes (terminal transition and
  purge of reservations). Parallel-safe: no (after CP-F1; shares
  `inventory.ts` and `flowsafe-worker.ts`; shares `run-router.ts` with CP-F5).
- Files: `do-runner/start-idempotency.ts`, `do-runner/start-reservation-contract.ts`,
  `do-runner/inventory.ts` (D-2.8), `do-runner/d1-storage.ts` (D-2.7),
  `host-kit/run-router.ts` (pass `request.signal`), `agent-host/thread-topology.ts`
  (optional `signal` on `AgentThreadStartInput`), `host-kit/flowsafe-worker.ts`
  (abandon step in `runPurgeMaintenance`, abandoned purge, `/admin/settle-unprogressable`),
  `do-runner/index.ts`, tests `start-idempotency.test.ts`, `inventory.test.ts`,
  `d1-storage.test.ts`, `mastra-schema-guard.test.ts`, `host-kit/flowsafe-worker.test.ts`,
  `host-kit/run-router.test.ts`; docs `docs/do-runner-design.md`,
  `docs/deployment-reference.md` (admin route).
- Implements: D-2.1 to D-2.8, B/A-6.
- Changeset `.changeset/flowsafe-abandoned-start-reservations.md`:
  `"@proofoftech/flowsafe": minor` — "`beginIdempotentStart` accepts
  `{ signal }` and writes no claim after the signal fires
  (`IdempotentStartAbortedError`). An unbound start reservation idle for five
  minutes is expired: a same-key start revives and claims it, maintenance and
  the new `POST /admin/settle-unprogressable` route abandon it (an unbound
  `terminal` row; `isAbandonedReservation`), retention purges abandoned rows on
  the terminal window, and the drain inventory reports expired and abandoned
  unbound rows in the informational `abandoned-start-reservations` category
  instead of `start-reservations`. No schema change; older versions read the
  rows this version writes."
- PR: `feat(flowsafe): abandon unbound start reservations their caller gave up on`.

### CP-F4: Legacy drain classifier (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: no (pure function and tests;
  reviewer reads D-3.3). Parallel-safe: no (integration test needs CP-F1 and
  CP-F3).
- Files: new `do-runner/legacy-drain-classifier.ts` (SPDX header; type-only
  imports), new `do-runner/legacy-drain-classifier.test.ts`,
  `do-runner/index.ts`, `host-kit/maintenance-capability.ts` (re-export; keep
  that entry free of Cloudflare-only imports), packed-surface test that pins
  the `host-kit/maintenance-capability` exports if one exists (locate with
  `git grep maintenance-capability packages/flowsafe/scripts`), docs
  `docs/do-runner-design.md` (a "Draining a 0.31.0 runner" section stating
  D-3.2 and D-3.3 in user language).
- Implements: D-3.1 to D-3.5. Signature:
  `classifyLegacyDrainRow(input: { sourceVersion: string; category: string;
  entry: { key: readonly string[]; detail: Readonly<Record<string, unknown>> };
  now: number; liveRunIds?: ReadonlySet<string> }): { classification:
  'expired-unprogressable' | 'blocking'; reason: string; key?: readonly
  string[] }`, plus `LEGACY_DRAIN_EXPIRY_MARGIN_MS` and
  `LEGACY_DRAIN_CLASSIFIER_SOURCE_VERSIONS = ['0.31.0']`.
- Changeset `.changeset/flowsafe-legacy-drain-classifier.md`:
  `"@proofoftech/flowsafe": minor` — "Add `classifyLegacyDrainRow`, a pure
  classifier for rows of a Flowsafe 0.31.0 `/admin/inventory` response. It
  marks an expired `pending` or `dispatched` remote step with no result, and
  an old `started` start reservation whose run is not live, as
  `expired-unprogressable`, and every other row as `blocking`. A drain proof
  must classify every sweep, including the re-sweep after `migration-locked`;
  after promotion this version's maintenance settles those rows."
- PR: `feat(flowsafe): classify unprogressable rows in 0.31.0 drain inventories`.

### CP-F5: Terminate during the first leg (R2, or R3 under D-R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes (terminate/cancel and
  authorization). Parallel-safe: no (shares `durable-object.ts` with CP-F2 and
  `run-router.ts` with CP-F3; merge last).
- Files: `approval-api/resource-ownership.ts` (`reservedOwner` on both
  stores, optional on the interface), `approval-api/actor-context.ts`
  (`canAccessReservedResource`), `host-kit/run-router.ts`,
  `do-runner/durable-object.ts` (replay early 404), `do-runner/runtime.ts`
  (`RunTerminalConflictError.reason`), `do-runner/do-error-response.ts`,
  tests `durable-object.test.ts`, `run-router.test.ts`,
  `approval-api/resource-ownership.test.ts` (locate the store tests with
  `git grep -l reserveAll packages/flowsafe/src/approval-api`); docs
  `docs/do-runner-design.md` or `docs/approval-system.md` where terminate is
  described.
- Implements: D-6.1 to D-6.5, B/A-7.
- Changeset `.changeset/flowsafe-first-leg-terminate.md`:
  `"@proofoftech/flowsafe": minor` — "`POST /runs/:workflowId/:runId/terminate`
  cancels a run during its first leg when the caller is the run's reserved
  owner. A run that ends before the cancellation applies answers 409 with
  reason code `RUN_TERMINAL_CONFLICT`; every `RunTerminalConflictError`
  response now carries that reason. A terminate replay for a run whose start
  is still live answers 404 at once instead of waiting for the leg. Custom
  `ResourceOwnershipStore` implementations may add `reservedOwner` to enable
  first-leg terminate."
- PR: `fix(flowsafe): terminate a run during its first leg`.

## Release section

Steps from `docs/maintainer-guide.md` § Release flow, per release.

### R1: Breakwater 0.18.0

1. Merge CP-B1 (with its changeset) into `dev` after CI and the risk review.
2. The version workflow (`.github/workflows/version.yml`) opens or updates the
   `Version Packages` pull request against `dev`.
3. Review the generated version (0.18.0) and changelog; merge it into `dev`.
4. CI runs the full gate on the versioned `dev` commit; it must be green.
5. Open the promotion pull request `dev` → `main`.
6. Confirm the promotion contains no pending `.changeset/*.md` file and no
   Flowsafe source change.
7. Confirm publish credentials: a trusted publisher on npmjs.com for
   `@proofoftech/breakwater` naming `ProofOfTechOrg/anchorage`, `release.yml`
   and the `npm` environment, with `npm publish` allowed; the `npm` GitHub
   environment allows only `main` and holds `NPM_TOKEN`; no repository or
   organization secret is named `NPM_TOKEN`. **Owner's hands** only if the
   trusted publisher is missing: creating one is an npmjs.com action by an
   owner of the package, no earlier than two days before step 8, because npm
   expires a configuration that completes no publish within two days. Check
   first with `npm view @proofoftech/breakwater@0.17.1
   _npmUser.trustedPublisher --json` (prints the publisher for an OIDC
   publish; nothing for an `NPM_TOKEN` fallback).
8. Merge to `main` (repository owner or a maintainer with merge rights).
9. `release.yml` publishes with provenance, tags `@proofoftech/breakwater@0.18.0`
   and creates the GitHub release.
10. Confirm the npm tarball, the packed-consumer export smoke, release notes,
    Pages API docs and the production showcase; run the `npm view … 0.18.0
    _npmUser.trustedPublisher --json` check.

### R2: Flowsafe 0.32.0

Same ten steps, after R1's step 8. Step 1 merges CP-F1, CP-F2, CP-F3, CP-F4
and CP-F5 (or CP-F1 to CP-F4 under D-R2's cut line). Step 6 confirms no
pending changeset. Step 7 checks `@proofoftech/flowsafe`'s trusted publisher
(`npm view @proofoftech/flowsafe@0.31.0 _npmUser.trustedPublisher --json`).
`PUBLISH_PREREQUISITES` in `scripts/publish-ordered.mjs` publishes Breakwater
before Flowsafe; with Breakwater already at 0.18.0 nothing new publishes for
it. Release notes must state, for consumers: the new schema column and
staging (ask 2), the new `abandoned` reservation state (an exhaustive switch
over `START_RESERVATION_STATES` must handle it), the new inventory class
`informational` and its categories, the new maintenance duties and their
config keys, and that the classifier applies only to 0.31.0 inventories.

## Owner rulings

Dubai time (GST, UTC+4).

- 2026-11-29, about 12:4x GST, Guru Charan Gupta: "You send subagents and do the anchorage work as well."
- 2026-11-29, about 12:4x GST, Guru Charan Gupta: "start the anchorage after seal, clear and continue."

What they changed: this repository's work is executed by the requesting
session's subagents now, wave 1 first, rather than handed to a separate
session.

## Appendix: current-state anchors

Verbatim from `origin/dev` at `6c2c8985`. Line numbers are to re-confirm.
Anchors not reproduced here (A2 `issuePermit`, A3 `consumePermit`, A5
`/deadline`, B3 connector guard construction, C2 reservation mutations) are
cited by line range in the evidence sections; read them in the worktree.

### A1. `validLifecycle` — `packages/flowsafe/src/do-runner/remote-step-journal.ts:414-451`

```ts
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
```

### A4. `recordResult` write — `remote-step-journal.ts:2073-2102`

```ts
    const result = await this.#db
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET result_json = ?, result_digest = ?, quiescence_digest = ?,
            executor_quiescent_at = ?, status = 'result-retained',
            write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ? AND permit_digest = ?
          AND permit_consumed_at IS NOT NULL AND result_json IS NULL
          AND status = 'dispatched'
        RETURNING *`)
      // …bind…
    if (rowResult(result))
      return { kind: 'recorded', resultJson, resultDigest };
    const after = rowResult(/* SELECT * … */);
    if (!after)
      throw new RemoteStepRefusal(503, 'remote step result is unreadable');
    return replay(after);
```

### A6. `remote-steps` inventory — `packages/flowsafe/src/do-runner/inventory.ts:1085-1103` and `:982-1004`

```ts
      case 'remote-steps':
        return {
          key: ['invocation_id'],
          detail: [
            'workflow_id',
            'run_id',
            'agent_id',
            'thread_id',
            'status',
            'deadline_at',
            'permit_generation',
            'permit_consumed_at',
          ],
          where:
            "status NOT IN ('failed', 'settled') OR settlement_outcome IN ('advanced-without-proof', 'deadline-expired') OR (status = 'settled' AND (settlement_outcome IS NOT 'applied' OR result_json IS NULL OR result_digest IS NULL OR executor_quiescent_at IS NULL)) OR (permit_consumed_at IS NOT NULL AND executor_quiescent_at IS NULL)",
          binds: [],
        };
```

```ts
    if (!columns.has('operation_state')) return base;
    if (!columns.has('resume_admitted_at'))
      throw new Error('remote step inventory schema is unreadable');
    return {
      ...base,
      detail: [
        ...base.detail,
        'operation_state',
        'resume_admitted_at',
        'settlement_outcome',
      ],
      where: `((${base.where}) OR
        (operation_state IN ('resume-admitted', 'unresolved')
          AND status IN ('failed', 'settled')
          AND settlement_outcome IS NOT 'applied'))`,
    };
```

### A7. `start-reservations` inventory — `inventory.ts:1181-1207`

```ts
      case 'start-reservations': {
        // Everything except 'terminal' — derived from the reservation state
        // list rather than spelled, so a new state joins this category by
        // default instead of vanishing from it.
        const unsettled = START_RESERVATION_STATES.filter(
          (state) => state !== 'terminal',
        );
        return {
          key: ['key'],
          detail: [
            'state',
            'owner_kind',
            'owner_id',
            'target_kind',
            'target_id',
            'run_id',
            'thread_id',
            'updated_at',
          ],
          where: `state IN (${placeholdersFor(unsettled)})`,
          binds: unsettled,
        };
      }
```

### B1. Credential list — `packages/breakwater/src/connector-sdk/egress-fetch.ts:308-315`

```ts
// The fetch spec strips credentials on cross-ORIGIN hops; a manual follower
// that forgot this would leak Authorization to whatever host the allowed one
// redirected to.
const CREDENTIAL_HEADER_NAMES = [
  'authorization',
  'cookie',
  'proxy-authorization',
] as const;
```

### B2. Redirect loop tail — `egress-fetch.ts:528-557`

```ts
      const nextUrl = checkUrl(location, hop, url);
      headers ??= new (requireGlobal<HeadersConstructor>('Headers'))(
        requestInit.headers,
      );
      const nextMethod = redirectMethod(status, method);
      if (nextMethod !== method) {
        body = null;
        for (const name of BODY_HEADER_NAMES) headers.delete(name);
      } else if (body !== null && isOneShotBody(body)) {
        throw new EgressGuardError(/* … EGRESS_REDIRECT_BODY_UNREPLAYABLE … */);
      }
      if (nextUrl.origin !== url.origin) {
        for (const name of CREDENTIAL_HEADER_NAMES) headers.delete(name);
      }
      method = nextMethod;
      url = nextUrl;
      response = await base(url.href, {
        ...requestInit,
        method,
        headers,
        body,
        redirect: 'manual',
      });
```

`checkUrl` (`:408-446`) accepts `http:` and `https:` and checks
`domainAllowed(normalizeDomain(url.hostname), normalizedHosts)`; the hostname
excludes the port.

### C1. Claim sites — `packages/flowsafe/src/do-runner/start-idempotency.ts`

`beginIdempotentStart`, `:1250-1262`:

```ts
  const { reservation, created } = await store.reserve(capturedRequest);
  let decision: IdempotentStartDecision<T>;
  // A creator can read back another caller's released reservation.
  if (
    created &&
    reservation.binding.kind === 'unbound' &&
    reservation.state === 'reserved' &&
    reservation.updatedAt === reservation.createdAt
  ) {
    const claimed = await store.claimReservation(reservation);
    if (claimed !== undefined) return { kind: 'start', reservation: claimed };
    decision = await resolveLostClaim(store, reservation, capturedSurface);
  } else
    decision = await resolveExistingReservation(store, reservation, capturedSurface, true);
```

`resolveExistingReservation`, tail (`:1397-1409`):

```ts
  } else if (mayClaim && observed.state === 'reserved' && observed.binding.kind === 'unbound') {
    if (await surface.live(observed)) throw new IdempotentStartPendingError(observed);
    const claimed = await store.claimReservation(observed);
    if (claimed !== undefined) return { kind: 'start', reservation: claimed };
    return resolveLostClaim(store, observed, surface);
  }
  if (observed.state === 'terminal') throw new IdempotentStartAlreadySettledError(observed);
  if (await surface.live(observed)) throw new IdempotentStartPendingError(observed);
  throw new IdempotentStartUnresolvableError(observed);
```

`claimReservation` write (`:655-701`):

```sql
UPDATE flowsafe_start_idempotency SET state = 'started', updated_at = ?
WHERE key = ? AND run_id = ?
  AND owner_kind = ? AND owner_id = ?
  AND target_kind = ? AND target_id = ? AND thread_id IS ?
  AND created_at = ? AND updated_at = ? AND state = ?
  AND state = 'reserved'
  AND start_token = '' AND start_table_prefix IS NULL AND start_workflow_id IS NULL
RETURNING *
```

### F. Terminate path

`owner()` — `packages/flowsafe/src/approval-api/resource-ownership.ts:331-336`:

```sql
SELECT owner_kind, owner_id FROM flowsafe_resource_owners
WHERE resource_kind = ? AND resource_id = ?
  AND reservation_token IS NULL
```

(The table constant is `RESOURCE_OWNERSHIP_TABLE`; re-confirm its value.)

Router — `packages/flowsafe/src/host-kit/run-router.ts:610-632`:

```ts
      let replayOnly = false;
      if (workflowId && runId && segments.length >= 3) {
        try {
          await requireResourceAccess(
            context,
            'run',
            runId,
            request.method === 'GET' ? 'read' : 'write',
            'run',
          );
        } catch (error) {
          if (
            !isTerminate ||
            !(error instanceof RunRouteError) ||
            error.status !== 404
          ) {
            throw error;
          }
          // Ownership is deliberately gone after terminal cleanup. Only the
          // owner DO may authorize this replay against persisted exact
          // principals; every other case remains the same opaque 404.
          replayOnly = true;
        }
      }
```

Durable Object — `packages/flowsafe/src/do-runner/durable-object.ts:3134-3190`:

```ts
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
      const preflightOwner = await this.runOwnership(this.env).owner(
        'run',
        runId,
      );
      if (action === 'terminate') {
        await runtime.cancelActiveExecution(workflowId, runId, 'cancelled', [
          principal,
          preflightOwner ?? principal,
        ]);
      }
      return this.#withOperationLock(async () => {
        const owner = await this.runOwnership(this.env).owner('run', runId);
        if (action === 'terminate-replay') {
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
        );
        const summary = await this.#finalizeTerminal(
          runtime,
          workflowId,
          runId,
          owner ?? principal,
          result,
        );
        await this.#reconcileSuspensionDeadlinesBestEffort(
          workflowId,
          runId,
          summary,
        );
        this.#broadcastRunSummary(summary);
        return json(summary);
      });
    }
```

`RunTerminalConflictError` — `packages/flowsafe/src/do-runner/runtime.ts:262-279`:

```ts
export class RunTerminalConflictError extends Error {
  readonly status = 409;

  constructor(
    workflowId: string,
    runId: string,
    runStatus: RunStatus,
    conflict:
      | 'terminal'
      | 'ending'
      | 'leg-running'
      | 'no-terminal-transition' = 'terminal',
  ) {
    super(
      `run '${runId}' of workflow '${workflowId}' ${RUN_CONFLICT_CONDITIONS[conflict]} with status '${runStatus}'`,
    );
    this.name = 'RunTerminalConflictError';
  }
}
```
