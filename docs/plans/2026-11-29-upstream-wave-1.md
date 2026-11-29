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
- Workflow state: `CI` (`ci.yml`) and `Documentation links`
  (`docs-links.yml`) were re-enabled on 2026-11-29 after being disabled since
  2026-10-19. `Version` (`version.yml`), `Release` (`release.yml`) and `API
  documentation` (`pages.yml`) are still disabled; each is enabled with
  `gh workflow enable <file> -R ProofOfTechOrg/anchorage` at the release step
  that needs it (Release section).
  Superseded by [R1](#r1-and-cp-b1-breakwater-0180) for workflow enablement status.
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
  Superseded by [CP-F1](#cp-f1-remote-step-expiry) for the inference about late workflow results.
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
  Superseded by [CP-F3](#cp-f3-abandoned-start-reservations) for the reservation state and schema claim.
- **D-R4. No `@proofoftech/fleet-control` release.** The ask 2 brief asks for
  one, but that package is no longer in this repository (`packages/` holds
  `breakwater`, `flowsafe`, `showcase`, `agent-starter`); the consumer owns
  it and repins it.

### Rollback from 0.32.0 to 0.31.0 (every R2 change)

- **D-R5. Rollback analysis.** A deployment that ran 0.32.0 and is rolled
  back to a 0.31.0 runner keeps every row 0.32.0 wrote. Per change:

  | Change | What 0.31.0 sees | Consequence and how it clears |
  | --- | --- | --- |
  | CP-F1/CP-F2 settled remote steps (`failed`, `deadline-expired` or `terminal-not-success`, permit columns kept) | Decodes them (both literals are in 0.31.0's `validLifecycle`); its `remote-steps` predicate counts them as work (`settlement_outcome = 'deadline-expired'`, or `permit_consumed_at IS NOT NULL AND executor_quiescent_at IS NULL`) | The 0.31.0 drain blocks on them; the 0.32.0 classifier passes them from the v5 `settlement_outcome` detail (D-3.6), so a consumer drain using the classifier proceeds. A consumer not using it must roll forward to 0.32.0 to drain. A late `recordResult` on such a row fails on 0.31.0 with `409 remote step result conflicts`; no state changes. |
  | CP-F1 `recordResult` / `consumePermit` early refusals | Code only | None. |
  | CP-F1 informational class and categories | Gone with the code | A consumer that requests `expired-remote-steps` from 0.31.0 gets 400 (D-3.7). |
  | CP-F1 `remoteStepExpiry` config, CP-F3 `{ signal }`, `AgentThreadStartInput.signal` | Host code compiled against 0.32.0 types | Host code that rolls its package back must drop the config keys and arguments to type-check; at runtime 0.31.0 ignores them. |
  | CP-F3 abandoned rows (terminal, unbound) | Decodes as a terminal unbound reservation; not `start-reservations` work; 0.31.0 retention's orphan pass skips unbound rows (`row.binding.kind !== 'bound'`), so never purges them | A same-key start answers `IdempotentStartAlreadySettledError` (409) instead of being revived; the caller uses a new key. The rows stay until a later 0.32.0 runner's retention purges them. No drain impact. |
  | CP-F3 revived rows | Ordinary `reserved` / `started` rows | None. |
  | CP-F3/D-2.9 bound rows settled terminal | Ordinary terminal reservations | A same-key start is refused as settled, as for any terminal key. |
  | CP-F3 admin route | 404 | None. |
  | CP-F5 `reservedOwner`, typed 409, replay early 404 | Code only; no stored state | Terminate reverts to 0.31.0 behavior. |
  | CP-F4 classifier | Runs in the consumer, not the runner | Unaffected; it is designed for a 0.31.0 inventory. |

  Superseded by [CP-F5](#cp-f5-first-leg-terminate) for the first-leg cancel's stored intent.

  No R2 change alters a schema, a column set, a CHECK constraint or a state
  value, so 0.31.0 opens every table 0.32.0 touched. Rejected: a migration
  that re-opens settled rows on rollback (no supported 0.31.0 path could run
  it, and re-opened rows would block drains again).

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
  `consumePermit`'s early `if (invocation.permitConsumedAt !== undefined)
  return { kind: 'already-consumed' }` (`:1950-1951`) gains the same rule:
  when `invocation.status === 'failed'` it throws `409 remote step invocation
  is settled` instead; for every other status (including `result-retained`,
  where a host retry expects `already-consumed`) it is unchanged. The
  post-write branch returns `already-consumed` only when `after.status !==
  'failed'`.
  Superseded by [CP-F1](#cp-f1-remote-step-expiry) for deadline checks on workflow results.
- **D-1.4a. The expiry settlement fires only when a late result can no longer
  be used (one rule for the single call, the sweep and the inventory).** A
  remote-step invocation is *unusable* when its result, recorded now, could
  never advance its run. That is true when any of these holds:
  1. the run snapshot (`"<table_prefix>mastra_workflow_snapshot"`, matching
     `workflow_name` and `run_id`) is terminal (`RUN_TERMINAL_SNAPSHOT_SQL`)
     or absent (retention removes a snapshot only after the run is terminal);
  2. the run's own deadline (`authoritativeStatus(...).deadlineAt`) is set
     and `<= now`;
  3. the target is `workflow`, the run has no deadline, and `deadline_at <=
     now` (`claimWorkflowResume` then compares against the invocation
     deadline and refuses).
  `settleExpiredInvocation` and the sweep require `deadline_at <= now` **and**
  unusable. Otherwise the single call answers `409 remote step run can still
  use a result` and the sweep skips the row. Each condition is monotone
  (terminal, absent and past-deadline never revert), so reading the run
  before the conditional write is race-free; the write still re-checks
  condition 1 in SQL for rows decided by it. This keeps D-1.4: a late result
  on a live run with a later run deadline stays usable until that deadline,
  when the run's deadline duty times the run out and CP-F2 settles the
  invocation on close. Agent targets with a live run and no run deadline are
  never settled by expiry (`claimResume` has no deadline check and
  `settleAfterResume` can still apply a late result); only run close settles
  them.
  Stranded runs: under condition 3 the run stays `suspended` with no
  deadline and no way to resume (a retained result would be refused at
  claim). That was already true on 0.31.0; the settlement makes it visible
  instead of hiding it. The sweep logs one `remote-step-expired-run-suspended`
  line (workflow id, run id, invocation id) per such settlement and counts
  them in its result as `suspendedRuns`; the run remains `runs` work in the
  inventory, so a drain blocks on it and the operator terminates it. Rejected:
  settling on `deadline_at <= now` alone (the review's finding: it cuts off
  late results on live runs that D-1.4 keeps usable, and leaves those runs
  suspended without notice); recording that cut-off as intended (changes the
  workflow path's documented late-result behavior for every host to serve a
  drain problem that only concerns terminal runs).
  Superseded by [CP-F1](#cp-f1-remote-step-expiry) for expiry eligibility and the snapshot guard.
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
  Superseded by [CP-F2](#cp-f2-run-close-settlement) for recovery paths and retained results.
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
- **D-1.7. The sweep selects candidates by `deadline_at <= now`, filtered to
  the journal's `deployment_id` and `table_prefix`, then applies D-1.4a per
  row, with no new index.** Adding an index means a schema stage and changes the
  strict `validV5` schema check (`remote-step-journal.ts:1103-...`); the
  table holds one row per remote-step invocation and the duty reads at most
  `limit` ids per pass. Rejected: a partial index on open rows (schema stage
  for a bounded scan).
  Superseded by [CP-F1](#cp-f1-remote-step-expiry) and [CP-F2](#cp-f2-run-close-settlement) for sweep candidate selection.
- **D-1.8. Inventory: immovable `failed` rows and unusable open rows leave
  `remote-steps` and appear in a new informational category
  `expired-remote-steps`.** Two shapes, both with `operation_state IS NULL`:
  - `status = 'failed' AND settlement_outcome IN ('deadline-expired',
    'terminal-not-success')`, with or without a result. No statement in
    0.31.0 or 0.32.0 moves a `failed` row (`issuePermit` refuses `failed`;
    `consumePermit`, `recordResult`, the claim and settle paths all require
    another status; notification recovery selects `result-retained` and
    `resuming`), so it can never be drain work. This also covers rows the
    0.31.0 resume path already settled as `deadline-expired` with a result,
    which today block every drain permanently; it is the same defect as the
    ask, and including them keeps the 0.32.0 inventory consistent with the
    classifier's rollback rule (D-3.6). `advanced-without-proof` stays work
    (an effect that may have applied without proof needs an operator).
  - `status IN ('pending', 'dispatched') AND result_json IS NULL AND
    deadline_at <= ?now` **and** the run snapshot under the inventory's own
    prefix is terminal or absent (D-1.4a condition 1, expressed in SQL with
    `table_prefix = ?ownPrefix`). Rows of another prefix, and rows decided
    only by conditions 2 or 3, stay work until the sweep settles them, since
    the inventory cannot read the run deadline in SQL.
  Rows with a retained result and any other status keep today's predicate.
  Rejected: reusing class `standing` (it means configuration a
  migration carries, which an operator reconciles on the far side; expired
  residue is not configuration); reporting only a `totals` count (the brief
  asks that an operator can still see the rows).
  Superseded by [CP-F1](#cp-f1-remote-step-expiry) for expired rows with consumed permits.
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
  "audit event" is met by that line. Missing or old tables: it reads the
  schema stage first, the way `settleExecution` does (`:916-920`); an absent
  table (stage `undefined`) returns 0 and a table below stage 3 (no binding
  columns) returns 0 without issuing the `UPDATE`, so a deployment that has
  never reserved records no `maintenance-error`. The bound settlement in
  D-2.9 follows the same rule.
  Superseded by [CP-F4](#cp-f4-legacy-drain-classifier) for abandonment of legacy rows with an empty run ID.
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
  Superseded by [CP-F3](#cp-f3-abandoned-start-reservations) for the response and partial commits.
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
  row stays work until D-2.9 settles it.
  Superseded by [CP-F4](#cp-f4-legacy-drain-classifier) for the legacy rows covered by the unbound inventory predicate.
- **D-2.9. Maintenance also settles a bound `started` reservation whose run is
  terminal or absent, after the margin.** This closes the acceptance gap the
  review found: the classifier (D-3.2) passes an old `started` row whose run
  is not live without knowing whether it is bound, so 0.32.0's first pass must
  settle both shapes or the first drain on the new runner blocks on the rows
  the classifier let through. New store method
  `settleOrphanedBoundReservations({ tablePrefix, olderThanMs, fence })`, run
  in the same `start-reservation-abandon` maintenance step and from the admin
  route (D-2.6):
  ```sql
  UPDATE flowsafe_start_idempotency AS r SET state = 'terminal', updated_at = ?now
  WHERE r.state = 'started' AND r.start_token <> '' AND r.start_token IS NOT NULL
    AND r.start_table_prefix IS ?ownPrefix AND r.start_workflow_id IS NOT NULL
    AND r.updated_at <= ?cutoff
    AND (NOT EXISTS (SELECT 1 FROM "<ownPrefix>mastra_workflow_snapshot" s
                     WHERE s.workflow_name = r.start_workflow_id AND s.run_id = r.run_id)
         OR EXISTS (SELECT 1 FROM "<ownPrefix>mastra_workflow_snapshot" s
                    WHERE s.workflow_name = r.start_workflow_id AND s.run_id = r.run_id
                      AND (<RUN_TERMINAL_SNAPSHOT_SQL on s.snapshot>)))
    AND <fence predicate, state IN ('open','draining')>
  RETURNING *
  ```
  `olderThanMs >= LEGACY_DRAIN_EXPIRY_MARGIN_MS['start-reservations']`
  (900 000), one `start-reservation-orphan-settled` log line per row
  (key, run id, run state `terminal` or `absent`, age). Only rows bound to
  the deployment's own storage prefix are touched (`start_table_prefix IS
  ?ownPrefix`, with `NULL` for an unprefixed deployment, matching how
  `bindPreparedStart` stores it); rows of another prefix are that prefix's
  runner's to settle.
  Why it is safe:
  - Terminal run: this is the write the start path itself makes at finish
    (`settleStartExecution`) and retention makes in the run's snapshot
    group; doing it earlier changes only when the key reads as spent.
    `settleExecution`'s own guard `state <> 'terminal'` makes a later
    settlement by the start path or retention a no-op.
  - Absent run: binding (`bindPreparedStart`, or the fenced admission) runs
    before `#createRun` and `run.start`, so a bound row with no snapshot row
    is a start whose engine never wrote a row. The only actor left is the
    Durable Object's run-owner recovery (`#recoverRunOwner`,
    `durable-object.ts:2058-2156`), which runs on a 60-second alarm. After
    15 minutes it has either recovered the start (which writes the snapshot,
    so the row is no longer absent and this statement skips it) or keeps
    re-arming as `run start recovery is unresolved`. Confidence moderate:
    I did not read `runtime.recoverStartAttempt`. The writer must read it and
    confirm that, for a bound reservation already `terminal`, a later
    recovery neither creates a run under that reservation nor fails on the
    terminal state. If it can still create a run, the writer drops the
    `NOT EXISTS` branch (terminal runs only) and CP-F4's classifier returns
    `blocking` for a `start-reservations` row unless the caller also supplies
    the run as terminal (see D-3.2), and records the change in the pull
    request; the writer does not improvise anything else.
  Rejected: leaving bound rows to retention (settles them only when the run
  is purged, 30 days by default, so the classified rows block the first
  drain on 0.32.0); making the classifier call every old `started` row
  `blocking` (fails ask 3's own evidence, whose row is unbound).
  Superseded by [CP-F3](#cp-f3-abandoned-start-reservations) and [CP-F4](#cp-f4-legacy-drain-classifier) for paging, proof of absence, and legacy cross-prefix settlement.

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
  visible. The classifier therefore takes one more input, `liveRuns: {
  runIds: ReadonlySet<string>; coversEveryPrefix: true }`: the `run_id`
  values from complete `runs` sweeps (every page) of **every** deployment
  whose storage prefix shares the D1 database, taken in the same drain
  sweep. A `start-reservations` row is `expired-unprogressable` only when
  `state === 'started'`, `updated_at <= now - margin`, and its `run_id` is
  not in `liveRuns.runIds`. Such a row is either unbound (no run was ever
  created) or bound to a run that is terminal or absent; 0.32.0's first
  maintenance pass settles both (D-2.4, D-2.9). A start still preparing its
  first snapshot row is covered by the margin, which is fifteen times the
  60-second Durable Object journal window `INVENTORY_DRAIN_PROOF` names.
  Without `liveRuns`, or with `coversEveryPrefix` not `true`, every
  `start-reservations` row is `blocking`.
  Multiple prefixes: `flowsafe_start_idempotency` is unprefixed and lists
  reservations of every prefix, while `/admin/inventory` reads `runs` from
  its own prefix only, and the 0.31.0 reservation detail does not carry
  `start_table_prefix`. A suspended run under another prefix would otherwise
  look not live. The classifier cannot check coverage itself, so the
  `coversEveryPrefix: true` literal is the consumer's explicit statement, and
  the drain documentation (D-3.7) says how to build it. Rejected: an optional
  plain `liveRunIds` set (a single-prefix assumption a consumer would make
  without noticing).
  The same `liveRuns` input is required for open `remote-steps` rows (D-3.6),
  for the same reason and so the classifier agrees with D-1.4a.
  **Requester's acceptance:** this is a weaker proof than ask 3 asked for
  (it does not prove an empty start token). The requesting session accepted
  it on 2026-11-29, together with the all-prefix precondition and D-2.9's
  settlement. The acceptance is reversible: if the requester withdraws it,
  CP-F4 returns `blocking` for every `start-reservations` row and D-2.9 is
  dropped, with no other change.
  Superseded by [CP-F4](#cp-f4-legacy-drain-classifier) for the empty-run-ID case and post-promotion settlement.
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
  Superseded by [CP-F4](#cp-f4-legacy-drain-classifier) for retained workflow results and post-lock sweep ordering.
- **D-3.4. Return shape.** `{ classification: 'expired-unprogressable' |
  'blocking'; reason: string; key?: readonly string[] }`, where `key` is the
  row's inventory key copied for the consumer's audit record, and `reason`
  is a fixed string per branch (never a value from the row).
- **D-3.5. "Settle on the new runner's first maintenance pass" is delivered by
  the new duties, not by classifier code.** After promotion the new runner's
  `remoteStepExpiry` duty (D-1.6, D-1.4a) and the
  `start-reservation-abandon` step (D-2.4 unbound, D-2.9 bound) settle every
  row the classifier passes; the integration test seeds every passing shape
  and proves it.
  Superseded by [CP-F4](#cp-f4-legacy-drain-classifier) for the maintenance configuration and bounded passes.
- **D-3.6. Exact `remote-steps` rule, including rows 0.32.0 settled (rollback
  case).** On a 0.31.0 inventory row (`detail` per the anchor above):
  - `status` in `pending | dispatched`, no `operation_state`, `deadline_at <=
    now - margin`, and `run_id` not in `liveRuns.runIds` →
    `expired-unprogressable`. The live-run condition is D-1.4a condition 1
    as the classifier can see it: a run in `runs` is live and may still use
    a late result, so its open row is `blocking`; when the run's own
    deadline passes, 0.31.0's deadline duty times it out and the next sweep
    passes the row.
  - `status === 'failed'`, `settlement_outcome` in `deadline-expired |
    terminal-not-success`, no `operation_state` → `expired-unprogressable`,
    whatever the run. This is how a 0.31.0 runner shows rows that 0.32.0
    settled, after a rollback, and also rows 0.31.0's own resume path
    settled as `deadline-expired`. Proof: no 0.31.0 statement moves a
    `failed` row (D-1.8). The evidence is `settlement_outcome`, which the
    `detail` carries only on the v5 remote-step schema (`#remoteStepQuery`).
    A v4 table has no `settlement_outcome` in `detail`, so such a row is
    `blocking`; 0.32.0 always migrates the journal to v5 on `initialize()`,
    so a v4 table after a rollback means the journal was never initialized by
    0.32.0 and holds no 0.32.0 settlements.
  - Everything else, including `advanced-without-proof`, any
    `operation_state`, `result-retained`, `resuming`, `settled`, a missing
    `status` or `deadline_at`, and unknown categories → `blocking`.
  Superseded by [CP-F4](#cp-f4-legacy-drain-classifier) for eligible retained workflow results.
- **D-3.7. Drain documentation for consumers.** The "Draining a 0.31.0
  runner" section (CP-F4) states: take categories and their classes from the
  **deployed** runner's `GET /admin/inventory` index response, never from the
  0.32.0 package's `INVENTORY_CATEGORIES` (a 0.31.0 runner answers `400
  unknown inventory category` for `expired-remote-steps` and
  `abandoned-start-reservations`); only `class === 'work'` must reach empty
  and `informational` never blocks (a proof written as `class !==
  'standing'` would block on it); build `liveRuns` from the `runs` category
  of every deployment sharing the database; classify every sweep, including
  the post-`migration-locked` re-sweep.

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
  Superseded by [CP-F5](#cp-f5-first-leg-terminate) for the exact-owner restriction in the decision heading.
- **D-6.2. Router: a reserved owner's terminate is a live terminate.** In the
  ownership block (`run-router.ts:603-633`), when `requireResourceAccess`
  answers 404 for a terminate, call `context.canAccessReservedResource?.('run',
  runId, 'write')`; true → `replayOnly = false` (dispatch `terminate`).
  When it is false or absent, re-read `context.canAccessResource('run',
  runId, 'write')` once: a first leg can commit its owner between the
  committed read and the reserved read, which makes both empty; the re-read
  then sees the committed owner and dispatches `terminate`, so that caller
  gets the typed 409 (D-6.4) instead of a replay 404. Only when both re-reads
  fail is `replayOnly = true`, as today. Everyone other than the run's owner
  (reserved or committed) keeps the opaque 404 path. Rejected: one combined
  "owner regardless of reservation" read (it would need a third store method
  and change the `ActorContext` contract for every resource kind to fix one
  route's race).
  Superseded by [CP-F5](#cp-f5-first-leg-terminate) for which principals can terminate a reserved run.
- **D-6.3. DO and runtime: the live terminate works once dispatched, except
  before the run row exists, which this plan closes.** With `preflightOwner`
  undefined the DO cancels with replay principals `[principal, principal]`
  outside the lock; the leg ends cancelled; the start's `#finishRunOwner`
  runs terminal effects; the queued `terminateAsPrincipal` takes the
  `lifecycle.terminal` branch and returns the summary.
  Pre-row window (review finding): `cancelActiveExecution` begins with
  `#readForTransition`, which throws `UnknownRunError` when no snapshot row
  exists. That window runs from `#reserveRunOwner` through `#withLeg`'s
  marker write, `runtime.start`'s leg registration, the fenced admission or
  `#createRun`, and, for an unfenced start, the engine's first persist,
  which can land after the lifecycle-locked engine entry. A terminate inside
  it would still answer 404 and the run would complete. Fix, in two places
  (B/A-7):
  1. Runtime: in `cancelActiveExecution`, when `#readForTransition` throws
     `UnknownRunError` and `#activeRuns` holds the run (its leg is
     registered in this runtime), record `active.pendingTerminal = {
     status: intendedStatus, principals }` and
     `#terminalAbortIntents.set(key, intendedStatus)`; if `active.run` is
     set, call `run.cancel()` and abort `legAbort` as the normal path does;
     return `true`. `runtime.start`, inside the `#withLifecycleLock` section
     that creates the run and calls `run.start(...)`, checks
     `active.pendingTerminal` (and the start option `pendingTerminal()`,
     below) immediately after `run.start(...)` returns its promise and, if
     set, calls `run.cancel()` and `legAbort.abort(terminalLegAbortReason(status))`
     before releasing the lock. Because `cancelActiveExecution` holds the
     same lifecycle lock for its read, the check-and-set cannot interleave:
     a cancel either lands before engine entry (the start applies it) or
     after (`active.run` is set and the cancel applies directly). The engine
     records `canceled`; the existing `currentStatus === 'canceled' &&
     abortIntent === status` branch of `#transitionTerminalLocked` then
     accepts the queued `terminateAsPrincipal` and projects the terminal
     lifecycle with `[principal, owner]`.
  2. DO: before the leg is registered in the runtime (`#withLeg`'s marker
     write) the runtime cannot see the run. In the `terminate` branch, when
     `cancelActiveExecution` throws `UnknownRunError` and
     `this.#startsInFlight.get(key)` holds a frame, set
     `frame.pendingTerminal = 'cancelled'` instead of failing, and pass
     `pendingTerminal: () => frame.pendingTerminal` into `runtime.start`
     (a new optional start option consulted at the point in 1). The
     request then proceeds into the lock as usual.
  The second gap the review names (row present, `active.run` not yet set) does
  not exist: the fenced admission write, `#createRun`, `active.run = run`
  and `run.start` all run inside one `#withLifecycleLock` section
  (`runtime.ts:1795-1968`), and `cancelActiveExecution` reads under that lock.
  Rejected: waiting in the DO for the start's admission before cancelling (it
  needs a new promise plumbed from the runtime's storage scope and still
  races the unfenced engine's first persist); skipping engine entry when a
  cancel is pending (no row would ever exist, so the queued terminate would
  answer 404, which is the failure being fixed).
  Superseded by [CP-F5](#cp-f5-first-leg-terminate) for replay principals, durable intent, and engine abort ordering.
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
  Superseded by [CP-F5](#cp-f5-first-leg-terminate) for the live-start check and replay after release.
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
   from the journal's → `404 invocation not found`; the run can still use a
   result (D-1.4a: snapshot present and non-terminal, and neither condition
   2 nor 3 holds; read the snapshot row and, when present,
   `this.#runtime.authoritativeStatus(workflowId, runId)`) → `remote step run
   can still use a result`.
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
  -- only when step 3 decided by D-1.4a condition 1:
  AND NOT EXISTS (SELECT 1 FROM "<table_prefix>mastra_workflow_snapshot" s
                  WHERE s.workflow_name = ? AND s.run_id = ?
                    AND NOT (<RUN_TERMINAL_SNAPSHOT_SQL on s.snapshot>))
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

Superseded by [CP-F1](#cp-f1-remote-step-expiry) for expiry eligibility and the live-snapshot compare-and-swap.

Race outcomes (each is a test): `issuePermit` after settlement refuses (its
early `status === 'failed'` check, and its SQL `status IN (...)`);
`consumePermit` after settlement refuses with `409 remote step invocation is
settled` on both paths: the early return at `:1950-1951` (`permitConsumedAt
!== undefined`, which settled consumed rows keep under D-1.2) throws when
`invocation.status === 'failed'`, and the post-write branch returns
`already-consumed` only when `after.status !== 'failed'` (D-1.4). A replayed
`consumePermit` on a `result-retained` row still returns `already-consumed`
(regression test). `recordResult` after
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

Superseded by [CP-F1](#cp-f1-remote-step-expiry) for the workflow deadline guard and refusal after a lost write.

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

Superseded by [CP-F2](#cp-f2-run-close-settlement) for the split updates, retained results, and recovery call sites.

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
-- expired-unprogressable (D-1.8)
operation_state IS NULL AND (
  (status = 'failed' AND settlement_outcome IN ('deadline-expired', 'terminal-not-success'))
  OR (status IN ('pending', 'dispatched') AND result_json IS NULL AND deadline_at <= ?now
      AND table_prefix = ?ownPrefix
      AND NOT EXISTS (SELECT 1 FROM "<ownPrefix>mastra_workflow_snapshot" s
                      WHERE s.workflow_name = workflow_id AND s.run_id = run_id
                        AND NOT (<RUN_TERMINAL_SNAPSHOT_SQL on s.snapshot>))))
```

`?ownPrefix` is the inventory's `tablePrefix` (empty string when
unprefixed, matching how the journal stores `table_prefix`; the writer
confirms against `validateTablePrefix` and the journal's insert). When the
prefixed snapshot table does not exist, the `NOT EXISTS` subquery would fail;
`#remoteStepQuery` checks for the table once (`sqlite_schema`) and, when it is
absent, uses `NOT EXISTS`-free text (every run is absent, so the open-row
branch reduces to the prefix and deadline terms).

On a v4 table (no `operation_state` column, `#remoteStepQuery` returns the
base query) the `operation_state IS NULL` term is omitted. `?now` is
`this.#now()` bound once per read. The v5 extension in `#remoteStepQuery`
(`OR (operation_state IN ('resume-admitted','unresolved') AND …)`) is kept
outside the `AND NOT`, because those rows carry a result. The new category
`expired-remote-steps` (class `informational`, same table, same key and
detail columns as `remote-steps` plus `settlement_outcome` and `settled_at`)
selects exactly `<expired-unprogressable>`.

Superseded by [CP-F1](#cp-f1-remote-step-expiry) for the consumed-permit guard on open rows.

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
  replayOnly =
    !(await context.canAccessReservedResource?.('run', runId, 'write')) &&
    !(await context.canAccessResource('run', runId, 'write')); // owner committed between the two reads (D-6.2)
}
```

Runtime before (`runtime.ts:2210-2322`): `cancelActiveExecution` throws
`UnknownRunError` from `#readForTransition` when the run row does not exist
yet, even while the run's leg is registered in `#activeRuns`.

After (D-6.3):

```ts
// cancelActiveExecution, inside the existing #withLifecycleLock callback
let read;
try { read = await this.#readForTransition(source, workflowId, runId); }
catch (error) {
  const active = this.#activeRuns.get(key);
  if (!(error instanceof UnknownRunError) || !active) throw error;
  active.pendingTerminal = { status: intendedStatus, principals: canonicalReplayPrincipals(replayPrincipals) };
  this.#terminalAbortIntents.set(key, intendedStatus);
  return active.run ? { run: active.run, legAbort: active.legAbort, key } : PENDING_START; // PENDING_START → return true without cancelling
}

// runtime.start, inside the #withLifecycleLock section, right after run.start(...) is invoked
const pending = active.pendingTerminal?.status ?? options.pendingTerminal?.();
if (pending) {
  this.#terminalAbortIntents.set(activeKey, pending);
  await run.cancel();
  active.legAbort?.abort(terminalLegAbortReason(pending));
}
```

DO (`durable-object.ts`, `terminate` branch): wrap the
`cancelActiveExecution` call; on `UnknownRunError` with
`this.#startsInFlight.get(this.#inFlightKey(workflowId, runId))` present, set
that frame's `pendingTerminal = 'cancelled'` and continue into the lock;
otherwise rethrow. The start handler passes `pendingTerminal: () =>
frame.pendingTerminal` into `runtime.start`. `RunStartFrame` gains
`pendingTerminal?: RunTerminalStatus`.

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

Superseded by [CP-F5](#cp-f5-first-leg-terminate) for the pending cancel, engine abort ordering, and replay guard.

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
  Superseded by [CP-F1](#cp-f1-remote-step-expiry) for new workflow results.
- **A remote-step index or schema stage.** D-1.7.
- **Settling rows with a retained result past their deadline.** The asks say
  the settlement refuses a retained result; such rows go through the existing
  resume and `settleAfterResume` paths.
  Superseded by [CP-F2](#cp-f2-run-close-settlement) for retained workflow results on closed runs.
- **Agent-target invocations on run close.** Agent runs close through the
  thread Durable Object, which this plan does not touch; the maintenance duty
  settles their rows once D-1.4a holds (run terminal or absent, or run
  deadline passed). Agent rows with an `operation_state` (a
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
wrong; D-2.9 settles bound rows), CP-F4 (the classifier decides which rows
a consumer's migration drain may ignore; a wrong `expired-unprogressable`
lets the fence lock and the copy proceed over live work), CP-F5
(terminate/cancel and authorization).

### Acceptance → test map

Each line is a new test that must pass in CI's `Test` step. File paths are
under `packages/<pkg>/src/` unless stated.

| Brief item | Test (file → what it asserts) |
| --- | --- |
| Ask 1/4: settles pending, unconsumed dispatched, consumed dispatched expired rows | `flowsafe: do-runner/remote-step-journal.test.ts` → each returns `settled`, row reads `failed` / `deadline-expired` with `settled_at`; `getWorkflow()` and `get()` expose `status` and `settlementOutcome` |
| Refuses before deadline; retained, resuming, settled; unconsumed is settled (ask 1) | same file → 409 `deadline has not elapsed`; 409 `result is retained` for `result-retained`/`resuming`/`settled` |
| Idempotent replay | same file → second call returns `replay` with the same row and does not bump `write_revision` |
| Races: `recordResult` after settlement refuses; settlement after `recordResult` refuses | same file → 409 `invocation is settled` without calling the verifier (spy asserts zero calls); 409 `result is retained` |
| `issuePermit` / `consumePermit` after settlement refuse | same file → both 409; `consumePermit` replayed with the original permit on a settled consumed row hits the early-return path and answers 409 `invocation is settled`; on a `result-retained` row it still answers `already-consumed` |
| Expiry does not cut off a live run's late result (D-1.4a) | same file → workflow run suspended with a run deadline later than the invocation's: past the invocation deadline, `settleExpiredInvocation` answers 409 `run can still use a result`, the sweep skips it, a late `recordResult` and `claimWorkflowResume` still succeed; after the run deadline passes the sweep settles it; agent target with a live run and no run deadline is never settled by the sweep; workflow run with no run deadline is settled and logged as `remote-step-expired-run-suspended` with `suspendedRuns: 1` |
| Fence: refuses under `migration-locked` and `proof-only` | same file → 503 `execution is fenced`, row unchanged |
| Works after the run's rows are purged | same file → delete the run snapshot and start rows, settlement still succeeds |
| Run terminate and run deadline settle the run's open invocations | `flowsafe: do-runner/durable-object.test.ts` → a reader with `settleClosedRunInvocations` spy and a real journal fixture: after `/terminate` the open invocation is `failed` / `terminal-not-success`; after `/deadline` it is `failed` / `deadline-expired`; a throwing reader still returns the route's normal response |
| Maintenance duty settles leftovers | `flowsafe: host-kit/flowsafe-worker.test.ts` (`createFlowsafeWorker maintenance duties`) → `remoteStepExpiry` runs only when configured, records health fields, idles under `migration-locked` |
| Inventory: after settlement `remote-steps` is empty and the rows show as informational; fence draining → migration-locked proof completes | `flowsafe: do-runner/inventory.test.ts` → seeded expired rows: work category empty, `expired-remote-steps` lists them; a result-retained row stays work; a `failed`/`deadline-expired` row with a result is informational; an `advanced-without-proof` row stays work; an open expired row whose run is live stays work; an open expired row of another prefix stays work; a database without the prefixed snapshot table reads without error; plus a two-sweep proof over the seeded database then a fence CAS to `migration-locked` |
| Census accounts for informational categories | `flowsafe: do-runner/mastra-schema-guard.test.ts` → claimed categories (primary plus informational) equal `INVENTORY_CATEGORIES` |
| Ask 2: signal fires during `reserve`, and between claim and return | `flowsafe: do-runner/start-idempotency.test.ts` (`beginIdempotentStart`) → typed `IdempotentStartAbortedError`; no unbound `started` row remains; the same key claims afterwards |
| Expired unbound `started` row: same-key call revives and claims, with a log line; before expiry unchanged | same file → clock fixture past 300 000 ms; `console.error`/`console.log` spy sees `start-reservation-revived` |
| `abandonUnboundReservations` over unbound reserved, unbound started, bound started | same file → only unbound rows become terminal; repeat is a no-op; refused under a locked fence; one `start-reservation-abandoned` line per row; `olderThanMs` below 300 000 throws |
| Drain after an abandoned reservation | `flowsafe: do-runner/inventory.test.ts` → `start-reservations` non-empty before expiry, empty after; `abandoned-start-reservations` lists it; a bound `started` row in the same database still counts; then the fence leaves `draining` and a new start is admitted |
| Legacy rows and pre-stage-3 tables | `start-idempotency.test.ts` and `inventory.test.ts` → `schemaHarness(2)`: reads without error, today's predicate; `abandonUnboundReservations` and `settleOrphanedBoundReservations` return 0 on a missing table and on `schemaHarness(2)` without issuing an `UPDATE` (statement spy) |
| Bound `started` reservation with a terminal or absent run is settled after the margin (D-2.9) | `start-idempotency.test.ts` → seeded bound rows: run terminal → `terminal`; run snapshot absent → `terminal`; run live → unchanged; younger than 900 000 ms → unchanged; bound to another prefix → unchanged; refused under a locked fence; one `start-reservation-orphan-settled` line per row; a later `settleExecution` for the same run is a no-op |
| Retention purges abandoned rows on the terminal window | `flowsafe: do-runner/d1-storage.test.ts` → abandoned row kept before `keyCutoff`, deleted after; the existing orphan path skips it without throwing |
| Admin route | `flowsafe: host-kit/flowsafe-worker.test.ts` → `/admin/settle-unprogressable` refuses without the admin credential (same shape as `/admin/inventory`), runs both settlements, 503 under a locked fence |
| Ask 3: classify real 0.31.0 details | `flowsafe: do-runner/legacy-drain-classifier.test.ts` → details produced by today's (0.31.0) `DeploymentInventory.read` over a seeded database (not hand-written) for an expired `pending` step, an expired consumed `dispatched` step (runs terminal), an old unbound `started` reservation, and an old bound `started` reservation whose run is terminal and one whose run snapshot is absent, each run absent from `liveRuns.runIds` with `coversEveryPrefix: true`: each `expired-unprogressable` after its margin |
| Rollback shapes (D-3.6) | same file → 0.31.0 detail of a v5 `failed` row with `settlement_outcome` `deadline-expired`, and one with `terminal-not-success`, both with a consumed permit (as 0.32.0 writes them): `expired-unprogressable`; the same `failed` row from a v4 table (no `settlement_outcome` in detail): `blocking`; `advanced-without-proof`: `blocking` |
| Blocking cases | same file → step before margin; open expired step whose run is in `liveRuns.runIds`; `result-retained` step; any `operation_state`; recent reservation; reservation whose run is in `liveRuns.runIds`; `liveRuns` omitted; `coversEveryPrefix` not `true`; unknown category; missing `status` or `deadline_at`; `sourceVersion` other than `'0.31.0'` |
| First maintenance pass after promotion settles classified rows | `flowsafe: do-runner/legacy-drain-classifier.test.ts` (integration block) → seed every shape the classifier passed above (remote steps of terminal runs, unbound and both bound reservation shapes), run the `remoteStepExpiry` tick and the `start-reservation-abandon` step once, re-read with the 0.32.0 inventory: every seeded row is in an informational category or `terminal`, and every `work` category is empty |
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
| Terminate before the first snapshot row (pre-row window, D-6.3) | `durable-object.test.ts` → a test runtime whose `onPreparedStartIdentity` (or fenced admission) is held on a `deferredSignal`; terminate as the reserved owner; release the gate: the run ends `cancelled`, the first step never completes, and the terminate response is the cancelled summary, not 404. A second case issues the terminate before `#withLeg`'s marker write (gate on the leg-marker put) and asserts the same. `runtime.test.ts` beside `:10155` → `cancelActiveExecution` on a registered leg with no row returns `true` and the start cancels the engine right after entry |
| Owner committed between the router's two reads (D-6.2) | `run-router.test.ts` → a resource store stub whose committed read returns empty, then the reserved read returns empty, then the committed read returns the caller: dispatch is `terminate` with `replayOnly = false` |

Superseded by [CP-F1](#cp-f1-remote-step-expiry) for the late workflow result acceptance case and [CP-F4](#cp-f4-legacy-drain-classifier) for retained results in the legacy blocking cases.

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

Superseded by [R2 merge order](#r2-merge-order-flowsafe-0320) for which checkpoint merges last.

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
- Implements: D-1.1 to D-1.4a, D-1.6 to D-1.9, B/A-1, B/A-2, B/A-4.
  `settleExpiredInvocations({ limit })`: `limit` 1-100 (same bound as
  `nextNotificationRecoveryBatch`); selects ids with `deployment_id = ? AND
  table_prefix = ? AND status IN ('pending','dispatched') AND result_json IS
  NULL AND operation_state IS NULL AND deadline_at <= ?now ORDER BY
  deadline_at, invocation_id LIMIT ?`, settles each with
  `settleExpiredInvocation`, counts `settled`, `replayed`, `skippedLiveRun`
  (the D-1.4a refusal), `suspendedRuns`, `refused` (other 409/503 refusals
  are counted, not thrown; any other error is rethrown after the loop, as
  `createRemoteStepNotificationRecoveryTick` does). A skipped row (live run,
  D-1.4a) stays a candidate on later passes, so skipped rows must not hide
  later ones: within one pass the select pages by the keyset
  `(deadline_at, invocation_id) > (?lastDeadline, ?lastId)` and stops after
  `limit` settlements or 10 pages, whichever comes first. The run-state
  checks stay per row, because conditions 2 and 3 need the run deadline,
  which SQL cannot read.
- Changeset `.changeset/flowsafe-remote-step-expiry.md`:
  `"@proofoftech/flowsafe": minor` — "Add `RemoteStepJournal.settleExpiredInvocation` and
  `settleExpiredInvocations`, which settle a `pending` or `dispatched`
  remote-step invocation with no retained result to `failed` /
  `deadline-expired` once its deadline has passed and its run can no longer
  use a result (the run is terminal or gone, or the run's own deadline has
  passed, or a workflow run has no deadline of its own), and the
  `remoteStepExpiry` maintenance duty (`remoteStepExpiryTick`,
  `maintenance.remoteStepExpiryIntervalMs`, `createRemoteStepExpirySweep`).
  A late result on a live run with a later run deadline stays usable.
  `recordResult` and `consumePermit` refuse a settled invocation before
  calling the host verifier. The drain inventory adds the `informational`
  class and the `expired-remote-steps` category; settled and unusable
  remote steps, including `failed` / `deadline-expired` rows with a retained
  result, no longer count as `remote-steps` work. Code that switches over
  `InventoryCategoryClass` or `InventoryCategory` must handle the new members."
  Superseded by [CP-F1](#cp-f1-remote-step-expiry) and [CP-F2](#cp-f2-run-close-settlement) for expiry rules, inventory eligibility, and sweep scope and errors.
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
  Superseded by [CP-F2](#cp-f2-run-close-settlement) for retained results and recovery call sites.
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
- Implements: D-2.1 to D-2.9, B/A-6. Before writing D-2.9's absent-run
  branch, read `runtime.recoverStartAttempt` and apply D-2.9's verification
  rule.
- Changeset `.changeset/flowsafe-abandoned-start-reservations.md`:
  `"@proofoftech/flowsafe": minor` — "`beginIdempotentStart` accepts
  `{ signal }` and writes no claim after the signal fires
  (`IdempotentStartAbortedError`). An unbound start reservation idle for five
  minutes is expired: a same-key start revives and claims it, maintenance and
  the new `POST /admin/settle-unprogressable` route abandon it (an unbound
  `terminal` row; `isAbandonedReservation`), retention purges abandoned rows on
  the terminal window, and the drain inventory reports expired and abandoned
  unbound rows in the informational `abandoned-start-reservations` category
  instead of `start-reservations`. Maintenance also settles a `started`
  reservation bound to a run that is terminal or has no stored row, fifteen
  minutes after its last update. No schema change; older versions read the
  rows this version writes, though they treat an abandoned key as settled."
  Superseded by [CP-F3](#cp-f3-abandoned-start-reservations) for in-flight retries and the missing-snapshot condition.
- PR: `feat(flowsafe): abandon unbound start reservations their caller gave up on`.

### CP-F4: Legacy drain classifier (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes (it decides which rows a
  migration drain may ignore). Parallel-safe: no (integration test needs
  CP-F1 and CP-F3).
- Files: new `do-runner/legacy-drain-classifier.ts` (SPDX header; type-only
  imports), new `do-runner/legacy-drain-classifier.test.ts`,
  `do-runner/index.ts`, `host-kit/maintenance-capability.ts` (re-export; keep
  that entry free of Cloudflare-only imports), packed-surface test that pins
  the `host-kit/maintenance-capability` exports if one exists (locate with
  `git grep maintenance-capability packages/flowsafe/scripts`), docs
  `docs/do-runner-design.md` (a "Draining a 0.31.0 runner" section stating
  D-3.2, D-3.3, D-3.6 and D-3.7 in user language).
- Implements: D-3.1 to D-3.7. Signature:
  `classifyLegacyDrainRow(input: { sourceVersion: string; category: string;
  entry: { key: readonly string[]; detail: Readonly<Record<string, unknown>> };
  now: number; liveRuns?: { runIds: ReadonlySet<string>; coversEveryPrefix:
  true } }): { classification:
  'expired-unprogressable' | 'blocking'; reason: string; key?: readonly
  string[] }`, plus `LEGACY_DRAIN_EXPIRY_MARGIN_MS` and
  `LEGACY_DRAIN_CLASSIFIER_SOURCE_VERSIONS = ['0.31.0']`.
- Changeset `.changeset/flowsafe-legacy-drain-classifier.md`:
  `"@proofoftech/flowsafe": minor` — "Add `classifyLegacyDrainRow`, a pure
  classifier for rows of a Flowsafe 0.31.0 `/admin/inventory` response. It
  marks as `expired-unprogressable` an expired `pending` or `dispatched`
  remote step whose run is not live, a `failed` remote step settled as
  `deadline-expired` or `terminal-not-success` (including rows a later
  version settled before a rollback), and an old `started` start reservation
  whose run is not live; every other row is `blocking`. The caller supplies
  the live run ids of every deployment sharing the database. A drain proof
  takes categories and classes from the deployed runner's index, treats only
  `work` as blocking, and classifies every sweep, including the re-sweep after
  `migration-locked`; after promotion this version's maintenance settles the
  classified rows."
  Superseded by [CP-F4](#cp-f4-legacy-drain-classifier) for retained workflow results and the maintenance configuration condition.
- PR: `feat(flowsafe): classify unprogressable rows in 0.31.0 drain inventories`.

### CP-F5: Terminate during the first leg (R2, or R3 under D-R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes (terminate/cancel and
  authorization). Parallel-safe: no (shares `durable-object.ts` with CP-F2 and
  `run-router.ts` with CP-F3; merge last).
  Superseded by [R2 merge order](#r2-merge-order-flowsafe-0320) for which checkpoint merges last.
- Files: `approval-api/resource-ownership.ts` (`reservedOwner` on both
  stores, optional on the interface), `approval-api/actor-context.ts`
  (`canAccessReservedResource`), `host-kit/run-router.ts`,
  `do-runner/durable-object.ts` (replay early 404, pre-row
  `frame.pendingTerminal`), `do-runner/runtime.ts`
  (`RunTerminalConflictError.reason`, pre-row `active.pendingTerminal` in
  `cancelActiveExecution` and `start`, `pendingTerminal` start option),
  `do-runner/do-error-response.ts`, tests `durable-object.test.ts`,
  `runtime.test.ts`, `run-router.test.ts`,
  `approval-api/resource-ownership.test.ts` (locate the store tests with
  `git grep -l reserveAll packages/flowsafe/src/approval-api`); docs
  `docs/do-runner-design.md` or `docs/approval-system.md` where terminate is
  described.
- Implements: D-6.1 to D-6.5, B/A-7.
- Changeset `.changeset/flowsafe-first-leg-terminate.md`:
  `"@proofoftech/flowsafe": minor` — "`POST /runs/:workflowId/:runId/terminate`
  cancels a run during its first leg when the caller is the run's reserved
  owner, including before the run's first stored row exists. A run that
  ends before the cancellation applies answers 409 with
  reason code `RUN_TERMINAL_CONFLICT`; every `RunTerminalConflictError`
  response now carries that reason. A terminate replay for a run whose start
  is still live answers 404 at once instead of waiting for the leg. Custom
  `ResourceOwnershipStore` implementations may add `reservedOwner` to enable
  first-leg terminate."
- PR: `fix(flowsafe): terminate a run during its first leg`.

## Release section

Steps from `docs/maintainer-guide.md` § Release flow, per release.

### R1: Breakwater 0.18.0

1. Enable the version workflow **before** merging (`gh workflow enable
   version.yml -R ProofOfTechOrg/anchorage`): it triggers only on `push` to
   `dev` and has no `workflow_dispatch`, so a merge pushed while it is
   disabled produces no `Version Packages` pull request until the next push
   to `dev`. Then merge CP-B1 (with its changeset) into `dev` after CI and
   the risk review.
2. The version workflow opens or updates the `Version Packages` pull request
   against `dev`.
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
   Superseded by [R1](#r1-and-cp-b1-breakwater-0180) for the credentials and branch policy at publication.
8. Enable the release and API documentation workflows before the merge
   (`gh workflow enable release.yml -R ProofOfTechOrg/anchorage` and
   `gh workflow enable pages.yml -R ProofOfTechOrg/anchorage`); both run on
   the push to `main`, so a disabled one silently skips the publish or the
   docs. Then merge to `main` (repository owner or a maintainer with merge
   rights).
9. `release.yml` publishes with provenance, tags `@proofoftech/breakwater@0.18.0`
   and creates the GitHub release.
10. Confirm the npm tarball, the packed-consumer export smoke, release notes,
    Pages API docs (from `pages.yml`) and the production showcase; run the
    `npm view … 0.18.0 _npmUser.trustedPublisher --json` check.

### R2: Flowsafe 0.32.0

Same ten steps, after R1's step 8 (the three workflows stay enabled from
R1). Step 1 merges CP-F1, CP-F2, CP-F3, CP-F4 and CP-F5 (or CP-F1 to CP-F4
under D-R2's cut line).

Step 2 hold: `version.yml` opens or updates the `Version Packages` pull
request as soon as the first R2 changeset lands on `dev`. Leave that pull
request unmerged (do not approve or merge it, and do not enable auto-merge)
until CP-F1, CP-F2, CP-F3 and CP-F4 have all merged, plus CP-F5 unless D-R2's
cut line was taken. Merging it after CP-F1 alone would publish 0.32.0 with the
settlement but without the classifier and the reservation fix, against the
requester's grouping. Before merging it, check that its changelog lists one
entry per merged R2 changeset.

Step 6 confirms no pending changeset. Step 7 checks `@proofoftech/flowsafe`'s
trusted publisher (`npm view @proofoftech/flowsafe@0.31.0
_npmUser.trustedPublisher --json`). `PUBLISH_PREREQUISITES` in
`scripts/publish-ordered.mjs` publishes Breakwater before Flowsafe; with
Breakwater already at 0.18.0 nothing new publishes for it.

Release notes (the changesets carry them; step 3 checks they say all of
this, from D-2.1, D-1.4a, D-1.8, D-3.7 and D-R5):
- No schema change, no new column, no new reservation state value. A
  terminal reservation with an empty start token and no bound workflow or
  prefix now means *abandoned*; `StartReservationReading` gains `abandoned`
  and the contract exports `isAbandonedReservation`.
- An unbound reservation idle for five minutes is expired: a same-key start
  revives and claims it instead of answering pending or unresolvable.
  Maintenance abandons expired unbound reservations and settles `started`
  reservations bound to a terminal or missing run after fifteen minutes.
- `beginIdempotentStart` takes `{ signal }`; `IdempotentStartAbortedError`
  joins the start-reservation refusals.
- Remote-step expiry settlement and its unusable-run rule; `recordResult` and
  `consumePermit` refuse settled invocations; the run-close settlement and
  the optional reader member `settleClosedRunInvocations`.
- Inventory: the `informational` class, categories `expired-remote-steps`
  and `abandoned-start-reservations`; `failed` remote steps settled as
  `deadline-expired` or `terminal-not-success` no longer count as work.
  Consumers read categories and classes from the deployed runner's index,
  and only `work` blocks.
- New maintenance duty `remoteStepExpiry` (`remoteStepExpiryTick`,
  `maintenance.remoteStepExpiryIntervalMs`, `createRemoteStepExpirySweep`)
  and the admin route `POST /admin/settle-unprogressable`.
- `classifyLegacyDrainRow` applies only to 0.31.0 inventories and requires
  the live runs of every deployment sharing the database.
- First-leg terminate, the `RUN_TERMINAL_CONFLICT` reason on every
  `RunTerminalConflictError`, and the optional `reservedOwner` store method.
- Rollback to 0.31.0 (D-R5): tables open unchanged; a 0.31.0 drain counts
  remote steps this version settled as work unless the consumer classifies
  with `classifyLegacyDrainRow`; abandoned keys read as settled on 0.31.0.

Superseded by [CP-F3](#cp-f3-abandoned-start-reservations) and [CP-F4](#cp-f4-legacy-drain-classifier) for missing-snapshot settlement and the maintenance configuration condition.

## Execution record and departures (29 Nov 2026)

### R1 and CP-B1 (Breakwater 0.18.0)

CP-B1 merged in #140 (`0fd464f`), #143 versioned Breakwater (`25b3aea`), and #144 promoted it to `main` (`8324b72`). The release and API documentation workflows were enabled before promotion. `release.yml` published through the `npm` environment's `NPM_TOKEN` secret. Trusted publishing and a `main`-only deployment-branch policy on the `npm` environment remain open hardening.

The tag `@proofoftech/breakwater@0.18.0` points to `8324b72`, the GitHub release is published, and the API documentation workflow passed on the promotion commit. The version workflow was enabled before #140 merged. The promotion preceded the Flowsafe merges.

### CP-F1 (remote-step expiry)

#142 merged at `1d9e33c`, including fix `a0ae12b`. Under D-1.4 and D-1.4a as built, resultless workflow invocations become eligible for expiry settlement at their own deadline. An expired agent invocation becomes eligible when its run is terminal, absent, or past the run's deadline. An agent run with a future or unset deadline can still use a late result.

`recordResult` refuses a new workflow result at or after the invocation deadline before verification and guards the write in SQL after verification. An existing retained result can still replay. A workflow resume claim is also bounded by the invocation deadline. The baseline SQL required `deadline_at > now` even when the JavaScript run-deadline check passed. `2204ad5` replaced that SQL time bound with equality to the observed deadline. `a0ae12b` restored the time bound, so both deadlines apply.

An expired invocation with a consumed permit stays `remote-steps` work until settlement. The inventory's open-row exclusion requires an unconsumed permit and terminal or absent run evidence under the matching prefix. The sweep filters live agent runs that can still use a result in SQL before paging, then rechecks eligibility at settlement. A deadline-based write compares the observed live snapshot because a resume can replace its deadline. The sweep rethrows 503 refusals after the pass so maintenance records the failure.

Consumers must configure `remoteStepExpiryTick` with their journal (via `createRemoteStepExpirySweep`) and set `maintenance.remoteStepExpiryIntervalMs`. Without the tick, consumed expired rows missed by run-close settlement can keep a drain blocked.

### CP-F2 (run-close settlement)

#145 merged at `4cde95e`, including fix `fae1407`. The optional reader hook runs best-effort on terminate and deadline and on terminal recovery of an interrupted leg or start. It requires a terminal snapshot and a fence in `open` or `draining`. It writes `failed` with `deadline-expired` for resultless invocations at or beyond their deadline and `terminal-not-success` before it. A workflow row in `result-retained` settles as `failed` / `terminal-not-success` and keeps its result for audit.

The expiry sweep also settles retained workflow results when the run is terminal or absent, regardless of the invocation deadline. The public single-invocation expiry call still refuses retained results. The run object caches its reader, the close writes split by target kind to use the journal indexes, and the failure log includes the cause.

### CP-F3 (abandoned start reservations)

#146 merged at `ae10e71`. Fix `3c0a80a` limits bound-reservation settlement to four pages of 90 candidates per pass. Maintenance persists the `(updated_at, key)` cursor per prefix in Durable Object storage. The admin route keeps its cursor in memory per database binding. `2a3df69` exported `BoundReservationSettlementCursor` because the public `MaintenancePurgeDutyContext` references it and TypeDoc rejected the unexported type.

A same-key retry returns `IDEMPOTENT_START_PENDING` (503) while an abandoned start still has live or persisted-start evidence. Once the start unwinds, the key can be reclaimed. A key settled by an execution still returns `IDEMPOTENT_START_ALREADY_SETTLED` (409) when there is no result to replay. An aged bound reservation can settle from terminal snapshot evidence. Settlement based on absence requires a workflow run with a verified D1 binding and a fence that admits the write. The reservation schema and state values stay compatible with 0.31.0.

`POST /admin/settle-unprogressable` reports `abandoned` and `settledBound`, plus `remoteSteps` when the configured tick succeeds. If a fence refusal follows committed reservation updates, the route returns 200 with both counts and the refusal details. With zero committed updates, the fence refusal returns its normal status.

### CP-F4 (legacy drain classifier)

#148 is open at `629a199` as of this record. Fix `9caf042` extends the 0.31.0 classifier and the corresponding maintenance settlement. The classifier uses the same sweep's live run IDs from every prefix sharing the database. After the 15-minute margin, it can pass pending or dispatched remote steps and `result-retained` workflow rows without an operation when their run is absent from that live set. It also passes the eligible already-settled rollback rows. It keeps retained agent results and rows with operation state blocking.

For an aged `started` legacy reservation with NULL binding columns, an empty `run_id` is the unbound case. The classifier passes it after its 15-minute margin. The unbound maintenance path abandons it under the five-minute reservation age guard, and the inventory includes it in `abandoned-start-reservations`. When a run ID exists, the classifier requires its absence from the complete live-run inventory. The settlement write requires terminal snapshot evidence or proven absence across every prefix. A live or unreadable matching snapshot vetoes settlement, and absence alone requires the verified fenced workflow path from CP-F3.

Stop result writers before taking the post-`migration-locked` sweep. The 0.31.0 result writer can still commit after the lock. Apply the classifier to each drain sweep. The changeset conditions post-promotion settlement on configuring the remote-step expiry tick and reservation purge for every prefix sharing the database. Rows still reported as work on the replacement runner block until a bounded maintenance pass settles them.

### CP-F5 (first-leg terminate)

#141 merged at `58e3e50`, including fix `2d65fca`. D-6.1 uses the committed-run `principalMayAccess` write predicate against the reserved owner. A principal already allowed to terminate that committed run can terminate it during the reservation, subject to the same route gates. `withRegisteredResourceOwner` checks reserved ownership against the registered owner as it does for committed ownership.

On a fenced start, the runtime records the pre-row request as a durable terminal intent on the admitted snapshot before engine entry. The intent carries the authorized replay principals. After entering `Run.start()`, the runtime aborts the engine controller synchronously before awaiting `Run.cancel()`. An authorized retry can finish recording cancellation, abandoning approvals, discarding dispatch, and releasing ownership if Mastra has already canceled the run. A start that is still executing returns the early replay 404. Once it unwinds and ownership is released, a matching terminal replay can return the cancelled summary.

The Mastra core-bump contract checks the engine's abort check before each step and the storage read before `Run.cancel()` aborts. Those behaviors determine whether the synchronous abort prevents the first step.

### R2 merge order (Flowsafe 0.32.0)

CP-F5 merged ahead of CP-F4 after its own `verify` passed. CP-F4 also requires its own green `verify` before merge. After both merges, `verify` on the `dev` push is the combined gate for merging the open Version Packages PR (#147). Confirm that #147 includes the classifier changeset after #148 merges.

### Risk review outcomes

Each checkpoint had its risk review. CP-F1's review found one MUST in `2204ad5`: removing the invocation-deadline bound allowed a late workflow resume. Fix checkpoint `a0ae12b` restored the bound before merge.

- CP-B1 SHOULD fixes. Documented manual redirect handling for writes and corrected docs that described credential stripping as cross-origin only (`c6de1e48`).
- CP-F1 SHOULD fixes. Settled workflow invocations at their own deadline, kept consumed rows as drain work until settlement, and filtered live agent runs in SQL to prevent sweep starvation (`a0ae12b`).
- CP-F2 SHOULD fixes. Settled retained workflow results and added hooks to interrupted-leg and terminal start recovery (`fae1407`).
- CP-F3 SHOULD fixes. Bounded settlement with a persisted cursor and returned `PENDING` while an abandoned start was still in flight (`3c0a80a`).
- CP-F4 SHOULD fix. Added maintenance settlement for legacy reservations with NULL binding columns (`9caf042`, open in #148).
- CP-F5 SHOULD fixes. Made pre-row intent durable on fenced starts, enabled cleanup on retry, and used the committed-run predicate for reserved access (`2d65fca`).
- CP-B1 COULD left open. A relative redirect can inherit URL userinfo. Rejecting userinfo was outside the changed path.
- CP-F2 COULD left open. Run close can settle a consumed, unexpired, resultless invocation as `terminal-not-success`.

### CI release investigation

The newest-Mastra `mastra-compat` canary failed in every completed wave 1 CI run reviewed. Track the repeated failure as a release investigation. The required check is `verify`, which depends on `verify-core`. The canary is non-blocking.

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
