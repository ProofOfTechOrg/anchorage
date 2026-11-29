# Backlog wave 3: Anchorage's own pending and deferred items

The repository's recorded but unfixed defects (the gitignored `DEFERRED.md`
"Found issues", the task records under `.agent-state/`), the open items of the
Breakwater roadmap (`docs/proposals/breakwater-improvement-roadmap.md` §§12,
14-19) and the model gateway proposal, verified against `origin/dev` and
turned into checkpoints. Waves 2a and 2b (sibling plans in this directory)
own run requester identity, schedule fire admission and semantics, pause,
questions, child runs, guarded structured output and the durable result gate;
this plan does not re-plan any of them.

**Public-repository rule.** This repository is public. Nothing in this plan,
and nothing a writer commits from it (code, comments, tests, changesets,
commit messages, pull request text), may name a requesting host or its
products, systems, tenants, organizations, runs, accounts, URLs, incident
dates or secrets. Call it "a host" or "a consumer". Every checkpoint below
repeats this rule.

## Baseline

| Item | Value |
| --- | --- |
| Integration branch | `dev` (feature and fix pull requests target it; `main` is the release branch) |
| Base SHA | `a5b2f89` (`origin/dev`, fetched 2026-11-29: `Merge pull request #148 from ProofOfTechOrg/feat/flowsafe-legacy-drain-classifier`) |
| Published / versioned | Breakwater 0.18.0 (released, wave 1 R1). Flowsafe `package.json` says 0.31.0; the five wave 1 changesets are on `dev` and the `Version Packages` pull request #147 will version them as 0.32.0. |
| Sibling plans | Wave 2a: Flowsafe 0.33.0 (requester) and 0.34.0 (schedules: `schedules/tick.ts`, `schedules-d1.ts`, `router.ts`). Wave 2b: Flowsafe next minors (pause, questions, child runs; `fenced-workflows-d1.ts` `#persistUnlessSettled`, `durable-object.ts`, `approval-bridge.ts`, `do-response.ts`) and Breakwater 0.19.0 with structured output (`packages/breakwater/src/agent/`). Wave 2b's checkpoint names CP-S1 to CP-S3 collide with wave 2a's CP-S1 to CP-S6; this plan says "2a CP-S…" or "2b CP-S…". |
| Fleet Control | Not in this repository: `758e776 chore: remove the fleet-control package from this repository`. Every inventory item under `packages/fleet-control/` and the starter's former `src/conformance/` (removed in the same commit) is out of scope here. |
| Line numbers | As of the base SHA. Writers re-confirm each anchor in their worktree before editing. |

Environment (as wave 1):

- One writer per checkpoint, each in its own git worktree created from
  `origin/dev`, one branch, one pull request to `dev`, one changeset (none for
  the private `agent-starter` and for docs-only changes). Writers run no checks
  locally; CI (`ci.yml`: `verify` gating `verify-core`, which runs `pnpm lint`,
  `typecheck`, `test`, `build`, `docs:check` and `spike:verify`) verifies each
  push.
- Every new source file carries `// SPDX-License-Identifier: Apache-2.0`
  (`spdx.test.ts` enforces it).
- Writers load the `test-audit` skill before writing tests: one test per
  behaviour, asserting the externally visible outcome.
- Restack a branch that conflicts with a merged sibling by rebasing its own
  branch and pushing with `git push --force-with-lease`.

## Owner rulings

Dubai time (GST, UTC+4).

- 2026-11-29, about 12:4x GST, Guru Charan Gupta: "You send subagents and do the anchorage work as well."
- 2026-11-29, about 15:5x GST, Guru Charan Gupta: "Check all the to-dos and pending and deferred in this repo and anchorage, and finish all with subagents and parallel work trees."
- Recorded earlier (`DEFERRED.md` "Pending plan", `.agent-state/fs-core175-defects/decisions.md`): "push and release… wait to upgrade to 1.75." This keeps the `@mastra/core` 1.75/1.76 upgrade out of this wave.

What they change: every buildable item is planned and executed now by
subagent writers in parallel worktrees; only the items in
[Owner questions](#owner-questions) wait on Guru Charan Gupta.

## Item verification (against `a5b2f89`)

| Item (source) | Verdict | Evidence on `origin/dev` | Where |
| --- | --- | --- | --- |
| Selector mismatch publishes a retryable 503 (`DEFERRED.md` #6) | open | `agent-runner/durable-agent-runner.ts:143-148` `class AgentRunSelectorMismatchError extends RunStateUnreadableError`; thrown at `:2533`, `:2595`, `agent-host/thread-host.ts:1356`; only `publicAgentState` (`thread-host.ts:1381-1391`) maps it to 404 | W3-F2 |
| Empty duty error text (#7, Flowsafe side) | open | `host-kit/flowsafe-worker.ts:2702-2708` `setLastError` stores `value.slice(0, 1_024)` unchecked; `lastError` (`:2670-2676`) reads `''` as absent | W3-F1 |
| Empty duty error text (#7, Fleet Control side) | moved | Fleet Control is no longer in this repository | out of scope |
| Post-claim failure counted twice (#8) | open | `schedules/tick.ts` `fireOne` post-claim `runCap()` (wave 2a appendix S3 quotes `:1644-1655`, `:1717-1723`) | W3-F5, after wave 2a CP-S6 |
| Admin JSON lacks `no-store` (#9) | open | `host-kit/flowsafe-worker.ts:915-920` `json()` sets only `content-type` | W3-F1 |
| Spread in `assertNoClientMemoryIds` (#10) | open | `host-kit/memory-boundary.ts:75` `worklist.push(...value)`, `:86` `worklist.push(...Object.values(value))` | W3-F1 |
| Duplicate strict journal copy (#11) | open | `do-runner/durable-object.ts:282-294` `recoveryObject`; `host-kit/do-response.ts:181-195` `persistedStartRecord` | W3-F1 |
| Secret-length wording (#12) | moved | `packages/fleet-control/scripts/credentialed-conformance.mjs` is not in this repository | out of scope |
| Starter comment names `worker.ts` (#13) | open | `packages/agent-starter/src/agent.ts:28-30`; ticks are in `src/maintenance.ts:121`, `:264`, `:273` | W3-F1 |
| Duplicate conformance log (#14) | done (removed) | `packages/agent-starter/src/conformance/` no longer exists (`758e776`) | — |
| Unknown schedule target kind (#20) | open | `schedules/target-policy.ts:99-104` looks up `agents` for every `target.type !== 'workflow'`; `tick.test.ts:1445` row "a target of an unknown kind the policy admits" | W3-F4 |
| `resumeViaRuntime` status-bearing refusals (#2, `fs-core175-defects`) | done; record stale | inventory evidence (`runtime.ts` five refusal classes, `do-error-response.ts` maps all six); CHANGELOG entry `a444885` | W3-REC |
| Run-deadline sweep skips unparseable snapshots (`fs-residue`) | open for rows stored before 0.26.0 | `do-runner/d1-storage.ts:188` `sweepExpiredRunDeadlines`, filter `:246-268` `WHERE CASE WHEN json_valid(snapshot) THEN (…deadline rule…) ELSE 0 END`; new writes cannot create such rows (`fenced-workflows-d1.ts:1513` `WHERE json_valid(?4)`); residual stated in `docs/operations-runbook.md:103-109`, `docs/security-threat-model.md:225` | W3-S1 |
| Settled-row guard fails open on unparseable snapshots (`fs-residue`) | done (`8d2cebc`) | `fenced-workflows-d1.ts:706-719` `settledRowGuardSql`: `WHEN NOT json_valid(${stored}) THEN 0`, then `probeRefusedWrite` / `writeOverUnreadableRow` decide by JavaScript projection. Remaining non-JSON-bytes case is a recorded residual (`CHANGELOG.md:151`; test `fenced-workflows-d1.test.ts:3869-3894`) | — |
| `recoverOwnership` stops at the first non-pending error (`fs-residue` O-1) | done (`995cca1`) | lives in `agent-host/thread-host.ts:2264-2420`: per-journal `try`/`catch`, `firstFailure ??= { error }`, thrown after the loop; tests `thread-host.test.ts:1902`, `:2011` | — |
| Canceled-run registry entry kept (`fs-residue` ARCH-P4) | done (`44d594d`) for resume legs and ended runs | `durable-agent-runner.ts:940-954` `legTerminalError`; `:2309-2328` `#endRunLocally` cleans `runRegistryInternal` and `globalRunRegistry`. A canceled start leg relies on core's run-id-keyed delayed cleanup, as its comment at `:2758-2771` states | — |
| Re-suspension global-registry subscription (`fs-residue` C3) | done (`44d594d`) | `durable-agent-runner.ts:1988-2003` `#rehydrateRegistry` deletes the global entry before `set`; test `:5835` | — |
| Seven per-run start maps (`fs-residue`) | done (`3943cc2`) | one `#pendingStarts` record (`durable-agent-runner.ts:1083`, type `:173-179`) | — |
| Stale approval supersedes re-suspension (`fs-residue` QA-6) | described race done (`3fe8b05`); two residuals open | `host-kit/approval-bridge.ts:543-577` `reconcileApprovalsForSummary` compares only `resumeCount` for "later suspension"; a record filed from a stale read after the run object's `ended` close stays open (documented at `durable-object.ts:181-185`) | W3-A3 |
| Breakwater roadmap §12, §§14-19 | open | `connector-decision.ts:38-46` ships only connector codes; `rbac/authorize.ts` deny reasons echo the allowed role and kind lists; `audit/index.ts:243-330` `AuditLogger` has no counters; `RATE_LIMIT_EXCEEDED` details carry only `limit`, `windowMs` (`connector-decision.ts:230-235`) | W3-B1 to W3-B7 |
| Model gateway pre-gate policies (`model-gateway-policy.md`) | open | status line: "provider allowlisting, D1 spend budgets, model-endpoint egress policy … remain design only" | W3-B8 (provider and endpoint allowlist); budget and scoring out of scope (D-G2) |
| Mastra compatibility canary red on every run | open, cause unknown | wave 1 execution record "CI release investigation" | W3-O1 |
| Primary checkout behind `origin/dev` | open | primary checkout on `dev` at `f5d5fd4`, `git status --porcelain` empty on 2026-11-29 | W3-O2 |

## Decisions

### Scope and ordering

- **D-1. Fleet Control items leave this plan.** The package was removed from
  this repository (`758e776`); its current owner carries the Fleet Control
  halves of `DEFERRED.md` #7 and #12. Rejected: re-adding a script to this
  repository to fix wording in code that no longer ships from here.
- **D-2. Schedule tick work waits for wave 2a.** `DEFERRED.md` #8 lives in
  `fireOne`'s post-claim section, which wave 2a CP-S3, CP-S4 and CP-S6 rewrite
  (2a D-S1, "one ordered chain per fire"; 2a "Out of scope" keeps "the
  outcome of today's post-claim refusals" unchanged). W3-F5 therefore starts
  after 2a CP-S6 merges and fixes the final chain. Rejected: folding it into a
  2a checkpoint (it would change 2a's recorded scope after its plan was
  written) and fixing it first (2a's writers would then rebase over a
  containment block in the lines they restructure).
- **D-3. The target-policy refusal (#20) does not wait.** It touches only
  `target-policy.ts`, its test, and one `tick.test.ts` row; 2a does not edit
  `target-policy.ts`. Whichever of W3-F4 and a 2a tick checkpoint merges
  second rebases the one test row.
  Superseded by [D-REV-1](#design-review-dispositions-binding-29-nov-2026) for merge order (W3-F4 ships in W3-T1, before wave 2a).
- **D-4. Run-lifecycle storage fixes run beside wave 2b, merging in either
  order.** W3-F1's journal-copy helper and 2b CP-K1 both edit
  `do-response.ts` and `durable-object.ts`; W3-S1 shares `flowsafe-worker.ts`'s
  deadline duty with nothing in wave 2 but shares the file with W3-F1 and 2b
  CP-N1; W3-A3 shares `approval-bridge.ts` with 2a CP-R1b and 2b CP-K1. The
  edits are in different statements, so the second to merge restacks. Rejected: serialising all of wave 3 behind wave 2 (adds a wave of
  latency for conflicts a rebase settles).
  Superseded by D-REV-1 (merge order follows the release train) and D-REV-14 (fuller shared-file list).
- **D-5. Combine small items into checkpoints of about two hours by file
  set**, so one writer does not open eight pull requests of ten lines each,
  while keeping each risk-lane item in its own checkpoint.

### Flowsafe fixes

- **D-F1. Selector mismatch becomes 404 at the agent host, not by changing the
  class hierarchy.** `AgentRunSelectorMismatchError` stays a
  `RunStateUnreadableError` subclass, because seven `instanceof
  RunStateUnreadableError` sites rely on that (`durable-agent-runner.ts:2602`
  rethrows it unwrapped instead of wrapping it in a new
  `RunStateUnreadableError`; `durable-object.ts:1724`, `:2048`, `:2547`;
  `runtime.ts:2844`, `:3234`; `thread-do.ts:214`), and the 0.2x CHANGELOG entry
  `a444885` publishes that it "inherits both". The fix moves the mapping
  `publicAgentState` already does into one helper used by every
  route-serving caller of `selectedAgentState` in `thread-host.ts`. Rejected:
  a new 404 base class (needs an audit of every catch site above for a
  low-severity defect and breaks a published inheritance); a status override
  in the subclass (`readonly status = 503` is a literal type in the parent;
  overriding it does not type-check and would contradict `reason.code`).
- **D-F2. An empty duty error is stored as the fixed text `'unknown error'`.**
  `setLastError` is the one write point; the reader `lastError` already treats
  `''` as absent, so storing a non-empty fixed text makes the stored record
  agree with what any external reader accepts. Rejected: dropping the error
  (the duty did fail; the health record must say so).
- **D-F3. `no-store` on the Worker's admin JSON helper**, matching
  `run-router.ts`, `approval-api/router.ts`, `stream-router.ts`,
  `objective-routes.ts` and `agent-host/router.ts` (`DEFERRED.md` #9). The
  helper also serves the maintenance object's answers, so one edit covers all
  admin routes.
- **D-F4. Unknown target kinds are refused with status 400 and reason
  `unknown-target-kind`.** A stored kind other than `workflow` or `agent` can
  only come from a direct D1 writer; refusing it makes the policy and the
  tick's dispatch agree. 400 rather than 404 because the target is malformed,
  not missing. Rejected: widening the published target type.
  Extended by D-REV-14 (router body `invalid-target`; `ScheduleTargetDecision` widening named in the changeset).
- **D-F5. A throw after a successful claim settles the claim row `failed`
  once,** through `settleTrigger`, with stored reason `run-cap-error` (a
  `runCap` throw) or `post-claim-error` (any other throw after the claim
  committed), counted once in `failed` and audited once. The pass loop's catch
  still counts a throw that happens before a claim committed. Then the
  `ScheduleTickResult.failed` TSDoc residual sentence is deleted.
  Superseded by D-REV-10 for the `try` boundary.
- **D-S1. Legacy unparseable rows get a second, small sweep pass decided by
  the same SQL rule.** The deadline predicate moves into
  `deadlineCandidateSql(column)` (the style of `settledRowGuardSql(stored,
  incoming)`); the main query keeps `CASE WHEN json_valid(snapshot) THEN
  ${deadlineCandidateSql('snapshot')} ELSE 0 END`. A second query lists rows
  `WHERE NOT json_valid(snapshot)` in `(workflow_name, run_id)` order after
  its own cursor, at most 10 per pass (whole snapshots come back into Worker
  memory), parses each in JavaScript, projects `{ status, requestContext: {
  "flowsafe.runLifecycle": lifecycle } }` like `decisionInput`
  (`fenced-workflows-d1.ts:805`), and evaluates `deadlineCandidateSql('?1')`
  over the bound projection like `decideOverUnreadableRow` (`:904`), so one
  SQL rule decides both passes. The cursor type gains an optional
  `unreadableAfter`; a stored cursor without it reads as "from the start".
  Non-JSON bytes are skipped (no deadline to enforce, and pushing them into
  `failures` would fail every pass forever); a lifecycle that is itself too
  deep to parse is a failure reported as `unreadable lifecycle`. Rejected:
  rewriting legacy rows in a migration (a destructive pass over customer data
  to serve a residual the runbook already gives a manual procedure for);
  raising SQLite's depth limit (not configurable on D1).
  Superseded by D-REV-8 (cursor: separate key, wraparound, rollback) and D-REV-9 (too-deep lifecycle skipped and logged; count before rollout; minor).
- **D-A1. "Later suspension" compares `(resumeCount, suspendedAt)`, not
  `resumeCount` alone.** A stored record with an equal count and a later
  `suspendedAt` than the summary is left alone; an earlier `suspendedAt` at the
  same count is still superseded; a record with no fingerprint counts as
  earliest. This keeps both cases of the `approval-bridge.test.ts:1506` table.
- **D-A1b. A record the bridge itself created from a host read is re-checked
  against an authoritative read** (`authoritativeStatus` for the run) and
  superseded with `superseded: filed from a stale read` when the step's
  `(suspendedAt, resumeCount)` no longer matches or the run has ended. Only a
  `created: true` result is re-checked (a `created: false` result is another
  writer's record), and a lost supersede CAS backs off as today. Rejected:
  routing every host-read filing through the run object's lock (a cross-object
  call on every status read).
  Superseded by D-REV-11 for where the re-read lives and the caller classification.
- **D-A2. No audited reopen transition in this wave.** Once D-A1 lands no
  known path supersedes a current-suspension record; records superseded by
  versions before 0.26.0 keep the runbook remedy. A reopen is an approval
  state-machine change with its own audit design and is not needed to close
  the residuals.

### Breakwater roadmap (reversible engineering choices the inventory marked OWNER or open)

- **D-B1. Agent decision codes are a second frozen catalogue,
  `AGENT_DECISIONS`, in a new `agent-decision.ts`, shaped like
  `CONNECTOR_DECISIONS`** (`{ policyKind, retryable }` per code), with
  `AgentDecisionCode`, `isAgentDecisionCode` and a fixed public message per
  code. First codes: `RBAC_ACTOR_MISSING`, `RBAC_ACTOR_LOOKUP_FAILED`,
  `RBAC_PRINCIPAL_KIND_UNDECLARED`, `RBAC_PRINCIPAL_KIND_DENIED`,
  `RBAC_ROLE_DENIED`, `AUTHZ_PERMISSION_DENIED`, `AUTHZ_EVALUATOR_FAILED`,
  `POLICY_CONTENT_DENIED`, `POLICY_CLASSIFIER_FAILED_CLOSED`. All
  non-retryable except `RBAC_ACTOR_LOOKUP_FAILED`, `AUTHZ_EVALUATOR_FAILED`
  and `POLICY_CLASSIFIER_FAILED_CLOSED`. `AuditEvent.decisionCode` widens to
  `ConnectorDecisionCode | AgentDecisionCode`. Rejected: adding agent codes to
  `CONNECTOR_DECISIONS` (its `policyKind` is `ConnectorPolicyName`, and
  `isConnectorDecisionCode` consumers would start accepting agent codes).
- **D-B2. The abort reason a client sees becomes the code's public message;
  the detailed reason stays in the audit record.** Today
  `authorizeActor` passes the same string to `audit.record` and `deny`, and
  the role and kind denials echo the allowed lists
  (`` `role '${actor.role}' is not in allowed roles [${…}]` ``). After: the
  audit record keeps the detailed `reason` and gains `decisionCode`; `deny`
  receives `"<CODE>: <public message>"` with no role list, kind list, actor id
  or matched content. This is a visible behaviour change (minor bump).
  Superseded by D-REV-2 for policy-engine denials (format via `policyDenialReason`, declared breaking, two more codes).
- **D-B3. Actor id normalisation refuses, it does not rewrite.** An id whose
  `trim()` differs from itself, or that contains a C0/C1 control character,
  is denied `RBAC_ACTOR_MISSING` at the default context seam. Rewriting
  (trimming) would let two spellings name one actor in audit. Minor bump with a
  migration note (roadmap §15: "Treat validation tightening as a versioned
  behavior change").
  Extended by D-REV-4 (`isNormalizedActorId` detection check; durable runs fail closed on their next leg, declared breaking).
- **D-B4. The optional authorization evaluator is
  `authorize?: (input: { actor, resource, requestContext }) => boolean |
  Promise<boolean>`** on `RBACMiddleware` and `createGuardedAgent`'s RBAC
  options, run after the role and kind gates; `false` denies
  `AUTHZ_PERMISSION_DENIED`, a throw or a non-boolean denies
  `AUTHZ_EVALUATOR_FAILED` (fail closed). `Actor` is unchanged (roadmap §15:
  "without changing the organization-agnostic `Actor` contract").
  Superseded by D-REV-3 (synchronous `boolean`; runs once per call).
- **D-B5. Global `fetch` in connector code is caught by lint in this
  repository and by a documented Biome rule for consumers, plus a runtime
  review check.** This repository adds a `biome.json` override with
  `noRestrictedGlobals: ["fetch"]` for `packages/breakwater/src/connector-sdk/**`
  and the showcase and starter connector modules, excluding `egress-fetch.ts`.
  `CONNECTORS.md` gives consumers the same override and adapter snippets for
  SDKs that take a custom `fetch` or transport. A source scanner shipped in the
  package is rejected: it cannot see bundled or aliased fetch and would be
  marketed as a guarantee (roadmap §12: "Do not market `runtime.fetch` as a
  complete sandbox").
  Qualified by D-REV-14: the Biome rule is a review aid (it misses `globalThis.fetch` and `self.fetch`), and the docs say so.
- **D-B6. One inventory feeds posture validation, drift and coverage.**
  `connectorInventory(connectors)` returns one frozen row per connector (id,
  side-effect class, egress posture from `connectorEgressPosture`, approval,
  idempotency store, dry-run, rate-limit, isolation scope). Posture validation,
  the drift report and the coverage report all read rows; no second format
  (inventory note: "Combine with §12 rather than maintaining two
  posture-report systems").
- **D-B7. CI fails only on declared security invariants, warns otherwise**
  (roadmap §17). Invariants in the first version: a `write` or `destructive`
  connector with no idempotency store, or with no approval when its manifest
  requires one; an egress declaration that is empty or unguarded. Advisory:
  missing dry-run, missing rate limit, missing durable audit sink.
- **D-B8. Policy bundles are an optional compile step, never required.**
  `compilePolicyBundle({ id, version, issuedAt, … })` validates eagerly,
  freezes, and computes `hash` as SHA-256 over a canonical JSON serialisation
  with Web Crypto (`crypto.subtle.digest`, available in workerd and Node 22).
  Audit events from a bundle-bound agent or connector carry `policyBundle: {
  id, version, hash }`. Existing construction-time configuration stays valid
  and carries no bundle field. No external policy service (roadmap §16).
  Superseded by D-REV-13 for what is hashed (declarative parts and declared `{ id, version }` of code; the hash does not attest code).
- **D-B9. Audit durability telemetry is counters on `AuditLogger` plus an
  optional `MetricsRecorder`, never blocking.** `AuditLogger.stats()` returns
  `{ recorded, buffered, evicted, sinkPending, sinkSucceeded, sinkFailed,
  oldestPendingAgeMs }`; the logger calls the existing `MetricsRecorder`
  interface when one is passed. `auditDurabilityHealth(logger, { requireExternalSink })`
  reports `ok | degraded | missing-sink`. Blocking execution on sink
  availability stays a host choice documented in operations docs (roadmap §19:
  "changing `AuditLogger` to always block execution on sink availability would
  be a breaking availability decision").
- **D-B10. Rate limiting, first version: fixed window stays the default;
  GCRA is opt-in; store failure is fail-closed, and availability-first is
  allowed only for `sideEffect: 'read'` connectors.** The policy gains
  `rateLimitAlgorithm?: 'fixed-window' | 'gcra'` and
  `rateLimitStoreFailure?: 'deny' | 'allow'` (default `'deny'`; `'allow'` on a
  non-read connector fails construction). `RATE_LIMIT_EXCEEDED` details gain
  `retryAfterMs`. The D1 store adds the GCRA state in its own table so the
  fixed-window table and contract stay unchanged. Rejected for now: separate
  principal, workflow and deployment budget scopes (the store's key already
  carries the scope a host passes; a scope DSL has no consumer), and token
  bucket (GCRA gives the same smoothing with one stored timestamp per key).
  This is the inventory's OWNER item "rate/budget algorithm"; it is a
  reversible engineering choice (an opt-in algorithm and a fail-closed default
  that matches today's behaviour), so this plan decides it.
  Superseded by D-REV-5 (`'deny'` is today's `ConnectorStoreError` path), D-REV-6 (GCRA dropped from this wave) and D-REV-7 (`'allow'` audited per call, risk lane).
- **D-G1. Model gateway, first version: a construction-time provider and
  endpoint allowlist on `createGuardedAgent`** (`allowedProviders?: readonly
  string[]`, `allowedModelHosts?: readonly string[]`). The guarded agent fixes
  its model at construction, so checking there is complete for the guarded
  handle; a model whose provider or explicit base URL host is not listed fails
  construction. Ordered after 2b CP-S1/CP-S2, which edit the same
  `agent/index.ts` construction path.
  Superseded by D-REV-12 (every model slot checked; undeterminable host refused).
- **D-G2. Spend budgets, quality scoring and default moderation policies are
  not built in this wave.** Each needs data the package does not have (a price
  table per provider and model, scoring thresholds, policy wording), and there
  is no consumer requirement. Recorded here as a decision, reversible when a
  consumer asks.

### Operations

- **D-O1. The canary is investigated before it is repaired.** W3-O1 reads the
  failed step's log of the newest red `mastra-compat` job, then either fixes a
  defect in this repository or records the upstream change as the expected red
  in `docs/maintainer-guide.md` § Mastra compatibility. Moving the declared
  peer range is out of scope (the 1.75 upgrade is deferred by ruling).
- **D-O2. The primary checkout is fast-forwarded by the orchestrating
  session,** not a writer, because it is the only step outside a worktree.
  `git status --porcelain` was empty on 2026-11-29; the step re-checks it and
  stops if anything is dirty or `HEAD` is not `dev`.

### Design review dispositions (binding, 29 Nov 2026)

A design review of this plan raised findings 1-22; the coordinating session
ruled on each. These entries are binding and supersede the text they name;
superseded text elsewhere carries a "Superseded by D-REV-n" line.

- **D-REV-1. One release train, one `Version Packages` pull request at a time
  (findings 1-4; binding on all three plans of this date).** A release's pull
  requests merge into `dev` only after the previous release is promoted to
  `main`. Writers work in parallel on branches kept CI-green and rebase when
  their release opens. Order:
  1. Flowsafe 0.32.0 (wave 1; Version Packages pull request merged, promotion next).
  2. **W3-T1 (this plan's first release):** Flowsafe W3-F1, W3-F2, W3-F4,
     W3-S1, W3-A3 together with Breakwater W3-B1, W3-B2, W3-B3, W3-B4, W3-B6.
  3. Wave 2a R1.
  4. Wave 2a R2, carrying W3-F5 after 2a CP-S6.
  5. Wave 2b R1.
  6. Wave 2b R2.
  7. Wave 2b R3 (Breakwater and Flowsafe structured output) together with
     W3-B5, W3-B7, W3-B8.

  Versions are "next patch or minor at versioning time", never fixed numbers;
  a release carrying a breaking change is a minor. Reason: changesets on one
  `dev` branch version everything merged at the next promotion, so grouping is
  controlled only by merge timing, and a pending changeset blocks a promotion
  at maintainer-guide step 6. Supersedes the W3-R1/W3-R2 table, the "merge
  gate" line, "Breakwater checkpoints are free of the Flowsafe ordering", the
  0.32.1 fallback, and D-3's and D-4's "merging in either order" (ordering is
  now by train position; restacks within a release stay as D-4 says).
- **D-REV-2. Policy-engine denials change format as a declared breaking
  change; `policyDenialReason` stays the way to match (findings 5, 6).**
  `policyDenialReason(policyName, phase)` returns
  `` `POLICY_CONTENT_DENIED: policy '${policyName}' denied the ${phase}` ``
  and every policy abort uses it, so a host matching through the function is
  unaffected and a host matching the literal text breaks. The two other abort
  paths get codes and fixed reasons: an evaluator that throws
  (`policy evaluation failed`) → `POLICY_EVALUATION_FAILED`, and the
  final-result abort when an object-only policy saw no object chunk →
  `POLICY_OUTPUT_UNCOVERED`; both are added to D-B1's catalogue (retryable:
  `POLICY_EVALUATION_FAILED` yes, `POLICY_OUTPUT_UNCOVERED` no). The changeset
  and `packages/breakwater/README.md:228` (and the CHANGELOG-referenced
  migration note it points at) state the break. W3-B1 owns the
  `policy-engine/index.ts` denial-format change; wave 2b CP-S1, which ships
  later in the train, rebases onto it and builds its structured-output
  denials with the same `policyDenialReason`. Supersedes D-B2's policy-engine
  half.
- **D-REV-3. The authorization evaluator is synchronous and runs once per
  call (finding 7).** Type `authorize?: (input) => boolean`, because
  `authorizeActor` is synchronous at both callers (`GuardedAgent.#preauthorize`
  returns `void`; `RBACMiddleware.processInput` returns `ProcessInputResult`).
  A returned Promise or any other non-boolean denies `AUTHZ_EVALUATOR_FAILED`,
  and the TSDoc says so. The guarded agent's preauthorize decision is cached
  for the call (on the call's request context under a Breakwater-reserved
  key, the way the actor snapshot is carried), and the RBAC processor of the
  same call reuses it instead of calling the evaluator again; a bare
  `RBACMiddleware` outside a guarded agent calls it once in `processInput`.
  Reason: two calls let a stateful evaluator allow at one and deny at the
  other. Supersedes D-B4's `boolean | Promise<boolean>` and W3-B2's
  conditional sentence.
- **D-REV-4. Actor-id tightening ships with a detection check and a stated
  resume behaviour (finding 8).** Export the pure predicate
  `isNormalizedActorId(id: string): boolean` (the D-B3 rule); the changeset
  tells hosts to run it over their actor store before upgrading. A durable run
  whose persisted context carries an un-normalised actor is denied
  `RBAC_ACTOR_MISSING` on its next leg (start or resume); this is fail-closed,
  named as breaking in the changeset, and the remedy is to re-run or
  terminate that run after normalising the id. Extends D-B3.
- **D-REV-5. `'deny'` is today's `ConnectorStoreError` path, unchanged
  (finding 9).** A rate-limit store throw keeps raising `ConnectorStoreError`
  with `STORE_UNAVAILABLE`, retryable, audit decision `error`
  (`connector-sdk/index.ts:1236-1251`); no error-class, code, retryability or
  audit change. The test asserts exactly that. Supersedes D-B10's "store
  failure is fail-closed" wording where it implied a policy denial.
- **D-REV-6. GCRA is dropped from this wave (finding 10).** It needs a new
  store method (`RateLimitStore.increment(key, windowMs, now)` returns a
  count, and GCRA needs an allow-or-deny result with a theoretical arrival
  time, a burst tolerance and one atomic conditional statement); see Out of
  scope. W3-B7 keeps `retryAfterMs` and the store-failure posture.
  Supersedes D-B10's `rateLimitAlgorithm` and the GCRA table.
- **D-REV-7. `'allow'` is a risk-lane change with one audit event per call
  admitted without a budget (finding 11).** Each such call records
  `decision: 'allowed'`, `decisionCode: 'RATE_LIMIT_STORE_BYPASSED'` (new,
  `policyKind: 'rate-limit'`, non-retryable) and the store error class in
  `detail`. The option's TSDoc and `CONNECTORS.md` state the spend
  consequence: a read connector that costs money is unbounded while the store
  is down.
- **D-REV-8. The unreadable-row pass has its own cursor key (finding 12).**
  The sweep takes a second optional cursor `unreadableCursor?: { workflowId,
  runId }` with `advanceUnreadableCursor?(cursor | undefined)`; the duty
  stores it under a new storage key `flowsafe:maintenance-deadline-unreadable-cursor:v1`
  beside `MAINTENANCE_DEADLINE_CURSOR_KEY` (`flowsafe-worker.ts:2195`), and
  `RunDeadlineCursor` and its key are unchanged, so main-pass writes cannot
  drop it. Wraparound: when the unreadable pass returns fewer rows than its
  limit, it calls `advanceUnreadableCursor(undefined)` and the next pass
  starts from the first row again, so a legacy row that was not yet expired
  when visited is revisited. Rollback: an older version never reads the new
  key, so it neither throws nor needs a drain step; the key is left in
  storage and ignored. Supersedes D-S1's "cursor type gains an optional
  `unreadableAfter`".
- **D-REV-9. Legacy deadline enforcement is announced and countable before
  rollout (findings 13, 21).** Export `countUnreadableExpiredRunDeadlines(db,
  { tablePrefix, now })` from `do-runner` (read-only: rows `NOT
  json_valid(snapshot)` whose projected lifecycle passes the deadline rule,
  same projection as the sweep, bounded by the same 10-row page so a large
  backlog is counted over several calls with a cursor) and, where the
  maintenance object already holds the D1 binding the deadline duty reads,
  add the count as field `unreadableExpiredRunDeadlines` of the existing
  maintenance status admin answer; the export alone satisfies the disposition
  if the object does not hold that binding. The changeset names the
  behaviour change ("runs stored before 0.26.0 whose deadline has passed are
  timed out on the first maintenance passes after upgrade; count them first
  with …"), as does the runbook. Because it ends runs on upgrade, the release
  carrying W3-S1 is a minor (W3-T1 is a minor anyway under D-REV-2). A
  lifecycle too deep to parse is skipped and counted in the duty's log
  (`deadline-sweep-unreadable-lifecycle`), not recorded as a failure, for the
  same reason non-JSON bytes are skipped. Supersedes D-S1's "is a failure
  reported as `unreadable lifecycle`".
- **D-REV-10. W3-F5's `try` spans from the committed claim to just before
  `prepareDispatch` (finding 14).** The tick's own rule stays:
  `// The try wraps ONLY the start() dispatch. A post-dispatch bookkeeping
  failure (a transient recordTrigger/audit throw) must NOT be reclassified as
  a start failure — that would double-count and audit a run that actually ran
  as \`failed\`/\`start-error\`, corrupting the very trail operators rely on.`
  So `prepareDispatch`, `start` (with its existing `reconcileStartError`
  handling) and everything after it are outside the new `try`, and a started
  run is never recorded `failed` or counted twice. Supersedes D-F5's
  unbounded "after the claim committed".
- **D-REV-11. The authoritative re-read lives in
  `reconcileApprovalsForSummary`, with an injected status reader (finding
  15).** `queueApprovalForSuspension` (public, `host-kit/index.ts:71`) keeps
  its signature. `reconcileApprovalsForSummary` gains an optional
  `readCurrentSummary?(workflowId, runId)` option; without it the D-A1b
  re-check is skipped (behaviour as today plus D-A1). Callers:
  `run-router.ts:559-561` (start replay) and `:673-675` (status route):
  `needs-same-fix` (pass the run topology's `authoritativeStatus`);
  `run-router.ts:577` (start filing from the start leg's own summary):
  `safe-as-is` (the summary is the run's own first suspension, not a stale
  read); `approval-bridge.ts:272` `resumeRunWithRequeue` (re-files from the
  resume leg's own result): `safe-as-is`; the run object's `reconcileApprovals`
  hook (`durable-object.ts:160-195`, under the run lock): `safe-as-is`.
  Supersedes D-A1b's placement.
- **D-REV-12. With `allowedModelHosts` set, every model slot is checked and an
  undeterminable host is refused (finding 16).** Checked at construction: the
  agent's model and each fallback entry, and the models of configured
  `agents`, `scorers`, `memory` (embedder and any summarising model) and
  `workflows` agents reachable through `GUARDED_AGENT_CONFIG_KEYS`. A string
  model id resolves to its provider's documented host; an SDK model object
  without an explicit base URL, a dynamic model function, or any slot the check
  cannot read fails construction, naming the slot. `allowedProviders` follows
  the same slot list. Supersedes D-G1's "checking there is complete".
- **D-REV-13. The bundle hash covers declarative parts only, and every bundle
  carries an explicit version string (finding 17).** Hashed: ids, versions,
  role and permission lists, connector manifests and egress declarations,
  pattern sources and flags (RegExp as `{ source, flags }`), numeric limits.
  Functions (evaluators, classifiers, `resolveActor`) and store instances are
  named in the bundle by a required `{ id, version }` the host declares, and
  only those strings are hashed. TSDoc and `docs/policy-engine-design.md` state
  that the hash does not attest evaluator or store code; `version` is the
  host's statement of it. Supersedes D-B8's "canonical JSON serialisation".
- **D-REV-14. COULDs taken (findings 18-22).** W3-F4 maps the new refusal to
  body `{ error: 'invalid-target' }` with status 400 in `router.ts:977-982`
  (today every non-404 refusal answers `forbidden`), and its changeset notes
  that `ScheduleTargetDecision` widens (status 400, reason
  `unknown-target-kind`). D-4's shared-file list gains: W3-B2 and W3-B5 edit
  `agent/index.ts` with 2b CP-S1 and CP-S2; W3-F1 and W3-S1 edit
  `flowsafe-worker.ts` with 2b CP-N1, CP-Q1 and CP-C2; W3-S1 edits
  `d1-storage.ts` with 2b CP-Q1 and CP-C2. The Out of scope row says
  "host-side deployment tooling". The Biome rule is a review aid: it does not
  catch `globalThis.fetch` or `self.fetch`, and `CONNECTORS.md` says so.

## Reuse map

| Need | Reuse | Where |
| --- | --- | --- |
| 404 for a run the caller cannot address | `AgentHostRequestError(404, 'run not found')`, the mapping in `publicAgentState` | `agent-host/thread-host.ts:1381-1391` |
| Admin response headers | `no-store` header used by the other routers | `host-kit/run-router.ts`, `agent-host/router.ts` |
| Trigger settle, count and audit once | `settleTrigger`, `recordUndispatched`, `auditOrLog` | `schedules/tick.ts` (wave 2a reuse map) |
| Strict own-data copy | the body shared by `recoveryObject` and `persistedStartRecord` | `do-runner/durable-object.ts:282`, `host-kit/do-response.ts:181` |
| Decision catalogue pattern | `CONNECTOR_DECISIONS`, `decision()`, `isConnectorDecisionCode`, `registerSafeAuditError` | `packages/breakwater/src/connector-decision.ts`, `audit/safe-error.ts` |
| Egress posture per connector | `connectorEgressPosture`, `assertConnectorConformance` | `connector-sdk/index.ts:538`, `egress-conformance.ts` |
| Metrics interface | `MetricsRecorder` | `packages/breakwater/src/audit/index.ts` (after `AuditLogger`) |
| Option validation | `assertKnownFields`, `readNumberInRange`, `describeEntry` | `packages/breakwater/src/audit/index.ts` and its imports |
| Lint | Biome `overrides` already used for `noRestrictedImports` | `biome.json:46-162` |

## Out of scope

| Item | Class | Reason |
| --- | --- | --- |
| Fleet Control halves of `DEFERRED.md` #7 and #12, `DEFERRED.md` #4 and #5 (host-side deployment tooling and its token permissions), the frozen direct-credentialed harness `waitUntil` (R-10a), host-side deployment tooling (`deferred-medium-fixes` D-3) | moved | Fleet Control left this repository in `758e776`; its current owner carries them. |
| Duplicate conformance log (`DEFERRED.md` #14) | done | The starter's conformance module was removed in `758e776`. |
| Generic resource ACL database (roadmap §10) | by design | Roadmap "Do not build a generic resource ACL database in Breakwater". |
| Mastra overlap review on every upgrade (roadmap §20) | by design | Runs with a selected Mastra upgrade; none is selected (deferred by ruling). |
| Unstamped 0.24 rollback repair (`fs-residue` O-2) | by design | Recorded compatibility limit of rolling back to 0.24.x. |
| `resumeRecord` resumes without a fingerprint check (`fs-residue`) | by design | The threat model accepts this direct-resume path (`docs/security-threat-model.md`). |
| Follow-up wording in docs and READMEs | by design | Describes protocol states, not commitments (inventory). |
| `origin/main` not merged into `dev` | by design | `main` is the release branch (`docs/maintainer-guide.md` § Branches). |
| Start-leg budget helper detaches the leg abort on global-registry eviction (`fs-residue` ARCH-P7) | upstream | `@mastra/core`'s own start-leg budget helper; report upstream to Mastra (third-party: issue or PR, never a vendored patch). |
| workerd probe segmentation fault (`fs-residue` R-6) | upstream | `workerd` runtime (Cloudflare `workerd` project). |
| In-flight leg write over an intent patch (`fs-residue`, unrated) | unknown | The end-of-leg reconcile repairs it unless the object resets first; settled by a reproduction of the reset case, which needs a run under a test that writers do not execute. The orchestrating session runs that reproduction (a test-only branch, not merged) and opens a checkpoint only if it reproduces. |
| Non-JSON stored bytes written over by the settled-row guard | by design | Recorded residual (`CHANGELOG.md:151`, the `8d2cebc` entry) with a test that asserts it (`fenced-workflows-d1.test.ts:3870`); such bytes hold no settlement to protect. |
| Canceled start leg's registry entry released by core's delayed cleanup | by design | Comment at `durable-agent-runner.ts:2758-2771`: Mastra's start stream cleans its registries once the error reaches it; releasing early risks a double ERROR and closing spans through a removed entry. |
| `#replayedSignals` entry when core never calls `executeWorkflow` (low confidence) | unknown | Depends on `@mastra/core` behaviour not readable from this repository; settled by reading core's `stream()` in the installed dist at the next core bump (maintenance contract). |
| An audited reopen of a superseded current approval | decided (D-A2) | With W3-A3's residual A closed, no known path supersedes a current-suspension record; the runbook remedy (terminate, or the raw resume route) covers records superseded by versions before 0.26.0. |
| GCRA rate-limit algorithm (roadmap §18) | decided (D-REV-6) | Needs a new store contract: `RateLimitStore.increment` returns a count, while GCRA needs an allow-or-deny result with a theoretical arrival time, a chosen burst tolerance, `InMemoryRateLimitStore` support and one atomic conditional statement across isolates. A later plan adds it as an optional store method that construction requires before accepting `'gcra'`. |
| Spend budgets, quality scoring, default moderation policies | decided (D-G2) | No price or threshold data and no consumer requirement. |
| Reference CLI sandbox (roadmap §21) | owner | External infrastructure; see Owner questions. |
| `@mastra/core` 1.75/1.76 upgrade and nested direct-resume refusal | owner | Deferred by ruling; see Owner questions. |
| Production showcase confirmation (R-7) and security advisories (R-9) from `fs-residue` | not audited here | `fs-residue` records them as "Not done by ruling"; the inventory did not classify them. |
| Wave 2a and 2b asks | in plan elsewhere | Sibling plans. |

## Verification

CI on each pull request is the gate (`verify`). Each checkpoint lists its
tests; the acceptance of the wave is:

| Acceptance | Test |
| --- | --- |
| Wrong-thread addressing of an owned run answers 404 on every agent-host route | `thread-host.test.ts`: status, stream, terminate (replay-only) under the wrong thread → 404 `run not found`, never 503 |
| Empty duty error stored as fixed text | `flowsafe-worker.test.ts` (maintenance object): a tick closure that throws `''` → `/status` shows `'unknown error'` |
| Admin JSON is `no-store` | `flowsafe-worker.test.ts`: `/admin/inventory`, `/admin/execution-fence`, `/admin/maintenance-status` → `cache-control: no-store` on 200 and on a 4xx |
| Wide arrays are classified | `memory-boundary.test.ts`: an array of 200,000 members → returns without throwing; a nested forbidden field among them → 400 |
| Unknown target kind refused | `target-policy.test.ts`: `{ type: 'webhook', agentId: <catalogued> }` → `{ allowed: false, status: 400, reason: 'unknown-target-kind' }`; `tick.test.ts` "admits" row becomes a refused row |
| Post-claim throw settles once | `tick.test.ts`: `runCap` throws → one `failed` in this pass, zero in the next, trigger reason `run-cap-error`, one audit event |
| Legacy unparseable rows reach the deadline sweep | `d1-storage.test.ts` `describe('sweepExpiredRunDeadlines')`: a row stored unparseable with an expired deadline → `transition` called once; a non-JSON row → skipped, cursor advances, no failure; a disputed economic operation → not selected |
| Approval filing bound to the current suspension | `approval-bridge.test.ts`: same `resumeCount`, later `suspendedAt` on the stored record → left alone; a record created from a stale read whose step no longer matches the authoritative read → superseded `superseded: filed from a stale read` |
| Strict copy shared | existing `durable-object.test.ts` and `do-response.test.ts` accessor-refusal rows pass unchanged with the shared helper; one new row in the helper's own test |
| Agent decision codes and safe public reasons | `rbac/authorize.test.ts` (or the existing RBAC test file): each denial → abort reason `"<CODE>: <message>"` without the allowed lists; audit record keeps the detail and carries `decisionCode` |
| Actor id normalisation and evaluator | same file: `' alice'`, `'a\u0007'` → `RBAC_ACTOR_MISSING`; evaluator `false` → `AUTHZ_PERMISSION_DENIED`; throw → `AUTHZ_EVALUATOR_FAILED` |
| Inventory, posture, drift, coverage | new `connector-sdk/inventory.test.ts`: rows for read, write and destructive fixtures; a write connector without idempotency → posture failure; an egress host outside the organisation allowlist → drift row |
| Bundles | new `policy-bundle.test.ts`: same input → same hash; any field change → different hash; audit events carry `policyBundle` |
| Audit telemetry | `audit.test.ts`: counters after sink success, sink rejection, sink throw and ring eviction; `auditDurabilityHealth` states; redaction row per audit event type |
| Rate limit | connector SDK tests: a fixed-window denial carries `retryAfterMs`; store throw with the default → `ConnectorStoreError` `STORE_UNAVAILABLE`, retryable, audit decision `error`, exactly as today; `'allow'` on a read connector admits and records one `RATE_LIMIT_STORE_BYPASSED` audit event per call; `'allow'` on a write connector fails construction (D-REV-5, D-REV-7) |
| Policy-engine denial format | policy-engine tests: content denial abort reason equals `policyDenialReason(name, phase)` and starts `POLICY_CONTENT_DENIED:`; evaluator throw → `POLICY_EVALUATION_FAILED: …`; object-only policy with no object chunk at the final result → `POLICY_OUTPUT_UNCOVERED: …` (D-REV-2) |
| Evaluator once per call | guarded-agent test: a counting evaluator is called once per `generate` and once per `stream`; a Promise-returning evaluator → `AUTHZ_EVALUATOR_FAILED` (D-REV-3) |
| Legacy deadline count | `d1-storage.test.ts`: `countUnreadableExpiredRunDeadlines` counts an expired unparseable row and not an unexpired one; it writes nothing; the unreadable cursor wraps after a short pass (D-REV-8, D-REV-9) |
| Provider allowlist | `agent/*.test.ts`: unlisted provider or host fails construction; listed passes |

## Checkpoints

Each checkpoint is one writer, one worktree from `origin/dev`, one branch, one
pull request to `dev`, one changeset (none where stated). Writer-facing rule
repeated in each: **Public repository: never name a requesting host, its
products, systems, tenants, organizations, runs, accounts, URLs, incident
dates or secrets in code, comments, tests, changesets, commits or pull
request text; say "a host" or "a consumer".**

Merge gate for every Flowsafe checkpoint: not before #147 (0.32.0 Version
Packages) has merged, so no wave 3 changeset is folded into 0.32.0.
Superseded by D-REV-1: every checkpoint, Breakwater included, merges only when
its release opens in the train. W3-T1's checkpoints (W3-F1, W3-F2, W3-F4,
W3-S1, W3-A3, W3-B1, W3-B2, W3-B3, W3-B4, W3-B6) merge after 0.32.0 is
promoted to `main`; W3-F5 merges with wave 2a R2; W3-B5, W3-B7 and W3-B8
merge with wave 2b R3. Writing starts now for every checkpoint whose
prerequisite below is met; each branch stays CI-green and rebases when its
release opens.

Parallel groups (writing order; parallel-safe means no shared file inside wave 3):

- Group 1, start now: W3-F1, W3-F2, W3-F4, W3-S1, W3-A3, W3-B1, W3-B3,
  W3-B6, W3-O1. W3-F1 and W3-S1 both edit `host-kit/flowsafe-worker.ts` in
  different functions; W3-B1 and W3-B6 both edit `audit/index.ts`
  (`AuditEvent` versus `AuditLogger`); the second of each pair to merge
  restacks.
- Group 2: W3-B2 after W3-B1; W3-B4 after W3-B3; W3-B5 after W3-B4 and W3-B2;
  W3-B7 after W3-B4 (both edit the connector policy contract).
- Group 3: W3-F5 after wave 2a CP-S6; W3-B8 after wave 2b CP-S2.
- Shared with sibling waves (restack only, D-REV-14): W3-B1 `policy-engine/index.ts` with 2b CP-S1 (2b rebases onto W3-B1); W3-B2 and W3-B5 `agent/index.ts` with 2b CP-S1 and CP-S2; W3-F1 and W3-S1 `flowsafe-worker.ts` with 2b CP-N1, CP-Q1 and CP-C2; W3-S1 `d1-storage.ts` with 2b CP-Q1 and CP-C2; W3-F1 `do-response.ts` and `durable-object.ts` with 2b CP-K1; W3-A3 `approval-bridge.ts` with 2a CP-R1b and 2b CP-K1. Because W3-T1 ships first, the wave 2 checkpoints are the ones that rebase.
- Orchestrator steps: W3-O2 now; W3-REC after each listed fix merges.

### W3-F1: Host-kit small fixes (Flowsafe; about 2 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Package `@proofoftech/flowsafe` (plus the private starter). Risk lane: no. Parallel-safe: group 1 (shares `flowsafe-worker.ts` with W3-S1).
- Implements D-F2, D-F3, `DEFERRED.md` #10, #11, #13.
- Changes:
  1. `host-kit/flowsafe-worker.ts` `json()` (`:915-920`): headers become `{ 'content-type': 'application/json', 'cache-control': 'no-store' }`.
  2. Same file, `setLastError` (`:2702-2708`): `const text = value.length > 0 ? value : 'unknown error'; health[…error] = text.slice(0, 1_024);`.
  3. `host-kit/memory-boundary.ts:75` and `:86`: replace each `worklist.push(...x)` with `for (const member of x) worklist.push(member);` (for `:86`, iterate `Object.values(value)`).
  4. New leaf `do-runner/own-data-copy.ts` exporting `ownDataCopy(value: unknown, refuse: () => never): Record<string, unknown>` with the shared body of `recoveryObject` (`durable-object.ts:282-294`) and `persistedStartRecord` (`do-response.ts:181-195`): refuse non-objects, arrays and accessor properties; copy into `Object.create(null)`. Both functions become one-line callers passing their own throw (`new Error('stored run owner recovery is malformed')`, `new RunRouteError(503, 'persisted start is not readable')`). `host-kit` already imports `do-runner`; `do-runner` must not import `host-kit`.
  5. `packages/agent-starter/src/agent.ts:28-30`: the comment points at `maintenance.ts` for the schedule and notification ticks and `worker.ts` for the signal-provider host, without restating either module's contents.
- Tests: `flowsafe-worker.test.ts` (admin routes `no-store` on 200 and 4xx; a duty throwing `''` stores `'unknown error'`); `memory-boundary.test.ts` (200,000-member array returns; forbidden field inside it → 400); new `own-data-copy.test.ts` (accessor refused with the caller's error; null prototype).
- Changeset `.changeset/flowsafe-host-kit-small-fixes.md`, `"@proofoftech/flowsafe": patch`: "Admin JSON responses of the Flowsafe Worker and its maintenance object send `cache-control: no-store`. A maintenance duty whose error renders as an empty string records `unknown error`, so health readers no longer reject the record. `assertNoClientMemoryIds` walks wide arrays and objects without spreading them as call arguments, so a large body answers 400 or passes instead of a 500."
- PR: `fix(flowsafe): no-store admin JSON, non-empty duty errors, and wide-body memory checks`.

### W3-F2: Selector mismatch answers 404 at the agent host (Flowsafe; about 1.5 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: no (owner-only path; status mapping). Parallel-safe: group 1.
- Implements D-F1. Before: only `publicAgentState` (`thread-host.ts:1381-1391`) catches `AgentRunSelectorMismatchError` and throws `AgentHostRequestError(404, 'run not found')`; the strict `selectedAgentState` callers propagate the 503 `RUN_STATE_UNREADABLE`. After: a local helper `routeAgentState(scope, ref, options?)` wraps `selectedAgentState` with that mapping, and every route-serving caller uses it. Enumerate each caller in `thread-host.ts` (`git grep -n 'selectedAgentState(' origin/dev -- packages/flowsafe/src/agent-host/thread-host.ts`: `:988`, `:1682`, `:1864`, `:1926`, `:2027`, `:2257`, `:2772`, `:2890`, `:3452`, `:3542`) and classify each in the PR description as route-serving (`needs-same-fix`) or internal recovery (`safe-as-is`, keeps the class so recovery code can tell a mismatch from an unreadable run). The class and its inheritance stay unchanged.
- Tests (`thread-host.test.ts`): wrong-thread addressing of an owned run on status, stream and the replay-only terminate path → 404 `run not found`; an unreadable run still → 503 `RUN_STATE_UNREADABLE`.
- Docs: `approval-api/README.md:114-115`, `approval-api/types.ts:623-624`, `docs/do-runner-design.md:600` stay as written (they describe `RUN_STATE_UNREADABLE`, which a mismatch no longer surfaces as on routes); re-read them and fix any sentence that names the mismatch.
- Changeset `flowsafe-selector-mismatch-404.md`, patch: "Agent routes answer `404 run not found` when a run is addressed under a thread or agent it does not belong to, instead of a retryable `503 RUN_STATE_UNREADABLE`."
- PR: `fix(flowsafe): answer 404 for a run addressed under the wrong agent thread`.

### W3-F4: Schedule target policy refuses unknown kinds (Flowsafe; about 1 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: yes (authorization). Parallel-safe: group 1; rebases one `tick.test.ts` row against wave 2a (D-3).
- Implements D-F4. Before (`target-policy.ts:99-104`): `target.type === 'workflow' ? workflows.get(...) : agents.get(target.agentId)`, so any non-workflow kind is checked against the agent catalogue and skips the automation check, while the tick dispatches it as a workflow. After: first statement of `authorize` is `if (target.type !== 'workflow' && target.type !== 'agent') return { allowed: false, status: 400, reason: 'unknown-target-kind' };`. Add `'unknown-target-kind'` to the policy's published reason union if it has one (locate with `git grep -n "'unknown-target'" origin/dev -- packages/flowsafe/src/schedules`).
- Tests: `target-policy.test.ts` row for `{ type: 'webhook', agentId: <catalogued> }`; in `tick.test.ts:1445` the row "a target of an unknown kind the policy admits" becomes "… the policy refuses by kind" with the refused outcome; the `input-too-deep` row (`:1431`) keeps its outcome only if the depth check still runs first (re-read `fireOne`'s order).
- Router (D-REV-14): `schedules/router.ts:977-982` answers a 400 target refusal with body `{ error: 'invalid-target' }` (today every non-404 refusal answers `forbidden`). The router cannot reach it today (it builds only workflow and agent targets); the mapping keeps the body truthful if it ever can.
- Changeset `flowsafe-schedule-unknown-target-kind.md`, patch: "The schedule target policy refuses a stored target of a kind other than `workflow` or `agent` (`unknown-target-kind`, 400), so a row written directly to storage cannot start a workflow without the per-fire catalogue and role check. `ScheduleTargetDecision` widens: `status` may be 400 and `reason` may be `unknown-target-kind`."
- PR: `fix(flowsafe): refuse schedule targets of an unknown kind`.

### W3-F5: A post-claim failure settles and counts once (Flowsafe; about 2 h; after wave 2a CP-S6)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: no. Parallel-safe: no (starts after 2a CP-S6 merges; `schedules/tick.ts`).
- Implements D-F5 (`DEFERRED.md` #8). Before (2a appendix S3 quotes it): `const allowed = options.runCap ? await options.runCap() : true;` runs after `claimScheduleFire` with no containment; a throw escapes `fireOne`, the pass loop's catch counts `failed`, and the next pass settles the `deferred` claim row through `settleMalformedDispatch`, counting `failed` again with `invalid-deferred-dispatch`. After (bounded by D-REV-10; the original wording "from the committed claim to the start call" is superseded): the section of `fireOne` from the committed claim to just before `prepareDispatch` (the run-cap call, the capped skip write, and the checks between them) is in one `try`. `prepareDispatch`, `start` with its existing `reconcileStartError` handling, `recordPublished` and every later bookkeeping write stay outside it, keeping the tick's rule "The try wraps ONLY the start() dispatch. A post-dispatch bookkeeping failure … must NOT be reclassified as a start failure", so a started run is never recorded `failed` or counted twice. Its `catch` calls `settleTrigger` for the claim row with outcome `failed` and stored reason `run-cap-error` (the `runCap` call threw) or `post-claim-error` (anything else after the claim committed), which counts and audits once, and returns. A claim that throws after its commit landed is detected by re-reading the claim row before settling; if no row exists, the throw propagates as today.
- Tests (`tick.test.ts`): `runCap` throws → this pass `failed: 1`, next pass `failed: 0, reconciled: 0`, trigger reason `run-cap-error`, one `schedule.fire` audit event; a skip write that throws → settled once; a `recordPublished` throw after a successful `start` → the run is not recorded `failed` and `failed` stays 0 (the existing post-dispatch rule).
- Docs: delete the residual sentence in `ScheduleTickResult.failed` TSDoc (`tick.ts`, about `:401-405` at the October anchor); leave `packages/flowsafe/CHANGELOG.md` history unchanged.
- Changeset `flowsafe-post-claim-failure.md`, patch: "A `runCap` or other failure after a schedule fire is claimed settles that fire once as `failed` with reason `run-cap-error` or `post-claim-error`, instead of counting it in two passes and recording a malformed stored dispatch."
- PR: `fix(flowsafe): settle a post-claim schedule failure once`.

### W3-S1: Deadline sweep reaches legacy unparseable rows (Flowsafe; about 2.5 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: yes (run deadlines are an enforcement boundary). Parallel-safe: group 1 (shares `flowsafe-worker.ts` with W3-F1).
- Implements D-S1. Before (`d1-storage.ts:246-268`): `WHERE CASE WHEN json_valid(snapshot) THEN (…) ELSE 0 END`; a row SQLite cannot parse is never selected and nothing logs it. After: as D-S1 — `deadlineCandidateSql(column)`; second pass over `NOT json_valid(snapshot)` rows, at most 10, with cursor field `unreadableAfter`; JavaScript projection decided by the same SQL; then the existing per-row loop (`:288-329`: malformed check, `transition`, failure recording, cursor advance, aggregate error at `:330-334`). `transition` is unchanged: it calls `topology.timeOut(…, { expectedRevision, expectedDeadlineAt }, principal)`, whose compare-and-set over an unparseable row is allowed by `json_valid(?1) OR NOT json_valid(?5)` (`d1-storage.ts:453`).
- Files: `do-runner/d1-storage.ts` (`sweepExpiredRunDeadlines`, `RunDeadlineCursor`, `SweepExpiredRunDeadlinesOptions` `:156-182`), `host-kit/flowsafe-worker.ts` `runDeadlineDuty` (`:1798-1851`; persisted cursor accepts the legacy shape), `do-runner/index.ts:48` only if a type is renamed (it is not); tests `d1-storage.test.ts` (`describe('sweepExpiredRunDeadlines')` `:377`), an end-to-end row beside `fenced-workflows-d1.test.ts:3846` using `makeUnreadable(h)`.
- Before writing, confirm that `#transitionTerminalLocked` completes a timeout on an unparseable row (the agent report rated this moderate); if it does not, stop and report rather than widen the change.
- Docs: `docs/operations-runbook.md:103-109` (only the deadline clause changes), `docs/security-threat-model.md:225` residual column, `packages/flowsafe/deploy/README.md:175` if it describes the sweep's selection.
- Revisions (binding): cursor per D-REV-8 (separate optional `unreadableCursor` and `advanceUnreadableCursor`, stored by the duty under `flowsafe:maintenance-deadline-unreadable-cursor:v1`; `RunDeadlineCursor` and `MAINTENANCE_DEADLINE_CURSOR_KEY` unchanged; wrap to the first row after a short pass; an older version ignores the key). Count per D-REV-9: export `countUnreadableExpiredRunDeadlines(db, { tablePrefix, now })` from `do-runner` (read-only) and add its result to the maintenance status admin answer; a too-deep lifecycle is skipped and logged `deadline-sweep-unreadable-lifecycle`, not recorded as a failure. The earlier "cursor type gains an optional `unreadableAfter`" and "failure reported as `unreadable lifecycle`" are superseded. Extra tests: main-pass cursor writes leave the unreadable cursor intact; a short pass wraps; the count writes nothing.
- Changeset `flowsafe-deadline-sweep-unreadable-rows.md`, `"@proofoftech/flowsafe": minor` (it ends runs on upgrade, D-REV-9): "Behaviour change: the run-deadline sweep also enforces deadlines on runs whose stored snapshot SQLite cannot parse (rows stored before 0.26.0), up to 10 per pass, decided by the same rule. Runs of that kind already past their deadline are timed out on the first maintenance passes after upgrade. Before upgrading, count them with `countUnreadableExpiredRunDeadlines()` or the `unreadableExpiredRunDeadlines` field of the maintenance status route. Bytes that are not JSON are skipped. Rolling back ignores the new cursor key." The runbook (`docs/operations-runbook.md:103-109`) carries the same warning and the count step.
- PR: `fix(flowsafe): enforce run deadlines on legacy rows SQLite cannot parse`.

### W3-A3: Approval filing bound to the current suspension (Flowsafe; about 2 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: yes (approvals gate execution). Parallel-safe: group 1; merges after or before 2a CP-R1b and 2b CP-K1 with a restack (D-4).
- Implements D-A1 and D-A1b. Before (`approval-bridge.ts:543-577`): `if (stepRecords.some((record) => (record.resumeCount ?? 0) > summaryResumeCount)) continue;`, so a stored record with the same count and a later `suspendedAt` is superseded by a stale read. After: the guard is `rc > summaryResumeCount || (rc === summaryResumeCount && suspendedAt !== undefined && record.suspendedAt !== undefined && record.suspendedAt > suspendedAt)`. Then (placement per D-REV-11; the earlier "where `queueApprovalForSuspension` returns `created: true`" is superseded, since that public function returns records without a `created` flag): `reconcileApprovalsForSummary` gains an optional `readCurrentSummary?(workflowId, runId): Promise<RunSummary | null>` option. When it is present and the function filed records for steps in `toFile`, it calls the reader once, and for each record it filed (or got back from the open-step index) whose step's current `(suspendedAt, resumeCount)` differs, or whose run is absent or ended, it calls `service.supersedeStaleAsPrincipal(record.id, systemPrincipal, 'superseded: filed from a stale read')`; a lost CAS backs off as today. A reader that throws leaves the records as filed and logs `approval-reconcile-reread-failed` (today's behaviour, not a new failure). `queueApprovalForSuspension` (public, `host-kit/index.ts:71`) keeps its signature and does no re-read.
- Callers (D-REV-11): `run-router.ts:559-561` (start replay) and `:673-675` (status route) — `needs-same-fix`, pass the run topology's `authoritativeStatus` as `readCurrentSummary`; `run-router.ts:577` (filing from the summary the same request's start just returned) — `safe-as-is`; `approval-bridge.ts:272` `resumeRunWithRequeue` (re-files from the summary the resume just returned) — `safe-as-is`; the run object's `reconcileApprovals` hook (`durable-object.ts:160-195`, under the run lock) — `safe-as-is`.
- Tests (`approval-bridge.test.ts`): a row in the `:1428` table for same count, later `suspendedAt`; both cases of `:1506` still pass; a stale-read filing after an `ended` close is superseded; `created: false` untouched; the CAS back-off row `:1554` passes.
- Docs: `durable-object.ts:181-185` comment and `docs/do-runner-design.md` sentence on later suspensions describe the new behaviour.
- Changeset `flowsafe-approval-current-suspension.md`, patch: "Approval reconciliation treats a stored approval with a later suspension time as current even when the resume count is equal, and withdraws an approval it filed from a status read that the run has already moved past."
- PR: `fix(flowsafe): bind approval filing to the current suspension`.

### W3-B1: Agent decision codes and safe public reasons (Breakwater; about 2.5 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Package `@proofoftech/breakwater`. Risk lane: yes (authorization denials). Parallel-safe: group 1 (shares `audit/index.ts` with W3-B6).
- Implements D-B1, D-B2. Files: new `src/agent-decision.ts` (`AGENT_DECISIONS`, `AgentDecisionCode`, `isAgentDecisionCode`, `agentDecisionRetryable`, `AGENT_DECISION_MESSAGES`); `rbac/authorize.ts` (every `options.audit?.record` gains `decisionCode`; every `options.deny(reason)` becomes `options.deny(publicReason(code))`); the policy engine's deny and classifier fail-closed paths (`policy-engine/index.ts`, locate `abort(` and `failClosed`); `audit/index.ts` `AuditEvent.decisionCode` widened; exports in `src/index.ts`; docs `docs/policy-engine-design.md`, `docs/breakwater-architecture.md` § Audit and metrics, `packages/breakwater/README.md`.
- Before → after (authorization): today the role denial aborts with `` `role '${actor.role}' is not in allowed roles [${options.allowedRoles.join(', ')}]` `` and the same text is audited. After: audit keeps that text in `reason` plus `decisionCode: 'RBAC_ROLE_DENIED'`; the abort reason is `RBAC_ROLE_DENIED: the caller's role is not allowed for this agent`. Same split for missing actor, lookup failure, undeclared kind, denied kind, content denial, classifier fail-closed. No public message contains an actor id, role list, kind list, matched content or URL.
- Tests: one row per code in the RBAC and policy-engine test files (abort reason exact, audit detail present); `isAgentDecisionCode` rejects connector codes and vice versa; the redaction row in `audit.test.ts` gains the agent events.
- Policy-engine half (D-REV-2, binding; supersedes the content-denial and classifier wording above where they differ): `policyDenialReason(policyName, phase)` (`policy-engine/index.ts:974-982`) returns `` `POLICY_CONTENT_DENIED: policy '${policyName}' denied the ${phase}` `` and stays the only builder of a content-denial reason; the evaluator-throw path (`policy evaluation failed`) aborts `POLICY_EVALUATION_FAILED: a content policy could not be evaluated`; the object-only final-result abort uses `POLICY_OUTPUT_UNCOVERED: no structured value reached the content policy`. Update `packages/breakwater/README.md:228` (keep "use `policyDenialReason` to match"; show the new text) and the migration note the CHANGELOG points to. Tests: one per path, including `policy evaluation failed` and the final-result path, asserting the abort reason equals the builder's output. Wave 2b CP-S1 rebases onto this checkpoint (it ships later in the train) and builds structured-output denials with the same function. In-repository consumers already match through the builder (`packages/flowsafe/src/agent-runner/durable-agent-runner.test.ts:1153`, `:1265-1266`, `:4185`; `packages/showcase/src/control-room/engine.test.ts:117`), so they need no edit; `docs/policy-engine-design.md` quotes the old text and is updated.
- Changeset `breakwater-agent-decision-codes.md`, `"@proofoftech/breakwater": minor`: "Breaking: guarded-agent RBAC and policy denials abort with `<CODE>: <fixed message>`. RBAC and principal-kind denials no longer list the allowed roles or kinds in the abort reason (the audit record keeps them). Policy denials read `POLICY_CONTENT_DENIED: policy '<name>' denied the <phase>`; hosts that match with `policyDenialReason(policyName, phase)` need no change, hosts that match the literal old text must switch to it. Audit events carry `decisionCode` from the new `AGENT_DECISIONS` catalogue."
- PR: `feat(breakwater): stable decision codes and safe public reasons for guarded agents`.

### W3-B2: Actor normalisation and optional authorization evaluator (Breakwater; about 2 h; after W3-B1)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: yes (authorization). Parallel-safe: no (after W3-B1; `rbac/`).
- Implements D-B3, D-B4. `rbac/authorize.ts`: the id check `typeof id !== 'string' || id.trim() === ''` becomes also `id !== id.trim() || /[\u0000-\u001f\u007f-\u009f]/.test(id)` → `RBAC_ACTOR_MISSING`. `ActorAuthorizationOptions` gains `authorize?: (input: { actor, resource, requestContext }) => boolean` (synchronous, D-REV-3; the earlier "`await`/call it" and the conditional sync sentence are superseded); after the role gate, call it inside `try`: `true` → allow; `false` → `AUTHZ_PERMISSION_DENIED`; a throw, a returned Promise or any other non-boolean → `AUTHZ_EVALUATOR_FAILED`. It runs once per call: `GuardedAgent.#preauthorize` records the decision on the call's request context under a Breakwater-reserved key, and the RBAC processor of the same call reuses it; a bare `RBACMiddleware` calls it once in `processInput`. Export `isNormalizedActorId(id: string): boolean` (D-REV-4). `RBACMiddleware` options (`rbac/index.ts:136`) and `createGuardedAgent`'s RBAC options pass it through; option validation uses `assertKnownFields`.
- Tests: whitespace and control-character ids denied and `isNormalizedActorId` agrees on the same table; evaluator true, false, throw, Promise, non-boolean; evaluator called exactly once per `generate` and per `stream`; not called when the role gate denies; a durable resume leg with an un-normalised persisted actor → `RBAC_ACTOR_MISSING`.
- Changeset `breakwater-actor-normalisation.md`, minor: "Breaking: an actor id with surrounding whitespace or control characters is refused (`RBAC_ACTOR_MISSING`), including on the next leg of a durable run whose stored context carries such an actor. Before upgrading, run the exported `isNormalizedActorId(id)` over the ids your actor lookup can return; normalise them, and re-run or terminate in-flight runs that carry one. New optional synchronous `authorize` evaluator on `RBACMiddleware` and guarded agents, called once per call and failing closed on a throw or a non-boolean."
- PR: `feat(breakwater): refuse unnormalised actor ids and add an authorization evaluator`.

### W3-B3: Connector inventory and global-fetch lint (Breakwater; about 2 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: no. Parallel-safe: group 1.
- Implements D-B5, D-B6. Files: new `connector-sdk/inventory.ts` (`connectorInventory(connectors): readonly ConnectorInventoryRow[]`, rows built from the manifest fields validated in `connector-sdk/index.ts` and `connectorEgressPosture` `:538`); export from `connector-sdk/index.ts`; `biome.json` override with `noRestrictedGlobals` for `fetch` on connector modules in this repository except `egress-fetch.ts` (list the globs in the PR); `packages/breakwater/CONNECTORS.md` new sections "Flag global fetch in connector modules" (the Biome override for consumers, described as a review aid: it does not catch `globalThis.fetch` or `self.fetch`, D-REV-14) and "Pass the guarded fetch to vendor SDKs" (adapter snippets for an SDK option that takes `fetch`, and for one that takes a transport); `docs/connector-interface.md` link.
- Tests: `inventory.test.ts` rows for read, write, destructive and background fixtures (reuse `egress-conformance.fixtures.ts`); frozen rows.
- Changeset `breakwater-connector-inventory.md`, minor: "`connectorInventory()` lists each connector's side-effect class, egress, approval, idempotency, dry-run, rate-limit and isolation posture."
- PR: `feat(breakwater): connector inventory and global-fetch lint guidance`.

### W3-B4: Posture validation and drift report (Breakwater; about 2 h; after W3-B3)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: no. Parallel-safe: no (after W3-B3).
- Implements D-B7. `connector-sdk/inventory.ts` gains `validateConnectorPosture(rows): { failures, warnings }` (failures: the D-B7 invariants; warnings: the advisory list) and `connectorPolicyDrift(rows, { allowedHosts })` (rows whose declared egress hosts fall outside an organisation allowlist). A small script in `packages/breakwater/scripts/` (`connector-posture.mjs`) runs both over a module's exported connectors and exits non-zero on failures; the showcase or starter wires it into its own `test` if it declares connectors.
- Tests: one per invariant and per advisory; drift row for an undeclared host.
- Changeset `breakwater-connector-posture.md`, minor: "`validateConnectorPosture()` fails on declared security invariants and warns on advisory gaps; `connectorPolicyDrift()` reports egress outside an organisation allowlist."
- PR: `feat(breakwater): connector posture validation and policy drift report`.

### W3-B5: Versioned policy bundles and coverage report (Breakwater; about 2.5 h; after W3-B4 and W3-B2)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: no. Parallel-safe: no.
- Implements D-B8 and roadmap §17's coverage questions. New `src/policy-bundle.ts`: `compilePolicyBundle(input): Promise<PolicyBundle>` (eager validation through the existing connector and policy validators, deterministic precedence, `Object.freeze` deep, `hash` = hex SHA-256 via `crypto.subtle.digest` over the canonical JSON of the declarative parts only, per D-REV-13: ids, versions, role and permission lists, connector manifests and egress declarations, RegExps as `{ source, flags }`, numeric limits; each function (evaluator, classifier, `resolveActor`) and store instance must be declared with `{ id, version }` and only those strings are hashed, and an undeclared one fails compilation; TSDoc and `docs/policy-engine-design.md` state that the hash does not attest code); `createGuardedAgent` and connector construction accept `policyBundle?`; `AuditEvent` gains optional `policyBundle: { id, version, hash }`. `policyCoverage({ agents, connectors })` answers the roadmap §17 list from inventory rows and guarded-agent options.
- Tests: hash stability and sensitivity; audit events carry the bundle; unbundled construction unchanged; coverage rows for an agent without RBAC and a write connector without idempotency.
- Changeset `breakwater-policy-bundles.md`, minor.
- PR: `feat(breakwater): versioned policy bundles and coverage report`.

### W3-B6: Audit durability telemetry (Breakwater; about 2 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: no. Parallel-safe: group 1 (shares `audit/index.ts` with W3-B1).
- Implements D-B9. `AuditLogger` (`audit/index.ts:243-330`): private counters updated in `record` (recorded, evicted by the `splice`), around the sink promise (pending, succeeded, failed, oldest pending start time); `stats()`; optional `metrics?: MetricsRecorder` option (added to `AUDIT_LOGGER_OPTION_KEYS`) called with counter increments, never throwing into `record`. New `auditDurabilityHealth(logger, options)`. Docs: `docs/observability-and-quality.md` (metric names, alert suggestions, host queue backpressure and retry guidance, the availability-first versus compliance-stop choice as a host decision).
- Tests: counters for sink success, rejection, synchronous throw, eviction; metrics recorder throwing does not break `record`; health states; a redaction row per audit event type.
- Changeset `breakwater-audit-telemetry.md`, minor.
- PR: `feat(breakwater): observable audit durability`.

### W3-B7: Rate limiting: retry-after and store-failure posture (Breakwater; about 2 h; after W3-B4)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: yes (the `'allow'` mode admits calls without a budget, D-REV-7; the earlier "no" is superseded). Parallel-safe: no.
- Implements D-B10 as revised by D-REV-5, D-REV-6, D-REV-7 (GCRA dropped; the earlier `rateLimitAlgorithm` option and GCRA table are superseded). `connector-decision.ts:230-235` `RATE_LIMIT_EXCEEDED` details gain `retryAfterMs` (positive safe integer, optional), computed for the fixed window as the time to the window's end. `connector-sdk/contracts.ts` `ConnectorPolicies` gains `rateLimitStoreFailure?: 'deny' | 'allow'`. `'deny'` (default) is exactly today's path in `consumeRateLimit` (`connector-sdk/index.ts:1236-1251`): `ConnectorStoreError`, `STORE_UNAVAILABLE`, retryable, audit decision `error`; no change to class, code, retryability or audit. `'allow'` is refused at construction unless `sideEffect === 'read'`; on a store throw it admits the call and records one audit event per admitted call with `decision: 'allowed'`, new code `RATE_LIMIT_STORE_BYPASSED` (added to `CONNECTOR_DECISIONS` with `policyKind: 'rate-limit'`, non-retryable; `connector-decision.test.ts`'s catalogue table gains its row) and the store error's class name in `detail`. The option's TSDoc and `CONNECTORS.md` state the spend consequence (a read connector that costs money is unbounded while the store is down).
- Tests: fixed-window denial carries `retryAfterMs`; default store throw → `ConnectorStoreError` `STORE_UNAVAILABLE` retryable with audit decision `error`, as today; `'allow'` on a read connector admits and audits `RATE_LIMIT_STORE_BYPASSED` once per call; `'allow'` on a write connector fails construction.
- Changeset `breakwater-rate-limit-posture.md`, minor: "`RATE_LIMIT_EXCEEDED` carries `retryAfterMs`. New `rateLimitStoreFailure` policy: `'deny'` (default, unchanged `STORE_UNAVAILABLE` error) or `'allow'` for read connectors only, which admits calls while the store is unavailable and audits each one as `RATE_LIMIT_STORE_BYPASSED`."
- PR: `feat(breakwater): rate-limit retry-after and store-failure posture`.

### W3-B8: Guarded-agent provider and endpoint allowlist (Breakwater; about 1.5 h; after wave 2b CP-S2)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: yes (egress). Parallel-safe: no (after 2b CP-S2; `agent/index.ts`).
- Implements D-G1. `createGuardedAgent` (`agent/index.ts:1539`) options gain `allowedProviders?` and `allowedModelHosts?`; at construction, resolve the provider and host of every model slot the guarded agent can call (D-REV-12; the earlier "the fixed model" scope is superseded): the agent's model and each fallback entry, and the models of configured `agents`, `scorers`, `memory` (embedder and any summarising model) and `workflows` agents (`GUARDED_AGENT_CONFIG_KEYS`, `agent/index.ts:424-458`). A string model id resolves to its provider's documented host; when `allowedModelHosts` is set, an SDK model object without an explicit base URL, a dynamic model function, or a slot the check cannot read fails construction with a `TypeError` naming the slot. `allowedProviders` checks the same slots. Confirm in the installed `@mastra/core` dist how fallback lists and sub-agent models are declared before writing (moderate confidence on the fallback field's shape).
- Tests: listed provider passes; unlisted provider, unlisted host, dynamic model, SDK model without a base URL, an unlisted fallback, and an unlisted scorer or sub-agent model each fail with an allowlist set; without an allowlist nothing is checked.
- Docs: `docs/proposals/model-gateway-policy.md` status line; `packages/breakwater/README.md`.
- Changeset `breakwater-model-allowlist.md`, minor.
- PR: `feat(breakwater): provider and model-host allowlist on guarded agents`.

### W3-O1: Mastra compatibility canary investigation (about 1.5 h)

- Public repository: never name a requesting host or its systems; say "a host" or "a consumer".
- Risk lane: no. Parallel-safe: group 1.
- Read the failed steps of the newest red `mastra-compat` job (`gh run list -R ProofOfTechOrg/anchorage --workflow ci.yml --limit 3`, then `gh run view <id> --log-failed`; at most 10 API calls). For each red probe: a defect in this repository → fix it on a branch with a test; an upstream change → add one line to `docs/maintainer-guide.md` § Mastra compatibility naming the probe and the core version that reds it, and open an upstream issue only for a Mastra regression. Do not move the declared peer range (deferred by ruling).
- Changeset only if package code changes (patch).
- PR: `fix(ci): …` or `docs(maintainer): record the expected canary red for …`.

### W3-O2: Fast-forward the primary checkout (orchestrating session; minutes)

In the primary checkout (the main worktree of this clone), run `git -C <primary checkout> status --porcelain` (must print nothing) and `git -C … rev-parse --abbrev-ref HEAD` (must print `dev`); then `git -C … fetch -q origin` and `git -C … merge --ff-only origin/dev`. Stop and report if either check fails. No worktree is touched.

### W3-REC: Record reconciliation (orchestrating session; docs, untracked files)

After each fix merges, mark its `DEFERRED.md` "Found issues" entry with a status line (`Status: fixed on dev in <sha>`), as entries 15-19 already are. Now, without waiting: mark #2 fixed (status-bearing refusals released), #12 and #14 moved or removed with `758e776`, and the Fleet Control half of #7 moved; update `.agent-state/fs-core175-defects/progress.md` (status-bearing refusals done), `.agent-state/fs-outside-diff-2/progress.md` (F1-F15 landed in wave 1), and `.agent-state/fs-residue/progress.md` (each completion-report item's verdict from the verification table above). These files are gitignored; nothing is committed.

## Release section

| Release | Package and bump | Checkpoints | Why grouped this way |
| --- | --- | --- | --- |
| W3-R1 | `@proofoftech/flowsafe` patch changesets, released in the next Flowsafe version after 0.32.0 | W3-F1, W3-F2, W3-F4, W3-S1, W3-A3 (and W3-F5 when 2a CP-S6 has merged) | All are patch-level fixes with no new API. None justifies its own repin and runner rollout, so they ride whichever Flowsafe version is next: alone as 0.32.1 if they merge before any wave 2 minor changeset, otherwise inside wave 2a's 0.33.0 or 0.34.0 (changesets fold patch entries into the pending minor). Their merge never holds a wave 2 release, and a wave 2 release never waits for them. W3-F4, W3-S1 and W3-A3 are security fixes: if none of wave 2 is mergeable within a week of them, cut 0.32.1 for them alone. |
| W3-R2 | `@proofoftech/breakwater` minor (0.19.0 or 0.20.0) | W3-B1, W3-B2, W3-B3, W3-B4, W3-B6, then W3-B5, W3-B7, W3-B8 | Breakwater is released independently of Flowsafe (Flowsafe's peer range `>=0.17.0 <1.0.0` accepts it). B1 and B2 change visible denial text and actor validation, so they ship together with one migration note. If wave 2b's Breakwater 0.19.0 (structured output) is ready at the same time they share the minor; otherwise whichever merges first takes it. B5, B7 and B8 may follow in a later minor without holding B1-B4 and B6. |
| none | — | W3-O1 (unless it changes package code), W3-O2, W3-REC | CI, docs or local records only. |

Merge order on `dev`: no wave 3 Flowsafe changeset merges before #147 (0.32.0)
has merged. W3-F5 after 2a CP-S6; W3-B8 after 2b CP-S2. Breakwater checkpoints
are free of the Flowsafe ordering.

Superseded by D-REV-1: the table and merge-order paragraph above are the
original grouping, kept as history. The binding release plan is the train
below.

### Release train (binding, D-REV-1)

One `Version Packages` pull request at a time. A release's pull requests
merge into `dev` only after the previous release is promoted to `main`;
writers work in parallel on CI-green branches and rebase when their release
opens. Versions are the next patch or minor at versioning time; a release
carrying a breaking change is a minor.

| Train position | Release | Wave 3 content | Bump |
| --- | --- | --- | --- |
| 1 | Flowsafe 0.32.0 (wave 1) | none | as versioned |
| 2 | **W3-T1** | Flowsafe W3-F1, W3-F2, W3-F4, W3-S1, W3-A3; Breakwater W3-B1, W3-B2, W3-B3, W3-B4, W3-B6 | Flowsafe minor (W3-S1 ends legacy runs past their deadline on upgrade, D-REV-9); Breakwater minor (W3-B1 and W3-B2 are breaking, D-REV-2, D-REV-4) |
| 3 | Wave 2a R1 | none | per wave 2a |
| 4 | Wave 2a R2 | W3-F5 (after 2a CP-S6) | per wave 2a; W3-F5 itself is a patch changeset |
| 5 | Wave 2b R1 | none | per wave 2b |
| 6 | Wave 2b R2 | none | per wave 2b |
| 7 | Wave 2b R3 (Breakwater and Flowsafe structured output) | W3-B5, W3-B7, W3-B8 | Breakwater minor |
| — | no release | W3-O1 (unless it changes package code; then it joins the release open at the time), W3-O2, W3-REC | — |

Why W3-T1 goes first: its Flowsafe items are security and correctness fixes
(W3-F4, W3-S1, W3-A3) that would otherwise wait behind four wave 2 minors,
and its Breakwater items carry the breaking denial and actor changes, which
must reach consumers before wave 2b's structured output is built on them.
B1 and B2 ship in one release, so consumers take one Breakwater migration.

Peer-range consequence: wave 2b D-S7 raises Flowsafe's peer floor on
Breakwater to the Breakwater minor that ships wave 2b R3. That minor comes
after W3-T1's Breakwater minor in the train, so a consumer who takes
Flowsafe's guarded structured output is on a Breakwater that already carries
W3-B1's and W3-B2's breaking changes (denial format, actor-id refusal) and
must apply their migration notes first. The wave 2b R3 release notes say so.
W3-T1's own Flowsafe minor keeps today's peer range (`>=0.17.0 <1.0.0`); no
Flowsafe code in W3-T1 depends on the new Breakwater minor.

Release steps per release (`docs/maintainer-guide.md` § Release flow; the
`Version`, `Release` and `API documentation` workflows stay enabled from wave
1):

1. Merge the release's checkpoint pull requests (with their changesets) into
   `dev` after CI and, where marked, the risk review.
2. The version workflow opens or updates the `Version Packages` pull request
   against `dev`. Hold it while a checkpoint the release groups is still
   open; check that its changelog has one entry per merged changeset.
3. Review the generated versions and changelogs; merge it into `dev`.
4. CI runs the full gate on the versioned `dev` commit; it must be green.
5. Open the promotion pull request `dev` → `main`.
6. Confirm the promotion contains no pending `.changeset/*.md` file, and no
   source change of a package the release does not version.
7. Confirm publish credentials. As in wave 1, `release.yml` publishes through
   the `npm` environment's `NPM_TOKEN` secret; check that the token has not
   expired (npm expires such tokens after at most 90 days). Trusted
   publishing and the `main`-only branch policy remain an owner question
   below and do not block the publish.
8. Merge to `main`.
9. `release.yml` publishes with provenance in `PUBLISH_PREREQUISITES` order
   (`scripts/publish-ordered.mjs`), tags and creates the GitHub release.
10. Confirm the npm tarball, the packed-consumer export smoke, release notes,
    Pages API docs and the production showcase; run `npm view
    @proofoftech/<package>@<version> _npmUser.trustedPublisher --json`
    (empty output means the token published).

## Owner questions

Only items reserved to Guru Charan Gupta. None blocks a wave 3 checkpoint.

1. **npm trusted publishing and the `npm` environment's branch policy.** The
   release workflow is ready for OIDC trusted publishing, but each published
   package needs a trusted publisher on npmjs.com (naming
   `ProofOfTechOrg/anchorage`, `release.yml` and the `npm` environment), and
   the `npm` GitHub environment should allow only `main`. Both are settings
   only the package and repository owner controls.
   - Recommended: configure both before the next release (create the npm
     trusted publishers no earlier than two days before the promotion merge,
     because npm expires an unused configuration after two days), then remove
     the `NPM_TOKEN` fallback and revoke the token. Consequence: no expiring
     two-factor-bypass token in the publish path.
   - Keep the token: publishing keeps working until the token expires (at most
     90 days from creation) and every release keeps a long-lived credential
     that can publish all three packages.
2. **Local-only commit `7096183` and its worktree**
   (`anchorage-completion-closure-20261018`, branch
   `docs/flowsafe-completion-closure-20261018`): the commit is in no `origin`
   ref, and the worktree also has modified Flowsafe source and tests.
   - Recommended: push the branch as-is to `origin` under its name (no pull
     request) so nothing is lost, then decide later whether to port it.
     Consequence: the work survives a cleanup; nothing merges.
   - Port now: a session reviews the diff against `origin/dev` and opens a
     pull request for what still applies.
   - Discard: delete the worktree and branch; the work is lost.
3. **Six dirty detached worktrees** (`anchorage-journal-clean-fix`,
   `anchorage-producer-epochs-baseline-20261019`,
   `anchorage-receipt-cap-scope`, `anchorage-receipt-scope-tests`,
   `anchorage-remote-step-admin-probe`, `anchorage-workflow-getter-fix`):
   uncommitted changes on detached heads.
   - Recommended: snapshot each worktree's diff into a branch
     `archive/<worktree-name>` pushed to `origin`, then remove the worktrees.
     Consequence: changes preserved, disk and worktree list cleaned.
   - Leave them: no loss, but they keep showing up in every inventory.
   - Discard: remove them with their changes.
4. **`@mastra/core` 1.75 or 1.76 upgrade with the nested direct-resume
   refusal** (`DEFERRED.md` "Pending plan"). Deferred by ruling ("push and
   release… wait to upgrade to 1.75.").
   - Recommended: keep it deferred until waves 2 and 3 are released, then
     re-plan against 1.76 (newer; the pending plan's anchors are at an old
     `dev` and need re-reading either way). Consequence: the canary stays red
     on newest-core probes until then (W3-O1 records which).
   - Start now on 1.75 as the pending plan describes: conflicts with wave 2's
     runtime changes.
5. **Reference CLI sandbox** (roadmap §21): needs an isolation target
   (container or VM provider) with brokered credentials and quotas.
   - Recommended: no purchase now; keep the documented production isolation
     guidance as the supported path. Consequence: CLI connectors stay "host
     provides isolation".
   - Choose a provider: a later plan builds a reference deployment on it.

## Appendix: current-state anchors

Verbatim at `a5b2f89`.

### A1. `AgentRunSelectorMismatchError` — `packages/flowsafe/src/agent-runner/durable-agent-runner.ts:143-148`

```ts
export class AgentRunSelectorMismatchError extends RunStateUnreadableError {
  constructor(workflowId: string, runId: string) {
    super(workflowId, runId);
    this.name = 'AgentRunSelectorMismatchError';
  }
}
```

`durable-agent-runner.ts:2598-2603` (why the inheritance stays):

```ts
    } catch (cause) {
      if (cause instanceof RunStateUnreadableError) throw cause;
      throw new RunStateUnreadableError(workflowId, runId, { cause });
    }
```

### A2. `publicAgentState` — `packages/flowsafe/src/agent-host/thread-host.ts:1381-1391`

```ts
  const publicAgentState = async (
    scope: AgentThreadInstanceScope,
    ref: { agentId: string; resourceId: string; runId: string },
  ): Promise<NormalAgentRunState | null> => {
    try {
      return await selectedAgentState(scope, ref, { includeLegacy: true });
    } catch (error) {
      if (error instanceof AgentRunSelectorMismatchError)
        throw new AgentHostRequestError(404, 'run not found');
      throw error;
    }
  };
```

### A3. Admin JSON helper and duty error — `packages/flowsafe/src/host-kit/flowsafe-worker.ts:915-920`, `:2670-2676`, `:2702-2708`

```ts
function json(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}
```

```ts
function lastError(
  health: MaintenanceHealth | undefined,
  duty: MaintenanceDuty,
): string | undefined {
  const value = health?.[DUTY_HEALTH_FIELDS[duty].error];
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}
```

```ts
function setLastError(
  health: MaintenanceHealth,
  duty: MaintenanceDuty,
  value: string,
): void {
  health[DUTY_HEALTH_FIELDS[duty].error] = value.slice(0, 1_024);
}
```

### A4. `assertNoClientMemoryIds` — `packages/flowsafe/src/host-kit/memory-boundary.ts:66-88`

```ts
export function assertNoClientMemoryIds(body: unknown): void {
  const worklist: unknown[] = [body];
  const seen = new Set<object>();
  while (worklist.length > 0) {
    const value = worklist.pop();
    if (typeof value !== 'object' || value === null) continue;
    if (seen.has(value)) continue;
    seen.add(value);
    if (Array.isArray(value)) {
      worklist.push(...value);
      continue;
    }
    for (const field of TCB_ONLY_MEMORY_FIELDS) {
      if (field in value) {
        throw new RunRouteError(
          400,
          `${field} is server-assigned (agent-memory ids are minted by the host)`,
        );
      }
    }
    worklist.push(...Object.values(value));
  }
}
```

### A5. Strict copies — `do-runner/durable-object.ts:282-294`, `host-kit/do-response.ts:181-195`

```ts
function recoveryObject(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new Error('stored run owner recovery is malformed');
  const copy: Record<string, unknown> = Object.create(null);
  for (const [key, descriptor] of Object.entries(
    Object.getOwnPropertyDescriptors(value),
  )) {
    if (!('value' in descriptor))
      throw new Error('stored run owner recovery is malformed');
    copy[key] = descriptor.value;
  }
  return copy;
}
```

```ts
export function persistedStartRecord(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new RunRouteError(503, 'persisted start is not readable');
  }
  const result: Record<string, unknown> = Object.create(null);
  for (const [key, descriptor] of Object.entries(
    Object.getOwnPropertyDescriptors(value),
  )) {
    if (!('value' in descriptor)) {
      throw new RunRouteError(503, 'persisted start is not readable');
    }
    result[key] = descriptor.value;
  }
  return result;
}
```

### A6. Schedule target policy — `packages/flowsafe/src/schedules/target-policy.ts:97-128`

```ts
  return {
    authorize(target, creatorRole) {
      const entry =
        target.type === 'workflow'
          ? workflows.get(target.workflowId)
          : agents.get(target.agentId);
      if (!entry) {
        return { allowed: false, status: 404, reason: 'unknown-target' };
      }
      if (!roleAllowed(entry, creatorRole)) {
        return {
          allowed: false,
          status: 403,
          reason: 'target-role-forbidden',
        };
      }
      if (
        target.type === 'agent' &&
        !entry.allowedAutomation?.some(
          (rule) =>
            rule.kind === 'system' && rule.entryPaths.includes('schedule.fire'),
        )
      ) {
        return {
          allowed: false,
          status: 403,
          reason: 'automation-forbidden',
        };
      }
      return { allowed: true };
    },
  };
```

### A7. Deadline sweep filter — `packages/flowsafe/src/do-runner/d1-storage.ts:246-268` (abridged paths)

```sql
FROM ${prefix}mastra_workflow_snapshot
WHERE CASE WHEN json_valid(snapshot) THEN
  ( json_extract(snapshot, '$.requestContext."flowsafe.runLifecycle".deadlineAt') <= ?
    AND NOT EXISTS (SELECT 1 FROM json_each(snapshot,
        '$.requestContext."flowsafe.runLifecycle".economicOperations') AS operation
      WHERE json_extract(operation.value, '$.settlementState') = 'disputed')
    AND ( json_extract(snapshot, '$.status') IN (${livePlaceholders})
      OR ( json_extract(snapshot, '$.status') = 'timed_out'
           AND json_extract(snapshot, '…runLifecycle".terminal.cleanupCompletedAt') IS NULL)
      OR ( json_extract(snapshot, '…runLifecycle".transitionIntent.status') = 'timed_out'
           AND json_extract(snapshot, '…runLifecycle".terminal') IS NULL) )
  ) ELSE 0 END
```

### A8. Approval later-suspension guard — `packages/flowsafe/src/host-kit/approval-bridge.ts:543-577` (excerpt)

```ts
    const boundToCurrent = stepRecords.some(
      (record) => record.suspendedAt === suspendedAt && record.resumeCount === resumeCount,
    );
    if (boundToCurrent) continue;
    const summaryResumeCount = resumeCount ?? 0;
    if (stepRecords.some((record) => (record.resumeCount ?? 0) > summaryResumeCount))
      continue;
```

### A9. Actor authorization role denial — `packages/breakwater/src/rbac/authorize.ts` (`authorizeActor`, end)

```ts
  if (kind === 'human' && !options.allowedRoles.includes(actor.role)) {
    const reason = `role '${actor.role}' is not in allowed roles [${options.allowedRoles.join(', ')}]`;
    options.audit?.record({
      actor,
      action: 'agent.input.authorize',
      resource: options.resource,
      decision: 'denied',
```

### A10. `AuditLogger.record` — `packages/breakwater/src/audit/index.ts` (in the class at `:243`)

```ts
  record(event: Omit<AuditEvent, 'timestamp'>): AuditEvent {
    const stamped: AuditEvent = {
      timestamp: new Date().toISOString(),
      ...event,
    };
    this.#buffer.push(stamped);
    if (this.#buffer.length > this.#maxBuffered) {
      this.#buffer.splice(0, this.#buffer.length - this.#maxBuffered);
    }
    if (this.#sink) {
      try {
        Promise.resolve(this.#sink(stamped)).catch((error: unknown) => {
          this.#reportSinkError(error, stamped);
        });
      } catch (error) {
        this.#reportSinkError(error, stamped);
      }
    }
    return stamped;
  }
```

## Remaining

Not audited in this plan: the gitignored `NITS.md` (review nits kept beside
`DEFERRED.md`), and `fs-residue`'s "Not done by ruling" items (production
showcase confirmation R-7, security advisories R-9). The Breakwater
checkpoints W3-B3 to W3-B8 name files and shapes but carry fewer verbatim
anchors than the Flowsafe ones; their writers re-read the named modules before
editing and escalate where a named seam does not exist.
