# Upstream wave 2b: cooperative pause, typed questions, child runs, guarded structured output

Four asks from a consumer that runs Flowsafe and Breakwater in production,
restated generically. The consumer's identifiers (deployments, runs,
requirement documents, accounts, incident dates) are in the requester's
private brief and must never appear in this repository.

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
| Published versions | `@proofoftech/flowsafe@0.31.0` (published); 0.32.0 is in release from wave 1 (Version Packages PR open, classifier PR #148 still open and touching only the drain classifier, inventory and start-reservation maintenance); `@proofoftech/breakwater@0.18.0` (published) |
| Mastra | `@mastra/core` 1.73.0 exact peer of both packages; `@mastra/cloudflare-d1` 1.4.0 |
| Already on `dev` for these asks | Nothing. No `pause` route, question record, child lineage or guarded structured-output path exists (searched `packages/flowsafe/src`, `packages/breakwater/src`, the CHANGELOGs and `docs/proposals/`). One premise of the pause brief is already true: `RunStatus` already contains `paused` (D-P1). |
| Pending changesets on `dev` | Four wave 1 Flowsafe changesets (`flowsafe-abandoned-start-reservations.md`, `flowsafe-first-leg-terminate.md`, `flowsafe-remote-step-expiry.md`, `flowsafe-run-close-remote-steps.md`) belong to 0.32.0. |
| Sibling plans | `docs/plans/2026-11-29-upstream-wave-2a.md` (run requester and `onBehalfOf` approvals, schedule admission and semantics) ships before this plan (D-REV-6). It also edits `runtime.ts` (start and resume provenance, `#requestContextFor`), `run-provenance.ts`, `durable-object.ts`, `host-kit/do-run-topology.ts`, `host-kit/run-router.ts`, `host-kit/do-response.ts` and `host-kit/approval-bridge.ts`; this plan's writers rebase onto its merged state. `docs/plans/2026-11-29-backlog-wave-3.md` ships its B5/B7/B8 Breakwater items with this plan's R3. Version numbers are "next minor at versioning time". |
| Code base for writers | `origin/dev` at the time their release opens (it was `a5b2f891` when this revision was written); every line number in this plan is from `58e3e500` and must be re-confirmed. |
| Line numbers | As of the base SHA. Writers re-confirm every anchor in their worktree before editing. |

Environment quirks (unchanged from wave 1):

- One writer per checkpoint, each in its own worktree from `origin/dev`; writers run no checks; CI verifies each push.
- Root `pnpm test` runs one Vitest workspace that includes the workerd projects, so workerd tests run in CI's `Test` step.
- Every new source file carries `// SPDX-License-Identifier: Apache-2.0`; `spdx.test.ts` enforces it.
- The briefs quote published `dist/*.js` lines; the source anchors here supersede them.
- `@proofoftech/fleet-control` (named in every brief's compatibility section) is not in this repository. Its matching release is the consumer's step after each release here.
- The question brief names a signal-wait authoring helper that is the consumer's own code, not a Flowsafe symbol. Flowsafe workflow runs have no named-signal delivery: a workflow run is resumed by an approval decision, a public resume, a suspension-deadline alarm or a remote-step result (`durable-object.ts` resume callers, Appendix A5). The plan builds questions on that resume path, not on a signal.

## Releases

| Release | Packages | Checkpoints | Why grouped this way |
| --- | --- | --- | --- |
| W2b-R1 | `@proofoftech/flowsafe` next minor (0.33.0 when nothing else versions first) | CP-K1, CP-P1, CP-P2, CP-A1, CP-N1, CP-Q1, CP-Q2 | Pause and the question/approval work are independent features, but they share the approval bridge, `durable-object.ts` and the public summary projection, and each needs one consumer repin and runner rollout. Questions depend on the suspension-kind classification (CP-K1), on the answer-schema validator (CP-A1) and on the notification outbox (CP-N1), so all of the question brief ships at once, as its own brief asks (three sections, one release). Pause ships here because it is small, has no dependency on the others and closes a separate requirement. |
| W2b-R2 | `@proofoftech/flowsafe` next minor | CP-C1, CP-C2, CP-C3, CP-C4 | Child runs are the largest change (new ledger table, cross-object start, await, cascading terminate). They depend on CP-K1 (a children await is a Flowsafe-owned suspension kind that approval bridges must skip) and on the pause work (a cascade terminates paused descendants, and lineage is added to the same summary projection CP-P1 extends). Holding R1 for them would delay pause and questions by the length of four sequential checkpoints. |
| W2b-R3 | `@proofoftech/breakwater` next minor (0.19.0) and `@proofoftech/flowsafe` next minor, as a pair | CP-S1, CP-S2, CP-S3 | The brief asks for one change set and one release pair. It touches no file the other releases touch, so it is written in parallel with R1 and R2 (superseded by D-REV-6: it merges and promotes only after R2 is on `main`, with wave 3's B5/B7/B8; the rest of this sentence is withdrawn); if it is ready at the same time as R2 it rides the same Flowsafe version. Flowsafe's peer floor on Breakwater rises to the R3 Breakwater minor (D-S7). |

Merge order across waves: superseded by D-REV-6 (one release train for all three Anchorage plans; no shared version with another plan's release). A writer whose branch conflicts with a merged checkpoint restacks by rebasing its own branch and pushing with `git push --force-with-lease`.

## Evidence and edit anchors

Short anchors are inline; long verbatim snippets are in
[Appendix: current-state anchors](#appendix-current-state-anchors).

### Ask 1: cooperative pause

Generic restatement: a host can terminate or let a deadline end a run, but
cannot ask a run to hold at its next safe point and continue later. Using a
step suspension as a pause would disturb approval grant binding.

What the source shows (re-confirm):

- `RunStatus` (`do-runner/run-terminal-state.ts:7-12`) is `WorkflowRunStatus | 'waiting_callback' | 'waiting_signal' | 'retry_wait' | RunTerminalStatus`, and Mastra 1.73.0's `WorkflowRunStatus` already includes `'paused'` (`@mastra/core/dist/workflows/types.d.ts:223`). `RUN_STATUSES` (`run-terminal-state.ts:31-48`) lists `paused`; `NONTERMINAL_RUN_STATUSES` includes it; `TERMINABLE_RUN_STATUSES` (`runtime.ts:1031-1040`) and `DEADLINE_LIVE_STATUSES` (`d1-storage.ts:145-154`) include it. So terminate and the run-deadline sweep already accept a `paused` row, and the drain inventory's `runs` predicate (`inventory.ts:1162-1184`, terminal-status exclusion) already counts it as work. Mastra itself writes `paused` only for `perStep` execution, which Flowsafe never requests.
- Mastra runs the whole leg: `run.start(...)` (`runtime.ts:1988-1992`), `run.resume(...)` (`:2192-2197`). The only step boundary Flowsafe sees is Mastra calling `FencedWorkflowsStorageD1.persistWorkflowSnapshot` (`fenced-workflows-d1.ts:1457-1484`, leg writes in `#persistUnlessSettled` `:1491-1544`, Appendix A1).
- Mastra 1.73.0's default engine loop checks `abortController.signal.aborted` before each top-level entry and, when aborted, persists `canceled` and returns without starting the entry (Appendix M1). After every entry it persists the entry's results with `workflowStatus: 'running'` and phase `entry-end` (Appendix M2), and that persist is awaited before the loop re-checks the abort.
- `Run.restart()` continues any stored run whose status is not `success`, `failed` or `tripwire`; `getRestartStartIndex` starts at `activePaths[0] + 1` when that entry's stored results are all `success` and `activeStepsPath` is empty (Appendix M3). That is the documented Mastra recovery path for a run stopped between entries.
- Lifecycle metadata lives in the snapshot at `$.requestContext."flowsafe.runLifecycle"` (`run-lifecycle.ts:179-222`, Appendix A2). `parseRunLifecycle` (`:521-561`) whitelists fields: an unknown field is dropped on parse, so a new field needs parser support, and an older runner that rewrites the lifecycle drops it (rollback note D-P9).
- Intent writes go through `#persistIntent` (`runtime.ts:3827-3866`) and the SQL compare-and-set `patchLifecycleRow` (`fenced-workflows-d1.ts:555-615`); leg writes keep a stored intent through `lifecycleMergeSql` / `UPSERT_SNAPSHOT_SQL` (`:742-773`).
- Leg abort today: `ActiveRun` (`runtime.ts:1412-1420`) holds `run.abortController` and `legAbort`; `#abortLeg` (`:3318-3333`) aborts both with `legAbortReason(cause)`; a cut leg comes back from Mastra as `canceled`, which `#transitionTerminalLocked` (`:2505-2638`) rewrites from the recorded intent.
- Terminate is not fence-gated anywhere (router `run-router.ts:690-699`, DO `/terminate` `durable-object.ts:3180-3261`, `cancelActiveExecution` `runtime.ts:2268-2412`); `docs/do-runner-design.md:176` says termination stays available in every fence state. Resume is fenced by `#assertResumeFence` (`runtime.ts:1651-1665`).
- Router per-run routes: `/runs/:workflowId/:runId/terminate` and `/resume` (`run-router.ts:596-727`). The public summary projection is an allowlist (`host-kit/do-response.ts:236-300`): a new summary field is dropped unless added there.

### Ask 2: questions, durable notifications, answer-carrying approvals

Generic restatement: a step that needs a typed answer from a person has only
an unvalidated resume; approval notifications are fire-and-forget; an
approval decision carries only a comment.

What the source shows (re-confirm):

- Suspension kinds are reserved dotted keys in the step's suspend payload, not a discriminant: `flowsafe.deadlineMs`, `flowsafe.timer`, resume key `flowsafe.suspensionTimeout` (`suspension-deadline.ts:27-41`). Every suspended step not listed in `RunSummary.suspensionTimers` gets an approval from `queueApprovalForSuspension` (`host-kit/approval-bridge.ts:147-222`, Appendix A3). The public resume route refuses reserved resume keys (`durable-object.ts:612-628`).
- Exactly-once resume is the run lock plus `expectedSuspension` (`runtime.ts:972-975`, check `:3700-3720`, Appendix A4); a resume of a run that is not suspended answers `RUN_NOT_SUSPENDED`. Nothing retains an early answer for a workflow run.
- Approval notifications: `ApprovalNotificationSink` is fire-and-forget (`approval-api/contract.ts:120-143`); `create` calls `this.#store.create(record)` then `fireNotification` without awaiting (`service.ts:366-404`, `:1347-1363`); the SLA sweep does the same for `escalated` (`service.ts:1529-1536`).
- The approval store issues single statements; `ApprovalDatabase` has only `prepare`, no `batch` (`d1-store.ts:41-50`). Create is one conditional `INSERT … SELECT … WHERE <run terminal fence>` (`:603-655`); transitions are one `UPDATE … RETURNING` (`:750-758`). Schema changes are additive `ALTER TABLE … ADD COLUMN` swallowing duplicate-column errors (`createApprovalSchema`, `:487-541`).
- `createNotificationOnce` (`signals/notifications-d1.ts:824-983`) writes the **agent inbox** (`mastra_notifications`, Mastra `CreateNotificationInput`, header `:9-11`: "Distinct from flowsafe's ApprovalNotificationSink, which notifies HUMANS"). Its two-statement atomic batch with `WHERE changes() = 1` (`:924-957`) is the pattern to reuse; the table is the wrong one (D-N1).
- Decide: route reads only `decision` and `comment` (`approval-api/router.ts:410-422`); validation `service.ts:1115-1127`; `defaultResumeData` returns `{ approved, comment?, decidedBy? }` (`grants.ts:245-253`); `resumeViaRuntime` accepts a `resumeData` override (`:287-311`). `ApprovalPatch` (`store.ts:46-57`) and `PATCH_COLUMNS` (`d1-store.ts:160-171`) have no answers field.
- `zod` is a devDependency only (`packages/flowsafe/package.json:129`); runtime dependencies are `@mastra/cloudflare-d1` and `jose`. No JSON Schema validator ships in `src` (D-A1).

### Ask 3: child runs

Generic restatement: a step cannot start another durable run and wait for it;
nothing records lineage or cancels descendants.

What the source shows (re-confirm):

- A run lives in one Durable Object addressed `idFromName(\`${workflowId}:${runId}\`)` (`host-kit/do-run-topology.ts:142-143`); runs start only through the router (`run-router.ts:333-379`, `RunStartInput` `:190-211`) or `RunnerRuntime.start` (`runtime.ts:1746-1749`, `StartRunOptions` `:876-942`). The run id is server-assigned (`run-router.ts:474-476`, `:525`) and single-use (`docs/do-runner-design.md` Run identity).
- `RunSummary` (`runtime.ts:323-378`) has no lineage field. Reserved request-context keys are listed in `RESERVED_EXECUTION_CONTEXT_KEYS` (`execution-context.ts:26-43`); `assertNoReservedExecutionContext` (`:94-102`) is called at the router (`run-router.ts:504`). The provider type is `RequestContextProvider = (workflowId, runId, leg: RunLeg)` (`runtime.ts:771-778`), called only from `#requestContextFor` (`:3590-3637`).
- The fenced storage already binds each leg through `AsyncLocalStorage` (`fenced-workflows-d1.ts:1283-1284`, `withStoredRun` `fenced-workflow-capability.ts:168-175`), which proves context propagation from the engine to storage under workerd. A step-scoped API can resolve its leg the same way (D-C2).
- Terminate path: DO `/terminate` calls `cancelActiveExecution` outside the operation lock, then under it `terminateAsPrincipal` → `#finalizeTerminal` → `#settleClosedRunInvocationsBestEffort` → `#reconcileSuspensionDeadlinesBestEffort` (`durable-object.ts:3180-3261`, Appendix A5). `/deadline` has the same shape with `timed_out` (`:3262-3341`).
- DO host hooks are protected methods on `DurableObjectRunner`, e.g. `workflowRemoteSteps(env, runtime)` (`durable-object.ts:469`), `runOwnership(env)` (`:477`), `runLifecycle(env)` (`:489`).
- Table census: `FLOWSAFE_TABLES` (`inventory.ts:296-…`), asserted by `mastra-schema-guard.test.ts`; retention lives in `d1-storage.ts` (`purgeExpiredWorkflowRuns` `:1190`).

### Ask 4: guarded structured output (and the overlapping proposals)

Generic restatement: a guarded agent refuses `structuredOutput`, by design,
because Mastra parses and releases the object outside the output policies.

What the source shows (re-confirm; Breakwater and Mastra anchors are in Appendix S):

- Breakwater refuses `structuredOutput` in both guarded methods and refuses object-only policies at construction, and publishes `supportsDurableStructuredOutput: false` (`packages/breakwater/src/agent/index.ts`; README "Structured output").
- Flowsafe's `GUARDED_DURABLE_CALL_OPTIONS` refuses `structuredOutput`, and the runner requires the guarded host protocol to declare exactly `supportsDurableStructuredOutput: false` (`packages/flowsafe/src/agent-runner/durable-agent-runner.ts`).
- `docs/proposals/durable-result-gate.md` (design only) establishes, from Mastra 1.73.0 source, that no output-processor placement inside Mastra's loop gates persistence: `runDurableFinishSideEffects` catches result-processor throws and flushes memory; earlier saves, snapshots and topic history precede any result hook.
- `docs/proposals/model-gateway-policy.md` (partly built) lists "Output schema validation — Planned — requires a verified pre-persistence seam". That row is this ask. Its other open items (provider allowlist, D1 spend budget, model-endpoint egress check, quality scoring) do not touch the seam (Out of scope).

## Decisions

### Design review revisions (binding)

These entries record the dispositions of the design review of this plan
(commit `c64606f`). Each is binding and overrides the text it names; that
text is marked "Superseded by D-REV-n" where it stands. D-REV-n answers
review finding n. Every SHOULD (1–23) and COULDs 24–28 are taken.

#### Pause (review findings 1–4, 20, 21, 25)

- **D-REV-1. A paused row is durable; it is never recovered as an interrupted leg (finding 1).** `isDurableRunStatus` (`run-terminal-state.ts:68-70`) returns true for `paused`. Flowsafe never asks Mastra for `perStep` execution, so every `paused` row is one Flowsafe wrote. Call sites (enumerated with `git grep isDurableRunStatus` on `58e3e500`; re-run on the writer's base): (a) `durable-object.ts:2321` `#withLeg`'s `clearIfDurable` — **needs-same-fix**, the leg marker is cleared when a leg ends `paused`; (b) `runtime.ts:3416` `settleInterruptedRun`'s `!recorded` branch — **needs-same-fix**, returns `durable` for a `paused` row so the wake clears the marker and writes no `interruptedAt`; no other call site exists. `NONTERMINAL_RUN_STATUSES` and `TERMINABLE_RUN_STATUSES` keep `paused` (terminate and the deadline sweep still end a paused run). CP-P1 adds `run-terminal-state.ts` to its files and a test that lets the run object's alarm run past `RUN_LEG_SILENT_MS` against a paused row and asserts the row stays `paused` with no `interruptedAt`.
- **D-REV-2. The pause commits atomically with Mastra's `canceled` write; a run is never left in Mastra's `canceled` by a pause (finding 2).** Replaces the two-step "Mastra writes `canceled`, then `#commitPause`" design of D-P2/D-P4/B/A-P1/B/A-P2:
  1. *Honoring stamp.* At a leg write whose incoming snapshot is an entry boundary (D-P2's predicate, evaluated in JavaScript on `args.snapshot` before the statement) and whose leg scope allows honoring (D-REV-4), `#persistUnlessSettled` issues the upsert with an extra `json_set` that, only when the stored lifecycle has `pause` with neither `pausedAt` nor `honoringAt` and no `transitionIntent`, stamps `pause.honoringAt = now` and advances `revision`; `RETURNING` reports whether it stamped. Only when it stamped does the runtime abort the engine. `honoringAt` is a new `pause` field (D-P4 parser).
  2. *Paused write.* When the leg scope has raised a pause abort and the incoming snapshot's status is `canceled`, the storage does not store `canceled`: it issues a compare-and-set `UPDATE` that stores the incoming snapshot with `status = 'paused'`, the reserved `flowsafe.legOutcome` key removed (D-REV-3), and the stored lifecycle with `pause.pausedAt = now`, `pause.generation = revision + 1`, `revision + 1`, `honoringAt` dropped — guarded by "stored `pause.honoringAt` is set, no `transitionIntent`, row unsettled". The incoming `context`, `activePaths` (`lastExecutionContext.executionPath`, the finished entry's index) and `activeStepsPath` (empty) are exactly what `Run.restart()` needs (Appendix M3); this corrects D-P4's "taken from the stored entry-end row, not from the `canceled` precursor" — the precursor's fields are the ones used. If the guard misses because a `transitionIntent` landed, the write falls back to today's upsert (a `canceled` row with a recorded terminate or deadline intent, which today's paths finish).
  3. *Workflows that skip the `canceled` write.* If `shouldPersistSnapshot` drops the `canceled` write, the leg returns `canceled` with the stored row still the stamped entry-end `running` row; the runtime then writes the same paused rewrite from that row (`replaceSnapshot` against it).
  4. *Failure or eviction anywhere in 1–3.* The row is `running` with `pause.honoringAt` set (never `canceled` without a record), so `#withLeg` keeps the leg marker and the wake's `settleInterruptedRun` gains one branch ahead of interrupted settlement: a silent `running` row whose lifecycle carries `pause.honoringAt` and whose snapshot passes the boundary predicate is rewritten to `paused` (the same compare-and-set), not `failed`. A silent `running` row with `honoringAt` that fails the predicate (cannot happen by construction; defensive) settles as interrupted as today.
  5. *Clearing an intent* (D-P7's "cancelled before honored") requires `honoringAt` absent; with it present `resume-paused` answers 409 `PAUSE_IN_PROGRESS` (retry after the leg ends).
- **D-REV-3. `onFinish` and the workflow span on a pause are documented and marked, not suppressed (finding 3).** Mastra 1.73.0 runs the workflow's `onFinish` with `status: 'canceled'` and ends the workflow span `canceled` when the loop sees the abort; Flowsafe cannot stop that without replacing Mastra's loop. ~~Before raising the pause abort the runtime sets the reserved request-context key `flowsafe.legOutcome = 'paused'` on the leg's `RequestContext` (the instance Mastra passes to `onFinish`);~~ Amended 29 Nov 2026 (CP-P1 risk lane SHOULD 2, fix `e79c47f`): after `persistPausedSnapshot` succeeds, storage signals the runtime to set `flowsafe.legOutcome = 'paused'` on the leg's `RequestContext` (the instance Mastra passes to `onFinish`) before Mastra calls `onFinish`; if termination or timeout wins before the paused write, or `shouldPersistSnapshot` filters out the `canceled` snapshot, `isPausedLegFinish` returns false in that callback. The key is added to `RESERVED_EXECUTION_CONTEXT_KEYS` and stripped from every stored snapshot (D-REV-2). Export `isPausedLegFinish(requestContext): boolean`. The CP-P1 changeset says: "On a pause, a workflow's `onFinish` runs with `status: 'canceled'` and its tracing span ends `canceled`; `isPausedLegFinish(requestContext)` tells such a call from a real cancellation. A resumed run runs `onFinish` again when it ends." Test: an `onFinish` spy sees one `canceled` call with `isPausedLegFinish` true per pause, and one final call after resume.
- **D-REV-4. Pause is honored only in legs whose boundary writes are deterministic; pause is narrowed for `foreach` suspensions (finding 4).** Mastra skips `running` writes after a `suspended`/`paused` write on the same engine instance unless the write is the resumed step's start with `recordResumedStepStart`, which is false inside a `foreach`. So: the leg scope enables honoring for a start leg, a restart leg (D-P7) and a resume leg whose resumed step is not inside a `foreach` entry (decided from the snapshot's `serializedStepGraph`: the top-level entry containing the resumed step has type `foreach`); a resume leg into a `foreach` never honors a pause, on any isolate. `requestPause` on a run suspended at a step inside a `foreach` answers 409 `PAUSE_UNSUPPORTED` (reason "suspended inside foreach"). An intent recorded while the run is running that is still pending when the run later suspends inside a `foreach` stays pending and is honored at the first boundary of the next honoring leg; the summary keeps `pauseRequestedAt`, and the docs state it. Narrowing stated in the CP-P1 changeset. Test: a run suspended in a `foreach` refuses pause; a pending intent survives a `foreach` resume leg on the same isolate and on a fresh one with identical outcome.
- **D-REV-25. Pause is refused on storage without the fenced workflow capability (COULD 25).** With no fenced admission capability `persistWorkflowSnapshot` falls through to the base storage (`fenced-workflows-d1.ts:1457-1462`) and no boundary hook exists. `requestPause` answers 409 `PAUSE_UNSUPPORTED` (reason "storage cannot honor a pause") there instead of recording an intent that is never honored.
- **D-REV-20. `pauseGeneration` is part of the projection and the allowlist (finding 20).** D-P4's projected fields are `pauseRequestedAt`, `pausedAt`, `pausedBy`, `pauseReason` and `pauseGeneration`; CP-P1 adds all five to `publicRunSummary`'s allowlist and shape checks (`do-response.ts:232-300`) and tests that a public status read returns `pauseGeneration` usable as `expectedGeneration`.
- **D-REV-21. A paused run holds no execution but is an unfinished run of its schedule; pausing a scheduled run is an explicit host choice (finding 21).** Active-execution measures: a paused run is not active (`isRunActive` false, no leg, no leg marker after D-REV-1), as the brief asks. Drain inventory: still `runs` work (it is unfinished; a drain must not copy past it). Wave 2a's schedule overlap: `paused` stays in its active set (2a D-S7), because `skip`/`queue_one` exist to prevent two runs of one schedule acting concurrently and a paused run resumes. To keep that from suppressing fires without the host choosing it, `requestPause` on a run whose lifecycle carries `scheduleDispatch` requires `holdsSchedule: true` in the body; without it the request answers 409 `PAUSE_HOLDS_SCHEDULE` whose message says the schedule's `skip`/`queue_one` overlap will skip or hold fires while the run is paused. The run's deadline still bounds the pause (D-P5). No change to the wave 2a plan is needed.

#### Releases (finding 6, COULD 27)

- **D-REV-6. Release train (session decision, binding on the three Anchorage plans; supersedes D-R1's timing, the Releases table's "promotes whenever ready", "Merge order across waves" and the lane parallelism notes).** One `Version Packages` pull request is open at a time: a release's pull requests merge into `dev` only after the previous release has been promoted to `main`. Writers work in parallel on branches kept CI-green and rebase when their release opens. Order: Flowsafe 0.32.0 (now) → wave 3's first release (Flowsafe fixes and Breakwater B1–B4, B6) → wave 2a R1 (run requester) → wave 2a R2 (schedules) → this plan's R1 (suspension kinds, pause, answers, outbox, questions) → this plan's R2 (child runs) → this plan's R3 (structured output, Breakwater and Flowsafe) together with wave 3's B5/B7/B8. Each release takes the next minor version at versioning time; no plan shares a version with another plan's release. Release section step 2's check ("one entry per changeset of the release and none of another release") is enforceable under this rule. D-R2's cut line still applies inside R1.
- **D-REV-27. Sibling reference corrected** (Baseline "Sibling plans" row): the file is `…-wave-2a.md`, and the shared-file list includes `durable-object.ts`, `do-run-topology.ts` and the provenance build in `#requestContextFor`.

#### Requester and owner on new runs (findings 5, 7)

- **D-REV-7. The restart leg carries `runRequester` and moves `requestedBy` like a resume.** `resumePaused`'s provenance is built by the same code path as resume provenance (`#trustedResumePreparation`'s provenance build, `runtime.ts:3721-3735`, after wave 2a's CP-R1a): new `attemptToken`, `resumeCounts` unchanged (no step was resumed), `requestedBy`/`requestedByKind` = the principal calling `resume-paused` (as a resume moves them to the resuming principal, `runtime.ts:3695-3699`), and wave 2a's `runRequester` copied unchanged from the stored provenance. Approvals filed after the restart therefore carry `onBehalfOf` from `runRequester` exactly as after a resume. Test (CP-P2): a run started with `runRequester` human-1, paused and resumed by an operator, reaches a gate whose approval has `requestedBy` = the operator and `onBehalfOf` = human-1; human-1 cannot decide it.
- **D-REV-5. A child's owner and requester are one principal; `runRequester` is inherited from the root (supersedes D-C5's "requester = the parent's recorded requester").** The start check requires `startIdentity.owner` to equal `requestedBy`/`requestedByKind` (`runtime.ts:1174-1182`), and a parent's recorded `requestedBy` moves on every resume. A child start therefore sets `startIdentity.owner` = the parent's registered run owner (from the run ownership store, which does not move), `requestedBy`/`requestedByKind` = that same owner, and `runRequester` = the parent's stored `runRequester` (absent when the parent has none), so the whole tree files approvals `onBehalfOf` the root's human requester. The owner-equals-requester check runs only at start; a child's later resumes move its `requestedBy` like any run and the owner stays, so the pairing cannot break on resume. `ChildRunParent` (D-C7) gains `runRequester?` so the host's `requestContextForRun` and `beforeStartChild` see it. Test (CP-C2): a child started from a step that runs after an approval decision starts (no owner mismatch) and its approvals carry the root's `onBehalfOf`.

#### Child runs (findings 8–10, 23)

- **D-REV-8. Cascade calls run in parallel with a per-call timeout, and a child's settlement notice never waits on the parent's lock (finding 8).** `#cascadeChildren` calls every started child's `/cascade-terminate` concurrently (`Promise.allSettled`), each bounded by 25 000 ms (`AbortSignal.timeout`); a timeout or failure marks the row `indeterminate`. A child's own terminal transition writes its ledger outcome (a D1 compare-and-set, no parent lock) inside its own lifecycle, and the `/child-settled` notice is sent only from the child's alarm or after its response (never awaited inside `/cascade-terminate` handling). The parent's `/child-settled` handler records nothing the ledger does not already hold: it acknowledges at once without the operation lock when the parent is terminal or has a `transitionIntent`, and otherwise queues the await evaluation behind the operation lock and acknowledges before it runs. Worst-case terminate latency is depth × 25 s (≤ 100 s at the default depth 4, below the 15-minute invocation bound).
- **D-REV-9. Every parent end cascades, and nothing retries forever (finding 9).** Besides `/terminate` and `/deadline`, the run object runs a best-effort cascade with status `cancelled` after any leg ends the run `success`, `failed`, `tripwire` or `bailed`, and after interrupted-leg settlement; rows it cannot end become `indeterminate` and the parent's alarm retries them. Retry bounds: the parent's retry of an `indeterminate` row and a child's `/child-settled` retry both stop 24 hours after the row's `updated_at` with a log line (`child-run-retry-abandoned`), as leg markers are dropped after a day; an abandoned `indeterminate` row stays in the `child-runs` work category so a drain shows it. A parent that answers `404` (row purged) ends the child's notice retry at once. Retention deletes a ledger row only when it is `terminal` or `refused` and the parent row is gone; `indeterminate` rows are kept. A child of a parent with no deadline keeps no deadline (the brief's clamp needs one), but is now always cascaded at the parent's end.
- **D-REV-10. Child keys are scoped to the parent run, not to a step visit (finding 10; narrows the brief).** The leg scope cannot identify the calling step (it holds only the run identity, `fenced-workflows-d1.ts:523-541`) and Mastra re-runs `execute` on resume, so D-C3's `stepKey`/`visit` derivation is dropped. `childRunId = 'c' + base32(sha256(parentWorkflowId ‖ parentRunId ‖ key))[0..26]`; the ledger primary key is `(parent_workflow_id, parent_run_id, child_key)`. A repeated `start` with the same key — after a restart, after a resume that re-runs `execute`, or from another step — returns the existing child; different `inputData` is `CHILD_KEY_CONFLICT`. A looped or `foreach` step that needs a child per iteration includes its iteration in the key. `awaitChildren(keys)` names the same run-scoped keys. Narrowing stated in the CP-C2 changeset: the brief's "same key in a later visit of a looped step: a distinct child" becomes "a distinct key per iteration".
- **D-REV-23. Child outcomes are bounded (finding 23).** A ledger `outcome` holds the child's terminal status and error envelope, and its result only when the result's canonical JSON is at most 16 384 bytes; a larger result is stored as `{ resultOmitted: 'too-large', resultBytes }`, and the step reads it with `childRuns().result(key)` (a read of the child's run summary through the child topology). The `flowsafe.children` resume data is therefore at most 16 outcomes of 16 KiB plus envelopes. An outcome write never fails for size, so a child's notice cannot retry on it.

#### Questions, approvals, notifications (findings 14–19, 22, COULD 24)

- **D-REV-14. Question records open idempotently, before the leg marker clears, and on every reconciliation (finding 14).** `#withLeg` opens question records (`INSERT OR IGNORE` on the record key, plus its `created` notification intent in the same batch) for every `question`-kind suspended step of a suspended result before it clears the leg marker. An eviction between Mastra's suspended snapshot and the record write therefore leaves the marker; the wake's suspended-run branch of `#settleInterruptedLeg` opens missing records before it clears the marker. Status reads and every alarm wake reconcile the same way. Answers for a question whose suspension is current but whose record is missing open the record first, then apply; they never go to the early-answer table.
- **D-REV-15. One compare-and-set on the record decides answer versus expiry (finding 15).** Before the timeout resume of a question step, the run object moves the record `open → expired` (`UPDATE … WHERE state = 'open'`). If that misses because the record is `answered`, it resumes with the recorded answer (`answered: true`) instead of the timeout envelope. An answer that misses its `open → answered` CAS because the record is `expired` answers 409 `QUESTION_NOT_OPEN`. Whichever CAS wins is what the step receives; the record never says `answered` while the step got `expired`. Test (CP-Q2): answer and deadline racing in both orders.
- **D-REV-16. Answering fails closed by default (finding 16).** `POST /runs/:workflowId/:runId/questions/:questionId/answer` applies the same ownership check, `RUN_START_ROLES` gate and per-workflow `allowedRoles` gate as resume (`run-router.ts:609-660`), then calls `authorizeAnswer`. Without a configured `authorizeAnswer` the route answers 403 `ANSWER_AUTHORIZATION_UNCONFIGURED` for every caller. Reads (`GET …/questions`) use the read-access check.
- **D-REV-17. Human notifications are at-least-once, claimed, capped and time-bounded (finding 17).** The drain claims a due intent with a compare-and-set setting `claimed_until = now + 60 000` (new column) before calling `deliver`, takes at most 25 intents per tick, passes `deliver` an `AbortSignal` that fires after 10 000 ms (a timeout counts as `retry`), and records `delivered` after `deliver` returns. A crash between `deliver` and the record redelivers after the claim lapses: delivery is at-least-once, and the intent's `id` is passed as an idempotency key that hosts must deduplicate on (stated in the changeset and `docs/approval-system.md`). The test map's "delivers once" becomes "delivers once when nothing crashes after `deliver`; redelivers the same `id` after such a crash".
- **D-REV-18. Retention and caps for the new tables (finding 18).** `flowsafe_human_notification_intents`: `delivered` and `failed` rows are purged on the approval retention horizon, and any intent whose approval or question record is gone is purged with it (`purgeExpiredApprovals` and question retention gain the delete). `flowsafe_question_early_answers`: `questionId` must be path-safe and at most 128 characters, at most 32 rows per run (a 33rd answers 409 `EARLY_ANSWER_LIMIT`), purged with the run's retention. CP-Q2 adds `do-runner/inventory.ts` (census entry, `excluded` accounting: early answers are inputs, not work), `do-runner/d1-storage.ts` (retention) and `mastra-schema-guard.test.ts` to its files.
- **D-REV-19. Downgrade and mixed-version rule for R1 (finding 19).** A runner or Worker before R1 does not read `suspensionKinds` and files an approval for every question and children-await suspension, whose decision would resume the step with approval data. The R1 changesets and release notes require: deploy every Worker and run object on R1 before any workflow suspends on a question; before downgrading, answer, expire or terminate every question-suspended run (and, after R2, every run awaiting children). Reading the R1 tables and columns is otherwise harmless to 0.32.0.
- **D-REV-22. The default bridge can request answers (finding 22).** A step's suspend payload may carry the reserved key `flowsafe.answersSchema`; `queueApprovalForSuspension` validates it with `validateAnswerSchema` and passes it as `answersSchema` on the trusted create. An invalid schema files the approval without answers and audits `approval.create` `error` with reason `invalid answers schema`. The payload is workflow-authored; the docs repeat the timer caveat that a step must not spread untrusted data into its suspend payload. CP-A1 adds `host-kit/approval-bridge.ts` to its files.
- **D-REV-24. Answer-schema closure rules (COULD 24).** `validateAnswerSchema` refuses an unknown `version`, duplicate field ids, duplicate option ids within a field, `minSelected`/`maxSelected` with `multiple: false`, `minSelected > maxSelected`, `maxSelected` above the option count, `min > max`, `minLength > maxLength`, and a `choice` with no options. `validateAnswers` refuses unknown field ids, duplicate choices in a multiple answer and a non-array value for a multiple choice. Bounds: schema at most 16 384 serialized bytes (raised from 4 096 so the field and option caps can bind), at most 32 fields and 64 options per field (lowered from 100).

#### Structured output (findings 11–13, COULD 26)

- **D-REV-11. The structured call refuses what it cannot run, and runs what Breakwater owns (finding 11; narrows the feature).** `createGuardedAgent` with `structuredOutput` refuses construction when application input or output processors are configured (they are written against Mastra's processor runner, which this path does not use), with a message naming the option. A structured call accepts only text message parts (file, image and URL parts are refused before the model call, so the input-asset origin check has nothing to fetch). It does no memory recall (stated). Its memory save resolves memory through the guarded `getMemory({ requestContext })` override (`agent/index.ts:1378-1389`), so the memory resolution guard applies. It returns the provider's `usage` on `GuardedObjectOutput.usage` and in the `agent.output.object` audit detail (token counts only); it opens no Mastra trace span, which the changeset states.
- **D-REV-12. The durable structured call is a workflow run hosted by the run object (finding 12; supersedes D-S6's `FlowsafeDurableAgent.generateObjectDurably`).** Flowsafe exports `createGuardedObjectWorkflow({ workflowId, agentId, schema })`: a one-step Mastra workflow the host registers in its run object's workflow catalog like any workflow, started through the run router or topology with input `{ messages }` (JSON). The schema is fixed at registration (trusted code), so no request can change it. The step resolves the guarded agent with `mastra.getAgent(agentId)` from its execute arguments and refuses one whose host protocol is not version 2. Because it runs in `DurableObjectRunner`, the leg marker and interrupted settlement apply on the product path; the test drives the crash through the run object's alarm, not by calling `settleInterruptedRun` directly. `FlowsafeDurableAgent` gains nothing; its `structuredOutput` refusal reason points at `createGuardedObjectWorkflow`.
- **D-REV-13. The durable path saves no memory; the guarantee is restated (finding 13).** The guarded-object workflow calls `generate` without `memory`, so nothing is written to thread memory before Mastra's entry-end snapshot; the step result is the only store of the object. The `agent.output.object` audit event (digests only, no value) is emitted inside the step and can exist for a run that later settles `INTERRUPTED`. CP-S3's changeset says: "an interrupted call fails as `INTERRUPTED` and stores no object; an audit event recording the allowed decision (digests only) may exist for it." A host that wants the exchange in thread memory writes it from the run's result.
- **D-REV-26. Providers without a native JSON response format (COULD 26).** The direct call passes `responseFormat` and has no prompt-injection fallback (Appendix S8), so a provider that ignores `responseFormat` usually exhausts the repairs. CP-S1's changeset says so; the docs list it under limits.

#### Public repository (COULD 28)

- **D-REV-28.** The consumer's own authoring symbols are removed from Baseline and Out of scope; `@proofoftech/fleet-control` stays named (it already appears in the public changelogs).

### Releases and ordering

- **D-R1.** Superseded by D-REV-6 for when each release merges and versions. Three releases as tabled above. Rejected: one release for all four asks (child runs and the structured-output pair would hold pause for weeks of sequential checkpoints); four releases (one per ask; the question brief's three sections and pause would each force a separate repin and runner rollout with no dependency reason).
- **D-R2.** Cut line for W2b-R1: if CP-Q2 is not mergeable when the other R1 checkpoints are, CP-Q1 and CP-Q2 both move to R2 and CP-Q1 is not merged until CP-Q2 is ready (expiry and restart recovery are part of the question contract). R1 then ships CP-K1, CP-P1, CP-P2, CP-A1 and CP-N1. Questions never ship half-built.
- **D-R3.** Fleet-control is not here (as wave 1 D-R4). Each changeset says the release adds D1 tables or columns where it does, so the consumer can plan its fleet `migrate`.

### Ask 1: pause

- **D-P1. Reuse the existing `paused` status; no union change.** `paused` is already a `RunStatus` member through Mastra's `WorkflowRunStatus`, and every Flowsafe status set already treats it as non-terminal and terminable. The brief's compatibility section ("a new member of the status union … minor-version break for exhaustive consumers") is therefore wrong: an exhaustive consumer switch already has to handle `paused`. The changeset says `paused` now occurs on Flowsafe runs where it never did before, which matters to a consumer that treated it as unreachable.
- **D-P2. Honor the pause at a top-level entry boundary by aborting the engine from the entry-end write.** Superseded by D-REV-2 (honoring stamp and atomic paused write), D-REV-3 (`onFinish`), D-REV-4 (which legs honor) and D-REV-25 (unfenced storage) where they differ; the boundary predicate and the abort placement stand. When the stored lifecycle carries a pause intent, `#persistUnlessSettled` detects that the write it just stored is an entry boundary (status `running`, `activeStepsPath` empty, `activePaths` of length 1, and no step result in `context` other than `input` whose status is `running`, `waiting`, `suspended` or `paused`) and tells the leg's scope; the runtime aborts the leg's Mastra `Run.abortController` with a pause reason. Mastra's loop then sees the abort before the next entry, persists `canceled` and returns: no next step starts, and the finished step's results were already persisted. The runtime replaces that `canceled` precursor with `paused` (D-P4), exactly as it replaces it with `cancelled` for terminate today. Reasons: (1) this is the only point where the engine is between two entries and no step is in flight, so the in-flight step is never aborted; (2) it uses the engine's own abort check, not a storage throw, so the leg ends cleanly; (3) the intent is read from the stored row, so a pause recorded by another instance is honored by a leg running anywhere, like a terminate intent.
  - Rejected: a step wrapper that calls `suspend()` at the next step's entry (Flowsafe does not wrap host-authored steps, and a pause-as-suspension changes that step's `resumeCount`, which approval grants bind to — the brief's own objection); running every leg with Mastra `perStep: true` and looping (changes every run's execution and write pattern to serve a rarely used control); aborting on the request (aborts the in-flight step's `abortSignal`, which the brief forbids); throwing from storage (ends the leg as a conflict or failure).
- **D-P3. Boundary granularity is the top-level graph entry.** A `parallel`, `branch`, `foreach`, `dowhile`/`dountil` loop or nested workflow is one entry, so a pause requested inside it is honored when the whole entry finishes. A durable agent's agentic loop is one `dowhile` entry, so a pause would take effect only when the agent finishes; pause is therefore refused for agent-target runs (`startIdentity.target.kind === 'agent'`) with 409 `PAUSE_UNSUPPORTED`. A workflow whose `shouldPersistSnapshot` skips `running` writes has no entry-end write: the intent is recorded and honored at the first entry-end write the workflow does persist, which may be never; the docs state this.
- **D-P4. Paused state is a lifecycle record plus snapshot status `paused`.** Superseded by D-REV-1 (`paused` is durable), D-REV-2 (the commit is the storage's compare-and-set on the `canceled` write, built from the precursor's fields; `pause` gains `honoringAt`) and D-REV-20 (`pauseGeneration` projected) where they differ. `RunLifecycleState` gains `pause?: { requestedAt; requestedBy: RunLifecyclePrincipal; reason: string; pausedAt?: number; generation: number }`. `requestedAt` without `pausedAt` is a pending intent; `pausedAt` with snapshot status `paused` is honored. `generation` is the lifecycle `revision` at which the pause committed (or the intent was written); resume compares it. Committing writes the snapshot with status `paused` (context, `activePaths`, `activeStepsPath` taken from the stored entry-end row, not from the `canceled` precursor) through `replaceSnapshot` against the exact row read, the same compare-and-set terminate uses. `summarizeState` projects `pauseRequestedAt`, `pausedAt`, `pausedBy` (`{ kind, id }`) and `pauseReason` onto `RunSummary`.
- **D-P5. Request semantics.** Superseded by D-REV-4 (refused while suspended inside a `foreach`), D-REV-21 (`holdsSchedule` for scheduled runs) and D-REV-25 (refused on unfenced storage) where they differ. `requestPause(workflowId, runId, principal, { reason })`: `reason` is a string of 1 to 500 characters. Statuses `running`, `pending`, `suspended`, `waiting`, `waiting_callback`, `waiting_signal`, `retry_wait` record an intent; `paused` with the same principal and reason returns the summary (idempotent); a recorded intent or pause with another principal or reason is 409 `PAUSE_CONFLICT`; a terminal run is 409 `RUN_TERMINAL_CONFLICT` (existing class); a run with a `transitionIntent` (terminate or deadline pending) is 409 `RUN_TERMINAL_CONFLICT`. A suspended run keeps its suspension untouched (no change to `suspendedAt`, `resumeCount`, approvals or deadline entries); its resume leg honors the intent at the entry-end write that follows the resumed step.
- **D-P6. Fence.** Pause request follows terminate: admitted in every fence state, because it starts no work and only stops a leg. Resume-paused follows resume: `#assertResumeFence`. The brief's "refused the same way terminate is" rests on a false premise (terminate is never fence-refused); the compatible form is this split, stated in the changeset.
- **D-P7. Resume.** Superseded by D-REV-7 (restart provenance and `runRequester`) and D-REV-2 item 5 (`PAUSE_IN_PROGRESS` while honoring) where they differ. Amended 29 Nov 2026 (CP-P2 risk lane MUST and SHOULDs 2-3, fix `410203b`), superseding the drop-then-run order below: claim the pause as `running` and retain the pause with the restart attempt token until Mastra's first write; on a pre-write throw or silent eviction, restore `paused` with the same generation; at or after the run deadline, return `409 RUN_TERMINAL_CONFLICT` and leave settlement to deadline maintenance. A restart leg's connector execution identity is Breakwater's existing non-suspension identity, so run-scoped grants supplied for that leg are honoured and suspension-bound grants from before the pause are refused; `beforeResume` receives `resume` for `/resume` and `restart` for `/resume-paused`. Mastra's restart path accepts `running` or `waiting` and can evaluate branch predicates before its first write, so a retried restart re-evaluates them. `resumePaused(workflowId, runId, principal, { expectedGeneration })`: under the run lock, read the row; status `paused` with `pause.pausedAt` and matching generation → patch the lifecycle (drop `pause`, advance revision), then run a new leg that calls Mastra `run.restart({ requestContext })` with a freshly computed trusted request context (`#requestContextFor` with leg `{ kind: 'restart' }` — a new `RunLeg` member, D-P8). A pending intent (no `pausedAt`) with matching generation is cleared and the summary returned (the brief's "cancelled before honored is a no-op resume"). Not paused and no intent → 409 `RUN_NOT_PAUSED`; generation mismatch → 409 `PAUSE_GENERATION_STALE`. The leg registers a marker, touches and settles exactly like a resume leg (`#withLeg(..., 'resume', ...)`), so eviction during it is an ordinary interrupted leg.
- **D-P8. `RunLeg` gains `{ kind: 'restart' }`.** Hosts' `requestContextForRun` providers see a third leg kind. This is a type widening of a public callback parameter; the changeset calls it out for exhaustive providers.
- **D-P9. Rollback.** An older runner parses away `pause` and on its next lifecycle rewrite drops it. A `paused` row then reads as `paused` with no pause record; the older runner cannot resume it (its resume requires `suspended`), but terminate and the deadline sweep still end it. The changeset says: before downgrading, resume or terminate paused runs.
- **D-P10. Routes.** `POST /runs/:workflowId/:runId/pause` (body `{ reason }`) and `POST /runs/:workflowId/:runId/resume-paused` (body `{ expectedGeneration }`), behind the same ownership check, `RUN_START_ROLES` gate and per-workflow `allowedRoles` gate as resume (`run-router.ts:609-660`). New optional `RunRouterOptions.pause` and `.resumePaused` callbacks, filled by the host kit's topology the way `terminate` is. Stream events: the existing summary broadcast carries the new fields; a `paused` summary is broadcast when the pause commits and when it clears.

### Ask 2: questions, notifications, answers

- **D-K1. Flowsafe-owned suspension kinds are listed on the summary.** New reserved payload keys `flowsafe.question` (CP-Q1) and `flowsafe.awaitChildren` (CP-C3). `RunSummary.suspensionKinds?: Record<string, 'timer' | 'question' | 'children'>` is derived by the run object like `suspensionTimers` (`durable-object.ts:1410-1432`); `queueApprovalForSuspension` and `reconcileApprovalsForSummary` skip `question` and `children` steps as they skip timers. `suspensionTimers` stays for compatibility. A host that files approvals with its own bridge must skip these kinds; the changeset says so.
- **D-A1. Answer schema is a closed Flowsafe form descriptor, validated by Flowsafe, not arbitrary JSON Schema.** Superseded by D-REV-24 for the closure rules and bounds. `AnswerSchema = { version: 1; fields: AnswerField[] }` with field kinds `choice` (`options: { id; label }[]`, `multiple`, `minSelected`, `maxSelected`), `text` (`minLength`, `maxLength`; no `pattern`), `number` (`min`, `max`, `integer`), `boolean`; each with `id`, `label`, `required`. Bounds: at most 32 fields, 100 options per field, 4 096 serialized bytes of schema, text values at most 4 000 characters, answers at most 16 384 serialized bytes. `answerSchemaToJsonSchema(schema)` exports a JSON Schema rendering for UIs. Reasons: the brief asks for "a JSON Schema subset the package documents" with exactly these features; a closed descriptor validates with a finite switch (no parser, no regex, so no regular-expression denial of service); Flowsafe ships two runtime dependencies and the validator is narrower than any of them. Rejected: `@cfworker/json-schema` (a new runtime dependency of a published package for a closed form, and its `pattern`/`$ref` support widens what a stored schema can do); `ajv` (compiles with `new Function`, which workerd refuses); `zod` (devDependency only, and a schema must be stored as data).
- **D-A2. Approval answers are two additive columns.** Superseded by D-REV-22 (the default bridge sets `answersSchema` from `flowsafe.answersSchema`) where it differs. `answers_schema TEXT` (set at creation from `CreateApprovalInput.answersSchema`, a trusted-path-only field like `connectors`, added to `TCB_ONLY_CREATE_FIELDS`) and `answers TEXT` (written in the same conditional `UPDATE … RETURNING` as the decision). Decide accepts optional `answers`; with no stored schema, supplied `answers` is 400 `ANSWERS_NOT_ACCEPTED`; invalid answers are 400 `ANSWERS_INVALID` with the decision not recorded; reject may carry answers. `defaultResumeData` adds `answers` when present. Audit `approval.decide` detail gains `answerFieldIds: string[]` (ids only, never values).
- **D-N1. Durable notifications use a Flowsafe outbox table in the approval database, not `createNotificationOnce`.** Superseded by D-REV-17 (claim, cap, timeout, at-least-once) and D-REV-18 (retention) where they differ. `createNotificationOnce` writes the agent inbox (Mastra `CreateNotificationInput`, keyed by thread) — a different concept, possibly a different table prefix, and the brief's own "approval row and notification write in one transaction" cannot hold across two stores. The compatible form keeps the brief's guarantees: table `flowsafe_human_notification_intents` (`id`, `operation_key UNIQUE` = ~~`<record kind>:<record id>:<event>`~~ (amended 29 Nov 2026, CP-N1 risk lane SHOULD 1, fix `f903963`) `<record kind>:<record id>:created` for creation and `approval:<record id>:escalated:<escalation count>` for SLA escalation, where the approval transition increments its persisted `notification_escalation_count` (an additive approvals column) in the same D1 batch as the intent insert and the insert uses `ON CONFLICT(operation_key) DO NOTHING` to deduplicate replays of the same event, `record_kind` `approval | question`, `record_id`, `event` `created | escalated`, `state` `pending | delivered | failed`, `attempts`, `next_attempt_at`, `last_error`, `created_at`, `updated_at`), written in one D1 `batch` with the record insert (or the escalation update) using the `WHERE changes() = 1` guard from `notifications-d1.ts:947-956`. `ApprovalDatabase` gains optional `batch`; configuring notification intents without it is a construction error. A maintenance duty `humanNotification` drains due intents through an injected, awaited `deliver(intent, record) => Promise<'delivered' | 'retry'>`, with the dispatcher's bounds (`DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS = 10`, backoff `min(300 000, 1 000 × 2^min(attempts-1, 8))` ms, `notification-dispatch.ts:41-43`, `:438-499`), and the fence idle rule of the notification tick. Reads gain `deliveryState`. The `notify` sink stays unchanged.
- **D-Q1. A question is a suspension kind plus a record bound to that exact suspension.** Superseded by D-REV-14 (when records open), D-REV-15 (answer/expiry compare-and-set) and D-REV-16 (route gates, fail-closed default) where they differ. A step suspends with `{ 'flowsafe.question': { questionId, schema, deadlineMs? } }` (helper `questionSuspendPayload(...)`); `deadlineMs` becomes the existing `flowsafe.deadlineMs` so expiry rides the suspension-deadline alarm. After a leg returns suspended, the run object opens the record (`flowsafe_questions`: `workflow_id`, `run_id`, `question_id`, `step_key`, `suspended_at`, `resume_count`, `schema`, `state` `open | answered | expired | superseded`, `answers`, `answered_by_kind`, `answered_by_id`, `idempotency_key`, `created_at`, `updated_at`; primary key `(workflow_id, run_id, question_id, suspended_at, resume_count)`), superseding any open record of the same question id on an older suspension. `answerQuestion` validates (D-A1), calls the host's `authorizeAnswer(question, principal)`, records the first valid answer with a conditional `UPDATE … WHERE state = 'open'`, then resumes the run with `expectedSuspension` and resume data `{ 'flowsafe.questionAnswer': { questionId, answered: true, answers, answeredBy } }`; expiry delivers `{ answered: false, reason: 'expired' }` from the deadline alarm, mapped by the run object from the timeout envelope. `flowsafe.questionAnswer` joins the public resume route's refused keys.
- **D-Q2. Recovery is answer-first, resume-second.** Superseded by D-REV-14 and D-REV-15 where they differ (reconciliation also opens missing records; expiry is a compare-and-set). The answer is durable before the resume. A run object wake (alarm cadence) and every status read reconcile: an `answered` record whose suspension is still current is resumed under `expectedSuspension`; `SuspensionChangedError` or `RUN_NOT_SUSPENDED` means the resume already happened. So a restart between answer persistence and resume resumes exactly once.
- **D-Q3. Early answers are retained by question id, validated when the question opens.** Superseded by D-REV-14 (a current suspension without a record is opened, not treated as early) and D-REV-18 (caps, id rule, retention) where they differ. An answer for a question id with no open record writes a row in `flowsafe_question_early_answers` (`workflow_id`, `run_id`, `question_id` primary key, `answers`, `answered_by_*`, `idempotency_key`, `received_at`) after `authorizeAnswer` with a descriptor `{ workflowId, runId, questionId, state: 'not-open' }`. When the question opens, the run object validates the retained answer against the schema: valid → applied as the first answer; invalid → the row is deleted, the question stays open and the audit sink records `question.early-answer` `denied` with field ids only. The host's `authorizeAnswer` is called again with the full record before applying, so authority is decided against the real question. Rejected: binding an early answer to a guessed suspension time (the brief rejects it too).
- **D-Q4. Separation from approvals.** A question answer never implies approval; questions do not create approval records and approvals do not answer questions. Question records are readable by `getQuestion(workflowId, runId, questionId)` and `listQuestions(workflowId, runId)` without snapshot access, and question creation writes a `created` notification intent (D-N1).

### Ask 3: child runs

- **D-C1. Lineage is a reserved request-context record.** New key `flowsafe.runLineage` (`RUN_LINEAGE_CONTEXT_KEY`) added to `RESERVED_EXECUTION_CONTEXT_KEYS`, holding `{ version: 1, parentWorkflowId, parentRunId, rootWorkflowId, rootRunId, depth, childKey }`, written once at a child's admission and never by a host. `RunSummary` gains `parentRunId?`, `parentWorkflowId?`, `rootRunId`, `rootWorkflowId`, `depth`; a run without the record (every run before this release, and every root) reads `rootRunId = runId`, `depth = 0`. No column migration: lineage rides the snapshot like provenance. The run list and stream-inspection reads gain the same fields from the same projection.
- **D-C2. Step API resolves the leg from the runtime's `AsyncLocalStorage` scope.** Superseded by D-REV-10 where it differs (the scope identifies the run, not the step). `childRuns()` exported from `@proofoftech/flowsafe/do-runner` returns `{ start(request), awaitChildren(keys, options) }` bound to the current leg; called outside a Flowsafe leg it throws. Rejected: putting a capability object in the request context (the context is serialized into the snapshot).
- **D-C3. Child run id is derived, the key is the idempotency boundary.** Superseded by D-REV-10: keys are run-scoped, the id derivation drops `stepKey` and `visit`. `childRunId = 'c' + base32(sha256(parentWorkflowId ‖ parentRunId ‖ stepKey ‖ visit ‖ key))[0..26]`, where `visit` is the parent step's current `resumeCount` (0 on first entry) plus its `foreach` index when present. A repeated `start` with the same key in the same visit reads the ledger row and returns the existing child; a different `inputData` digest (SHA-256 of canonical JSON) is 409 `CHILD_KEY_CONFLICT`. A later visit of a looped step derives a new id. The single-use run id rule holds because the derivation includes the parent's own single-use id.
- **D-C4. The ledger table is the authority for children.** Superseded by D-REV-10 (primary key without `visit`), D-REV-9 (retention keeps `indeterminate` rows) and D-REV-23 (bounded `outcome`) where they differ. `flowsafe_child_runs` (primary key `(parent_workflow_id, parent_run_id, child_key, visit)`; `child_workflow_id`, `child_run_id UNIQUE`, `version_pin`, `input_digest`, `root_run_id`, `depth`, `state` `starting | started | terminal | indeterminate | refused`, `terminal_status`, `outcome` (JSON envelope: result or error envelope), `delivered_at`, `cancel_requested_at`, `created_at`, `updated_at`). It joins `FLOWSAFE_TABLES` as a `work` category `child-runs` (rows in `starting`, `started` or `indeterminate`), and retention deletes rows whose parent run row has been purged.
- **D-C5. Start goes through a host-supplied child topology.** Superseded by D-REV-5 for the child's owner, requester and `runRequester`. New optional DO hook `childRunTopology(env): ChildRunTopology | undefined` (like `workflowRemoteSteps`), filled by `createFlowsafeWorker` from the run topology. Order: depth cap (`maxDepth`, default 4 below the root) and per-parent cap (`maxChildrenPerRun`, default 16) → `beforeStartChild(parent, request)` host hook → ledger insert `starting` (idempotent) → topology start of the child object with lineage, version pin, owner = the parent's run owner, requester = the parent's recorded requester, and deadline (D-C7) → ledger `started`. Any refusal is a typed step error (`ChildRunRefusedError` with `code` `DEPTH_EXCEEDED | CHILD_LIMIT_EXCEEDED | HOST_REFUSED | VERSION_UNAVAILABLE`) with no run created and the ledger row `refused`. Defaults: depth 4 and 16 children bound a full cascade to at most 16 child calls per object invocation (each object cascades its own children), well inside the Workers subrequest limit.
- **D-C6. Version pin is an equality check the host defines.** `request.version` is an opaque string; the child object calls the host's `workflowVersion(workflowId)` hook and refuses a mismatch with `VERSION_UNAVAILABLE`. Flowsafe stores the pin; it does not resolve versions.
- **D-C7. No authority by delegation; deadline clamp.** Superseded by D-REV-5 (`ChildRunParent.runRequester`) and D-REV-9 (children of a deadline-free parent are cascaded at its end) where they differ. The child's context comes from the host's `requestContextForRun` for the child's own identity; the `RunLeg` for a child start carries `parent: { workflowId, runId, rootRunId, depth, key }` so the host can narrow grants and budget. `request.requestContext` passed by the step is checked with `assertNoReservedExecutionContext`. Child deadline = `min(request.deadlineMs, parent.deadlineAt - now)`; no request → the parent's remaining time; a parent with no deadline imposes none.
- **D-C8. Await is a Flowsafe-owned suspension.** Superseded by D-REV-8 (notice never awaited inside a cascade; `/child-settled` lock rule), D-REV-9 (retry bounds), D-REV-10 (run-scoped keys) and D-REV-23 (bounded outcomes) where they differ. `awaitChildren(keys, { mode: 'all' | 'any', timeoutMs })` returns a suspend payload `{ 'flowsafe.awaitChildren': { keys, mode }, 'flowsafe.deadlineMs': timeoutMs }` for the step to pass to `suspend()`; at most 16 keys. Each child object, when its run becomes terminal and cleanup completes, writes the outcome to the ledger (`state = 'terminal'`, compare-and-set from `started`) and keeps a parent-notification-owed marker in its own storage (`flowsafe:parent-notify:v1`) until the parent object acknowledges `POST /child-settled`; the child's alarm retries with the suspension-deadline backoff. The parent object, on the notification, on every leg that returns suspended at an await, and on its alarm, reads the ledger; when the await condition holds it resumes under `expectedSuspension` with `{ 'flowsafe.children': { mode, outcomes: { [key]: { status, result? , errorEnvelope? } } } }` and stamps `delivered_at`. A child that finished before the await is therefore delivered when the parent suspends. A timeout resumes through the suspension-deadline alarm and the step receives the timeout envelope plus the outcomes known so far.
- **D-C9. Cascade before commit.** Superseded by D-REV-8 (parallel calls, 25 s timeout) and D-REV-9 (cascade on every parent end, bounded retries) where they differ. In the DO `/terminate` and `/deadline` routes, after `cancelActiveExecution` and before `terminateAsPrincipal` / `timeOutAsPrincipal`, the object stamps `cancel_requested_at` on every non-terminal ledger row of the run, then calls each started child object's new internal route `POST /cascade-terminate` with `{ status, parentWorkflowId, parentRunId }`; the child verifies its lineage names that parent, runs its own cascade, and ends `cancelled` (parent cancelled) or `timed_out` (parent timed out). A call that fails marks the row `indeterminate`; the parent commits its terminal state only once every row is `terminal`, `refused` or `indeterminate`, and the parent's alarm retries `indeterminate` rows until terminal. A `starting` row whose child start is in flight is refused at the child's admission when `cancel_requested_at` is set (the child object reads its ledger row before `runtime.start`). Racing child completion: the child's own terminal transition and the cascade go through the child's one lifecycle compare-and-set, so one wins.
- **D-C10. The engine abort is not the cascade.** Cutting the parent's leg (existing terminate behaviour) stops new `start` calls; descendants are ended only by D-C9, never by the parent's abort signal.

### Ask 4: structured output decisions

Evidence summary (Appendix S): in Mastra 1.73.0 the parsed object is written
into the last assistant message's `content.metadata.structuredOutput` inside
the LLM step and again at the outer `finish`, before `runOutputProcessors`
(S4); each result processor's observability span opens with those messages as
input (S5); in direct mode the partial `object` chunks are produced by a
transformer piped *after* the output processors (S3), so stream consumers see
them ungated; no processor argument type carries an `object` (S6); on the
durable loop result-processor errors are caught and memory is flushed anyway
(S7). No Mastra processor point sees the parsed object before release.

- **D-S1. The seam is a Breakwater-owned model call outside Mastra's agent loop, inside the same guarded handle call.** Superseded by D-REV-11 (refused configurations, text-only parts, guarded memory resolution, usage) and D-REV-26 (providers without JSON response format) where they differ. When a call passes `structuredOutput`, the guarded agent does not hand it to `super.generate`/`super.stream`. It: (1) authorizes as today (`#preauthorize`); (2) evaluates the input messages with the input policies; (3) resolves the agent's fixed model and calls its `doGenerate` once with `responseFormat: { type: 'json', schema }` (the same model-call shape Mastra uses, S8), with no tools, no memory, no Mastra tracing and no stream to the caller; (4) parses the text (bounded, D-S3), validates it against the schema, and on failure repairs up to the bound (D-S4); (5) evaluates the canonical object (D-S2); (6) only after allow, saves the exchange to the agent's memory once when the call names a thread, audits, and returns or emits the object. A rejected object is never saved, returned, streamed or traced; the call throws a typed `GuardedStructuredOutputRefusedError` naming the policy. Reasons: every Mastra placement leaks to at least one store the zero-leak test inspects (S3–S7); owning the call is the brief's second option and the producer-owned transaction `durable-result-gate.md` asks for, scoped to the one case where the whole output is a single value. Mastra change that would allow a Mastra-native seam instead (for the consumer to file upstream of this repository): a processor hook that receives the parsed object after validation and before it is written to message metadata, streamed as `object`/`object-result`, or attached to a span, with a thrown denial failing the call and skipping every later save.
- **D-S2. Every output policy that gates text also gates the object.** The canonical snapshot (`canonicalJsonValue`) is evaluated on the `object` channel for policies that declare `object`, then on the `answer` channel for policies that declare `answer`; both passes must allow. An answer-only policy written before channels existed (for example a secrets pattern) therefore still sees the value. Object-only policies become constructible for agents built with the structured-output option (the construction refusal stays for agents without it, D-S5). Evaluation uses a new public `PolicyEngine.evaluateOutputValue(...)` wrapping the module-private `evaluatePoliciesInOrder`, so selection, fixed reasons and audit stay one implementation.
- **D-S3. Bounds are guarded-agent construction options with fixed ceilings.** `structuredOutput: { maxSchemaBytes (default 16 384, ceiling 65 536), maxSchemaDepth (default 8, ceiling 16), maxObjectBytes (default 65 536, ceiling 1 048 576), maxRepairs (default 1, ceiling 3) }`. The schema is a Zod 4 schema (Zod is already a Breakwater runtime dependency); its JSON Schema (`z.toJSONSchema`) is measured, digested (SHA-256 of canonical JSON) and frozen at call start. A per-call value cannot raise a bound.
- **D-S4. Repairs go through the gates.** A parse or validation failure appends one user message listing the failing paths and issue codes (never the model's text) and calls the model again; that message passes the input policies first. Exhausting `maxRepairs` throws `GuardedStructuredOutputInvalidError` with the issue paths. Each attempt's object, valid or not, is never saved or returned.
- **D-S5. Protocol version 2 only for agents built with the option.** `createGuardedAgent({ ..., structuredOutput: {...} })` installs `{ version: 2, supportsDurableStructuredOutput: true }` under the same `Symbol.for('@proofoftech/breakwater/guarded-agent-host/v1')`; an agent built without it keeps `{ version: 1, supportsDurableStructuredOutput: false }` byte-for-byte, so an older Flowsafe keeps accepting every existing guarded agent and refuses (as malformed) only the new ones (fail closed). This follows `durable-result-gate.md`'s advice to keep the symbol and bump the version.
- **D-S6. Durable path is a Flowsafe one-step workflow; an interrupted step is not re-evaluated.** Superseded by D-REV-12 (`createGuardedObjectWorkflow` hosted by the run object, not `FlowsafeDurableAgent.generateObjectDurably`) and D-REV-13 (no memory save on the durable path; restated guarantee). `FlowsafeDurableAgent.generateObjectDurably(messages, options)` (v2 agents only) starts a Flowsafe-registered workflow `flowsafe-guarded-object` through `RunnerRuntime.start`; its single step calls the guarded handle's own `generate(messages, { requestContext, runId, memory, abortSignal, structuredOutput })`. Mastra persists the step result at entry-end, after D-S1's evaluation, so the snapshot only ever holds an evaluated, allowed object. The brief's "a restart between model completion and gate evaluation re-evaluates" conflicts with Flowsafe's rule that an interrupted step is never re-executed (`docs/do-runner-design.md`, Interrupted legs): the compatible form is that such a run settles `failed` with `INTERRUPTED` and releases nothing, and the host may start a new call. The `stream()` table entry for `structuredOutput` stays `refused` with a new reason pointing at `generateObjectDurably`, because routing `stream()` to another workflow would change its return type.
- **D-S7. Peer floor.** (Version per D-REV-6: the floor is the R3 Breakwater minor, whatever versioning assigns.) Flowsafe's `peerDependencies["@proofoftech/breakwater"]` becomes `>=0.19.0 <1.0.0` in CP-S3 (the R3 Breakwater minor; adjust if versioning picks another number). Below it, a v2 agent cannot exist, so the floor only blocks a mismatched install.
- **D-S8. Rollback.** Breakwater 0.18.x refuses the new construction option (unknown key) and `structuredOutput` per call, as today. Flowsafe before R3 refuses v2 agents as malformed. A `flowsafe-guarded-object` run left suspended cannot exist (the workflow never suspends); terminal ones read as ordinary runs.
- **D-S9. What this supersedes in `docs/proposals/durable-result-gate.md`, and what stays open.** Superseded for structured output: the proposal's requirement of a producer-owned output transaction is met for the structured-object case by D-S1/D-S6, and the proposal's "Final release" mode is the only mode of that path. Still open and not planned here: the text-output gate for the durable agentic loop (final thread save, earlier saves, run result projection, D1 snapshots, topic history, replay refusal, memory withholding, the probes table). CP-S2 adds a status note at the top of the proposal saying exactly that, and updates `docs/proposals/README.md` and the `model-gateway-policy.md` "Output schema validation" row to shipped (guarded agents built with `structuredOutput`).
- **Rejected for ask 4:** reading the object from `args.messages[...].content.metadata.structuredOutput` in `PolicyEngine.processOutputResult` (the object has already reached step metadata, processor spans and, in direct mode, the caller's stream, S3–S5); a `processOutputStep` gate (Breakwater forbids that hook for application processors, and it runs after the metadata write, S4/S6); passing `responseFormat` through untyped `modelSettings` into Mastra's loop (untested runtime spread, S8, and the JSON text still travels the answer channel into memory and spans before any object gate); tools on the structured path (a tool loop would re-implement Mastra's agent loop; out of scope, documented as "structured calls make one model call with no tools").

## Before → after

### B/A-P1. Leg write at an entry boundary (`fenced-workflows-d1.ts` `#persistUnlessSettled`)

Superseded by D-REV-2 items 1 and 2: the boundary write stamps `pause.honoringAt` in the upsert (no `pause_pending` read-back), and the `canceled` write of a pausing leg is a compare-and-set that stores `paused`. The "After" below stands only for the boundary predicate and the `onPauseBoundary` scope callback.

Before: the upsert returns `workflow_name`; a written row returns; nothing reads the stored lifecycle back.

After: the upsert `RETURNING` adds `json_type(snapshot, '$.requestContext."flowsafe.runLifecycle".pause') = 'object' AND json_type(snapshot, '$.requestContext."flowsafe.runLifecycle".pause.pausedAt') IS NULL AS pause_pending`. When the write landed, the leg scope (`ownRun`) exists, `pause_pending = 1` and `isEntryBoundarySnapshot(args.snapshot)` holds, the storage calls `ownRun.onPauseBoundary?.()` (a new optional `StoredRunScope` member the runtime sets in `#inStoredRunScope`). The runtime's callback aborts `active.run.abortController` with `pauseLegAbortReason()` (a new `AbortError` whose cause is named `RunPausedError`) and records `active.pauseAtBoundary = true`. It never aborts `legAbort` (that signal reaches step code). A write that is not a boundary, or with no pending pause, behaves exactly as today. The merge SQL keeps a stored `pause` like a stored `transitionIntent`: a same-revision write without `pause` takes the stored one (extend `lifecycleMergeSql` with a `'stored pause'` arm, before → after in the checkpoint).

### B/A-P2. Leg outcome `canceled` with a pause abort (`runtime.ts` start and resume and the new restart)

Superseded by D-REV-2 items 2–4: `#commitPause` runs only when the workflow skipped the `canceled` write, and its failure leaves a `running` row with `honoringAt` that the wake turns into `paused` (never `failed`, never Mastra `canceled`).

Before: after `executionPromise` resolves, `#throwIfSettledLeg` then `#reconcileTerminalState` (`runtime.ts:2006-2020`, `:2199-2211`); a `canceled` result is turned into `cancelled`/`timed_out` only with a recorded intent.

After: when `active.pauseAtBoundary` is true and the result status is `canceled`, the runtime calls `#commitPause(workflowId, runId, source)` instead: under the lifecycle lock, read the row; if a `transitionIntent` or `terminal` is present, the terminate wins (fall through to today's path); otherwise write the paused snapshot (D-P4) with `replaceSnapshot` against the row read, retrying with `#retryOnRowChange`. The returned summary has status `paused`. If the leg ended `success`, `failed` or `suspended` before the abort was observed (the boundary was the last entry), the pause intent stays pending and the summary reports `pauseRequestedAt`; a `suspended` run honors it on its next resume leg, a terminal run's intent is cleared by the terminal write.

### B/A-P3. `parseRunLifecycle` (`run-lifecycle.ts:521-561`)

Before: rebuilds `version`, `revision`, `deadlineAt`, settling markers, `economicOperations`, `scheduleDispatch`, `transitionIntent`, `terminal`.

After: also `pause` through a new `pause(value)` validator (requestedAt and pausedAt valid times, `requestedBy` a valid principal, `reason` 1–500 characters, `generation` a positive safe integer), throwing `stored run lifecycle is malformed` on any violation. `pause` is not a settling marker.

### B/A-Q1. Approval create with an intent (`d1-store.ts` create)

Before: one `INSERT … SELECT … WHERE <fence>`; `changes() === 0` throws "terminating or terminal".

After, when the store is configured with notification intents: `database.batch([insertApproval, insertIntent])` where `insertIntent` is `INSERT INTO flowsafe_human_notification_intents (...) SELECT ... WHERE changes() = 1 AND EXISTS (SELECT 1 FROM flowsafe_approvals WHERE id = ?)`. The `UNIQUE` retry path re-issues the same batch. Without the option, unchanged.

### B/A-C1. DO `/terminate` (`durable-object.ts:3180-3261`)

Superseded by D-REV-8 and D-REV-9 where they differ: the cascade's child calls run in parallel with a 25 s bound, and a best-effort cascade also follows every other parent end.

Before: `cancelActiveExecution` → lock → `terminateAsPrincipal` → `#finalizeTerminal` → settle remote steps → reconcile deadlines → broadcast.

After: `cancelActiveExecution` → lock → `#cascadeChildren(workflowId, runId, 'cancelled')` (D-C9; returns when every ledger row is terminal, refused or indeterminate) → `terminateAsPrincipal` → `#finalizeTerminal` → … unchanged. `/deadline` the same with `timed_out`, inside its `casMatched` branch. With no ledger rows the cascade is one indexed `SELECT` and returns.

## Public API

All additions are optional unless stated. Semver: minor for each release (pre-1.0 policy, `docs/api-reference.md` Compatibility policy).

W2b-R1 (`@proofoftech/flowsafe`):

```ts
// do-runner
interface RunSummary {
  pauseRequestedAt?: number;
  pausedAt?: number;
  pausedBy?: { kind: ExecutionPrincipalKind; id: string };
  pauseReason?: string;
  pauseGeneration?: number;
  suspensionKinds?: Record<string, 'timer' | 'question' | 'children'>;
}
type RunLeg =
  | { kind: 'start' }
  | { kind: 'resume'; step?: string | string[]; suspendedAt?: number; resumeCount?: number }
  | { kind: 'restart' }; // widened (D-P8)
class RunnerRuntime {
  requestPause(workflowId: string, runId: string, principal: RunLifecyclePrincipal,
    options: { reason: string }): Promise<RunSummary>;
  resumePaused(workflowId: string, runId: string, principal: RunLifecyclePrincipal,
    options: { expectedGeneration: number; legAbort?: AbortController }): Promise<RunSummary>;
}
class RunNotPausedError extends DoStatusError {}        // 409 RUN_NOT_PAUSED
class PauseGenerationStaleError extends DoStatusError {} // 409 PAUSE_GENERATION_STALE
class PauseConflictError extends DoStatusError {}        // 409 PAUSE_CONFLICT
class PauseUnsupportedError extends DoStatusError {}     // 409 PAUSE_UNSUPPORTED
// do-runner/constants
const SUSPENSION_QUESTION_PAYLOAD_KEY = 'flowsafe.question';
const QUESTION_ANSWER_RESUME_KEY = 'flowsafe.questionAnswer';
function questionSuspendPayload(input: { questionId: string; schema: AnswerSchema; deadlineMs?: number }): Record<string, unknown>;
function isQuestionAnswerResumeData(value: unknown): value is QuestionAnswerResumeData;
// host-kit
interface RunRouterOptions {
  pause?(workflowId: string, runId: string, principal: ExecutionPrincipal, body: { reason: string }): Promise<RunSummary>;
  resumePaused?(workflowId: string, runId: string, principal: ExecutionPrincipal, body: { expectedGeneration: number }): Promise<RunSummary>;
}
// approval-api
type AnswerSchema = { version: 1; fields: AnswerField[] };
type AnswerField =
  | { kind: 'choice'; id: string; label: string; required: boolean; multiple: boolean;
      options: { id: string; label: string }[]; minSelected?: number; maxSelected?: number }
  | { kind: 'text'; id: string; label: string; required: boolean; minLength?: number; maxLength?: number }
  | { kind: 'number'; id: string; label: string; required: boolean; min?: number; max?: number; integer?: boolean }
  | { kind: 'boolean'; id: string; label: string; required: boolean };
type AnswerValues = Record<string, string | string[] | number | boolean>;
function validateAnswerSchema(value: unknown): AnswerSchema;            // throws InvalidAnswerSchemaError
function validateAnswers(schema: AnswerSchema, answers: unknown): AnswerValues; // throws AnswersInvalidError { fieldIds }
function answerSchemaToJsonSchema(schema: AnswerSchema): Record<string, unknown>;
interface CreateApprovalInput { answersSchema?: AnswerSchema }           // trusted paths only
interface ApprovalRecord { answersSchema?: AnswerSchema; answers?: AnswerValues; deliveryState?: 'pending' | 'delivered' | 'failed' }
// ApprovalService.decide input: { decision; comment?; answers?: unknown }
interface ApprovalDatabase { batch?(statements: ApprovalPreparedStatement[]): Promise<unknown[]> }
interface HumanNotificationIntent { id: string; recordKind: 'approval' | 'question'; recordId: string;
  event: 'created' | 'escalated'; state: 'pending' | 'delivered' | 'failed'; attempts: number }
type HumanNotificationDeliver = (intent: HumanNotificationIntent, record: ApprovalRecord | QuestionRecord)
  => Promise<'delivered' | 'retry'>;
// questions (new module do-runner/questions.ts, exported from do-runner and host-kit)
interface QuestionRecord { workflowId: string; runId: string; questionId: string; stepKey: string;
  suspendedAt: number; resumeCount: number; schema: AnswerSchema;
  state: 'open' | 'answered' | 'expired' | 'superseded'; answers?: AnswerValues;
  answeredBy?: { kind: ExecutionPrincipalKind; id: string }; deliveryState?: 'pending' | 'delivered' | 'failed';
  createdAt: string; updatedAt: string }
type AuthorizeAnswer = (question: QuestionRecord | { workflowId: string; runId: string; questionId: string; state: 'not-open' },
  principal: ExecutionPrincipal) => boolean | Promise<boolean>;
// Worker: POST /runs/:workflowId/:runId/questions/:questionId/answer  { answers, idempotencyKey }
//         GET  /runs/:workflowId/:runId/questions[/:questionId]
// createFlowsafeWorker options: humanNotifications?: { deliver: (env) => HumanNotificationDeliver },
//   authorizeAnswer?: (env) => AuthorizeAnswer, maintenance.humanNotificationIntervalMs?
```

W2b-R2 (`@proofoftech/flowsafe`):

```ts
interface RunSummary { parentWorkflowId?: string; parentRunId?: string; rootWorkflowId?: string; rootRunId?: string; depth?: number }
const RUN_LINEAGE_CONTEXT_KEY = 'flowsafe.runLineage';
const SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY = 'flowsafe.awaitChildren';
const CHILDREN_RESUME_KEY = 'flowsafe.children';
function childRuns(): {
  start(request: { workflowId: string; version?: string; inputData: unknown; key: string;
    deadlineMs?: number; requestContext?: Record<string, unknown> }): Promise<{ key: string; runId: string; existing: boolean }>;
  awaitChildren(keys: string[], options: { mode: 'all' | 'any'; timeoutMs: number }): Record<string, unknown>;
};
type RunLeg = ... | { kind: 'start'; parent?: ChildRunParent };   // parent present only on a child start
interface ChildRunParent { workflowId: string; runId: string; rootRunId: string; depth: number; key: string }
class ChildRunRefusedError extends Error { code: 'DEPTH_EXCEEDED' | 'CHILD_LIMIT_EXCEEDED' | 'HOST_REFUSED' | 'VERSION_UNAVAILABLE' | 'CHILD_KEY_CONFLICT' }
// DurableObjectRunner hooks: childRunTopology(env), beforeStartChild(env)(parent, request), workflowVersion(env)(workflowId)
// RunnerRuntimeOptions: childRuns?: { maxDepth?: number; maxChildrenPerRun?: number }
```

W2b-R3:

#### Public API for ask 4

```ts
// @proofoftech/breakwater (agent)
interface GuardedStructuredOutputOptions { maxSchemaBytes?: number; maxSchemaDepth?: number; maxObjectBytes?: number; maxRepairs?: number }
// createGuardedAgent options gain: structuredOutput?: GuardedStructuredOutputOptions
interface GuardedAgentCallOptions { structuredOutput?: { schema: z.ZodType } } // accepted only on agents built with the option
type GuardedAgentHostProtocol =
  | { readonly version: 1; readonly supportsDurableStructuredOutput: false }
  | { readonly version: 2; readonly supportsDurableStructuredOutput: true };
// generate(messages, { ..., structuredOutput }) → Promise<GuardedObjectOutput<T>>
interface GuardedObjectOutput<T> { object: T; schemaDigest: string; objectDigest: string; repairs: number }
// stream(messages, { ..., structuredOutput }) → Promise<GuardedObjectStream<T>>
interface GuardedObjectStream<T> { object: Promise<T>; fullStream: ReadableStream<{ type: 'object-result'; object: T } | { type: 'finish' } | { type: 'error'; error: { code: string } }> }
class GuardedStructuredOutputRefusedError extends Error { readonly policy: string; readonly channel: 'object' | 'answer' }
class GuardedStructuredOutputInvalidError extends Error { readonly issuePaths: string[] }
// @proofoftech/breakwater (policy-engine)
class PolicyEngine {
  evaluateOutputValue(input: { value: unknown; requestContext?: RequestContext; actor: Actor | null }):
    Promise<{ outcome: 'allowed' } | { outcome: 'denied'; policy: string; channel: OutputChannel } | { outcome: 'error' }>;
}
// @proofoftech/flowsafe (agent-runner)
class FlowsafeDurableAgent {
  generateObjectDurably<T>(messages: MessageListInput, options: { runId: string; requestContext: RequestContext;
    memory?: unknown; abortSignal?: AbortSignal; structuredOutput: { schema: z.ZodType<T> } }): Promise<{ object: T; summary: RunSummary }>;
}
const GUARDED_OBJECT_WORKFLOW_ID = 'flowsafe-guarded-object';
```

Audit events (Breakwater): `agent.output.object` with `decision` `allowed | denied | error`, `detail: { policy?, channel, schemaDigest, objectDigest, repairs }` — digests, never the value.

Public API revisions (binding; from the D-REV entries, override the blocks above where they differ):

```ts
// R1
interface RunSummary { pauseGeneration?: number }                      // projected and allowlisted (D-REV-20)
// requestPause options: { reason: string; holdsSchedule?: boolean }   // D-REV-21
class PauseInProgressError extends DoStatusError {}                    // 409 PAUSE_IN_PROGRESS (D-REV-2)
class PauseHoldsScheduleError extends DoStatusError {}                 // 409 PAUSE_HOLDS_SCHEDULE (D-REV-21)
// PauseUnsupportedError reasons: agent target | suspended inside foreach | storage cannot honor a pause
function isPausedLegFinish(requestContext: RequestContext): boolean;   // D-REV-3; 'flowsafe.legOutcome' reserved
const SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY = 'flowsafe.answersSchema'; // D-REV-22
type HumanNotificationDeliver = (intent: HumanNotificationIntent, record: ApprovalRecord | QuestionRecord,
  signal: AbortSignal) => Promise<'delivered' | 'retry'>;              // at-least-once; dedupe on intent.id (D-REV-17)
// createFlowsafeWorker: authorizeAnswer absent → every answer 403 ANSWER_AUTHORIZATION_UNCONFIGURED (D-REV-16)
// R2
interface ChildRunParent { workflowId: string; runId: string; rootRunId: string; depth: number; key: string;
  runRequester?: RunRequester }                                        // D-REV-5 (RunRequester from wave 2a)
// childRuns().start(request) — key is run-scoped (D-REV-10); childRuns().result(key): Promise<RunSummary> (D-REV-23)
// R3
interface GuardedObjectOutput<T> { usage?: LanguageModelUsage }        // D-REV-11
function createGuardedObjectWorkflow<T>(options: { workflowId: string; agentId: string; schema: z.ZodType<T> }): AnyWorkflow; // D-REV-12
// FlowsafeDurableAgent.generateObjectDurably is withdrawn (D-REV-12)
```

Breaking notes: none removes or renames an export. Widened types that an exhaustive consumer may need to handle: `RunLeg` (`restart`, `parent`), `paused` now reachable on Flowsafe runs, approval decide input, `suspensionKinds`. Each changeset states them.

## Reuse map

| Need | Reuse | Path |
| --- | --- | --- |
| Lifecycle intent write with CAS | `#persistIntent`, `patchLifecycleRow`, `advanceLifecycle` | `do-runner/runtime.ts:3827-3866`, `do-runner/fenced-workflows-d1.ts:555-615`, `do-runner/run-lifecycle.ts:302-312` |
| Leg write merge of stored intents | `lifecycleMergeSql`, `UPSERT_SNAPSHOT_SQL` | `do-runner/fenced-workflows-d1.ts:742-773` |
| Leg scope through AsyncLocalStorage | `#storedRuns`, `withStoredRun`, `#inStoredRunScope` | `fenced-workflows-d1.ts:1283-1284`, `fenced-workflow-capability.ts:168-175`, `runtime.ts:3359` |
| Abort a leg | `#abortLeg`, `legAbortReason`, `terminalLegAbortReason` | `runtime.ts:3318-3333`, `run-lifecycle.ts:35-51` |
| Leg marker, touch, interrupted settlement | `#withLeg`, `#registerLeg` | `durable-object.ts:2332-2375`, `runtime.ts:3287-3309` |
| Exact-row CAS for a status rewrite | `replaceSnapshot`, `#retryOnRowChange`, `#transitionTerminalLocked` | `runtime.ts:2474-2638` |
| Coded 409 shape | `RunNotSuspendedError` (`reason = { code }`) | `runtime.ts:181-191` |
| Reserved payload key and derived summary list | `suspensionTimerSteps`, `#withSuspensionTimers` | `suspension-deadline.ts:539-554`, `durable-object.ts:1410-1432` |
| Deadline alarm resume | `#resumeDueSuspensionDeadline`, `suspensionTimeoutResumeData` | `durable-object.ts:1741-1858`, `suspension-deadline.ts:556-584` |
| Bridge skip of run-object-owned suspensions | the timer filter in `queueApprovalForSuspension` | `host-kit/approval-bridge.ts:159-164` |
| Atomic record plus intent | two-statement batch with `WHERE changes() = 1` | `signals/notifications-d1.ts:924-957` |
| Retry bounds and backoff | `DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS`, retry formula | `signals/notification-dispatch.ts:41-43`, `:438-499` |
| Injected maintenance duty | `INJECTED_TICK_DUTIES`, `MaintenanceDuty`, fence idle | `host-kit/flowsafe-worker.ts:819-880`, `schedules/tick.ts:1792-1815` |
| Additive approval columns | `createApprovalSchema` ALTER loop | `approval-api/d1-store.ts:487-541` |
| Approval audit events | `#record(actor, action, resource, decision, detail)` | `approval-api/service.ts:1082-1111` |
| Resume with fingerprint | `expectedSuspensionFor`, `resumeViaRuntime` | `approval-api/grants.ts:263-311` |
| Reserved context check | `assertNoReservedExecutionContext` | `do-runner/execution-context.ts:94-102` |
| DO-to-DO addressing | `createDoRunTopology` | `host-kit/do-run-topology.ts:142-349` |
| Host hook on the DO | `workflowRemoteSteps(env, runtime)` | `durable-object.ts:469-476` |
| Table census and inventory category | `FLOWSAFE_TABLES`, `INVENTORY_CATEGORY_DESCRIPTORS`, `#queryFor` | `do-runner/inventory.ts` |
| Public summary allowlist | `publicRunSummary` key list and checks | `host-kit/do-response.ts:236-300` |

## Out of scope

- **`@proofoftech/fleet-control`.** Not in this repository (D-R3).
- **Pause inside a top-level entry** (inside a `parallel`, loop, nested workflow or agent loop). D-P3; a finer boundary needs engine hooks Mastra 1.73.0 does not expose.
- **Pause of agent-target runs and agent threads.** D-P3.
- **Named-signal waits for workflow runs.** Flowsafe has none; questions cover the typed-answer use.
- **Arbitrary JSON Schema for answers.** D-A1.
- **Using the agent inbox (`createNotificationOnce`) for human notifications.** D-N1.
- **Re-evaluating an interrupted structured-output step.** D-S6.
- **`docs/proposals/durable-result-gate.md` text-output gate.** D-S9 lists what this plan supersedes and what stays open.
- **`docs/proposals/model-gateway-policy.md` remaining items: provider allowlist, D1 spend budget, model-endpoint egress check, quality scoring.** None touches the pre-persistence seam: they are pre-call admission checks or post-call scoring with no persistence ordering. CP-S1 updates only the "Output schema validation" row to shipped.
- **Child runs of agent targets.** `childRuns().start` accepts workflow targets only in this release; an agent target is `HOST_REFUSED` with a fixed message.

## Verification

CI on every pull request to `dev`: workflow `.github/workflows/ci.yml`, job
`verify-core` (Install, `.github` checks, Lint, Typecheck, Test, Build, Node
tools, docs checks, API docs, release order and invocation checks, packed
Breakwater and Flowsafe surfaces, signals client export, react-18 typecheck,
React Doctor, `spike:verify`) gated by the aggregate job `verify`; job
`mastra-compat` re-runs both packages against the newest Mastra 1.x and is
non-blocking (its repeated wave 1 failure is a tracked release investigation).
Every test below runs in `verify-core`'s `Test` step. No checkpoint needs a
command CI does not run.

Risk lane (independent risk review before merge, beyond CI): CP-P1 and CP-P2
(cancellation and leg abort, lifecycle compare-and-set, fence), CP-A1
(authorization of decisions, trusted-only create field), CP-N1 (atomic writes
next to approval records), CP-Q1 and CP-Q2 (who may answer, exactly-once
resume), CP-C2 (start authority, reserved context, owner), CP-C4
(terminate/cancel cascade: data loss if a cascade ends the wrong run), CP-S1,
CP-S2 and CP-S3 (output confidentiality: a leak is the failure the ask exists
to prevent).

### Acceptance → test map

File paths are under `packages/<pkg>/src/` unless stated. Each line is a new
test that must pass in CI.

| Brief item | Test (file → what it asserts) |
| --- | --- |
| Pause: in-flight step completes, next does not start, `paused`; resume continues with no step repeated or skipped | `flowsafe: do-runner/durable-object.test.ts` (real `TestRunner`, three-step workflow whose step 2 holds on a `deferredSignal`): pause during step 2 → step 2 completes, step 3's execute spy is never called, summary `paused` with `pausedAt`; `resume-paused` → step 3 runs once, steps 1–2 spies stay at one call, `success` |
| Boundary predicate | `flowsafe: do-runner/fenced-workflows-d1.test.ts` → `isEntryBoundarySnapshot` true for an entry-end snapshot recorded from a real engine run, false for the step-start write, a suspended write and a nested-workflow inner write; `onPauseBoundary` called only when `pause_pending` |
| Pause on a run suspended on approval | `durable-object.test.ts` → suspended run, pause → summary `suspended` with `pauseRequestedAt`, approval record's `suspendedAt`/`resumeCount` unchanged; decide → resumed step completes, run `paused` at the next boundary; a second identical resume answers `RUN_NOT_SUSPENDED`/`SUSPENSION_CHANGED` and changes nothing |
| Idempotent pause, conflicting reason, stale generation | `runtime.test.ts` → same principal and reason twice: one lifecycle revision; other reason → `PAUSE_CONFLICT`; `resumePaused` with an old generation → `PAUSE_GENERATION_STALE`; not paused → `RUN_NOT_PAUSED`; intent cleared before honored → summary without pause fields |
| Deadline while paused → `timed_out`; terminate of paused → `cancelled` | `durable-object.test.ts` → `/deadline` and `/terminate` on a paused row end `timed_out`/`cancelled`, cleanup completes, pause fields cleared from the summary |
| Eviction between request and boundary, and between pause and resume | `durable-object.test.ts` → a fresh runtime over the same D1 after the intent write still honors it; a fresh runtime over a paused row resumes with `restart` from the next entry |
| Fence | `runtime.test.ts` → `requestPause` succeeds under `migration-locked`; `resumePaused` refused with `ExecutionFencedError` under `migration-locked`; paused run listed in `runs` by `inventory.test.ts` |
| Agent target refused | `runtime.test.ts` → agent-target run → `PAUSE_UNSUPPORTED` |
| Router | `host-kit/run-router.test.ts` → `POST …/pause` and `…/resume-paused` apply the ownership 404, role 403 and `allowedRoles` 403 like resume; body validation 400 |
| Distinct outcomes on reads and stream | `durable-object.test.ts` → WebSocket frames and `GET` for `cancelled`, `timed_out`, `paused`, and suspended-with-`pauseRequestedAt` differ in `status` or fields |
| Question: valid, invalid, partial, unknown option | `do-runner/questions.test.ts` → valid answer resumes once with `flowsafe.questionAnswer`; missing required, unknown option id, out-of-bounds text/number → 400 `ANSWERS_INVALID` with field ids, record stays `open` |
| Two concurrent valid answers; replay | same file → one `answered`, the other 409 `already_answered`; same answer with same idempotency key → stored result, resume spy called once |
| Answer before suspension; after expiry | same file → early answer retained, applied when the question opens; invalid early answer discarded with `question.early-answer` denied audit; answer after expiry → 409 `QUESTION_NOT_OPEN` |
| Restart between answer persistence and resume | `durable-object.test.ts` → answer written, resume throws once (injected), fresh runtime wake resumes exactly once |
| Stale fingerprint | same → a record bound to an older `resumeCount` cannot resume (`SUSPENSION_CHANGED`), state `superseded` |
| Answers never in reserved context keys | `questions.test.ts` → resumed step's request context has no answer key; `flowsafe.questionAnswer` in a public resume body → 400 |
| `authorizeAnswer` decides | `host-kit/flowsafe-worker.test.ts` → refusal → 403, record unchanged; hook receives the record |
| Bridges skip questions and children awaits | `host-kit/approval-bridge.test.ts` → summary with `suspensionKinds` `question`/`children` files no approval; timer behaviour unchanged |
| Notifications: kill after insert, before delivery | `approval-api/human-notifications.test.ts` → batch committed, deliver never called; next drain delivers once |
| Retry to bound then `failed`; escalation has its own intent; duplicate create one intent | same file → 10 attempts with backoff then `failed`; `sweepSLA` writes `escalated` intent; second create of the same suspension → one intent |
| Intent and record succeed or fail together | same file → injected failure of the second batch statement in a test D1 (`test-support/sqlite.ts`) leaves neither row |
| Approval answers | `approval-api/service.test.ts` → approve with valid answers (stored, in resume data); invalid → 400, decision not recorded; reject with answers; replay; two concurrent decisions with different answers → one wins; audit has `answerFieldIds`, no values; no schema + answers → 400 `ANSWERS_NOT_ACCEPTED` |
| Child: restart parent between child start and completion | `do-runner/child-runs.test.ts` (two run objects over one D1) → one child row, one child run, parent resumes once |
| Same key twice; key with other input; later visit | same → one child; `CHILD_KEY_CONFLICT`; looped step gets a distinct run id |
| Join `all`/`any`, one fails, one times out, finished before await | same → outcomes map per key; `any` resumes on first terminal; timeout envelope plus known outcomes |
| Cancel root, three deep; race with child completion | `durable-object.test.ts` → every descendant terminal before the root's terminal row exists (spy on `terminateAsPrincipal` order); a child completing during the cascade ends with one terminal status |
| Parent deadline clamps; expired parent → subtree `timed_out` | `child-runs.test.ts` |
| Depth cap, child cap, `beforeStartChild` refusal | same → typed `ChildRunRefusedError`, no child row in the snapshot table, ledger `refused` |
| Lineage on reads; survives suspend, resume, eviction | `runtime.test.ts`, `host-kit/run-router.test.ts`, stream-inspection test → fields present; pre-release snapshot reads as root |
| Reserved keys refused; no parent context copied | `child-runs.test.ts` → `requestContext` with `flowsafe.runLineage` or `breakwater.*` → refused; child context has no parent-only key |
| Census | `do-runner/mastra-schema-guard.test.ts` → new tables mapped; `child-runs` category in `INVENTORY_CATEGORIES` |
| Structured output | see the ask 4 rows below |
| Review revisions | the tests listed per checkpoint under "Checkpoint revisions" in Checkpoints are part of this map; the "Notifications: kill after insert" row reads "delivers once when nothing crashes after `deliver`, and redelivers the same `id` after such a crash" (D-REV-17); the ask 4 "Durable restart points" and "Flowsafe refuses v2" rows run against `createGuardedObjectWorkflow` in a run-object test host (D-REV-12) |

#### Ask 4 test map

| Brief item | Test |
| --- | --- |
| Rejected object leaves no trace in any store, `generate()` and `stream()` | `breakwater: agent/structured-output.test.ts` with a deterministic mock model emitting a unique marker inside the object, a recording memory (`saveMessages`, `updateResource`), a recording observability exporter, and a recording audit sink: denial → no recorded write, span, stream part or audit field contains any substring of the object; `stream()` emits only `error`. Flowsafe counterpart in `flowsafe: agent-runner/guarded-object.test.ts` also reads the raw D1 snapshot rows |
| Allowed object returned once, saved once | same file → returned `object` deep-equals the validated value; memory holds exactly one assistant message carrying it; audit `allowed` carries digests only |
| Object-only policy accepted on the new path, refused without it | `agent/agent.test.ts` → construction with `structuredOutput` and an object-only policy succeeds; without the option the existing refusal stands |
| Answer-only policy also sees the object | `structured-output.test.ts` → an answer-only deny pattern matching a value inside the object refuses the call |
| Zero, one, exhausted repairs; each repair through input and output gates | same file → spy on input policy calls counts one per attempt; exhausted → `GuardedStructuredOutputInvalidError` with paths only |
| Injection text tries to change schema, widen tools, raise repair bound | same file → model output containing such instructions and a repair prompt asking for more attempts: bounds and schema digest unchanged, model called at most `1 + maxRepairs` times, no tool passed to the model |
| Bounds | same file → schema over `maxSchemaBytes`/`maxSchemaDepth` refused before the model call; object over `maxObjectBytes` refused without evaluation; construction above a ceiling throws |
| Durable restart points | `flowsafe: agent-runner/guarded-object.test.ts` → crash before evaluation (model mock holds): run `failed`/`INTERRUPTED`, snapshot has no object; crash after evaluation before the entry-end write: same; after the write: `success` with the object, read once |
| Old guarded agents and callers unchanged | existing `structuredOutput` refusal tests in `agent.test.ts` and `durable-agent-runner.test.ts` stay green; a v1 agent's protocol object is unchanged (deep-equal snapshot) |
| No raw Agent escape | `agent.test.ts` → the handle exposes no model, processor or structured-output override other than the new call option; `structuredOutput` with any key besides `schema` refused |
| Flowsafe refuses v2 below the floor, accepts at it | `durable-agent-runner.test.ts` → protocol detection accepts v2 only with `generateObjectDurably`; `stream(…, { structuredOutput })` still refused with the new reason |

## Checkpoints

Each checkpoint is one writer, one worktree from `origin/dev`, one branch,
one pull request to `dev`, one changeset. Writer-facing rule repeated in
each: **Public repository: never name the requesting host, its products,
tenants, organizations, runs, intents, invocations, accounts, URLs, incident
dates or secrets in code, comments, tests, changesets, commits or pull
request text; say "a host" or "a consumer".**

Order and parallelism (parallel-safe means no shared file):

- Lane A (run lifecycle): CP-K1 → CP-P1 → CP-P2. CP-K1 is small and merges first because CP-P1, CP-Q1 and CP-C3 touch the same summary projection.
- Lane B (approvals): CP-A1 → CP-N1. Parallel-safe with lane A (approval-api only) except CP-N1's `host-kit/flowsafe-worker.ts` duty, which no lane A checkpoint touches.
- CP-Q1 after CP-K1, CP-A1 and CP-N1 merge; CP-Q2 after CP-Q1 and CP-P2 (both touch `durable-object.ts`' alarm path).
- Lane C (child runs): CP-C1 → CP-C2 → CP-C3 → CP-C4, starting after CP-P2 and CP-Q2 merge (shared `runtime.ts`, `durable-object.ts`, `do-response.ts`). CP-C1 may be written earlier and rebased.
- Lane S (structured output): CP-S1 → CP-S2 (Breakwater only) and CP-S3 (Flowsafe `agent-runner/` only) after CP-S1. Parallel-safe with every other lane.

Superseded by D-REV-6 for merging: the lanes above describe writing order and file conflicts only. A checkpoint merges into `dev` only when its release is open (the previous release promoted to `main`); writers of later releases keep their branches CI-green and rebase when their release opens. CP-S3 also touches `do-runner/` only through `createGuardedObjectWorkflow`'s registration (D-REV-12), still no file of lanes A–C.

#### Checkpoint revisions (binding, from the D-REV entries)

Each line adds to the checkpoint's files, tests and changeset below; where it conflicts, it wins. The public-repository rule applies to every line.

- **CP-K1:** changeset adds the D-REV-19 deployment and downgrade rule for question and children-await suspensions.
- **CP-P1:** files add `do-runner/run-terminal-state.ts` (D-REV-1), `do-runner/execution-context.ts` (`flowsafe.legOutcome` reserved, D-REV-3), and the `settleInterruptedRun` honoring branch in `runtime.ts` (D-REV-2 item 4); the storage work is D-REV-2 items 1–2, not the `pause_pending` read-back; honoring is gated per leg (D-REV-4); refusals `PAUSE_UNSUPPORTED` for `foreach` suspensions and unfenced storage (D-REV-4, D-REV-25) and `PAUSE_HOLDS_SCHEDULE` (D-REV-21); `pauseGeneration` in the allowlist (D-REV-20); export `isPausedLegFinish`. Tests add: alarm past `RUN_LEG_SILENT_MS` on a paused row stays `paused`; failure injected into the `canceled` compare-and-set and an eviction after the honoring stamp each end `paused` after the wake, never `canceled` or `failed`; a workflow whose `shouldPersistSnapshot` skips `canceled` still pauses; `onFinish` spy (D-REV-3); `foreach` refusal and deterministic pending intent (D-REV-4); unfenced storage refusal; scheduled run without and with `holdsSchedule`; a terminate racing the honoring stamp ends `cancelled`. Changeset adds the `onFinish`/span sentence (D-REV-3), the `foreach` and unfenced-storage narrowing, and the `holdsSchedule` rule.
- **CP-P2:** provenance per D-REV-7 (through wave 2a's resume provenance build); `PAUSE_IN_PROGRESS` (D-REV-2 item 5). Tests add the `runRequester`/`onBehalfOf` case of D-REV-7 and `resume-paused` during honoring.
- **CP-A1:** files add `host-kit/approval-bridge.ts` and the `flowsafe.answersSchema` constant (D-REV-22); validator rules and bounds per D-REV-24. Tests add each closure refusal and a bridged approval created with `answersSchema` from the payload, and one with an invalid payload schema (filed without answers, audited).
- **CP-N1:** column `claimed_until`, claim compare-and-set, 25 per tick, 10 s `AbortSignal`, intent `id` as idempotency key (D-REV-17); retention of intents in `approval-api/retention.ts` (D-REV-18). Tests add the crash-after-`deliver` redelivery with the same `id`, a hung `deliver` timing out as `retry`, the per-tick cap, purge of delivered/failed intents and of intents whose record is gone. Changeset states at-least-once delivery and deduplication by `id`.
- **CP-Q1:** record opening per D-REV-14 (in `#withLeg` before the marker clears, and in reconciliation); route gates and the fail-closed default per D-REV-16. Tests add eviction between the suspended snapshot and the record write (record and intent exist after the wake), an answer arriving in that window (applied, not stored as early), and `ANSWER_AUTHORIZATION_UNCONFIGURED`.
- **CP-Q2:** files add `do-runner/inventory.ts`, `do-runner/d1-storage.ts` and `do-runner/mastra-schema-guard.test.ts` (D-REV-18); expiry compare-and-set per D-REV-15; early-answer caps and id rule per D-REV-18. Tests add answer-versus-deadline in both orders and `EARLY_ANSWER_LIMIT`.
- **CP-C1:** ledger primary key `(parent_workflow_id, parent_run_id, child_key)` (D-REV-10); `outcome` bound (D-REV-23); retention keeps `indeterminate` rows (D-REV-9).
- **CP-C2:** owner, requester and `runRequester` per D-REV-5; run-scoped keys per D-REV-10; `childRuns().result(key)` (D-REV-23). Tests add a start after an approval decision (no owner mismatch, root `onBehalfOf` on the child's approval) and the same key from a re-run `execute` after resume returning the existing child. Changeset states the per-iteration key narrowing. Carried from wave 2a CP-R1a's risk lane (29 Nov 2026): `stampDeploymentIdentityRequest` forwards `x-flowsafe-run-requester` unstripped; the child start strips any inbound copy of that header and sets the child's requester only from the parent run's stored provenance, with a test that a header on the parent's inbound request does not reach the child.
- **CP-C3:** `/child-settled` lock rule and notice sending per D-REV-8; retry bounds per D-REV-9; outcome bound per D-REV-23. Tests add a child result over 16 KiB (parent resumes with `resultOmitted`, `result(key)` reads it) and a parent purged while a child's notice is owed (retry ends on `404`).
- **CP-C4:** parallel calls with the 25 s bound (D-REV-8); cascade after every parent end and bounded retries (D-REV-9). Tests add a cascade with one hanging child (marked `indeterminate` after the bound, parent commits, alarm retries), a parent ending `success` with a running child (child ends `cancelled`), and the 24-hour retry abandonment.
- **CP-S1:** construction refusal with application processors, text-only parts, guarded memory resolution, `usage` (D-REV-11); changeset adds the no-trace-span sentence and the D-REV-26 provider note.
- **CP-S2:** memory save through the guarded `getMemory` (D-REV-11).
- **CP-S3:** replaced by D-REV-12 and D-REV-13: files are new `agent-runner/guarded-object-workflow.ts` (`createGuardedObjectWorkflow`), `agent-runner/durable-agent-runner.ts` (refusal reason text only), `agent-runner/index.ts`, `packages/flowsafe/package.json` (peer floor); tests run the workflow in a `DurableObjectRunner` test host and drive the crash through the run object's alarm. Changeset: "`createGuardedObjectWorkflow({ workflowId, agentId, schema })` builds a one-step workflow that runs a guarded structured-output call as a durable run in the run object; the run stores only the object Breakwater's policies allowed, saves nothing to thread memory, and an interrupted call fails as `INTERRUPTED` and stores no object (an audit event with digests only may exist for it). Requires `@proofoftech/breakwater` at the release's minor or later." PR: `feat(flowsafe): run guarded structured output as a durable workflow run`.

### CP-K1: Flowsafe-owned suspension kinds on the summary (R1)

- Package: `@proofoftech/flowsafe`. Risk lane: no. Parallel-safe: no (merges before CP-P1, CP-Q1).
- Files: new `do-runner/suspension-kinds.ts` (`suspensionKindsOf(summary, timers)`; reserved key constants `SUSPENSION_QUESTION_PAYLOAD_KEY`, `SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY` defined here and re-exported from `do-runner/constants.ts`), `do-runner/durable-object.ts` (`#withSuspensionTimers` also sets `suspensionKinds`), `do-runner/runtime.ts` (`RunSummary.suspensionKinds`), `host-kit/approval-bridge.ts` (skip `question`/`children`), `host-kit/do-response.ts` (allowlist and shape check), tests `suspension-kinds.test.ts`, `approval-bridge.test.ts`, `do-response.test.ts`; docs `docs/do-runner-design.md` (Timer suspensions section gains the kinds list).
- Implements: D-K1.
- Changeset `.changeset/flowsafe-suspension-kinds.md`: `"@proofoftech/flowsafe": minor` — "`RunSummary.suspensionKinds` names the suspended steps the run object resumes itself (`timer`, `question`, `children`). The approval bridges file no approval for them. A host with its own approval bridge must skip these kinds as it skips `suspensionTimers`."
- PR: `feat(flowsafe): list run-object-owned suspension kinds on the run summary`.

### CP-P1: Pause request and honoring at an entry boundary (R1)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: no (after CP-K1; CP-P2 builds on it).
- Files: `do-runner/run-lifecycle.ts` (`pause` field, parser, `pauseLegAbortReason`, `isPauseLegAbort`), `do-runner/fenced-workflows-d1.ts` (`RETURNING pause_pending`, `isEntryBoundarySnapshot`, `onPauseBoundary` on `StoredRunScope`, merge arm), `do-runner/fenced-workflow-capability.ts` (scope type), `do-runner/runtime.ts` (`requestPause`, `#commitPause`, outcome branch in start and resume, summary fields, error classes), `do-runner/durable-object.ts` (`POST /pause` internal route, broadcast), `host-kit/run-router.ts` (`pause` option and route), `host-kit/do-run-topology.ts` (`pause`), `host-kit/do-response.ts` (allowlist), `do-runner/index.ts` exports; tests in `runtime.test.ts`, `fenced-workflows-d1.test.ts`, `durable-object.test.ts`, `run-router.test.ts`; docs `docs/do-runner-design.md` (new "Pause a run" section under Runtime lifecycle, Run summary fields), `packages/flowsafe/README.md` lifecycle table.
- Implements: D-P1 to D-P6, D-P9, D-P10 (pause half), B/A-P1, B/A-P2, B/A-P3.
- Changeset `.changeset/flowsafe-cooperative-pause.md`: `"@proofoftech/flowsafe": minor` — "`POST /runs/:workflowId/:runId/pause` records a pause that a running workflow run honors after its current top-level step finishes; the run then reads `paused`, holds no execution, keeps its deadline, and can still be terminated. A suspended run keeps its suspension and approvals and pauses after its next step. Pause is refused for agent runs. `paused` now occurs on Flowsafe runs. Downgrade: resume or terminate paused runs first; an earlier version cannot resume them."
- PR: `feat(flowsafe): pause a workflow run at its next step boundary`.

### CP-P2: Resume a paused run (R1)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: no (after CP-P1).
- Files: `do-runner/runtime.ts` (`resumePaused`, restart leg, `RunLeg` `restart`), `do-runner/durable-object.ts` (`POST /resume-paused` through `#withLeg`), `host-kit/run-router.ts`, `host-kit/do-run-topology.ts`, `do-runner/init.ts` (provider type), tests as in the map (resume, eviction, fence, stale generation, terminate and deadline while paused, inventory); docs `docs/do-runner-design.md`.
- Implements: D-P7, D-P8, D-P10 (resume half).
- Changeset `.changeset/flowsafe-resume-paused.md`: `"@proofoftech/flowsafe": minor` — "`POST /runs/:workflowId/:runId/resume-paused` with `expectedGeneration` continues a paused run from its next step, or clears a pause that was not honored yet; a stale generation answers `409 PAUSE_GENERATION_STALE`. `requestContextForRun` providers receive a new leg kind, `restart`."
- PR: `feat(flowsafe): resume a paused run from its next step`.

### CP-A1: Answer schema and answer-carrying approval decisions (R1)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: yes with lane A.
- Files: new `approval-api/answer-schema.ts` (types, `validateAnswerSchema`, `validateAnswers`, `answerSchemaToJsonSchema`, errors), `approval-api/types.ts`, `approval-api/d1-store.ts` (columns, ALTER, decode, `PATCH_COLUMNS`), `approval-api/store.ts` (`ApprovalPatch.answers`), `approval-api/service.ts` (create stores schema, decide validates and records, audit field ids), `approval-api/router.ts` (decide and batch decide read `answers`; `answersSchema` in `TCB_ONLY_CREATE_FIELDS`), `approval-api/grants.ts` (`defaultResumeData`), `approval-api/index.ts`; tests `answer-schema.test.ts`, `service.test.ts`, `router.test.ts`, `d1-store.test.ts`; docs `docs/approval-system.md`, `approval-api/README.md`.
- Implements: D-A1, D-A2.
- Changeset `.changeset/flowsafe-approval-answers.md`: `"@proofoftech/flowsafe": minor` — "An approval created with `answersSchema` accepts `answers` on decide; Flowsafe validates them, records them with the decision, and passes them to the resumed step as `answers`. Audit events carry the answered field ids, never values. Adds columns `answers_schema` and `answers` to `flowsafe_approvals`."
- PR: `feat(flowsafe): carry validated answers on approval decisions`.

### CP-N1: Durable human-notification intents (R1)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: no (after CP-A1, same approval files).
- Files: new `approval-api/human-notifications.ts` (DDL, intent store, drain), `approval-api/d1-store.ts` (batch create, escalation batch), `approval-api/service.ts` (`sweepSLA` escalation intent; `deliveryState` on reads), `approval-api/types.ts`, `host-kit/flowsafe-worker.ts` (duty `humanNotification`, option, health fields), `host-kit/host-approval-service.ts`, `do-runner/inventory.ts` (`FLOWSAFE_TABLES` entry and `pending-human-notifications` work category); tests `human-notifications.test.ts`, `flowsafe-worker.test.ts`, `mastra-schema-guard.test.ts`; docs `docs/approval-system.md`, `docs/deployment-reference.md`.
- Implements: D-N1, B/A-Q1.
- Changeset `.changeset/flowsafe-human-notification-intents.md`: `"@proofoftech/flowsafe": minor` — "With `humanNotifications.deliver` configured, approval creation and SLA escalation write a notification intent in the same D1 transaction as the record, and a maintenance duty delivers it through the awaited host function with bounded retries; reads show `deliveryState`. The `notify` sink is unchanged. Adds table `flowsafe_human_notification_intents`; requires a database binding with `batch`."
- PR: `feat(flowsafe): write approval notification intents with the record and deliver them durably`.

### CP-Q1: Question suspension, record and answer route (R1)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: no (after CP-K1, CP-A1, CP-N1).
- Files: new `do-runner/questions.ts` (DDL, store, `answerQuestion`, `getQuestion`, `listQuestions`, `questionSuspendPayload`), `do-runner/durable-object.ts` (open records after a suspended leg, internal answer route, resume under `expectedSuspension`, refused resume key), `do-runner/constants.ts`, `host-kit/flowsafe-worker.ts` and `host-kit/run-router.ts` (answer and read routes, `authorizeAnswer`), `approval-api/human-notifications.ts` (question `created` intent), `do-runner/inventory.ts` (census, `open-questions` standing category), `do-runner/d1-storage.ts` (retention with the run); tests `questions.test.ts`, `durable-object.test.ts`, `flowsafe-worker.test.ts`; docs `docs/do-runner-design.md` (new "Question suspensions" section), `docs/approval-system.md` (questions are not approvals).
- Implements: D-Q1, D-Q4.
- Changeset `.changeset/flowsafe-question-suspension.md`: `"@proofoftech/flowsafe": minor` — "A step can suspend as a typed question (`questionSuspendPayload`). Flowsafe stores a question record bound to that suspension, validates answers against its schema, lets the host authorize who answers, and resumes the run once with the first valid answer. Adds table `flowsafe_questions`."
- PR: `feat(flowsafe): suspend a run on a typed question and resume it with a validated answer`.

### CP-Q2: Question expiry, early answers and recovery (R1)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: no (after CP-Q1 and CP-P2).
- Files: `do-runner/questions.ts` (early-answer table, supersede, expiry mapping), `do-runner/durable-object.ts` (alarm reconciliation of answered records, expiry from the timeout envelope), `do-runner/suspension-deadline.ts` (question steps arm their deadline without the timer marker and file no approval), tests per the map (expiry, early answer valid and invalid, restart between answer and resume, stale fingerprint); docs.
- Implements: D-Q2, D-Q3.
- Changeset `.changeset/flowsafe-question-recovery.md`: `"@proofoftech/flowsafe": minor` — "An answer that arrives before its question opens is kept and applied when the question opens; an expired question resumes the run with `answered: false`; a restart between storing an answer and resuming the run resumes it once. Adds table `flowsafe_question_early_answers`."
- PR: `feat(flowsafe): expire questions, keep early answers and resume answered questions after a restart`.

### CP-C1: Lineage and the child-run ledger (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: no. Parallel-safe: no (after CP-P2, CP-Q2).
- Files: new `do-runner/run-lineage.ts` (record type, parser, `RUN_LINEAGE_CONTEXT_KEY`), new `do-runner/child-run-ledger.ts` (DDL and store), `do-runner/execution-context.ts` (reserved key), `do-runner/runtime.ts` (summary projection), `host-kit/do-response.ts`, `do-runner/inventory.ts` (census, `child-runs` work category), `do-runner/d1-storage.ts` (retention), tests `run-lineage.test.ts`, `child-run-ledger.test.ts`, `mastra-schema-guard.test.ts`, `inventory.test.ts`.
- Implements: D-C1, D-C4.
- Changeset `.changeset/flowsafe-run-lineage.md`: `"@proofoftech/flowsafe": minor` — "Run summaries carry `rootRunId`, `rootWorkflowId` and `depth`, plus `parentRunId` and `parentWorkflowId` for child runs; runs stored before this version read as roots. Adds table `flowsafe_child_runs` and the `child-runs` drain category. `flowsafe.runLineage` is a reserved request-context key."
- PR: `feat(flowsafe): record run lineage and a child-run ledger`.

### CP-C2: Start a child run from a step (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: no (after CP-C1).
- Files: new `do-runner/child-runs.ts` (`childRuns()`, run-id derivation, caps, `ChildRunRefusedError`), `do-runner/runtime.ts` (leg scope exposes the parent leg; `RunLeg.parent`), `do-runner/durable-object.ts` (hooks `childRunTopology`, `beforeStartChild`, `workflowVersion`; child admission checks `cancel_requested_at` and version), `host-kit/do-run-topology.ts` (child start), `host-kit/flowsafe-worker.ts` (default hook wiring), tests `child-runs.test.ts`; docs `docs/do-runner-design.md` ("Child runs").
- Implements: D-C2, D-C3, D-C5, D-C6, D-C7.
- Changeset `.changeset/flowsafe-child-run-start.md`: `"@proofoftech/flowsafe": minor` — "A workflow step can start a child workflow run with `childRuns().start`, pinned to a host-checked version, idempotent per key and step visit, bounded by depth and per-parent caps and the host's `beforeStartChild`. The child's context comes from the host's provider for the child, which sees the parent in `leg.parent`; no parent context is copied."
- PR: `feat(flowsafe): start version-pinned child runs from a step`.

### CP-C3: Await children (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: no (after CP-C2).
- Files: `do-runner/child-runs.ts` (`awaitChildren`, outcome envelope), `do-runner/durable-object.ts` (`POST /child-settled`, owed-notification marker and retry, await evaluation after a suspended leg, on notification and on alarm, refused resume key), `do-runner/suspension-kinds.ts` (`children` kind), tests per the map (join modes, early finish, timeout, parent restart); docs.
- Implements: D-C8.
- Changeset `.changeset/flowsafe-await-children.md`: `"@proofoftech/flowsafe": minor` — "A step can suspend until one, any or all of its child runs finish (`childRuns().awaitChildren`), bounded by a timeout. Each finished child resumes the parent once with every child's terminal status and result or error envelope; a child that finished earlier is delivered when the parent suspends."
- PR: `feat(flowsafe): suspend a parent run until its child runs finish`.

### CP-C4: Cascade terminate and deadline to descendants (R2)

- Package: `@proofoftech/flowsafe`. Risk lane: yes (terminate/cancel). Parallel-safe: no (after CP-C3).
- Files: `do-runner/durable-object.ts` (`#cascadeChildren`, `POST /cascade-terminate`, alarm retry of `indeterminate` rows), `do-runner/child-run-ledger.ts`, `do-runner/runtime.ts` (deadline clamp at child start if not done in CP-C2), tests per the map (three deep, race, indeterminate retry, deadline subtree); docs `docs/do-runner-design.md` (Terminate steps gain the cascade step).
- Implements: D-C9, D-C10, B/A-C1.
- Changeset `.changeset/flowsafe-cascade-terminate.md`: `"@proofoftech/flowsafe": minor` — "Terminating a run, or its run deadline expiring, ends every non-terminal descendant first (`cancelled` or `timed_out`), and the run's own terminal state is recorded only after each child is terminal or recorded as indeterminate; indeterminate children are retried by the run's alarm."
- PR: `feat(flowsafe): end child runs before their parent's terminal state`.

### CP-S1: Breakwater guarded structured `generate()` (R3)

- Package: `@proofoftech/breakwater`. Risk lane: yes (output confidentiality). Parallel-safe: yes (Breakwater only).
- Files: new `agent/structured-output.ts` (call path D-S1, bounds D-S3, repairs D-S4, errors), `agent/index.ts` (construction option, call option accepted only with it, protocol v2, object-only refusal lifted for such agents, `generate` routing), `policy-engine/index.ts` (`evaluateOutputValue`), `policy-engine/evaluator-contract.ts` (channel doc), `src/index.ts` exports; tests `agent/structured-output.test.ts`, `agent/agent.test.ts`, `policy-engine/policy-engine.test.ts`; docs `packages/breakwater/README.md` "Structured output", `docs/breakwater-architecture.md`, `docs/policy-engine-design.md`.
- Implements: D-S1 to D-S5 for `generate()`.
- Confirm first (in the worktree, against `@mastra/core` 1.73.0): the agent's model resolution method and the message-to-prompt conversion the plan names (`Agent.getModel`, `MessageList` AI SDK v5 prompt accessor). If either differs, use the exported equivalent and record it in the PR; do not reach into Mastra internals.
- Changeset `.changeset/breakwater-guarded-structured-output.md`: `"@proofoftech/breakwater": minor` — "A guarded agent built with `structuredOutput` bounds accepts `structuredOutput: { schema }` on `generate()`. Breakwater makes the model call itself, validates the object against the schema with bounded repairs, and evaluates it with every output policy before anything is saved or returned; a refused object is never stored, returned or traced. Such agents publish host protocol version 2; agents built without the option are unchanged."
- PR: `feat(breakwater): gate guarded structured output before it is saved or returned`.

### CP-S2: Breakwater structured `stream()`, memory save and docs (R3)

- Package: `@proofoftech/breakwater`. Risk lane: yes. Parallel-safe: no (after CP-S1).
- Files: `agent/structured-output.ts` (`GuardedObjectStream`, memory save after allow), `agent/index.ts` (`stream` routing), tests (zero-leak `stream()` cases, memory exactly once, worker test in `worker-tests/` for workerd parity); docs `docs/proposals/durable-result-gate.md` (status note, D-S9), `docs/proposals/model-gateway-policy.md` (row update), `docs/proposals/README.md`.
- Implements: D-S1 for `stream()`, D-S9.
- Changeset `.changeset/breakwater-guarded-structured-stream.md`: `"@proofoftech/breakwater": minor` — "Guarded `stream()` with `structuredOutput` emits only the final, policy-allowed object; it never emits partial objects or text."
- PR: `feat(breakwater): stream guarded structured output only after it is allowed`.

### CP-S3: Flowsafe durable guarded structured call (R3)

- Package: `@proofoftech/flowsafe`. Risk lane: yes. Parallel-safe: yes with lanes A–C (`agent-runner/` and `package.json` only); after CP-S1 merges.
- Files: `agent-runner/durable-agent-runner.ts` (protocol v2 detection, `generateObjectDurably`, `structuredOutput` reason text), new `agent-runner/guarded-object-workflow.ts` (workflow and step), `agent-runner/index.ts`, `packages/flowsafe/package.json` (peer floor D-S7); tests `agent-runner/guarded-object.test.ts`, `durable-agent-runner.test.ts`; docs `docs/durable-agents.md` (durable call options list and a "Structured output" section).
- Implements: D-S6, D-S7, D-S8.
- Changeset `.changeset/flowsafe-guarded-structured-output.md`: `"@proofoftech/flowsafe": minor` — "`FlowsafeDurableAgent.generateObjectDurably` runs a guarded structured-output call as a durable one-step run; the run stores only the object Breakwater's policies allowed, and an interrupted call fails as `INTERRUPTED` without releasing anything. Requires `@proofoftech/breakwater` 0.19.0 or later."
- PR: `feat(flowsafe): run guarded structured output as a durable call`.

## Release section

Steps from `docs/maintainer-guide.md` § Release flow, per release. The
`Version`, `Release` and `API documentation` workflows were enabled for
wave 1; confirm each is still enabled (`gh workflow view <file> -R
ProofOfTechOrg/anchorage`) before step 1 and enable it if not. Publishing
goes through the `npm` environment's `NPM_TOKEN` fallback or the trusted
publisher; no owner step is needed to publish.

1. Merge the release's checkpoints (each with its changeset) into `dev` after CI and the risk review.
2. `version.yml` opens or updates the `Version Packages` pull request against `dev`. Hold it unmerged (no approval, no auto-merge) until every checkpoint of the release has merged; check that its changelog lists one entry per changeset of the release and none of another release.
3. Review the generated versions and changelogs; merge the Version Packages pull request into `dev`.
4. CI runs the full gate on the versioned `dev` commit; it must be green.
5. Open the promotion pull request `dev` → `main`.
6. Confirm the promotion contains no pending `.changeset/*.md` file and no source change of a later release (for R1: no `child-runs.ts`; for R3: Breakwater and Flowsafe versions both present).
7. Confirm publish credentials as in the maintainer guide step 7 (`npm view @proofoftech/flowsafe@<previous> _npmUser.trustedPublisher --json`; for R3 also Breakwater).
8. Merge to `main`.
9. `release.yml` publishes in `PUBLISH_PREREQUISITES` order (Breakwater before Flowsafe), tags and creates GitHub releases.
10. Confirm tarballs, export smoke tests, release notes, Pages API docs and the production showcase.

Release notes the changesets must carry (checked at step 3): new D1 tables and columns per release (R1: `flowsafe_human_notification_intents`, `flowsafe_questions`, `flowsafe_question_early_answers`, approval columns `answers_schema`, `answers`, `notification_escalation_count`; R2: `flowsafe_child_runs`; R3: none); the widened types (`RunLeg`, decide input, `suspensionKinds`, `paused` reachable); rollback notes (D-P9; R1 tables and columns are additive and ignored by 0.32.0; R2 lineage on a child run is ignored by an earlier version, which then reads the child as a root and cannot cascade to it, so drain or terminate run trees before downgrading; R3 per D-S8). Added by D-REV-19: R1's notes require every Worker and run object on R1 before any workflow suspends on a question, and answering, expiring or terminating question-suspended runs (R2: runs awaiting children) before a downgrade; R1's notes also state D-REV-3 (`onFinish` on pause) and D-REV-17 (at-least-once notifications). Release order and the merge hold per D-REV-6; versions are the next minor at versioning time (the "0.19.0" and "0.33.0" figures elsewhere in this plan are examples only).

## Owner rulings

Dubai time (GST, UTC+4).

- 2026-11-29, about 12:4x GST, Guru Charan Gupta: "You send subagents and do the anchorage work as well."
- 2026-11-28, about 19:5x GST, Guru Charan Gupta: "continue, finish all the work Are all the plans in the docs and all the work in Anchorage, all the pending planned work, is everything done? Check all of it and tell me."

What they changed: the requesting session's subagents execute this
repository's pending asks, wave 2 after wave 1, rather than handing them to a
separate session.

## Appendix: current-state anchors

### A1. Leg write — `packages/flowsafe/src/do-runner/fenced-workflows-d1.ts:1491-1544`

```ts
  async #persistUnlessSettled(
    capability: FencedWorkflowAdmissionCapability,
    args: PersistInput,
  ): Promise<void> {
    const row = mastraSnapshotRow(args, new Date().toISOString());
    const { database, tablePrefix } = capability;
    const leg = this.#storedRuns.getStore();
    const ownRun =
      leg?.workflowId === row.workflowName && leg.runId === row.runId
        ? leg
        : undefined;
    const insertGuard = ownRun?.rowStored
      ? `AND EXISTS (SELECT 1 FROM "${tablePrefix}mastra_workflow_snapshot"
          WHERE workflow_name = ?1 AND run_id = ?2)`
      : '';
    const result = await database
      .prepare(`INSERT INTO "${tablePrefix}mastra_workflow_snapshot"
      (workflow_name, run_id, resourceId, snapshot, createdAt, updatedAt)
      SELECT ?1, ?2, ?3, ?4, ?5, ?6
      WHERE json_valid(?4) ${insertGuard}
      ON CONFLICT (workflow_name, run_id) DO UPDATE
        SET snapshot = ${UPSERT_SNAPSHOT_SQL}, updatedAt = excluded.updatedAt
        WHERE ${SETTLED_ROW_GUARD_SQL}
      RETURNING workflow_name`)
      .bind(row.workflowName, row.runId, row.resourceId, row.snapshot, row.createdAt, row.updatedAt)
      .all();
    if (writtenRowCount(captureStatementResult(result)) === 1) {
      if (ownRun) ownRun.rowStored = true;
      return;
    }
```

`UPSERT_SNAPSHOT_SQL` (`:767-773`):

```ts
const UPSERT_SNAPSHOT_SQL = `CASE (${lifecycleMergeSql('snapshot', 'excluded.snapshot')})
    WHEN 'stored lifecycle' THEN json_set(excluded.snapshot, ${lifecyclePath()},
      snapshot -> ${lifecyclePath()})
    WHEN 'stored intent' THEN json_set(excluded.snapshot,
      ${lifecyclePath('transitionIntent')},
      snapshot -> ${lifecyclePath('transitionIntent')})
    ELSE excluded.snapshot END`;
```

### A2. `RunLifecycleState` — `packages/flowsafe/src/do-runner/run-lifecycle.ts:179-222`

```ts
export interface RunLifecycleState {
  version: 1;
  revision: number;
  deadlineAt?: number;
  interruptedAt?: number;
  startOutcomeUnknownAt?: number;
  stateNotStorableAt?: number;
  economicOperations?: RunEconomicOperation[];
  scheduleDispatch?: RunScheduleDispatch;
  transitionIntent?: {
    status: RunTerminalStatus;
    requestedAt: number;
    replayPrincipals: RunLifecyclePrincipal[];
    expectedRevision?: number;
    expectedDeadlineAt?: number;
  };
  terminal?: { status: RunTerminalStatus; error: RunTerminalRecordError; transitionedAt: number;
    replayPrincipals: RunLifecyclePrincipal[]; cleanupCompletedAt?: number };
}
```

(Doc comments removed; `terminal` reflowed.)

### A3. Approval bridge timer filter — `packages/flowsafe/src/host-kit/approval-bridge.ts:159-197`

```ts
  const timers = Array.isArray(summary.suspensionTimers)
    ? summary.suspensionTimers
    : [];
  const suspended = (summary.suspended ?? []).filter(
    (stepPath) => !timers.includes(stepPath.join('.')),
  );
  ...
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
          ...
```

### A4. `expectedSuspension` check — `packages/flowsafe/src/do-runner/runtime.ts:3700-3720`

```ts
    const priorCounts = new Map(storedProvenance?.resumeCounts ?? []);
    const leg: RunLeg = {
      kind: 'resume',
      step,
      suspendedAt:
        stepKey !== undefined ? suspendedAtOf(state.steps, stepKey) : undefined,
      resumeCount: stepKey !== undefined ? priorCounts.get(stepKey) : undefined,
    };
    if (expectedSuspension !== undefined) {
      if (stepKey === undefined)
        throw new InvalidRunRequestError(
          'expectedSuspension requires a resolvable resumed step',
        );
      if (
        leg.suspendedAt !== expectedSuspension.suspendedAt ||
        leg.resumeCount !== expectedSuspension.resumeCount
      )
        throw new SuspensionChangedError(workflowId, runId, stepKey);
    }
```

### A5. DO `/terminate` — `packages/flowsafe/src/do-runner/durable-object.ts:3180-3261`

```ts
      if (action === 'terminate') {
        const preflightOwner = await this.runOwnership(this.env).owner('run', runId);
        const frame = this.#startsInFlight.get(frameKey);
        const replayPrincipals = [principal, preflightOwner ?? frame?.owner ?? principal];
        try {
          await runtime.cancelActiveExecution(workflowId, runId, 'cancelled', replayPrincipals);
        } catch (error) {
          ...
          frame.pendingTerminal ??= { status: 'cancelled', replayPrincipals };
        }
      }
      return this.#withOperationLock(async () => {
        const owner = await this.runOwnership(this.env).owner('run', runId);
        ...
        const result = await runtime.terminateAsPrincipal(workflowId, runId, principal, owner ?? principal);
        const summary = await this.#finalizeTerminal(runtime, workflowId, runId, owner ?? principal, result);
        await this.#settleClosedRunInvocationsBestEffort(workflowId, runId);
        await this.#reconcileSuspensionDeadlinesBestEffort(workflowId, runId, summary);
        this.#broadcastRunSummary(summary);
        return json(summary);
      });
```

(Multi-line calls joined; the replay branch elided.)

### A6. Approval decide route and default resume data

`packages/flowsafe/src/approval-api/router.ts:410-422`:

```ts
        if (segments.length === 2 && id && action === 'decide') {
          const body = await readJsonObject(request);
          return json(
            await service.decide(
              id,
              {
                decision: body.decision as ApprovalDecision,
                comment: body.comment as string | undefined,
              },
              actor,
            ),
          );
        }
```

`packages/flowsafe/src/approval-api/grants.ts:245-253`:

```ts
export function defaultResumeData(
  record: ApprovalRecord,
  decision: ApprovalDecision,
): Record<string, unknown> {
  const data: Record<string, unknown> = { approved: decision === 'approve' };
  if (record.comment !== undefined) data.comment = record.comment;
  if (record.decidedBy !== undefined) data.decidedBy = record.decidedBy;
  return data;
}
```

### A7. Atomic receipt plus row — `packages/flowsafe/src/signals/notifications-d1.ts:924-957`

```ts
      await batch([
        this.#db
          .prepare(
            `INSERT INTO ${this.#operationReceiptTable}
             (operation_key, request_digest, thread_id, notification_id)
             SELECT ?, ?, ?, ?
             WHERE NOT EXISTS (
               SELECT 1 FROM ${this.#table}
               WHERE thread_id = ? AND id = ?
             ) AND (
               SELECT COUNT(*) FROM ${this.#operationReceiptTable}
             ) < ? AND ${admission.sql(7)}`,
          )
          ...
        this.#db
          .prepare(
            `INSERT INTO ${this.#table} (${NOTIFICATION_COLUMNS.join(', ')})
             SELECT ${NOTIFICATION_COLUMNS.map(() => '?').join(', ')}
             WHERE changes() = 1 AND EXISTS (
               SELECT 1 FROM ${this.#operationReceiptTable}
               WHERE operation_key = ? AND request_digest = ?
             )`,
          )
          .bind(...values, operationKey, requestDigest),
      ]);
```

### M1. Mastra 1.73.0 engine loop abort check — `node_modules/@mastra/core/dist/agent-D-eTzWxF.js:4350-4378` (bundle name changes per build; locate with `rg -n 'phase: "canceled"'`)

```js
		for (let i = startIdx; i < steps.length; i++) {
			if (params.abortController.signal.aborted) {
				await this.persistStepUpdate({
					...
					workflowStatus: "canceled",
					requestContext: currentRequestContext,
					phase: "canceled"
				});
				...
				return {
					...formattedResult,
					runId,
					...params.outputOptions?.includeState ? { state: lastState } : {}
				};
			}
			const entry = steps[i];
```

### M2. Mastra 1.73.0 entry-end persist — same bundle `:3062-3076`

```js
	if (abortController?.signal?.aborted) execResults = {
		...execResults,
		status: "canceled"
	};
	await engine.persistStepUpdate({
		workflowId,
		runId,
		resourceId,
		serializedStepGraph,
		stepResults,
		executionContext,
		workflowStatus: execResults.status === "success" ? "running" : execResults.status,
		requestContext,
		phase: "entry-end"
	});
```

The abort the runtime raises during this persist is seen by the loop's next check, after `execResults` was computed, so the finished entry keeps `success`.

### M3. Mastra 1.73.0 restart start index — `node_modules/@mastra/core/dist/workflow-event-processor-LHwOlFwA.js:868-883`

```js
function getRestartStartIndex(steps, restart) {
	const startIdx = restart.activePaths[0];
	const entry = steps[startIdx];
	if (!entry || restart.activePaths.length !== 1 || Object.keys(restart.activeStepsPath ?? {}).length > 0) return startIdx;
	const results = getStepIds(entry).map((id) => restart.stepResults[id]);
	return isEntryFinished(entry.type, results) ? startIdx + 1 : startIdx;
}
function isEntryFinished(entryType, results) {
	return entryType === "conditional" ? results.every((result) => !result || result.status === "success") : results.length > 0 && results.every((result) => result?.status === "success");
}
```

`Run._restart` returns the stored result for `success`, `failed` and `tripwire` and otherwise rebuilds execution from the snapshot (`agent-D-eTzWxF.js`, `async _restart(`). CP-P2's first test pins this behaviour for `paused` rows: if a future Mastra changes it, that test fails, not a production pause.

## Appendix S: structured-output anchors

Breakwater paths are under `packages/breakwater/src/`; Mastra paths are in the installed `@mastra/core@1.73.0` `dist/` (bundle file names change per build; locate each by the quoted text).

### S1. Call-option allowlist — `agent/index.ts:98-108`, `guardedCallOptions` `:991-1011`

```ts
const GUARDED_CALL_OPTION_KEY_SET: Record<keyof GuardedAgentCallOptions, true> =
  {
    requestContext: true,
    runId: true,
    memory: true,
    abortSignal: true,
  };
```

`structuredOutput` is refused by omission (`GuardedAgent: call option 'structuredOutput' is not allowed`); pinned by `agent/agent.test.ts:3129-3145`. Object-only policy refusal `:1266-1276`; protocol `:110-119` and `:1310-1313`:

```ts
export const GUARDED_AGENT_HOST_PROTOCOL = Symbol.for(
  '@proofoftech/breakwater/guarded-agent-host/v1',
);
export interface GuardedAgentHostProtocol {
  readonly version: 1;
  readonly supportsDurableStructuredOutput: false;
}
```

Processor order `:1346-1355`, `listOutputProcessors` `:1464-1473`: application output processors, then `PolicyEngine`, then memory output processors (`MessageHistory` persists). `generate`/`stream` call `super.generate`/`super.stream` (`:1423-1445`).

### S2. Policy evaluation — `policy-engine/index.ts:1053-1111` (module-private)

`evaluatePoliciesInOrder({ policies, context, actor, audit, resource })` skips policies whose `phases`/`channels` exclude the context, audits `agent.<phase>.policy` `denied`/`error` with `{ policy, channel }`, and returns `allowed | denied | error`. `DEFAULT_CHANNELS = ['answer']` (`:92`). The only exported gate, `createContentPolicyGate` (`:1172-1265`), runs the input phase on `answer` only. `canonicalJsonValue` (`:751-758`) produces `{ value, snapshot }`.

### S3. Direct-mode object transformer after the processors — Mastra `trip-wire-*.js` (`createObjectStreamTransformer`, pipe at the `structuredOutputMode === "direct"` line)

```js
if (self.#structuredOutputMode === "direct" && self.#options.isLLMExecutionStep) processedStream = processedStream.pipeThrough(createObjectStreamTransformer({
	structuredOutput: self.#options.structuredOutput,
	logger: self.logger
}));
```

### S4. Object written into message metadata before result processors — Mastra `agent-*.js` (LLM step) and `trip-wire-*.js` (`finish`)

```js
const bufferedObject = outputStream._getImmediateObject();
if (bufferedObject !== void 0) {
	const lastAssistant = [...messageList.get.response.db()].reverse().find((m) => m.role === "assistant");
	if (lastAssistant) {
		if (!lastAssistant.content.metadata) lastAssistant.content.metadata = {};
		lastAssistant.content.metadata.structuredOutput = bufferedObject;
	}
}
```

### S5. Processor spans open with messages as input — Mastra `trip-wire-*.js` (`runOutputProcessors`)

```js
const processorSpan = (currentSpan?.findParent("agent_run") || currentSpan?.parent || currentSpan)?.createChildSpan({
	type: processor.spanType ?? "processor_run",
	...
	input: {
		messages: processableMessages,
		...summarizedResult ? { result: summarizedResult } : {},
		retryCount
	}
});
```

### S6. No processor argument carries the object — Mastra `processors/index.d.ts`

`OutputResult` is `{ text; usage; finishReason; steps }`; `ProcessOutputResultArgs` adds `state` and `result: OutputResult`; `ProcessOutputStepArgs` has `text`, `toolCalls`, `steps`, no object.

### S7. Durable finish swallows result-processor errors and flushes — Mastra `create-durable-agent-*.js` (`runDurableFinishSideEffects`)

```js
	} catch (error) {
		effectiveLogger.warn("[DurableAgent] Error running output processors", {
			runId,
			error
		});
	}
	const outputText = resolveOutputText(messageList);
	...
		await saveQueueManager.flushMessages(messageList, durableState.threadId, durableState.memoryConfig);
```

### S8. Model call shape — Mastra `agent-*.js` (the `doStream : model.doGenerate` call)

```js
return await raceAgainstAbort((methodType === "stream" ? model.doStream : model.doGenerate).bind(model)({
	...toolsAndToolChoice,
	prompt,
	providerOptions: providerOptionsToUse,
	abortSignal: callAbortSignal,
	includeRawChunks,
	responseFormat: structuredOutputMode === "direct" && !injectionMode ? responseFormat : void 0,
	...filteredModelSettings,
	headers
}), callAbortSignal);
```

### S9. Flowsafe protocol check — `packages/flowsafe/src/agent-runner/durable-agent-runner.ts:351-375`

```ts
  if (
    !protocol ||
    typeof protocol !== 'object' ||
    (protocol as { version?: unknown }).version !== 1 ||
    (protocol as { supportsDurableStructuredOutput?: unknown })
      .supportsDurableStructuredOutput !== false
  ) {
    throw new TypeError(
      'FlowsafeDurableAgent: malformed Breakwater guarded-agent host protocol',
    );
  }
```

`GUARDED_DURABLE_CALL_OPTIONS.structuredOutput` (`:479-482`): `{ kind: 'refused', why: 'Mastra parses and releases the structured object outside the output policies' }`.

## Remaining

Items the writer of the named checkpoint confirms before editing, because this plan was written from source reading within its time box:

- CP-P1: that Mastra 1.73.0 forwards the `entry-end` write through `persistWorkflowSnapshot` for every top-level entry type the boundary predicate accepts (step, parallel, conditional, loop, foreach); the boundary unit test records snapshots from a real engine run rather than hand-written ones.
- CP-P2: that `Run.restart()` accepts a row Flowsafe rewrote to `paused` and starts at the next entry (Appendix M3); the first test of CP-P2 pins it.
- CP-N1: that D1's `batch` is atomic in the Workers test harness used by `test-support/sqlite.ts` (the notifications store already relies on it).
- CP-S1: the model resolution and prompt conversion entry points named in its "Confirm first" line.
- CP-P1 (D-REV-3): that the `RequestContext` instance Mastra passes to `onFinish` on the default engine is the leg's own instance (`currentRequestContext = params.requestContext` when no durable context serialization is in use); if it is a copy, `isPausedLegFinish` reads the key from the copy Mastra builds from the leg context, and the test pins which.
- CP-P1 (D-REV-4): the `foreach` test of the resumed step's top-level entry uses `serializedStepGraph` as stored; the writer confirms the entry shape for a `foreach` in 1.73.0 from a recorded snapshot.
- CP-S3 (D-REV-12): that a step's execute arguments in 1.73.0 include `mastra` with `getAgent(id)` for agents registered on the host's Mastra instance.
- Unsettled across plans: wave 2a's overlap active-run test already lists `paused` as active; D-REV-21 relies on that and needs no 2a edit. If a later 2a revision drops `paused` from that set, D-REV-21's `holdsSchedule` gate becomes unnecessary and should be removed rather than kept.
