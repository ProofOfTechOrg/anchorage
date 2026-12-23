# Flowsafe: dispatch epochs, host-held run close, external holds, and a stored-cancel fix

This plan adds three optional features to workflow remote steps and fixes two
existing defects.

- **Dispatch epochs.** A host can fence a consumed dispatch whose executor it
  has lost, and issue a second or third dispatch of the same invocation. A
  late result from an earlier dispatch still counts.
- **Host-held run close.** A run does not become `cancelled` or `timed_out`
  while an executor may still be acting. The host is told, settles the listed
  invocations, and the run then closes with that settlement on record.
- **External holds.** A host can freeze one invocation and later resolve it.
- **Stored-cancel fix, for every host.** An accepted cancel keeps its status,
  and a cancel interrupted before it finished is completed by the run object.

**Public-repository rule.** This repository is public. Nothing in this plan,
and nothing a writer commits from it (code, comments, tests, changesets,
commit messages, pull request text), may name a consuming host or its
products, organizations, runs, accounts, URLs, incident dates or secrets. Say
"a host". Every checkpoint repeats this rule.

## Baseline

| Item | Value |
| --- | --- |
| Integration branch | `dev`. Feature and fix pull requests target it; `main` is the release branch. |
| Base SHA | `9ceb507352edf0ef6cc47b02c5a1e3c46a99ce72` (`origin/dev`, fetched 2026-12-23) |
| Published version | `@proofoftech/flowsafe@0.39.0`. "0.39.0" below means the code at the base SHA. |
| Prerequisite | The close-notice feature, branch `feat/flowsafe-close-notice`, commit `328b358`. It was unmerged when this plan was written. |
| Journal schema | `flowsafe_remote_step_schema` version 5, unchanged by this plan |
| `.changeset/` on `dev` | Only `config.json` |

Paths are relative to `packages/flowsafe/src/` unless they start with `docs/`,
`packages/` or `.changeset/`. Anchors are at the base SHA unless a line says
"close-notice". The prerequisite moves lines, so locate every anchor by symbol
and confirm it before editing. No SQL or TypeScript in this plan has been
executed.

### Terms

- **Dispatch epoch**: which dispatch of an invocation this is, 1 to 3. It is
  not the journal's `permit_epoch` / `permitEpoch`, which is the deployment
  mutation epoch. Never call the new number `permitEpoch`.
- **Generation**: `permit_generation`. It rises on every permit issue,
  including a reissue after an unconsumed permit expired, so one dispatch
  epoch can span several generations. Only its last one can be consumed.
- **Custody**: a workflow invocation with a consumed permit in any dispatch
  epoch, no recorded result and no settlement.
- **Close**: the run ending as `cancelled` or `timed_out`.
- **Intent**: `transitionIntent` in the stored run lifecycle.
- **Expired** (of an invocation): its own `deadlineAt` is at or before the
  moment the close was accepted. The [settlement tables](#legal-settlements)
  give the exact comparison.

### What this plan needs from the close-notice feature

These names exist at `328b358`. If the merged version differs, use the merged
names and keep the behavior.

| Name | Use here |
| --- | --- |
| `WorkflowRemoteStepHost { notifyClosed? }` in `do-runner/remote-step-close-notice.ts`, returned by `DurableObjectRunner.workflowRemoteStepHost(env)` | gains the optional member `notifyClosePending` |
| `RemoteStepCloseNotice`, table `flowsafe_remote_step_close_notices` | gains optional `closeSettlementDigest` |
| Storage key `flowsafe:remote-step-close:v1`, `#stageRemoteStepClose`, `#sendRemoteStepCloseNotice` | not reused. That record ends after 24 hours; a pending close has no safe point to give up. |
| `settleClosedRunInvocations(workflowId, runId, { closeNotices })` and `#settleExpiredInvocation`, each with one `where` string shared by the notice `INSERT` and the settling `UPDATE` | hold and custody terms are added to that string once |
| `RemoteStepJournal.#transaction` | reused for every multi-statement write. Its refusal text becomes `remote step storage requires database.batch()`. |
| `waitForSignal`, `REMOTE_STEP_CLOSE_CALL_TIMEOUT_MS` (25 s) | reused for the pending notice |

## Release

One release of `@proofoftech/flowsafe`: the next minor (0.40.0 if nothing else
ships first). It carries the prerequisite's `minor` changeset, a `patch`
changeset for the stored-cancel fix, and a `minor` changeset for the three
features. The stored-cancel fix is a separate pull request and can ship alone.

## Facts about the current code that shape the change

1. **An intent already closes dispatch.** `SNAPSHOT_EXECUTION_OPEN_SQL` in
   `do-runner/remote-step-journal.ts` requires that neither
   `transitionIntent` nor `terminal` exists. It is evaluated inside the
   `UPDATE` of `registerWorkflow`, `issuePermit`, `consumePermit` and
   `claimWorkflowResume`. After an intent is stored no permit can be consumed.
   Held close relies on this order: store the intent, then read the journal.
2. **Every cancel, run timeout, parent cascade and recorded transition commits
   in `RunnerRuntime.#transitionTerminalLocked`** (`do-runner/runtime.ts`).
   The hold belongs there, not in routes.
3. **The expiry duty settles consumed invocations.** `#settleExpiredInvocation`
   sets a consumed workflow invocation to `failed` / `deadline-expired` once
   its deadline passes, even while its run is live. Under held close it must
   leave custody alone.
4. **`settleClosedRunInvocations` runs from six places** through
   `#settleClosedRunInvocationsBestEffort` in `do-runner/durable-object.ts`,
   two of them after a run ended as `failed`.
5. **A suspension-deadline alarm never commits `timed_out`.** It resumes the
   step with timeout data (`#resumeDueSuspensionDeadline`).
6. **A stored cancel is not final.** Only `childCascadeStarted` locks the
   status of an intent. This is the first defect below.
7. **Leg writes merge with a stored intent.** `lifecycleMergeSql` in
   `do-runner/fenced-workflows-d1.ts` lets a later leg write replace the
   snapshot around an intent. Only an intent with `childCascadeStarted` refuses
   such writes, through `settledRowGuardSql`, `storedLiveSql` and the condition
   in the lifecycle patch.

## Decisions

### Stored-cancel fix

- **D-1. The first stored intent keeps its status, for every host.** A later
  deadline sweep that finds a stored cancel gets `casMatched: false`. A later
  cancel that finds a stored expiry completes the expiry.
  Reasoning: the caller of terminate was told, or can be told, that the cancel
  was accepted; the sweep acts on a row it read earlier; so the earlier
  decision is the only one both callers can agree on.
  Rejected: letting the higher revision win (this is today's behavior and it
  turns an accepted cancel into `timed_out`); a lock only when held close is
  on (the defect does not depend on it).
- **D-2. The run object records the close before it stores an intent, and its
  alarm finishes a close that was interrupted.** D-1 needs this: today a run
  with a deadline is rescued by the sweep that overwrites the cancel, and D-1
  removes that rescue.
  Rejected: selecting stored cancels in the deadline sweep (it reads only runs
  with a deadline, so it would miss the reported case); storing the intent and
  then arming (a stop between the two loses the wake).
- **D-3. One record serves both this fix and held close.** Key
  `flowsafe:run-close:v1`. Two records for "finish this close" could disagree.
- **D-4. The record has no attempt limit.** Its backoff is 60 s, 120 s, 240 s,
  480 s, then 15 minutes, at most 96 wakes a day for one unfinished run. When a
  bounded retry ends, nothing would finish the run.

### Held close

- **D-5. Side tables, not schema version 6.** 0.39.0 refuses the whole journal
  at an unknown version, which would stop runs that use none of this.
  `readSchema` checks the main table, its indexes and its write trigger by
  name, so extra tables and triggers pass.
- **D-6. Store the intent, read custody, then commit or hold.** Rejected:
  reading custody first (a permit can be consumed between the read and the
  commit); testing custody in the terminal write's SQL (it ties the snapshot
  store to the journal table and still needs a stored pending state).
- **D-7. A close-pending lifecycle is written as `version: 2`.** 0.39.0 then
  fails to parse that one run instead of committing its close without a
  settlement. Rejected: `version: 1` with an extra field, which 0.39.0 drops.
- **D-8. The custody rule is a database trigger.** A Worker whose journal was
  built without the option then cannot settle an invocation in custody.
- **D-8a. Held close has a scope, and the scope is stored as rows.** One
  database can hold a workflow whose executor can still act after a cancel and
  another whose executor cannot. `hostHeldClose` is therefore `true` or
  `{ workflowIds }`. The trigger reads `flowsafe_remote_step_held_workflows`.
  Reasoning: the journal compares the stored trigger text with its constant and
  answers 503 on a difference, so the text must not depend on the scope, and
  adding the scope in a later release would need a migration. Rejected: the ids
  in the trigger text, for that reason; a column on the invocation, because the
  main table's schema version would change (D-5).
  Journals only add rows, so two scopes on one database form a union and a
  journal built without the option applies it. Removing a workflow follows the
  procedure that turns held close off.
- **D-8b. A workflow outside the scope behaves as if the option were off.** The
  run object asks the journal once per run (`holdsClose`) and passes no close
  guard for such a run. A cancel at or after the run deadline therefore stays
  `cancelled`, and an external hold does not keep the run open; the held
  invocation stays open until it is resolved, as on a host without held close.
  Rejected: keeping the guard for external holds only. It would also bring the
  tie rule of B/A-6, the required alarm and the separate intent write to runs
  that have nothing to settle.
- **D-9. The run's status uses the run deadline; each invocation's outcome
  uses its own deadline, and at that deadline expiry wins.** A cancel decided
  at or after the run deadline becomes an expiry. A cancel decided earlier
  stays `cancelled`, even if the host settles after the deadline. For an
  invocation that expired at or before the accepted cancel, outcome `cancel` is
  refused.
  Reasoning: only the run deadline can make a run `timed_out`, and a run
  without a deadline must stay cancellable after one step expired. The
  evidence about an executor must still state what happened first to that
  executor. Rejected: the invocation deadline for both (such a run could never
  be cancelled); leaving the choice to the host (stored evidence could say
  "cancelled" for an expired dispatch).
- **D-10. The host is told only from the alarm, after the object's operation
  lock is released.** The settlement call needs that lock. A host that settles
  inside its handler, the natural implementation, would otherwise wait for
  itself, and a slow host would delay the user's terminate request.
- **D-11. Results are refused once a close is accepted.** Rejected: accepting
  them, because the executor would read `recorded` for a result that can never
  be used, and the close would have two ways to finish.
- **D-12. A result already retained does not hold a close.** It carries
  verified completion evidence, so nothing is in custody.
- **D-13. `notifyClosePending` turns held close on, and `notifyClosed` alone
  never does.** Terminate and deadline answer 503 when the member is defined
  and the journal is not built for held close. Testing the whole hook object
  instead would break terminate for a host that only wants close notices.
  When a hook throws, they answer 503 only for a run whose stored `context`
  contains the workflow remote step marker.
  Reasoning: a permit is consumed only against such a stored suspension, so no
  other run can have an executor, and a host outage must not stop those runs
  from ending. A run that finished a remote step earlier can keep the marker
  and also answers 503 during the outage.
  Rejected: testing the run summary, because it has no suspend payload while a
  resumed parallel leg makes the run `running` and a sibling stays in custody;
  skipping the hooks for a run without the marker, because a leg can suspend
  on a remote step, and its permit be consumed, before the intent is stored.
- **D-14. Runs that end as `failed` are not held.** Their custody rows, and
  those that outlive their own deadline in a run without one, are reported in
  the expiry sweep's result (`awaitingHost`). A sweep that throws returns no
  result, so the optional callback `onAwaitingHost` receives the list before
  the sweep throws its first settlement failure.
  Rejected: returning the failure in the result, because the maintenance
  status records only a sweep that throws.
- **D-14a. The sweep leaves out a run with any stored intent, not only one with
  `closeHold`.** The two are separate writes. If a cancel accepted before the
  invocation's deadline stops between them, a sweep after the deadline would
  report the invocation, and the host would hold it and resolve it with an
  `expire-*` outcome. The close would then list it with `expired: false`, and a
  host that answers with `cancel` would get `RUN_CLOSE_SETTLEMENT_MISMATCH`
  every time (D-23). The run object finishes a stored intent and names the
  invocation itself.
  The reverse order, a cancel accepted after the report, needs no new rule. A
  hold resolved before the custody read leaves nothing for the close to wait
  for. A hold that is open at that read is listed, and the close accepts the
  outcome recorded on the hold whatever `expired` says. The host documentation
  tells the host to send that outcome.
  Rejected: accepting an outcome other than the hold's, because it breaks D-23.
- **D-15. `awaitingHost` starts each page at a random invocation id and wraps
  around.** Ids are random UUIDs, so every row is reported in time and no
  cursor has to be stored. Rejected: always the oldest rows, because more than
  `limit` unresolved rows would hide the rest.

### Dispatch epochs and external holds

- **D-16. A plain `issuePermit` never starts a new epoch.** The caller names
  `dispatchEpoch: n + 1`. Rejected: issuing n + 1 automatically after a fence,
  because a repeated call could start a dispatch nobody asked for.
- **D-17. All consumed epochs of an invocation stay acceptable for a result
  until one result is stored or the invocation settles.** One `UPDATE` with
  `result_json IS NULL AND status = 'dispatched'` picks the first.
- **D-18. External holds are separate from held close.** A hold also stops the
  resume of a retained result, and works without the held-close option.
  Rejected: one switch for both; reusing `economicOperations: 'disputed'`,
  which refuses the request instead of recording it; reusing
  `operation_state`, which a `CHECK` limits to agent rows.
- **D-19. One external hold per generation.** After `finalize`, the same hold
  can be resolved once more with a settling outcome if no result came before
  the deadline or the close. Without this, a finalized invocation whose result
  never arrives could not be settled at all.
- **D-20. New journal writes pass `#settlementAdmission`** (`open` or
  `draining`), as the existing settlements do, so a migration copy sees no
  concurrent write and a drain can still be settled. Issuing epoch n + 1 keeps
  `#admission`.
- **D-21. Workflow targets only.** An agent invocation answers
  `404 invocation not found`.
- **D-22. A settling outcome never discards a recorded result that the run can
  still use.** `resolveHold` refuses it with `REMOTE_STEP_RESULT_RETAINED`.
  `finalize` is accepted in exactly that state, so no run gets stuck. Once
  `finalize` is refused, a settling outcome discards the result, and
  `resultRecorded` on the hold says so.
  Rejected: only reporting the discarded result, because the run could have
  used it.
- **D-23. A hold resolution and a close settlement of one generation cannot
  name different outcomes.** Whichever is stored first stands: a second hold
  resolution answers `REMOTE_STEP_HOLD_CONFLICT`, and a close settlement
  answers `RUN_CLOSE_SETTLEMENT_MISMATCH`.

## State machines

### Invocation (workflow target)

Stored statuses do not change. New facts are in two side tables.

| # | From | To | Guard | Who |
| --- | --- | --- | --- | --- |
| I1 | none | `pending` | unchanged | `registerWorkflow` |
| I2 | `pending`, or `dispatched` unconsumed | `dispatched`, generation + 1, same dispatch epoch | run open, fence admits, before deadline, not held | `issuePermit` |
| I3 | `dispatched` unconsumed | consumed; custody starts | generation matches, permit and invocation deadlines not passed, run open, not held | `consumePermit` |
| I4 | `dispatched` consumed | same status, epoch n recorded as fenced | generation and epoch match, no result | `fenceDispatchEpoch` |
| I5 | `dispatched` consumed, fenced at epoch n | `dispatched` unconsumed, generation + 1, epoch n + 1 | caller names n + 1; n + 1 is within the host cap, at most 3; a fence row exists for the current generation; run open; not held; before deadline | `issuePermit` with `dispatchEpoch` |
| I6 | `dispatched` | `result-retained` | permit digest belongs to any consumed epoch; no result; before the invocation deadline; under held close, run open | `recordResult` |
| I7 | `result-retained` | `resuming` | unchanged, plus not held | run object |
| I8 | `resuming` | `settled` or `failed` | unchanged | run object |
| I9 | `dispatched` or `result-retained` | same status, held at generation g | generation matches; no hold row and no close-settlement row for g | `holdInvocation` |
| I10 | held, unresolved | hold resolved `finalize`, status unchanged | see the hold table | `resolveHold` |
| I11 | held, unresolved | `failed` | settling outcome; no recorded result that the run can still use; see the hold table | `resolveHold` |
| I12 | hold resolved `finalize`, in custody | `failed` | settling outcome; the invocation deadline passed, or the run is closing or ended; no recorded close row with another outcome | `resolveHold` |
| I13 | custody | `failed` | the run's close committed with a host settlement row | `settleClosedRunInvocations` |
| I14 | `pending`, or `dispatched` not awaiting the host, past deadline | `failed` / `deadline-expired`, or the outcome of a recorded close row | as today, plus not held | expiry duty |

Without held close, I14 also covers a consumed invocation, as today. With it, a
consumed invocation that has a `close` row no longer awaits the host. The sweep
can reach that row before the run's close commits, so it takes the outcome from
the row: `cancel` is stored as `terminal-not-success`.

While an invocation is held only I4, I6 and the hold's own resolution (I10,
I11) are allowed. I4 records a fence and does not change the invocation row. I6
is allowed because a late result is what a `finalize` waits for. A result
retained during a hold is resumed only after I10.

Stored `settlement_outcome`: `cancel` becomes `terminal-not-success`; both
`expire-*` outcomes become `deadline-expired`. The exact outcome stays in the
hold table, because `validLifecycle` in 0.39.0 rejects unknown values.

**Two epochs, one result.**

- Epoch n's result arrives before n + 1 is consumed: the row becomes
  `result-retained`, so I3 fails and n + 1 never starts. The write also fills
  `permit_consumed_at` and `permit_digest` where they are null, because
  `#retainedResultFromRow` cannot read a result without a consumed permit. A
  later consume of n + 1 answers `already-consumed`, which authorizes nothing.
- It arrives after n + 1 is consumed: it is stored. The submission of n + 1
  replays if its bytes match and otherwise answers 409.
- Epoch n + 1's result is stored first: the same rule applies to epoch n.

### Run close

| # | From | To | Guard | Who |
| --- | --- | --- | --- | --- |
| C1 | open | cancel intent | no intent; the decision clock is strictly before the run deadline, or the run has none | terminate; parent cascade |
| C2 | open | expiry intent | no intent; the decision clock is at or after the run deadline | deadline sweep; under held close, also a cancel that arrives then |
| C3 | intent | terminal | the journal, read after the intent was stored, shows nothing in custody and nothing held | run object |
| C4 | intent | close-pending: `closeHold` is stored | that read shows at least one invocation in custody or held | run object |
| C5 | close-pending | same; notice repeated | none | run object alarm |
| C6 | close-pending | terminal, with the settlement digest | the settlement names exactly the stored invocations and generations; no unresolved external hold; every outcome is legal | trusted host, private route |

An intent never returns to open, and its status never changes.

The decision clock is read inside the pass that writes the intent, after the
row read. A cancel decided at or after `lifecycle.deadlineAt` is stored as an
expiry only under held close; other hosts keep today's result, `cancelled`.

**Result against close.** Under held close, `recordResult` requires an open run
in the same SQL statement. A result stored first takes the invocation out of
custody, and a later cancel commits at once. An intent stored first makes the
result answer `409 REMOTE_STEP_RUN_CLOSING`. Replaying a stored result still
replays.

**Children.** The custody check runs before the child cascade, so a parent's
children are cancelled when the parent's close commits. A child that is itself
close-pending answers the cascade with 204; the parent marks it
`indeterminate`, retries as today, and commits its own end.

### Legal settlements

`expired` is stored with each listed invocation when the hold is written, so no
clock is read at settlement:

- under a `timed_out` intent, `true`;
- under a `cancelled` intent, `deadlineAt <= transitionIntent.requestedAt`.

**What `settle-close` may name for one listed invocation.** "Either expiry"
means `expire-no-effect` or `expire-settled-effect`.

| External hold on the listed generation | `cancelled` intent, not expired | `cancelled` intent, expired | `timed_out` intent |
| --- | --- | --- | --- |
| None | `cancel` or either expiry | either expiry | either expiry |
| Unresolved | nothing; `409 REMOTE_STEP_HELD` until `resolveHold` | nothing; `409 REMOTE_STEP_HELD` until `resolveHold` | nothing; `409 REMOTE_STEP_HELD` until `resolveHold` |
| Resolved `finalize`, not resolved again | `cancel` or either expiry | either expiry | either expiry |
| Resolved `expire-no-effect` | exactly `expire-no-effect` | exactly `expire-no-effect` | exactly `expire-no-effect` |
| Resolved `expire-settled-effect` | exactly `expire-settled-effect` | exactly `expire-settled-effect` | exactly `expire-settled-effect` |
| Resolved `cancel` | exactly `cancel` | exactly `cancel` | exactly `cancel` |

A settlement repeats a settling outcome the host already recorded, and the
expiry rule is not applied to it a second time. The last two cells of the
`cancel` row cannot be produced by this version, because `resolveHold` refuses
that outcome first (next table). They are defined so that no stored row can
leave a run without a legal settlement. Any other outcome answers
`409 RUN_CLOSE_SETTLEMENT_MISMATCH`.

**What `resolveHold` accepts.** "Ended" means the run's snapshot is terminal or
absent.

| Outcome | Run open, before the invocation deadline | Run open, at or after it | `cancelled` intent, not expired | `cancelled` intent, expired | `timed_out` intent | Run ended |
| --- | --- | --- | --- | --- | --- | --- |
| `finalize` | accepted | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | `REMOTE_STEP_FINALIZE_UNAVAILABLE` |
| `expire-no-effect` | accepted without a recorded result, else `REMOTE_STEP_RESULT_RETAINED` | accepted | accepted | accepted | accepted | accepted |
| `expire-settled-effect` | accepted without a recorded result, else `REMOTE_STEP_RESULT_RETAINED` | accepted | accepted | accepted | accepted | accepted |
| `cancel` | accepted without a recorded result, else `REMOTE_STEP_RESULT_RETAINED` | `REMOTE_STEP_CANCEL_EXPIRED` | accepted | `REMOTE_STEP_CANCEL_EXPIRED` | `REMOTE_STEP_CANCEL_EXPIRED` | see below |
| settling outcome after `finalize` (I12) | `REMOTE_STEP_HOLD_CONFLICT` | as the outcome's row | as the outcome's row | as the outcome's row | as the outcome's row | as the outcome's row |

`cancel` on an ended run is accepted when the invocation deadline is later than
`terminal.transitionedAt` of a `cancelled` run. For a run that ended without a
lifecycle terminal record, or whose snapshot is gone, the comparison uses the
clock of the call. It is refused for a `timed_out` run.

I12 also requires that no result is stored and that no recorded `close` row has
another outcome; otherwise it answers `409 REMOTE_STEP_HOLD_CONFLICT`. It
replaces the outcome, digest and time of the hold; a replay of the replaced
`finalize` then answers `409 REMOTE_STEP_HOLD_CONFLICT`.

## Storage

### Journal database

`RemoteStepJournal.initialize()` ends with an additive step on every path that
returns at `current-v5`. The journal also runs that step on first use, once per
instance, before a statement that names a side table: a host may call
`initialize()` only when it provisions, and Flowsafe never calls it for the
host. If the invocation table is absent, the step does nothing.
It runs `CREATE ... IF NOT EXISTS`, then compares each
object's stored SQL with the expected text and answers
`503 remote step schema is unreadable` on a difference. SQLite stores the text
without `IF NOT EXISTS`; use the `.replace('CREATE TABLE ', 'CREATE TABLE IF NOT
EXISTS ')` approach of `REMOTE_STEP_NOTIFICATION_CURSOR_SQL`.

```sql
CREATE TABLE flowsafe_remote_step_epochs (
  invocation_id TEXT NOT NULL,
  permit_generation INTEGER NOT NULL CHECK (permit_generation > 0),
  dispatch_epoch INTEGER NOT NULL CHECK (dispatch_epoch BETWEEN 1 AND 3),
  permit_digest TEXT NOT NULL,
  permit_consumed_at INTEGER NOT NULL,
  fence_digest TEXT NOT NULL,
  fenced_at INTEGER NOT NULL,
  PRIMARY KEY (invocation_id, permit_generation),
  UNIQUE (invocation_id, dispatch_epoch)
)

CREATE TABLE flowsafe_remote_step_holds (
  invocation_id TEXT NOT NULL,
  permit_generation INTEGER NOT NULL CHECK (permit_generation > 0),
  reason TEXT NOT NULL CHECK (reason IN ('external', 'close')),
  hold_digest TEXT NOT NULL,
  held_at INTEGER NOT NULL,
  outcome TEXT CHECK (outcome IN ('finalize', 'expire-no-effect', 'expire-settled-effect', 'cancel')),
  resolution_digest TEXT,
  resolved_at INTEGER,
  PRIMARY KEY (invocation_id, permit_generation, reason),
  CHECK ((outcome IS NULL) = (resolution_digest IS NULL) AND (outcome IS NULL) = (resolved_at IS NULL))
)
```

`flowsafe_remote_step_epochs` has a row only for a consumed epoch that was
fenced. The current dispatch epoch is
`1 + count(rows with permit_generation < the invocation's permit_generation)`.

`reason = 'close'` rows are the per-invocation record of a close settlement.
They are inserted already resolved, with `hold_digest` and `resolution_digest`
both equal to the settlement digest.

```sql
-- created by every journal
CREATE TRIGGER flowsafe_remote_step_held BEFORE UPDATE ON flowsafe_remote_step_invocations
WHEN NOT (OLD.status = 'dispatched' AND NEW.status = 'result-retained')
  AND EXISTS (SELECT 1 FROM flowsafe_remote_step_holds h
    WHERE h.invocation_id = OLD.invocation_id AND h.reason = 'external' AND h.outcome IS NULL)
BEGIN SELECT RAISE(ABORT, 'remote step invocation is held'); END

-- created only by a journal built with hostHeldClose, also on first use; the
-- table and its rows come before the trigger
CREATE TABLE flowsafe_remote_step_held_workflows (workflow_id TEXT NOT NULL PRIMARY KEY)

CREATE TRIGGER flowsafe_remote_step_custody BEFORE UPDATE OF status ON flowsafe_remote_step_invocations
WHEN OLD.target_kind = 'workflow' AND OLD.status = 'dispatched' AND OLD.result_json IS NULL
  AND NEW.status = 'failed'
  AND (OLD.permit_consumed_at IS NOT NULL OR EXISTS (SELECT 1 FROM flowsafe_remote_step_epochs e
    WHERE e.invocation_id = OLD.invocation_id))
  AND NOT EXISTS (SELECT 1 FROM flowsafe_remote_step_holds h
    WHERE h.invocation_id = OLD.invocation_id AND h.permit_generation = OLD.permit_generation
      AND h.outcome IN ('expire-no-effect', 'expire-settled-effect', 'cancel'))
  AND EXISTS (SELECT 1 FROM flowsafe_remote_step_held_workflows w
    WHERE w.workflow_id IN ('*', OLD.workflow_id))
BEGIN SELECT RAISE(ABORT, 'remote step invocation awaits host settlement'); END
```

The scope table has one row per listed workflow, or the single row `*` for
`true`. A path-safe id cannot be `*`. The step inserts missing rows with
`INSERT OR IGNORE` and never deletes one.

The additive step reads whether the custody trigger exists. A journal built
without `hostHeldClose` on a database that has the trigger applies the stored
scope, and `get hostHeldClose()` is then `true`: it means that some workflow is
held. Before the step has run, it reflects the constructor option. A trigger
without its scope table is an unreadable schema (503).
Otherwise a Worker built without the option could record a result on a
close-pending run. One gap remains: a journal instance built without the option
that ran the step before another Worker created the trigger can still record
such a result, until it is initialized again or replaced.

Turning held close off takes a manual
`DROP TRIGGER flowsafe_remote_step_custody` once nothing is in custody and
every writer is deployed without the option. Running instances keep the value
they read, so replace them afterwards, and only then run
`DROP TABLE flowsafe_remote_step_held_workflows`: an instance that read the
trigger still names the table. An instance still built with the option creates
both again. Document that procedure.

New code also puts the matching conditions in its own `WHERE` clauses, so
normal operation returns coded refusals and never reaches a trigger.
`settleClosedRunInvocations` updates several rows in one statement, and one
held row would otherwise abort them all.

### Run lifecycle in the snapshot

No migration; the lifecycle is stored JSON.

- `transitionIntent.closeHold = { heldAt, invocations }` exists only while the
  run is close-pending. A lifecycle that carries it is written with
  `version: 2`; every other lifecycle stays `version: 1`.
- `terminal.settlement = { digest, settledAt }`, written with `version: 1`.

### Run object

Key `flowsafe:run-close:v1`:

```ts
interface RunCloseRecord {
  workflowId: string;
  runId: string;
  armedAt: number;
  attempts: number;
  nextAttemptAt: number;
  /** Held close only: steps whose suspension deadline must not wake the object; '*' while the run is close-pending. */
  blockedSteps?: '*' | string[];
}
```

### What 0.39.0 does with the new data

| Data | 0.39.0 behavior |
| --- | --- |
| Side tables and triggers present | Ignored. `readSchema` checks the main table, its indexes and its write trigger by name. |
| Epoch n fenced, n + 1 not issued | The row looks consumed: it refuses a new permit and accepts epoch n's result. Correct. |
| Epoch n + 1 issued or consumed | It refuses epoch n's permit with 409 or 403 and accepts n + 1's. Stricter than the new rule. |
| Held invocation | Every update except recording a result aborts. Its expiry sweep settles other rows, then reports the failure. |
| Custody, trigger installed | Its expiry and closed-run settlement abort for that row. |
| Custody, run without an intent | A cancel commits `cancelled` at once, and the trigger then refuses to settle the row. After the upgrade is restored, `awaitingHost` reports it. |
| Custody, run with an intent but no `closeHold` yet | It cannot tell this from an ordinary intent and commits it. The window is one D1 read and one write. Same recovery through `awaitingHost`. Document it as a limit. |
| Close-pending run (`version: 2`) | `parseRunLifecycle` throws `stored run lifecycle is malformed`: status, terminate and deadline answer 500 for that run only. The run object's watchdog alarm stays armed every 60 s, so the wake survives. The deadline sweep records a failure and continues. |
| Close-pending run, result submitted | It records the result. After the upgrade is restored that invocation is still in the pending set, and the host settles it as listed. |
| Terminal run with `settlement` | Readable. If 0.39.0 performs the cleanup, its rewrite drops `terminal.settlement`; the digest stays in the `close` rows. |
| `flowsafe:run-close:v1` | Ignored, and its due time does not arm an alarm until the new version runs. |

## Public API

Everything is optional. All types, table names and SQL text are in the contract
file `do-runner/remote-step-control.ts`. It imports neither
`remote-step-journal.ts` nor `run-lifecycle.ts`, because the first imports the
second and both import this file.

```ts
export const REMOTE_STEP_EPOCH_TABLE = 'flowsafe_remote_step_epochs';
export const REMOTE_STEP_HOLD_TABLE = 'flowsafe_remote_step_holds';
export const REMOTE_STEP_HELD_WORKFLOW_TABLE = 'flowsafe_remote_step_held_workflows';
export const REMOTE_STEP_HELD_TRIGGER = 'flowsafe_remote_step_held';
export const REMOTE_STEP_CUSTODY_TRIGGER = 'flowsafe_remote_step_custody';
export const MAX_REMOTE_STEP_DISPATCH_EPOCHS = 3;

export type RemoteStepHoldOutcome =
  | 'finalize' | 'expire-no-effect' | 'expire-settled-effect' | 'cancel';
export type RemoteStepSettlingOutcome = Exclude<RemoteStepHoldOutcome, 'finalize'>;

export interface RemoteStepHold {
  invocationId: string;
  permitGeneration: number;
  holdDigest: string;
  heldAt: number;
  resolution?: { outcome: RemoteStepHoldOutcome; digest: string; resolvedAt: number };
  /**
   * Present when the invocation has a recorded result. With a settling
   * resolution, the run never received that result.
   */
  resultRecorded?: true;
}

export interface RemoteStepDispatchEpoch {
  dispatchEpoch: number;
  permitGeneration: number;
  fenceDigest: string;
  fencedAt: number;
}

/** An open invocation that stops its run closing or its step resuming. */
export interface RemoteStepCloseBlocker {
  invocationId: string;
  permitGeneration: number;
  dispatchEpoch: number;
  deadlineAt: number;
  stepPath: string[];
  externallyHeld: boolean;
}

export interface HeldCloseInvocation {
  invocationId: string;
  permitGeneration: number;
  dispatchEpoch: number;
  deadlineAt: number;
  /** The invocation's own deadline came first, so outcome `cancel` is refused. */
  expired: boolean;
}

export interface RemoteCloseSettlement {
  digest: string;
  invocations: readonly {
    invocationId: string;
    permitGeneration: number;
    outcome: RemoteStepSettlingOutcome;
  }[];
}

export type RemoteCloseSettlementResult = {
  kind: 'committed' | 'replay';
  status: 'cancelled' | 'timed_out';
  settlementDigest: string;
};

export interface RunClosePending {
  status: 'cancelled' | 'timed_out';
  requestedAt: number;
  runDeadlineAt?: number;
  invocations: HeldCloseInvocation[];
}

export interface RemoteClosePendingNotice extends RunClosePending {
  workflowId: string;
  runId: string;
  /** Lifecycle revision. With `runId`, and `stepDeadlineAt` when present, the host's duplicate key. */
  revision: number;
  /**
   * Present when the run is not closing: this step's suspension deadline is due
   * while its invocation is in custody. Hold and resolve the invocation; there
   * is no run close to settle.
   */
  stepDeadlineAt?: number;
}

/** May settle the close before it resolves. Delivery is at least once. */
export type RemoteClosePendingNotifier = (
  notice: RemoteClosePendingNotice,
  signal: AbortSignal,
) => Promise<void>;

/** What the run object needs from the journal. */
export interface RemoteStepCloseReader {
  /** Whether the host settles closes of any workflow. */
  readonly hostHeldClose: boolean;
  /** Whether the host settles closes of this workflow. */
  holdsClose(workflowId: string): Promise<boolean>;
  readCloseBlockers(workflowId: string, runId: string): Promise<RemoteStepCloseBlocker[]>;
  /** The external hold on one generation, open or resolved. */
  readHold(
    invocationId: string,
    permitGeneration: number,
  ): Promise<RemoteStepHold | undefined>;
  recordCloseSettlement(settlement: RemoteCloseSettlement): Promise<void>;
  readCloseSettlement(
    invocationId: string,
    permitGeneration: number,
  ): Promise<{ outcome: RemoteStepSettlingOutcome; digest: string } | undefined>;
}
```

The run object passes the hold that `readHold` returns to
`closeSettlementRefusal`, because the settlement table depends on whether the
hold is unresolved, finalized or already settled, and a blocker's
`externallyHeld` shows only the first. The journal's public `readHold`
implements it.

In `do-runner/remote-step-close-notice.ts`, `WorkflowRemoteStepHost` gains
`notifyClosePending?: RemoteClosePendingNotifier` and `RemoteStepCloseNotice`
gains `closeSettlementDigest?: string`.

A step notice carries `status: 'timed_out'`, one invocation,
`requestedAt` equal to `stepDeadlineAt`, and `expired` computed as
`deadlineAt <= now` when the notice is built.

`RemoteStepJournal`:

- Constructor: `maxDispatchEpochs?: 1 | 2 | 3` (default 1) and
  `hostHeldClose?: boolean | { workflowIds: readonly string[] }` (default
  false). `hostHeldClose` without `verifyWorkflowCompletion` throws, because
  such a journal cannot dispatch workflow steps. An empty list, a repeated id
  and an id that is not path-safe throw.
- `issuePermit(invocationId, lifetimeMs, options?: { dispatchEpoch?: number })`.
  Omitting it means the current epoch and keeps today's refusal once the permit
  is consumed, even if it is fenced.
- `fenceDispatchEpoch({ invocationId, dispatchEpoch, permitGeneration, fenceDigest })`
  returns `{ kind: 'fenced' | 'replay' } & RemoteStepDispatchEpoch`.
- `readDispatchEpochs(invocationId)` returns
  `{ current: number; permitGeneration: number; fenced: RemoteStepDispatchEpoch[] }`.
- `holdInvocation({ invocationId, permitGeneration, holdDigest })` returns
  `{ kind: 'held' | 'replay'; hold: RemoteStepHold }`.
- `resolveHold({ invocationId, permitGeneration, outcome, digest })` returns
  `{ kind: 'resolved' | 'replay'; hold: RemoteStepHold }`.
- `readHold(invocationId, permitGeneration)` returns `RemoteStepHold | undefined`.
  The hold in all three answers has `resultRecorded: true` when the invocation
  has a recorded result.
- The members of `RemoteStepCloseReader`, marked `@internal`.
- The input of `verifyWorkflowCompletion` gains `dispatchEpoch` and
  `permitGeneration` of the presented permit. `recordResult` returns an added
  `dispatchEpoch`.
- `settleExpiredInvocations` also returns
  `awaitingHost: (RemoteStepCloseBlocker & { workflowId: string; runId: string })[]`,
  at most `limit` entries. It and `createRemoteStepExpirySweep` take
  `onAwaitingHost?: RemoteStepAwaitingHostListener`, exported from
  `do-runner/index.ts`:
  `(awaitingHost: RemoteStepExpirySweepResult['awaitingHost']) => void | Promise<void>`.
  With effective `hostHeldClose`, a list that is not empty goes to the callback
  before the first failure is thrown.

Every digest must match `SHA256_HEX`.

`RunSummary` gains `closePending?: RunClosePending` and
`closeSettlementDigest?: string`. While close-pending, `status` is `suspended`,
or `waiting` when a running leg was aborted. `RunLifecycleTransitionResult`
gains `closePending?: RunClosePending`. The run object's terminate and deadline
answer 202 with that summary; `doSummary` accepts it because it tests
`response.ok`. The run router's public terminate route also answers 202 when the
summary has `closePending`.

Private route additions under `/_flowsafe/workflow-remote-step/`, behind the
existing `authorizePrivateWorkflowDispatch`:

| Operation | Body |
| --- | --- |
| `ticket` | existing fields, optional `dispatchEpoch` |
| `fence` | `invocationId, dispatchEpoch, permitGeneration, fenceDigest` |
| `epochs` | `invocationId` |
| `hold` | `invocationId, permitGeneration, holdDigest` |
| `resolve-hold` | `invocationId, permitGeneration, outcome, digest` |
| `read-hold` | `invocationId, permitGeneration`; answers `{ hold }`, `null` when there is none, because JSON has no undefined |
| `settle-close` | `invocationId, digest, invocations`; `invocationId` must be one of `invocations` and selects the stored principal |

The route forwards the `settle-close` body unchanged to
`POST /runs/:workflowId/:runId/remote-step-close` on the run object, which
checks every entry of the list.

`fence`, `epochs`, `hold`, `resolve-hold` and `read-hold` also work when the
run has no owner, because an executor can outlive its run and `awaitingHost`
reports invocations of ended runs. The host credential and the invocation's
stored principal then authorize the request. If the run has an owner, it must
be that principal, with read access for `epochs` and `read-hold` and write
access for the others. `ticket`, `consume` and `result` still require
ownership. `settle-close` is forwarded without an owner too: the run object
checks the start receipt's principal, and only it can tell a replay from
`RUN_CLOSE_NOT_PENDING`.

New refusals carry `reason: { code }`. Existing messages and statuses do not
change. `RemoteStepRefusal` gains an optional `reason` argument.

| Code | Status | When |
| --- | --- | --- |
| `REMOTE_STEP_EPOCH_CAP` | 409 | the epoch is above `maxDispatchEpochs` |
| `REMOTE_STEP_EPOCH_UNFENCED` | 409 | n + 1 requested before n is fenced |
| `REMOTE_STEP_EPOCH_CHANGED` | 409 | the epoch or generation is not the current one |
| `REMOTE_STEP_FENCE_CONFLICT` | 409 | the same epoch was fenced with another digest |
| `REMOTE_STEP_HELD` | 409 | dispatch, resume, expiry or close settlement of a held invocation; resume or expiry of one in custody |
| `REMOTE_STEP_HOLD_CONFLICT` | 409 | same generation, different hold digest, outcome or resolution digest; a hold on a generation that has a `close` row; a second resolution that differs from that row |
| `REMOTE_STEP_HOLD_NOT_FOUND` | 404 | resolving a generation that has no hold |
| `REMOTE_STEP_RESULT_RETAINED` | 409 | a settling outcome while a result is recorded and `finalize` is still accepted |
| `REMOTE_STEP_FINALIZE_UNAVAILABLE` | 409 | `finalize` after the deadline, or once the run is closing or ended |
| `REMOTE_STEP_CANCEL_EXPIRED` | 409 | `cancel` for an invocation whose own deadline came first |
| `REMOTE_STEP_RUN_CLOSING` | 409 | a result submitted after the close was accepted |
| `RUN_CLOSE_NOT_PENDING` | 409 | a settlement for a run that is not close-pending and has no stored digest |
| `RUN_CLOSE_SETTLEMENT_MISMATCH` | 409 | the invocation set, a generation or an outcome is not legal for the pending close, or an outcome differs from a settling hold resolution |
| `RUN_CLOSE_SETTLEMENT_CONFLICT` | 409 | a different digest or outcome is already stored |

## Behavior when a response is lost

| Lost after | Result of a retry |
| --- | --- |
| `fenceDispatchEpoch` | Same digest: `replay` with the stored time. Different digest: conflict. |
| `issuePermit` for n + 1 | n + 1 is now the current epoch, so the same request returns the live unconsumed permit. If it expired, a new generation of the same epoch. |
| `consumePermit` | `already-consumed`. The raw permit cannot be recovered. The host fences this epoch and asks for the next; at the cap it holds the invocation or lets the run close. |
| `recordResult` | `replay` for the same bytes under any consumed epoch's permit |
| `holdInvocation`, `resolveHold` | `replay`. `readHold` answers before and after resolution. |
| Intent stored, nothing further | The alarm, armed before the intent was written, continues to C3 or C4. A repeated terminate does the same. |
| `closeHold` stored | Terminate, deadline and status return `closePending` with the original `requestedAt`. |
| Pending notice | Repeated by the alarm until the close is settled. |
| `close` rows stored, terminal not committed | The alarm, due 60 s after the settlement call, finds a row for every listed invocation with one digest and commits. A retry with that digest commits at once. Another digest: `RUN_CLOSE_SETTLEMENT_CONFLICT`. |
| Terminal stored, cleanup unfinished | The alarm completes the cleanup. A settlement retry answers `replay`. |
| Cleanup finished, invocation rows still open | The close-notice retry settles them; the `close` rows satisfy the custody trigger. |

## Before → after

### B/A-1. The first intent stands (`do-runner/runtime.ts`, `cancelActiveExecution`) — every host

Before:

```ts
        const existingIntent = lifecycle?.transitionIntent;
        if (existingIntent?.childCascadeStarted) {
          if (
            cas &&
            (existingIntent.status !== intendedStatus ||
              existingIntent.expectedRevision !== cas.expectedRevision ||
              existingIntent.expectedDeadlineAt !== cas.expectedDeadlineAt)
          )
            return undefined;
          return cancelTarget(existingIntent.status);
        }
        if (
          existingIntent?.status === intendedStatus &&
          (cas === undefined ||
            (existingIntent.expectedRevision === cas.expectedRevision &&
              existingIntent.expectedDeadlineAt === cas.expectedDeadlineAt))
        ) {
          return cancelTarget();
        }
```

After:

```ts
        const existingIntent = lifecycle?.transitionIntent;
        if (existingIntent) {
          if (
            cas &&
            (existingIntent.status !== intendedStatus ||
              existingIntent.expectedRevision !== cas.expectedRevision ||
              existingIntent.expectedDeadlineAt !== cas.expectedDeadlineAt)
          )
            return undefined;
          return cancelTarget(existingIntent.status);
        }
```

The second block is covered by the first. The later test
`existingIntent === undefined` in the `canceled` branch is then always true;
remove it.

### B/A-2. The same rule at the commit (`do-runner/runtime.ts`, `#transitionTerminalLocked`) — every host

Before:

```ts
    if (transitionIntent?.childCascadeStarted && cas === undefined)
      status = transitionIntent.status;
```
```ts
    if (
      cas !== undefined &&
      !intentMatchesCas &&
      (lifecycle?.revision !== cas.expectedRevision ||
```

After:

```ts
    if (transitionIntent && cas === undefined) status = transitionIntent.status;
```
```ts
    if (
      cas !== undefined &&
      !intentMatchesCas &&
      (transitionIntent !== undefined ||
        lifecycle?.revision !== cas.expectedRevision ||
```

`recordedIntentOnly` keeps its earlier check. A sweep that read the row after a
cancel was accepted holds the advanced revision, which is why the revision test
alone does not stop it.

### B/A-3. The run-close record (`do-runner/durable-object.ts`) — every host

New private members of `DurableObjectRunner`:

- `#armRunClose(workflowId, runId)`: arms the alarm through
  `#armNextAlarm(nextAttemptAt)`, then stores the record with
  `attempts: 0`, `armedAt: now` and `nextAttemptAt: now + 60 s`. An existing
  record keeps `attempts`, `nextAttemptAt` and `blockedSteps` and gets a new
  `armedAt`. It returns without doing anything when the host has no storage or
  no `setAlarm`, because `#armAlarmFor` throws there and terminate works on
  such a host today. A storage failure is logged and does not fail the request.
- `#clearRunClose()`: deletes the record. `#completeTerminalEffects` calls it
  next to both calls of `#completeChildCascade`, before the suspension
  reconcile re-arms, so an ordinary terminate leaves no extra wake.
- `#finishRunClose()`: the alarm duty.

`#armRunClose` is called before the first call into the runtime in the
`terminate` route (not `terminate-replay`), in the `deadline` route even when it
will answer `casMatched: false`, and in `#receiveChildCascade`. The call in the
deadline route also adopts a cancel that was stored before the upgrade.

`#armAlarmFor` before (at the base SHA; the close-notice feature adds
`remoteCloseDue`):

```ts
    const recoveryTimes = [recoveryDue, noticeDue, cascadeDue].filter(
      (time): time is number => time !== undefined,
    );
```

After: add the record's `nextAttemptAt` to the list. Without it, the next
re-arm deletes the alarm.

`#finishRunClose` runs in `alarm()` in its own `try`, directly after
`#retryChildCascade`:

1. Return if the record is absent or not due.
2. **Before any other work**, store `attempts + 1` and
   `nextAttemptAt = now + min(60 s × 2^attempts, 15 min)`. Every outcome that
   keeps the record, including a throw, then leaves a future due time.
   `nextDutyAlarmAt` floors a past time at one second, so a duty that fails
   without this would wake the object every second. An execution-fence refusal
   restores `attempts` and sets 60 s.
3. Read `authoritativeStartState(workflowId, runId, { includeLegacy: true })`.
   - No stored run, a lifecycle terminal with cleanup complete, or a terminal
     status without an intent and without a lifecycle terminal: delete the
     record.
   - No intent and not terminal: keep the record until 15 minutes after
     `armedAt`, then delete it. Terminate arms outside the operation lock, so
     an alarm can run between the arm and the intent.
   - An intent with `childCascadeStarted` while `CHILD_CASCADE_KEY` exists:
     return. `#retryChildCascade` owns it.
   - Any other intent, or a lifecycle terminal with cleanup unfinished: call
     `cascadeTerminateAsPrincipal` with the stored status, the owner (or the
     first stored replay principal, as `#retryChildCascade` does) and
     `#cascadeChildren`, then `#finalizeAndPublishTerminal`.

### B/A-4. Lifecycle version and fields (`do-runner/run-lifecycle.ts`)

Before, in `advanceLifecycle`:

```ts
    ...patch,
    version: 1,
    revision: nextLifecycleRevision(lifecycle?.revision ?? 0),
```

After:

```ts
export interface RunCloseHold {
  heldAt: number;
  invocations: HeldCloseInvocation[];
}
// RunLifecycleState: version: 1 | 2; transitionIntent.closeHold?: RunCloseHold;
// terminal.settlement?: { digest: string; settledAt: number };

/** Version 2 marks a close-pending lifecycle, which a reader that does not know the hold must refuse. */
function lifecycleVersion(state: Pick<RunLifecycleState, 'transitionIntent'>): 1 | 2 {
  return state.transitionIntent?.closeHold ? 2 : 1;
}
```

- `advanceLifecycle` computes the merged object, then sets
  `version: lifecycleVersion(next)`. `projectTerminalLifecycle` keeps
  `version: 1` and takes an optional `settlement`.
- `parseRunLifecycle` accepts 1 or 2. It refuses `version: 2` without a valid
  `closeHold`, and `closeHold` under `version: 1`.
- `transitionIntent()` and `terminal()` rebuild field by field, so a field that
  is not added there is dropped without an error. Validate `closeHold`: a
  nonempty list, path-safe unique ids, positive integer generations and
  deadlines, epoch 1 to 3, boolean `expired`. Set no upper count: a list that
  leaves out an invocation would close the run over it. Validate
  `settlement.digest` as SHA-256 hex and `settledAt` with `validTime`.
- In `runtime.ts`, `effectiveLifecycle` returns the persisted lifecycle for
  `closeHold` as it does for `childCascadeStarted`; its merged result otherwise
  takes `version` from the active leg.

`AGENT_RUN_CAN_USE_RESULT_SQL` tests `version = 1`. It applies to agent runs,
which never carry `closeHold`. Leave it.

### B/A-5. A close-pending row refuses leg writes (`do-runner/fenced-workflows-d1.ts`)

Before, in the lifecycle patch, `settledRowGuardSql` and `storedLiveSql`:

```ts
          AND ${lifecycleSql('snapshot', 'transitionIntent.childCascadeStarted')} IS NULL
```
```ts
    WHEN ${lifecycleSql(stored, 'transitionIntent.childCascadeStarted')} IS NOT NULL THEN 0
```

After: each of the three conditions also tests `transitionIntent.closeHold` the
same way. Without this a leg on another instance can write `canceled` or a
result over a close-pending row for as long as the host takes to settle. The
object's own writes use the exact-row replacement and are not affected, as with
the child cascade today.

### B/A-6. Tie rule (`do-runner/runtime.ts`, `cancelActiveExecution`)

New last parameter `expiryWinsAtDeadline = false`, passed as `true` only when a
close guard exists. After the `TERMINABLE_RUN_STATUSES` test:

```ts
        const decidedAt = expiryWinsAtDeadline ? Date.now() : now;
        const expiry =
          expiryWinsAtDeadline &&
          cas === undefined &&
          intendedStatus === 'cancelled' &&
          lifecycle?.deadlineAt !== undefined &&
          decidedAt >= lifecycle.deadlineAt
            ? { expectedRevision: lifecycle.revision, expectedDeadlineAt: lifecycle.deadlineAt }
            : undefined;
        const status = expiry ? 'timed_out' : intendedStatus;
```

Store `status`, `requestedAt: decidedAt` and `cas ?? expiry` as the expected
fields, and return `cancelTarget(status)`. The expected fields are required:
`deadlineRevisionSql` reads `transitionIntent.expectedRevision` for a
`timed_out` intent, and a missing value makes the sweep report
`malformed deadline`.

### B/A-7. The hold at the commit point (`do-runner/runtime.ts`, `#transitionTerminalLocked`)

`RunCloseGuard` is
`(state: WorkflowRunState) => Promise<readonly RemoteStepCloseBlocker[]>`.
`state` is the run as stored with its accepted intent. `TerminalTransitionOptions`
gains:

```ts
  closeGuard?: RunCloseGuard;
  closeSettlement?: { digest: string; settledAt: number };
```

When `closeGuard` is present, there is no intent, `cas` is undefined and
`status` is `cancelled`, apply the tie rule of B/A-6 next to the status line of
B/A-2.

Current code directly before the commit:

```ts
    if (beforeCommit) {
      await beforeCommit(status, async () => {
```

Insert before it:

```ts
    if (closeGuard || lifecycle?.transitionIntent?.closeHold) {
      if (!row) throw new RunStateUnreadableError(workflowId, runId);
      const writeIntent = async (closeHold?: RunCloseHold) => {
        const existing = lifecycle?.transitionIntent;
        const intent = advanceLifecycle(lifecycle, {
          transitionIntent: {
            ...existing,
            status,
            requestedAt: existing?.requestedAt ?? now,
            replayPrincipals: principals,
            ...expectedFields,
            ...(closeHold ? { closeHold } : {}),
          },
        });
        const stored =
          closeHold && isTerminalRunStatus(state.status)
            ? { ...state, status: 'waiting' as const }
            : state;
        state = await this.#persistLifecycle(workflowId, runId, stored, intent, now, source, row);
        row = { ...row, snapshot: JSON.stringify(state), updatedAt: new Date(now).toISOString() };
        lifecycle = intent;
      };
      // Permit consumption checks the stored intent, so custody read after this write cannot grow.
      if (!lifecycle?.transitionIntent) await writeIntent();
      let hold = lifecycle?.transitionIntent?.closeHold;
      if (!hold && closeGuard) {
        const blockers = await closeGuard(state);
        if (blockers.length > 0) {
          hold = {
            heldAt: Date.now(),
            invocations: blockers.map((blocker) => heldCloseInvocation(blocker, lifecycle)),
          };
          await writeIntent(hold);
        }
      }
      if (hold && !closeSettlement) return pendingClose(/* transitioned: false, casMatched: true, closePending */);
    }
```

- `expectedFields` are the `cas` or tie-rule fields when present.
  `heldCloseInvocation` picks the stored fields and computes `expired` as
  defined under [Legal settlements](#legal-settlements).
- **Why `waiting`.** Aborting a running parallel leg leaves Mastra's `canceled`
  in the snapshot. `RUN_TERMINAL_SNAPSHOT_SQL` and `isTerminalRunStatus` read
  that as finished. For as long as the host takes, the run would look ended,
  leave the `runs` drain category, and could be read as deletable by retention.
  `waiting` is terminable and non-terminal for all of these, and the settlement
  commit replaces it.
- TypeScript does not carry the narrowing of `row` into the closure; assign it
  to a non-optional local.
- The later `beforeCommit` block reads the old `transitionIntent` constant.
  Recompute it and `intentMatchesTransition` from `lifecycle` after this
  insert, or `commitIntent` drops `closeHold`.
- `projectTerminalLifecycle` receives `closeSettlement`. A miss in
  `writeIntent` throws `RowChangedError`, and `#retryOnRowChange` decides again
  from the new row. In `settleInterruptedRun` the same error maps to `live`, as
  today.
- A `casMatched: false` answer includes `closePending` when a hold is stored.
- Held close needs storage with exact-row replacement (`createD1Storage()`).
  Other storage answers `RunStateUnreadableError` and commits nothing.

`terminateAsPrincipal`, `timeOutAsPrincipal`, `cascadeTerminateAsPrincipal` and
`settleInterruptedRun` take `closeGuard` as an optional last parameter. Add
`settleHeldClose(workflowId, runId, settlement, beforeCommit)`: it requires a
stored `closeHold`, otherwise `RUN_CLOSE_NOT_PENDING`, and calls the transition
with the stored status. It needs no guard, because custody cannot grow after
the intent.

`summarizeState` projects `closePending` and `closeSettlementDigest`. Its
terminal branch returns early, so set the digest before that return.

### B/A-8. Run object under held close (`do-runner/durable-object.ts`)

Terminate, current:

```ts
          await runtime.cancelActiveExecution(
            workflowId,
            runId,
            'cancelled',
            replayPrincipals,
          );
```
```ts
        const summary = await this.#finalizeAndPublishTerminal(
          runtime,
          workflowId,
          runId,
          owner ?? principal,
          result,
        );
        return json(summary);
```

Target:

```ts
      const closeGuard = await this.#remoteCloseGuard(runtime, workflowId, runId);
      await this.#armRunClose(workflowId, runId, { required: closeGuard !== undefined });
      // cancelActiveExecution(..., undefined, undefined, closeGuard !== undefined)
      // terminateAsPrincipal(..., closeGuard)
        if (result.closePending)
          return json(await this.#publishPendingClose(workflowId, runId, result), 202);
```

- `#remoteCloseGuard` returns `undefined` when
  `workflowRemoteStepHost(env)?.notifyClosePending` is undefined, **without**
  resolving the reader, so other hosts gain no failure mode. Otherwise it
  resolves the reader and returns a `RunCloseGuard` over `readCloseBlockers`.
  If nothing threw, a missing reader or `hostHeldClose` not `true` answers 503
  for every run and stores nothing. When the reader's `holdsClose(workflowId)` is
  false, it returns `undefined`, even if `workflowRemoteStepHost` throws (D-8b).
- When `workflowRemoteStepHost` or `workflowRemoteSteps` throws,
  `#remoteCloseGuard` reads the stored run. If its `context` contains the
  workflow remote step marker (`mayHoldRemoteStep`), it answers 503 and stores
  nothing. Otherwise it returns a guard that repeats the test on the state
  stored with the intent. If that state has the marker, the request answers
  503, the intent stays stored, and the alarm finishes the close once the hooks
  work. If it has none, the run ends. When `workflowRemoteStepHost` throws and
  the reader does not report `hostHeldClose: true`, it returns `undefined`,
  because nothing shows that the host settles closes.
- Declare the return type of `workflowRemoteSteps` as
  `WorkflowRemoteStepContinuationReader & Partial<RemoteStepCloseReader>`.
- `#armRunClose` gains the third parameter. With `required: true` it throws
  instead of logging when it cannot arm or store. Held close without a wake could strand the run.
- `#publishPendingClose` calls `#armRunClose` again in case the record was
  removed, sets `blockedSteps: '*'` and a due time one second out, arms, and
  broadcasts the summary. It does not call the host.

**Call sites of the terminal transition.** Every site marked "guard" calls
`#armRunClose` before its first call into the runtime.

| Site | Class | Change and evidence |
| --- | --- | --- |
| Run object `terminate` | needs change | guard; pending branch as above |
| Run object `deadline` | needs change | guard; the pending branch goes **before** `if (!result.casMatched \|\| result.cleanup.cleanupCompleted)`, which otherwise runs the closed-run settlement |
| `#receiveChildCascade` | needs change | guard; a pending result publishes and returns `done()` |
| `#retryChildCascade` | needs variant | guard. With a stored `closeHold` it reads the recorded settlement and passes it as `closeSettlement`, so the retry commits. If none is recorded it throws, so its existing backoff applies; a plain return would leave its due time in the past. |
| `#settleInterruptedLeg` | needs change | guard; a pending result publishes, clears the leg marker and skips `#finalizeTerminal` |
| `#finishRunClose` | needs change | see the duty below |
| Start recovery (`RunnerRuntime.recoverStartAttempt`) | safe | `recoverStartAttempt` completes an initial row only when `state.provenance.initialAdmission === true` and `resumeCounts.length === 0`, so no step has suspended and no invocation exists; otherwise it replays a stored terminal |
| `agent-host/thread-host.ts`, both calls | safe | agent targets; no guard is passed, and the custody trigger tests `target_kind = 'workflow'` |
| `RunnerRuntime.terminate` / `timeOut` called directly | safe with a documented limit | they pass no guard but still honor a stored `closeHold`. Document that a host goes through the run object. |

**The duty under held close.** Steps 1 and 2 of B/A-3 stay. Step 3 becomes:

1. No stored run, or finished with cleanup complete: delete the record.
2. No intent, `blockedSteps` not empty: read the blockers again. If some steps
   are still blocked, store the new list, keep the record and collect one step
   notice per blocked invocation. A host that uses only external holds has no
   callback and gets no notice; the record still rechecks the step. Otherwise remove the list.
3. No intent, no blocked step: the 15-minute rule of B/A-3.
4. An intent without `closeHold`, or a terminal with cleanup unfinished: the
   last case of B/A-3 with the guard, then finalize or publish the pending
   close.
5. `closeHold`, and a `close` row with one digest for every listed invocation:
   commit through `settleHeldClose`, then finalize.
6. `closeHold` otherwise: set `blockedSteps: '*'` and collect the pending
   notice.

`alarm()` calls `notifyClosePending(notice, signal)` for each collected notice
**after** `#withOperationLock` has returned, if the host defines the member, in a `finally` so that a rethrown
owner-recovery error does not drop it. Each call is bound to its host object,
runs under one 25 s `AbortSignal` through `waitForSignal`, and a failure is
logged. The next attempt was stored before the call, so nothing is written
afterwards.

**Settlement route.** `POST /runs/:workflowId/:runId/remote-step-close`, inside
`#withOperationLock`. Copy the identity checks of `remote-step-resume`:
deployment, prefix, principal, start token and owner. After cleanup the owner
is gone; use the `#readStartPrincipalReceipt` check that the `already-applied`
answer uses. Order:

1. Read the lifecycle. If terminal, compare the digest with
   `terminal.settlement`, or with the `close` rows when that field is missing,
   and answer `replay` or `RUN_CLOSE_SETTLEMENT_CONFLICT`.
2. Require `closeHold`, otherwise `RUN_CLOSE_NOT_PENDING`.
3. Match the exact set of ids and generations, then each outcome against the
   settlement table.
4. Set the record's `nextAttemptAt` to now + 60 s, creating the record if it is
   absent, and arm.
5. `recordCloseSettlement`, `settleHeldClose`, `#finalizeAndPublishTerminal`.

**Suspension deadlines.** `#runDueSuspensionDeadline`, current:

```ts
      const runtime = this.#ensureRuntime();
      entry = dueSuspensionDeadline(stored, now);
```

Target: when at least one entry is due and the reader has `readCloseBlockers`,
read the blockers before an entry is selected, and call
`dueSuspensionDeadline` on the record without the blocked steps. A step is
blocked when `entry.step` equals `stepPath.join('.')` of a blocker. Without
effective `hostHeldClose`, only blockers with `externallyHeld` count.

- Blocked entries stay stored, unchanged and uncharged. Other due steps of the
  run still resume.
- The blocked steps are written to the run-close record, creating it if
  needed. The first time a step is found blocked, a step notice is collected.
- When the run has an intent and a close guard exists, the duty resumes
  nothing.
- A failed blocker read returns `false`, as an unbuildable runtime does, and
  charges no entry.
- `#armAlarmFor` passes `nextSuspensionDeadlineAt` a record without the
  `blockedSteps`; with `'*'` it passes none. A due time that nobody may act on
  would otherwise wake the object every second.

The host's resolution of an external hold does not wake the object, so a step
resumes up to 15 minutes after its hold is resolved. Document this.

The ordinary `resume` action reads the blockers for the resumed step and
answers `409 REMOTE_STEP_HELD`.

### B/A-9. Journal (`do-runner/remote-step-journal.ts`)

Shared SQL fragments take the table name or alias, because the expiry
candidate query aliases the table as `i`. They bind no value, so no existing
placeholder number moves:

- *unresolved hold*: an `external` row without an outcome;
- *custody*: the condition of the custody trigger up to its `NOT EXISTS`;
- *settling row*: a hold row of the current generation with one of the three
  settling outcomes;
- *in scope*: a scope row equal to `*` or to the row's `workflow_id`;
- *awaits the host*: custody, in scope and no settling row.

**`issuePermit`**, current:

```ts
    if (
      invocation.status === 'failed' ||
      invocation.permitConsumedAt !== undefined
    )
      throw new RemoteStepRefusal(409, 'remote step dispatch is active');
```
```sql
          AND permit_consumed_at IS NULL AND request_json = ?
```

Target: read the current epoch first, before the branch that returns a live
permit, and refuse a held invocation there too. `const advances = options?.dispatchEpoch === current + 1`. Refuse an
epoch other than `current` or `current + 1`, then one above the cap, then
`advances` without a fence row. Skip only the `permitConsumedAt` half of the
throw when `advances` is true. In the `UPDATE`, replace
`permit_consumed_at IS NULL` with:

```ts
const priorPermitSql = advances
  ? `permit_consumed_at IS NOT NULL AND result_json IS NULL AND EXISTS (
       SELECT 1 FROM ${REMOTE_STEP_EPOCH_TABLE} e
       WHERE e.invocation_id = ${REMOTE_STEP_TABLE}.invocation_id
         AND e.permit_generation = ${REMOTE_STEP_TABLE}.permit_generation)`
  : 'permit_consumed_at IS NULL';
```

It adds no bind value, so `this.#admission(invocation, 13)` stays 13. The gate
predicate numbers its placeholders after that count; any new `?` before it must
change the number here, and 16 in `consumePermit`. Both statements also gain
"no unresolved hold", as does `claimWorkflowResume`.

**`fenceDispatchEpoch`** is one `INSERT ... SELECT` from the invocation row,
guarded by generation, `status = 'dispatched'`, consumed, no result and the
computed epoch, with `ON CONFLICT DO NOTHING RETURNING *`. On no row, reread and
compare.

**`recordResult`**, current:

```ts
    if (!(await credentialsMatch(presentedDigest, permitDigest)))
      throw new RemoteStepRefusal(403, 'remote step permit is invalid');
```
```sql
        WHERE invocation_id = ? AND permit_digest = ?
          AND permit_consumed_at IS NOT NULL AND result_json IS NULL
          AND status = 'dispatched'
          AND (target_kind <> 'workflow' OR deadline_at > ?)
```

Target: the candidates are the row's own consumed permit, if any, and every
epoch row. Compare the presented digest with each through `credentialsMatch`,
without stopping early. No candidate keeps
`remote step permit was not consumed`; candidates without a match keep 403. The
write becomes:

```sql
        SET ..., permit_digest = COALESCE(permit_digest, ?),
            permit_consumed_at = COALESCE(permit_consumed_at, ?)
        WHERE invocation_id = ? AND result_json IS NULL AND status = 'dispatched'
          AND ((permit_digest = ? AND permit_consumed_at IS NOT NULL)
            OR EXISTS (SELECT 1 FROM flowsafe_remote_step_epochs e
              WHERE e.invocation_id = flowsafe_remote_step_invocations.invocation_id
                AND e.permit_digest = ?))
          AND (target_kind <> 'workflow' OR deadline_at > ?)
```

For a workflow target that `holdsClose` covers, append
`AND EXISTS (this run's snapshot row that satisfies SNAPSHOT_EXECUTION_OPEN_SQL)`.
On a miss with no result stored, reread the snapshot to answer
`REMOTE_STEP_RUN_CLOSING`. Agents have no epoch rows, so the epoch branch never
applies to them.

**`holdInvocation`** is one `INSERT ... SELECT` from the invocation row, guarded
by generation, status and "no `close` row for this generation". It needs no
open run.

**`resolveHold`** is one `#transaction`:

1. Set the outcome, digest and time where the hold is unresolved, or where its
   outcome is `finalize` under the I12 conditions, **and** the invocation has
   that generation and status `dispatched` or `result-retained`, **and** the
   outcome is legal. A settling outcome for an unresolved hold also requires
   that the run cannot still use a recorded result: `result_json` is null or
   `finalize` would be refused. A settling outcome after `finalize` also
   requires that no `close` row of the generation has another outcome.
2. For a settling outcome, set the invocation `failed` with the mapped
   `settlement_outcome`, `settled_at` and both write counters, where the hold
   row now carries this outcome and digest.

Statement 1 must come first, or the hold trigger aborts statement 2. `finalize`
is statement 1 alone. No close notice is stored, because the host made this
settlement itself. The legality test is SQL in statement 1, so an intent
stored at the same moment cannot slip between a check and the write. For
`cancel` (`L` is the lifecycle path in the snapshot):

```sql
CASE
  WHEN the run has no snapshot row THEN deadline_at > :now
  WHEN NOT json_valid(snapshot) THEN 0
  WHEN L.transitionIntent exists THEN L.transitionIntent.status = 'cancelled'
    AND deadline_at > L.transitionIntent.requestedAt
  WHEN L.terminal exists THEN L.terminal.status = 'cancelled'
    AND deadline_at > L.terminal.transitionedAt
  ELSE deadline_at > :now
END
```

**`recordCloseSettlement`** is one
`INSERT ... SELECT ... FROM json_each(?) ... ON CONFLICT DO NOTHING` over all
listed invocations, with the conditions that none of them has an unresolved
hold and none has a hold resolved with a settling outcome other than the one
named, so all rows are written or none. Reread all rows and compare. Another
digest or outcome means `RUN_CLOSE_SETTLEMENT_CONFLICT`. No rows means
`REMOTE_STEP_HELD` when a listed invocation has an unresolved hold, otherwise
`RUN_CLOSE_SETTLEMENT_MISMATCH`.

**`readCloseBlockers`** returns this run's invocations in custody or with an
unresolved hold, ordered by id.

**`registerWorkflow`** always runs an `UPDATE` to lower the deadline, which a
held row refuses. Add "no unresolved hold" to that `UPDATE`; on no row, reread
by the same identity and return the stored row unchanged when it is held.

**`settleClosedRunInvocations` and `#settleExpiredInvocation`.** Add to the one
`where` string each method shares between the notice `INSERT` and the `UPDATE`:
no unresolved hold, and with effective `hostHeldClose`, not "awaits the host".
If only the `UPDATE` had these terms, a notice would report an invocation as
settled that is not. Also:

- In `settleClosedRunInvocations`, a resultless row with a `close` row takes its
  `settlement_outcome` from that row: `cancel` gives `terminal-not-success`,
  an expiry gives `deadline-expired`. The clock comparison applies only
  without a `close` row, because a settlement can arrive after the deadline of
  an invocation that was cancelled in time.
- The notice's `permit_consumed` is also true when the invocation has an epoch
  row. After a fence and a reissue `permit_consumed_at` is null although an
  executor ran.
- `readCloseNotice` adds `closeSettlementDigest` from the `close` rows.
- `#settleExpiredInvocation` refuses `REMOTE_STEP_HELD` before the write. For a
  resultless row with a `close` row it takes the outcome from that row by the
  same mapping, and `deadline-expired` otherwise.
- The candidate query of `settleExpiredInvocations` gets the same terms, or
  held rows fill every page and starve the others.
- `awaitingHost` is a separate query: rows that await the host, without an
  unresolved hold, whose deadline has passed or whose run is terminal or
  absent, and whose run has no `transitionIntent` (D-14a). Order by invocation id from a
  random UUID, wrapping around once, at most `limit`. The host holds and
  resolves each; after an earlier `finalize` it resolves directly. With
  effective `hostHeldClose`, `settleExpiredInvocations` runs this query even
  after a settlement failed, awaits `onAwaitingHost` with a list that is not
  empty, then throws the first failure. An error of the query or the callback
  is thrown only if no settlement failed.

### B/A-10. Deadline sweep (`do-runner/d1-storage.ts`, `deadlineCandidateSql`)

After the `disputed` clause add:

```sql
    AND json_type(${column}, '${DEADLINE_LIFECYCLE_PATH}.transitionIntent.closeHold') IS NULL
```

The run object's alarm owns a close-pending run. Without this, every sweep
selects it again and it uses up the sweep limit. No bind value is added.

### B/A-11. Drain inventory (`do-runner/inventory.ts`)

Current, in `#remoteStepQuery`:

```ts
      OR (status IN ('pending', 'dispatched') AND result_json IS NULL AND deadline_at <= ?
        AND permit_consumed_at IS NULL
        AND table_prefix = ? ${noLiveRun}))) IS TRUE`;
```

- Exclude from `expired` an invocation that has an unresolved hold, **or that
  has a row in `flowsafe_remote_step_epochs` and is not settled**. After epoch
  1 is consumed and fenced and epoch 2 is issued but not consumed,
  `permit_consumed_at` is null, and the row would leave drain work while the
  first executor may still act.
- Add the `work` category `remote-step-holds`: unresolved `external` rows, key
  `invocation_id, permit_generation`, detail `held_at`.
- Register both tables in `FLOWSAFE_TABLES` and in the category descriptors.
  Register `flowsafe_remote_step_held_workflows` there as `excluded`: it is
  configuration, and `remote-steps` counts the invocations it covers.
- Probe `sqlite_schema` for both tables, as the method does for the snapshot
  table. A database without them reads as before.

A close-pending run stays in `runs`, and its invocations in `remote-steps`.

## Must not change

- With no option set: every response, refusal message, status and stored value
  of 0.39.0, including a cancel after the run deadline ending `cancelled`. The
  exceptions are the two defects fixed by B/A-1 to B/A-3, the two empty tables,
  the hold trigger, the empty `awaitingHost`, and one addition on a host that
  defines `workflowRemoteSteps`: an ordinary resume or a due suspension deadline
  first reads the stored run, and for a run suspended on a workflow remote step
  it also needs that hook to succeed.
- Agent remote steps and notification operations.
- `RemoteStepPermit`, whose exact keys the private route parses, and one-time
  delivery of the raw permit.
- First result wins, byte-identical replay, and `verifyWorkflowCompletion`
  before any result is stored.
- The mutation-epoch and fence checks on issue, consume and resume.
- The write-version trigger: every journal `UPDATE` increments both
  `write_revision` and `write_generation`.
- Digests are opaque. No term from a host's business domain appears in names,
  docs or tests.

## Out of scope

- **An interrupted cancel of an agent run.** The first-intent rule covers agent
  runs through the shared runtime. The thread object has no alarm duty for
  runs, so an agent cancel that stopped after its intent still needs a repeated
  terminate.
- **A cancel stored before the upgrade on a run without a deadline.** No sweep
  selects it, and `awaitingHost` leaves it out (D-14a). A repeated terminate
  finishes it. It stays visible under `runs` in the drain inventory.
- **Holding runs that end as `failed` or `success`.** D-14.
- **Cancelling children while the parent is close-pending.** It needs a cascade
  without a commit, and its retry record ends after 24 hours.
- **Waking the run object when a hold is resolved.** The backoff rechecks it.
- **A schema version 6, or altering the invocation table.** D-5.
- **Agent targets for epochs, holds and held close.** D-21.

## Verification

CI on every pull request to `dev`: workflow `.github/workflows/ci.yml`, job
`verify-core` (Install, `.github` checks, Lint, Typecheck, Test, Build, Node
tools, docs checks, API docs, release checks, packed Breakwater and Flowsafe
surfaces, signals client export, react-18 typecheck, React Doctor,
`spike:verify`) and the aggregate job `verify`. Job `mastra-compat` is a signal
and not a gate. `Documentation links` (`docs-links.yml`) covers the docs.
`ci.yml` runs only for pull requests to and pushes on `main` and `dev`, so a
branch gets CI through a pull request to `dev`, draft or not. No check here
needs a command CI does not run.

Load the repository's test-writing guidance before adding tests. Anything that
depends on a trigger or a `WHERE` clause runs on the suite's SQLite-backed D1
fixture, not on a mock.

Risk review before merge, beyond CI: the stored-cancel fix, and the held-close
branch as a whole (terminal state, settlement, authorization of a new route).

### Acceptance → test map

Files are under `packages/flowsafe/src/`. "Clock" means a controlled clock.

| # | Behavior | Test file → assertion |
| --- | --- | --- |
| 1 | An accepted cancel survives a later sweep | `do-runner/runtime.test.ts` → cancel intent stored, `cancelActiveExecution` and `timeOut` with the advanced revision: `casMatched: false`, status stays `cancelled`; reverse order: expiry stays `timed_out`; no option set |
| 2 | A cancel that stopped after its intent is finished | `do-runner/durable-object.test.ts` → suspended run without a deadline, storage throws after the intent write, new object, alarm only: `cancelled`, cleanup complete, record gone |
| 3 | A cancel stored before the upgrade is adopted | same file → intent, no record, run with a deadline: one `deadline` call, then the alarm: `cancelled` |
| 4 | The record does not disturb hosts without alarms | same file → storage without `setAlarm`: terminate answers as before |
| 5 | A failing duty backs off; an alarm between arm and intent keeps the record | same file, clock → runtime throws on each wake: due times 60, 120, 240, 480 and 900 s; no intent: kept for 15 minutes, then deleted |
| 6 | Additive schema | `do-runner/remote-step-journal.test.ts` → a 0.39.0 database with rows in every status initializes twice, rows and version unchanged; with one new object missing it converges; an altered object answers 503 |
| 7 | Epochs | same file → n + 1 refused before the fence, above the cap and without `dispatchEpoch`; two concurrent issues give one permit; three epochs give three digests |
| 8 | Late results | same file → epoch n before n + 1 is consumed, after it, and after n + 1's result, each with equal and different bytes; in the first case the result is readable and resumable |
| 9 | Holds | same file → each blocked action refused; a result accepted and not resumable; every cell of the `resolveHold` table; a settling outcome refused while the run can use the recorded result, and accepted with `resultRecorded` once it cannot; a second resolution that contradicts a `close` row, and a close settlement that contradicts a settled hold, refused; replay and conflict; `readHold` by an earlier generation; `register` repeated for a held invocation returns the stored row; no hold after a `close` row |
| 10 | Custody | same file → with the option, expiry and closed-run settlement leave a consumed invocation and settle its neighbors, and no close notice names it; an expiry sweep between a recorded `cancel` and the run's commit stores `terminal-not-success`; without it, today's result |
| 11 | `awaitingHost` | same file → deadline passed on a run without one; run `failed` with a parallel step in custody; run closed by 0.39.0's SQL; close-pending runs and runs with an intent but no `closeHold` left out; more than `limit` rows are all reported over repeated calls; another row that never settles: `onAwaitingHost` gets the list and the sweep throws that failure |
| 12 | Older and mixed writers | same file → 0.39.0's expiry SQL, run verbatim, aborts on a held row and on custody; a journal built without the option on a database with the custody trigger refuses a result on a closing run |
| 13 | Sweep progress | same file → more than `limit` held expired rows do not hide later rows |
| 14 | Inventory | `do-runner/inventory.test.ts` → a held row past its deadline is `work`; epoch 1 fenced and epoch 2 unconsumed on a `failed` run is `work`; a database without the new tables reads; `do-runner/mastra-schema-guard.test.ts` includes both tables |
| 15 | Tie at the run deadline | `do-runner/durable-object.test.ts`, clock → cancel 1 ms before, at and 1 ms after |
| 16 | Permit consumption racing terminate | `host-kit/remote-step-held-close.test.ts`, which joins the run object and the real journal → refused and the run closes, or close-pending; never a terminal run with a consumed unsettled invocation |
| 17 | Every path reaches close-pending with an armed record | `do-runner/durable-object.test.ts` → terminate, deadline, interrupted leg; `do-runner/child-runs.test.ts` → parent cascade |
| 18 | Stops | same file → throw after each durable write of the lost-response table, then alarm only, then retried request only: one terminal state, one digest |
| 19 | Settlement | `host-kit/remote-step-held-close.test.ts`, with the real journal → every cell of the settlement table, each accepted one ending in a terminal run, including `finalize` without a result and an invocation that expired before the cancel; wrong set; wrong generation; different digest before and after commit; replay after ownership release |
| 20 | A running parallel leg at the cancel | `do-runner/durable-object.test.ts` → status `waiting`, `closePending` present, still in `runs`, not matched by the terminal predicate retention uses; a late leg write is refused |
| 21 | Suspension deadlines | same file, clock → a step in custody is not resumed and spends no attempt; a parallel due step resumes in the same wake; the object does not wake every second; the host gets a step notice; after hold and resolve the step resumes |
| 22 | Notice delivery | same file → the handler settles the close before it resolves; a handler that hangs is aborted at 25 s and terminate has already answered |
| 23 | Activation | same file → `notifyClosed` alone: terminate works without `hostHeldClose`; `notifyClosePending` without it: 503 and nothing stored; no hook and a throwing reader: terminate unaffected; either hook throws: a run without a remote step ends, a run with one answers 503 and stores nothing, also while its row is `running`; a run that reaches a remote step during the request answers 503 and keeps its intent |
| 23a | Held-close scope (D-8a, D-8b) | `host-kit/remote-step-held-close.test.ts` → with one of two workflows listed: a consumed run of the other ends at once with 200 and its invocation settles; the listed one answers 202; a cancel at the run deadline is `timed_out` only for the listed one; a held invocation does not keep an unlisted run open; the sweep settles the unlisted invocation and reports the listed one. `do-runner/remote-step-journal.test.ts` → malformed scopes, union of two scopes, a journal without the option, custody and late results outside the scope, a missing scope table, the turn-off order. `do-runner/durable-object.test.ts` → a throwing host hook outside the scope |
| 24 | Lifecycle versions | `do-runner/run-lifecycle.test.ts` → the 0.39.0 parser logic throws on `version: 2` and reads a terminal with `settlement`; each malformed `closeHold` is refused |
| 25 | Private routes | `host-kit/flowsafe-worker.test.ts`, which holds the existing tests of this route → authorization, exact body, optional `dispatchEpoch`, principal mismatch, coded refusal passed through, for each operation; a `settle-close` body above 64 KiB is accepted |
| 26 | Workerd | `packages/flowsafe/scripts/spike-verify.mjs`, CI step `Spike verify` → consume, terminate with 202, kill and restart workerd, the notice arrives, the fixture host settles inside its handler, the run is `cancelled` with the digest, the settlement replays. Second scenario: epoch 1 consumed and fenced, epoch 2 issued, epoch 1's late result wins, the run resumes. |

## Checkpoints

Writer rule, repeated in every checkpoint: **public repository; never name a
consuming host, its products, organizations, runs, accounts, URLs, incident
dates or secrets in code, comments, tests, changesets, commits or pull request
text; say "a host".** New source files carry the SPDX header. Comments state
what the code is, not how it changed.

| Order | Checkpoint | Starts when | Can run beside |
| --- | --- | --- | --- |
| 0 | CP-NOTICE, close-notice feature | built; needs CI and merge | CP-CANCEL (writing) |
| 1 | CP-CANCEL, stored-cancel fix | now; merges after CP-NOTICE | CP-NOTICE, CP-CONTRACT, CP-JOURNAL |
| 2 | CP-CONTRACT, shared contract file | CP-NOTICE merged | CP-CANCEL |
| 3 | CP-JOURNAL | CP-CONTRACT committed | CP-CANCEL, CP-CLOSE |
| 4 | CP-CLOSE | CP-CONTRACT committed **and** CP-CANCEL merged | CP-JOURNAL |
| 5 | CP-HOST, host surface and proof | CP-JOURNAL and CP-CLOSE merged into the feature branch | nothing |

CP-CONTRACT to CP-HOST share the feature branch `feat/flowsafe-held-close` and
reach `dev` in **one** pull request. A release of the journal side alone would
let a host turn on custody with no way to settle it. CP-JOURNAL and CP-CLOSE
each open a draft pull request to `dev` only to get CI, and are closed after
their branch is merged into the feature branch. Their files are disjoint.

### CP-NOTICE: close notices

Branch `feat/flowsafe-close-notice`. Not specified here. Done when it is on
`dev` with `verify` green.

### CP-CANCEL: an accepted cancel stands and is finished

- Implements: D-1 to D-4, B/A-1 to B/A-3.
- Files: `do-runner/runtime.ts`, `do-runner/durable-object.ts`,
  `do-runner/runtime.test.ts`, `do-runner/durable-object.test.ts`,
  `docs/do-runner-design.md` (Terminate steps, and the alarm duties),
  `.changeset/flowsafe-stored-cancel.md`.
- Branch from `origin/dev`. It shares the `recoveryTimes` list and the duty
  order in `alarm()` with CP-NOTICE. Rebase onto the merged CP-NOTICE and keep
  both entries.
- Tests: 1 to 5.
- Changeset: `"@proofoftech/flowsafe": patch` — "A run-deadline sweep no longer
  turns an accepted cancellation into `timed_out`, and a cancellation no longer
  replaces a stored expiry: the first accepted one keeps its status. The run
  object now finishes a cancellation or expiry that stopped before the run
  ended, including on a suspended run without a deadline."
- PR: `fix(flowsafe): keep the first accepted close and finish an interrupted one`.
- Acceptance: tests pass in `verify-core`; risk review done.

### CP-CONTRACT: the shared contract

- One commit, the first on `feat/flowsafe-held-close`, branched from `dev` after
  CP-NOTICE.
- Files: `do-runner/remote-step-control.ts` (new): everything in the
  [Public API](#public-api) code block, the DDL and trigger text.
  `do-runner/remote-step-close-notice.ts`: the two optional members, imported
  as types.
- No behavior and no export from `do-runner/index.ts`.
- Acceptance: Lint and Typecheck pass on this commit alone. CP-JOURNAL and
  CP-CLOSE then type-check separately: neither imports a name the other adds.

### CP-JOURNAL: epochs, holds and the journal side of held close

- Implements: D-5, D-8, D-11, D-12, D-15 to D-23; the journal tables; B/A-9;
  B/A-11.
- Files: `do-runner/remote-step-journal.ts` and test,
  `do-runner/remote-step-expiry.ts`, `do-runner/inventory.ts` and test, `do-runner/index.ts` (exports of names declared in
  `remote-step-control.ts` and `remote-step-journal.ts` only),
  `do-runner/mastra-schema-guard.test.ts`.
- `RemoteStepJournal implements RemoteStepCloseReader`, so a drift from the
  contract fails Typecheck.
- Tests: 6 to 14.
- Acceptance: Typecheck and Test pass without CP-CLOSE.

### CP-CLOSE: the run object and runtime side of held close

- Implements: D-6, D-7, D-9, D-10, D-13, D-14; B/A-4 to B/A-8; B/A-10.
- Files: `do-runner/run-lifecycle.ts`, `do-runner/runtime.ts`,
  `do-runner/durable-object.ts`, `do-runner/fenced-workflows-d1.ts`,
  `do-runner/d1-storage.ts`, and their tests.
- Merge `dev` into the feature branch after CP-CANCEL merges and before this
  checkpoint starts. It extends CP-CANCEL's record and duty.
- Its tests use a fake `RemoteStepCloseReader`.
- Tests: 15 to 24. Those that need the real journal (16, and the end states of
  19) are completed in CP-HOST.
- Acceptance: Typecheck and Test pass without CP-JOURNAL.

### CP-HOST: private routes, exports, docs and the workerd proof

- Files: `agent-host/workflow-remote-step-route.ts`,
  `agent-host/thread-topology.ts`, `agent-host/index.ts`,
  `host-kit/do-run-topology.ts`, `host-kit/do-response.ts`, their tests,
  `host-kit/index.ts`, `host-kit/flowsafe-worker.test.ts`,
  `host-kit/remote-step-held-close.test.ts`,
  `host-kit/run-router.ts` (202 for a pending close) and its test,
  `do-runner/index.ts` (names declared in CP-CLOSE's files),
  `packages/flowsafe/spike/worker.ts`,
  `packages/flowsafe/scripts/spike-verify.mjs`,
  `packages/flowsafe/scripts/agent-host-pack-test.mjs`,
  `docs/do-runner-design.md`, `docs/api-reference.md`,
  `docs/proposals/flowsafe-remote-step-broker.md`,
  `packages/flowsafe/README.md`, `.changeset/flowsafe-held-close.md`.
- The route reads at most 64 KiB. Allow 1 MiB for `settle-close`, whose list
  grows with the run's invocations, and use the same bound in the run object.
- `exactBody` demands an exact key count. Allow the optional `dispatchEpoch`
  for `ticket` only.
- `publicRunSummary` copies an allow-list of fields. Add `closePending` and
  `closeSettlementDigest` with validation, or they disappear.
- The new members of `WorkflowRemoteStepDispatchReader` and
  `WorkflowDispatchPort` are optional. A missing method answers
  `503 remote steps are unavailable`.
- `DoRunRemoteStepTopology` gains an optional method for `remote-step-close`,
  built like `resumeWorkflowRemoteStep`. Optional, so that a host's own
  implementation still type-checks.
- `spike-verify.mjs` pins the number of `work` categories: 11 after CP-NOTICE,
  12 here.
- Docs state: that `hostHeldClose` covers every workflow or the listed ones, and
  that the stored list is a union for the whole database; that both
  `hostHeldClose` and `notifyClosePending` must be set; the upgrade order (every
  writer on the new version and restarted before the option is turned on); that
  invocations in custody at that moment will need a settlement; the
  `DROP TRIGGER` and `DROP TABLE` commands in order; the rollback table; the two settlement tables; that
  only the host can release a pending close, with no time limit; `awaitingHost`,
  `onAwaitingHost` and how to settle the list; when `resolveHold` refuses to
  discard a result; what a throwing hook does to terminate and deadline; the 15-minute recheck after a hold is resolved.
- The broker proposal allows a new permit only after the prior claim is closed
  or its executor has confirmed that it stopped. Add a dated note: a host fence
  is that closed claim for dispatch, while results from fenced epochs stay
  acceptable. Keep the sentence that the executor must deduplicate the effect
  by `invocationId`; it is still required.
- Tests: 16 and 19 against the real journal, 25, 26.
- Changeset: `"@proofoftech/flowsafe": minor` — "Workflow remote steps gain
  dispatch epochs (`maxDispatchEpochs`, `fenceDispatchEpoch`), external holds
  (`holdInvocation`, `resolveHold`) and host-held run close. With
  `hostHeldClose` on the journal and `notifyClosePending` on
  `workflowRemoteStepHost`, a cancelled or expired run whose executor may still
  be acting answers 202 with `closePending`, and ends when the host settles it
  through `settle-close`. The expiry sweep returns `awaitingHost` and passes it
  to the optional `onAwaitingHost` callback even when a settlement fails.
  `resolveHold` answers `REMOTE_STEP_RESULT_RETAINED` instead of discarding a
  recorded result that the run can still use. If a remote-step hook throws,
  terminate and deadline requests answer 503 only for runs that have suspended
  on a workflow remote step. In addition, the drain inventory adds the
  `remote-step-holds` work category. Code that switches over
  `InventoryCategory` must handle it. Hosts that set none of
  these options keep their behavior, with one addition. On a host that defines
  `workflowRemoteSteps`, an ordinary resume or a due suspension deadline now
  first reads the stored run, and for a run suspended on a workflow remote step
  it also needs that hook to succeed. Before turning `hostHeldClose` on, move
  every writer of the database to this version and restart it. A journal
  instance built without the option that read the schema before another Worker
  turned it on can still record a result on a closing run until it is
  initialized again or replaced."
- PR: `feat(flowsafe): dispatch epochs, external holds and host-held run close`.
- Acceptance: every step of `verify-core` passes on the feature branch's pull
  request, including the packed Flowsafe surface, docs checks, API docs and
  `spike:verify`; risk review done.
