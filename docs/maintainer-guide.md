# Maintainer guide

This guide covers repository development and release operations. Consumer setup is in [Getting started](getting-started.md).

## Branches

- `dev` is the integration branch. Feature and fix pull requests target `dev`.
- `main` is the release and production branch.
- Refresh `origin/*` before comparing, merging, or deleting branches.
- Do not back-sync `main` into `dev`; the release path promotes the already versioned `dev` state.

## Local setup

```bash
corepack enable
pnpm install --frozen-lockfile
```

The root `package.json` `engines` field sets the Node and pnpm versions the workspace requires, and `packageManager` pins the expected pnpm version. `pnpm-workspace.yaml` applies a minimum package release age with documented exceptions. The major-scoped (`name@major`) overrides in the root `package.json` pin each legacy line forward until a maintainer bumps it by hand.

## Verification

Run these after dependency installation.

```bash
pnpm github:check
pnpm github:check:test
pnpm lint
pnpm typecheck
pnpm test
pnpm build
pnpm test:node-tools
pnpm docs:check
pnpm docs:check:test
pnpm docs:api
pnpm test:release-order
pnpm test:release-invocation
pnpm test:packed-breakwater
pnpm test:packed-flowsafe-agent-host
pnpm test:packed-flowsafe-provisioning
pnpm --filter @proofoftech/flowsafe test:signals-client-export
pnpm --filter @proofoftech/flowsafe typecheck:react18
pnpm --filter showcase run react-doctor
pnpm --filter @proofoftech/flowsafe spike:verify
```

Additional local checks:

```bash
pnpm --filter @proofoftech/flowsafe example:gtm
pnpm --filter anchorage-agent-starter test
pnpm --filter anchorage-agent-starter typecheck
pnpm --filter showcase test
pnpm --filter showcase build
```

Do not replace the React Doctor wrapper with an unpinned `pnpm dlx` command,
move its pin to an unaudited commit, or treat an incomplete report as a
passing scan.

`spike:verify:llm` is a credentialed manual proof, not a merge requirement.

## Tooling conventions

- Root `pnpm lint` runs one Biome pass.
- Root `pnpm test` runs one Vitest workspace.
- Pre-commit runs Biome on staged files and checks the complete `.github` YAML directory through lint-staged when a `.github/**/*.{yml,yaml}` file is staged.
- Pre-push runs react-doctor against changed React files.
- Showcase source uses its configured absolute aliases rather than relative cross-directory imports.
- Generated `dist/`, Wrangler state, TypeDoc output, and test artifacts are not hand-edited.
- Every public source file carries an SPDX license header.

## Changesets

Add a changeset for every user-visible package change:

```bash
pnpm changeset
```

Choose the package and impact based on the pre-1.0 compatibility policy. Explain behavior, migration, and security consequences in user language.

The changesets base is `dev`. `onlyUpdatePeerDependentsWhenOutOfRange` prevents a compatible breakwater release from forcing an unnecessary flowsafe version change.

## Release flow

1. Merge feature and fix pull requests, including their changesets, into `dev`.
2. The version workflow maintains a `Version Packages` pull request against `dev`.
3. Review generated versions and changelogs, then merge that pull request into `dev`.
4. Run the full gate on the versioned `dev` commit.
5. Open the promotion pull request from `dev` to `main`.
6. Confirm the promotion contains no pending changeset files.
7. Confirm the publish credentials: each package the release publishes has a trusted publisher on npmjs.com naming `ProofOfTechOrg/anchorage`, `release.yml` and the `npm` environment, with `npm publish` allowed; the `npm` GitHub environment's deployment branches allow only `main`, and it holds the `NPM_TOKEN` secret; no repository or organization secret is named `NPM_TOKEN`. npm expires a new trusted-publisher configuration that completes no publish within two days, so create one no earlier than two days before this merge.
8. Merge to `main`.
9. The release workflow publishes unpublished package versions to npm with provenance, creates tags, and creates GitHub releases. It publishes the `PUBLISH_PREREQUISITES` packages in `scripts/publish-ordered.mjs` before the rest, so each exact or minimum package dependency is available first.
10. Confirm npm tarballs, export smoke tests, release notes, Pages API docs, and the production showcase. `npm view @proofoftech/<package>@<version> _npmUser.trustedPublisher --json` prints the trusted publisher of a version published through OIDC and nothing for one that fell back to `NPM_TOKEN`.

The release workflow never opens version pull requests or commits to `main`. A pending changeset on `main` is a freeze-window failure.

`NPM_TOKEN` is a granular access token with publish rights on the `@proofoftech` scope and two-factor bypass, which npm expires after at most 90 days. npm publishes with it only when the OIDC exchange fails, and it reports no error for that exchange, so the `_npmUser.trustedPublisher` check is what shows which credential published. A publish that fails with `E401`, `E404` or `ENEEDAUTH` had no valid credential, and one that fails with `EOTP` used a token without two-factor bypass.

## Mastra compatibility

CI tests the declared supported peer version as part of the normal gate. A separate non-blocking canary runs the library suites against the newest Mastra 1.x.

Treat a red canary as a release investigation even though it does not block a merge. Update the declared peer range only after tests, workerd proofs, package tarball probes, and migration notes pass.

The canary's typecheck steps and its package suites cannot see a published-dist bundling regression: they do not link Mastra's shipped output through a bundler. Two canary steps do: `pnpm --filter @proofoftech/flowsafe spike:bundle` bundles the spike Worker, and the Wrangler harness step (`vitest.flowsafe-harness.config.ts`) bundles and starts each Worker `scripts/flowsafe-harness.test.ts` declares, which also shows a Worker startup failure. Against the pinned peer, `verify-core` carries that role. `spike:bundle-check` runs the Breakwater build and then `spike:bundle`, stopping at a build red; run `spike:bundle` after a build to see the bundle's own result. Note that the `--outdir .wrangler/bundle-check` in `spike:bundle` resolves relative to the wrangler CONFIG directory, not the working directory, so the output lands in `packages/flowsafe/spike/.wrangler/bundle-check`; a working-directory-relative path silently writes one level deeper, outside the ignored path. Each newest-core probe step carries its own `continue-on-error`, so one probe's red, or an expected upstream failure, still lets the steps after it run. A final step carries their outcomes to the job status, so an expected upstream red reds the `mastra-compat` job, the CI run, and the README badge; it gates no merge, because the required check `verify` does not list that job.

The durable agent surface has its own tripwire. `packages/flowsafe/src/agent-runner/durable-agent-surface.test.ts` classifies every own member of Mastra's `DurableAgent.prototype`, and fails on any member the file does not classify. On a core upgrade it therefore demands reading the new member's implementation in the installed dist before classifying it. Never satisfy it by widening the non-execution list without that read. It pins the inherited `Agent.prototype` members the same way, since Mastra calls the agent instance and the instance inherits both surfaces. Breakwater carries its own inventory of `Agent.prototype` in `packages/breakwater/src/agent/agent.test.ts`, classifying the same surface for what a narrowed guarded handle may expose.

Per-suspension deadlines couple to undocumented Mastra behavior: a step arms a deadline through a reserved key in the payload it hands `suspend()`, which only reaches flowsafe because Mastra substitutes the schema-parsed suspend payload into the run summary (verified in the declared peer). A change there — a different substitution, a different key for a nested suspension, or resume-data validation moving — silently disarms every deadline. Tripwire tests in `packages/flowsafe/src/do-runner/runtime.test.ts` pin the observed behavior. The same tests pin the in-memory fallback's `isFromInMemory` marker and the lifecycle status it reports, including `suspended` without suspended paths. Check them on every Mastra upgrade and treat a failure as a behavior change to document, never as a test to relax.

Rolling this release back is not symmetric: 0.17.x has no deadline reader, so the first alarm a downgraded run object takes deletes the alarm and orphans every armed record. Re-upgrading heals only runs that later receive another lifecycle boundary — which excludes exactly the runs a suspension deadline exists for, since a suspended run waiting on a signal has no boundary but its own wake. Prefer rolling forward; if a downgrade is unavoidable, treat every deadline armed before it as lost.

Breakwater installs its client tool outcome recorder through core's TS-private `Agent.resolveInputProcessors` on the standard loop and through `listInputProcessors` on the durable loop; see `packages/breakwater/src/agent/index.ts`. In that file, `applyInputMessages` calls core's TS-private `MessageList.pushMessageToSource` to return a remembered message with a caller client tool outcome to the input set. The `refuses a returned remembered client outcome as $shape` and `maps a returned remembered client outcome as $shape without re-reading history and saves it on standard loops` rows in `packages/breakwater/src/agent/input-chain.test.ts` guard this coupling. `callerMessages` in `packages/breakwater/src/processor-additions.ts` selects caller input from merged messages; its selection depends on core merging client tool outcomes into remembered messages by message id, tool-call id and state. The `client tool outcomes merged into memory` describe block in `packages/breakwater/src/agent/caller-input.test.ts` and FlowSafe's `durable client tool outcomes merged into memory` describe block in `packages/flowsafe/src/agent-runner/durable-agent-runner.test.ts` are standard- and durable-loop counterparts, read the same way. A bypassed recorder turns the allow rows red because `callerMessages`' no-record fallback over-evaluates stored outcomes, and turns the duplicate-outcome row red because nothing runs `recordClientToolOutcomes` to refuse the duplicate; deny rows stay green. Red deny rows signal changed core merge semantics; `caller-input.test.ts`'s `stored model outputs a caller message carries` describe block also checks `callerMessages`' no-record fallback on a plain Mastra agent. Investigate a failure as a behavior change, never as an expectation to update.

### Expected failures with core 1.86.0

The canary verifies these failures with `@mastra/core` 1.86.0 and `@mastra/cloudflare-d1` 1.5.2. Compare each probe's error with the [canary job log](https://github.com/ProofOfTechOrg/anchorage/actions/runs/46262944028/job/141346478038) when investigating a new run.

| Canary probe | Observed incompatibility |
| --- | --- |
| `breakwater typecheck:src` | Core adds `knowledge` and `scopes` to the agent config and changes tool execution context types. |
| `breakwater typecheck:test` | The same source errors and an incomplete config fixture for the new keys. |
| `flowsafe typecheck:test` | Breakwater's source errors, FlowSafe's durable-agent and storage type errors, and test helpers typed against the former APIs. |
| `flowsafe typecheck:approval-ui-test` | The test program imports `FencedWorkflowsStorageD1`, whose snapshot write signature differs from the new adapter's. |
| `flowsafe typecheck:spike` | Both packages' source errors. The spike also expects a void result from snapshot writes, which now allow a boolean. |
| `flowsafe typecheck:deploy` | Both packages' source errors. |
| `breakwater build` | The same errors as `breakwater typecheck:src`. |
| `root typecheck:harness` | The harness compiles FlowSafe's durable agent and storage against the changed upstream types. |
| `breakwater suite` | Core adds methods to `Agent.prototype`. After the durable asset-origin guard refuses a drained asset, core's history also contains the accepted initial user message. |
| `flowsafe suite` | Core removes `runRegistryInternal` and changes the durable-agent surface, first-leg cancellation status, nested suspension metadata, and signal markup. D1 adds run-ownership and memory-fence tables. The longer ownership table name exceeds Mastra's identifier limit at the previously accepted 39-character prefix. [Mastra issue #31866](https://github.com/mastra-ai/mastra/issues/31866). |
| `flowsafe build` | Core changes durable call options and tool approval signatures and removes `runRegistryInternal`. The D1 snapshot-write and core schedule-update signatures also change. |

### Core bump maintenance contract

A `@mastra/core` bump carries these obligations:

- Check first-leg cancellation in the default workflow engine and `Run.cancel()`. The runner enters `Run.start()` and aborts its controller synchronously so a pending cancellation reaches the engine before its first step. The engine checks the abort signal before each step, and `Run.cancel()` reads storage before aborting. The `accepts cancellation before the first %s snapshot and stops the engine at entry` and `cancels an entered unfenced engine before its first snapshot` cases in `packages/flowsafe/src/do-runner/runtime.test.ts` pin this behavior.
- The reason table (`BLOCKED_RUN_ENTRIES` in `durable-agent-runner.ts`) is authoritative, and `durable-agent-surface.test.ts` is what forces the read.
- When the table gains or loses an entry, update the grounds list in [Durable agents](durable-agents.md) in the same commit.
- Check Breakwater's `forwardClassified` and the surface test's `VERSION_SKEW` before moving the pin. Their expiry and staleness assertions identify entries whose version claims need updating.
- `packages/flowsafe/src/do-runner/core-events-nonce.ts` stores the value `@mastra/core/events` reads under `Symbol.for('@mastra/core/unix-socket-pubsub/process-nonce')` before the entry loads: core generates it with `crypto.randomUUID()` at module scope, where workerd refuses random values. On a bump, read the module-scope statements in the new core's `dist/events/index.js`. Once core stops generating the nonce at module scope, delete the module, its import, its `sideEffects` entries, and the `HostPubSub` startup-limit docstring sentence. A renamed key or another module-scope operation workerd refuses still bundles but fails Worker startup; `spike:verify` and the packed agent-host probe show that failure, while bundling alone cannot.
- `FencedWorkflowsStorageD1` persists workflow snapshots through its own upsert (`#persistUnlessSettled` and `mastraSnapshotRow` in `packages/flowsafe/src/do-runner/fenced-workflows-d1.ts`) instead of `@mastra/cloudflare-d1`'s, so a `@mastra/cloudflare-d1` bump carries the same obligation: read the new adapter's `persistWorkflowSnapshot`. Its `satisfies Record<keyof PersistInput, unknown>` capture stops compiling on a new persist argument, and the parity row in `fenced-workflows-d1.test.ts` fails when the adapter writes a row differently. Read the adapter's `updateWorkflowState` too: it throws without storage I/O, and `Run.cancel()` swallows that throw, so `RunnerRuntime.cancelActiveExecution()` sets a cut leg's abort reason before the leg can end on the engine's abort. An adapter that implements it with I/O lets a leg a timeout cuts end its stream with `RunCancelledError`.
- `packages/flowsafe/src/do-runner/d1-storage.ts`'s exhaustive storage-domain capture is re-read: its `satisfies Record<keyof MastraStorageDomains, unknown>` stops compiling when the new core adds a domain, which the canary's FlowSafe typecheck probes report for each program that compiles it. While it is red, those probes read `failure`, and a step's log, not its summary line, shows whether its program has errors of its own. Naming a new domain in that capture does not compile against the pinned core, so new domains are classified when the pin moves.
- `GUARDED_DURABLE_CALL_OPTIONS` in `packages/flowsafe/src/agent-runner/durable-agent-runner.ts` classifies every call option of a guarded durable call, and its key type stops compiling when the new core declares a key. Classify each new key, and re-check each allowed key against the reason the table records for it. Read every place the new core's durable agent and thread runtime read call options — `execOptions` in durable preparation, the stream adapter's destructured options, and the idle-loop and resume helpers; `grep -o -E 'execOptions\??\.[A-Za-z_]+'` over `create-durable-agent-*.js` finds only the first. A read of a key neither type declares that bypasses a guarded property goes into a named union added to the table's key type, then into the table. Check which keys core's own `stream()` re-entries pass, its signal drains and idle loop: a refused key there fails every signal drained into a guarded thread. Update the list in [Durable agents](durable-agents.md#durable-call-options) in the same commit.
- `RunnerRuntime` ends a leg the liveness touch aborted from the reason on Mastra's `Run.abortController`, not from the status the engine reports for the abort: core 1.73.0 reports such an abort as `canceled`, 1.75.0 as `waiting`, and a workflow whose `shouldPersistSnapshot` skips that status stores nothing for it. On a bump, re-read the engine's mapping of an abort it did not cause; the `RunnerRuntime leg liveness touch` block in `runtime.test.ts` fails when a settled leg's abort no longer ends as `RunSettledConflictError`.
- `vitest.flowsafe-workers.config.ts` enables, by compatibility flag, each Node module that `@mastra/core`'s import graph needs and the test Worker's compatibility date lacks. On a bump, run `pnpm exec vitest run --config vitest.flowsafe-workers.config.ts`: a newly imported module stops the test module from loading (reported as `Worker exited unexpectedly` or as `No such module`, depending on the pool version). Add the module's `enable_nodejs_*` flag. `packages/breakwater/worker-tests/wrangler.jsonc` carries the same duty for Breakwater's Workers-pool suite (`vitest.breakwater-workers.config.mts`), which loads the connector SDK's `@mastra/core` imports.
- `durable-agent-runner.ts` writes Mastra's run-registry entries directly. `#rehydrateRegistry` rebuilds both entries of a resumed leg and deletes the global one first, because the global registry is a cache created with `noDisposeOnSet`, so replacing an entry does not dispose it; its `composeTotalBudget` mirrors core's private `#installAbortWithTotalTimeout`. `executeWorkflow` replaces a start leg's `abortSignal` on both entries with one linked to the leg's abort, which reaches the calls that read the signal before an eviction, and keeps a start leg's claim on the run's terminal `error` event when it throws, because core publishes what it throws. A start or resumed leg that fails while its run stays stored `suspended` publishes no terminal event (a failed start's `executeWorkflow` returns instead of throwing; a failed resume skips its local end), because a terminal event arms the delayed, run-id-keyed cleanup that core's `stream()` and `observe()` schedule (`scheduleAutoCleanup`), which would remove the registry entries and stream history of a later resume of the run. Such a leg keeps its thread because core's thread runtime releases a registration only when its output's `_waitUntilFinished()` settles: the start stream registers with `continuation: 'across-suspension'`, and `bindResumedLegLifecycle` holds a resumed leg's output open. `persistedModelSettings` reads the `modelSettings` core persists in the loop's workflow input. On a bump, re-read where core's steps read `abortSignal`, `#installAbortWithTotalTimeout`, the cache's dispose options, the persisted input's shape, the `.catch(emitErrorInBackground)` on `stream()`'s `executeWorkflow` call, and which events arm that delayed cleanup. The `FlowsafeDurableAgent abort of the model and tool calls in flight` block in `durable-agent-runner.test.ts` turns red when one of them moves.

## Public documentation

`pnpm docs:check` runs the checks `scripts/docs-check.mjs` composes in `checkRepository`. `pnpm docs:api` builds the API reference, compiling the React UI in its own TypeScript program.

Do not place implementation plans or agent instructions in the public navigation. Uncommitted designs belong under `docs/proposals/` with an explicit proposal banner.

## Deployment ownership

The production showcase is a single Cloudflare Worker that serves its SPA and API at `anchorage.proofoftech.org`. Production deployment happens from `main` after the workspace build.

Repository administrators separately own:

- GitHub Pages for generated API docs;
- private vulnerability reporting;
- npm trusted publishing, the `npm` GitHub environment, and `NPM_TOKEN`;
- the showcase's Cloudflare bindings, secrets, domain, and OAuth callback;
- branch protection and required checks.

Do not change those external controls as a side effect of an unrelated code change.
The `protect main` ruleset requires the status check named `verify`, the gate job
in `ci.yml`. Read that job for the rule it applies to its `needs` list; a new
gating job joins that list, not the ruleset. A push to `main` starts `ci.yml` and
`release.yml` concurrently, and the release workflow does not wait for CI's
result.
