# anchorage-agent-starter

## 0.0.41

### Patch Changes

- Updated dependencies [fd322ed]
  - @proofoftech/flowsafe@0.42.0

## 0.0.40

### Patch Changes

- Updated dependencies [5670542]
  - @proofoftech/flowsafe@0.41.0

## 0.0.39

### Patch Changes

- Updated dependencies [1e7d5fd]
- Updated dependencies [328b358]
- Updated dependencies [54b8f82]
  - @proofoftech/breakwater@0.22.0
  - @proofoftech/flowsafe@0.40.0

## 0.0.38

### Patch Changes

- Updated dependencies [0a8591f]
- Updated dependencies [0a8591f]
  - @proofoftech/breakwater@0.21.0
  - @proofoftech/flowsafe@0.39.0

## 0.0.37

### Patch Changes

- Updated dependencies [c22a7b3]
- Updated dependencies [4b1d7d4]
- Updated dependencies [363b3cf]
- Updated dependencies [2f17cfc]
- Updated dependencies [45d2186]
- Updated dependencies [1af89a2]
  - @proofoftech/breakwater@0.20.0
  - @proofoftech/flowsafe@0.38.0

## 0.0.36

### Patch Changes

- Updated dependencies [80699eb]
- Updated dependencies [15bf4d9]
- Updated dependencies [94b3e4b]
- Updated dependencies [f3acf20]
  - @proofoftech/flowsafe@0.37.0

## 0.0.35

### Patch Changes

- Updated dependencies [727db8d]
- Updated dependencies [d9e22b4]
- Updated dependencies [f862216]
- Updated dependencies [332a6d4]
- Updated dependencies [475b6e5]
- Updated dependencies [7739c72]
- Updated dependencies [f848b79]
  - @proofoftech/flowsafe@0.36.0

## 0.0.34

### Patch Changes

- Updated dependencies [03f7755]
- Updated dependencies [771f477]
- Updated dependencies [affa82b]
- Updated dependencies [910f0e9]
- Updated dependencies [d318710]
- Updated dependencies [22e8daf]
- Updated dependencies [86219a9]
  - @proofoftech/flowsafe@0.35.0

## 0.0.33

### Patch Changes

- Updated dependencies [9f33adb]
- Updated dependencies [b1585a9]
- Updated dependencies [f4e04da]
  - @proofoftech/flowsafe@0.34.0

## 0.0.32

### Patch Changes

- Updated dependencies [b96fd5f]
- Updated dependencies [e559fe7]
- Updated dependencies [d7007c9]
- Updated dependencies [1fb527c]
- Updated dependencies [a0ba915]
- Updated dependencies [79acfa4]
- Updated dependencies [01b7ecc]
- Updated dependencies [9160aae]
- Updated dependencies [3800481]
- Updated dependencies [98f3053]
  - @proofoftech/breakwater@0.19.0
  - @proofoftech/flowsafe@0.33.0

## 0.0.31

### Patch Changes

- Updated dependencies [e3ad810]
- Updated dependencies [b759673]
- Updated dependencies [cb6e2d4]
- Updated dependencies [a994bf8]
- Updated dependencies [0dbfba3]
  - @proofoftech/flowsafe@0.32.0

## 0.0.30

### Patch Changes

- Updated dependencies [fb9610e]
  - @proofoftech/breakwater@0.18.0
  - @proofoftech/flowsafe@0.31.0

## 0.0.29

### Patch Changes

- Updated dependencies [ecb31b8]
  - @proofoftech/flowsafe@0.31.0

## 0.0.28

### Patch Changes

- Updated dependencies [d1c04c0]
  - @proofoftech/flowsafe@0.30.0

## 0.0.27

### Patch Changes

- Updated dependencies [ee4003a]
  - @proofoftech/flowsafe@0.29.0

## 0.0.26

### Patch Changes

- Updated dependencies [a2ab4a0]
- Updated dependencies [15e9f29]
- Updated dependencies [d6b836b]
- Updated dependencies [d865cec]
- Updated dependencies [ba706d6]
  - @proofoftech/flowsafe@0.28.0

## 0.0.25

### Patch Changes

- fe7cdaf: The conformance state accepts only the runner's `RUN_NOT_SUSPENDED` refusal as proof that a replayed raw resume was refused. Before this change any `409` from the run counted as that refusal, including the conflict a resume meets while a leg of the run is still executing, so the gate could attest a defense the replay never reached. Another refusal now fails the replay step.
- ff90acb: The starter dispatches due notifications as their own one-minute maintenance duty instead of after the schedule pass in the same invocation. Before this change a schedule pass that threw, for example because reconciling deferred fires failed, skipped notification delivery for that pass, and a notification failure hid the schedule pass's result. `starterMaintenanceTick` is replaced by `starterScheduleTick` and `starterNotificationTick`. Upgrade a fleet control plane that audits starter deployments to `@proofoftech/fleet-control` 0.6.0 first, so it watches the notification duty.
- Updated dependencies [a444885]
- Updated dependencies [a444885]
- Updated dependencies [e9f4ada]
- Updated dependencies [187059b]
- Updated dependencies [ff90acb]
- Updated dependencies [d2a76bf]
- Updated dependencies [d2a76bf]
- Updated dependencies [a444885]
- Updated dependencies [9351f21]
- Updated dependencies [9351f21]
- Updated dependencies [e9f4ada]
- Updated dependencies [080d34e]
- Updated dependencies [a444885]
- Updated dependencies [95e563c]
  - @proofoftech/flowsafe@0.27.0

## 0.0.24

### Patch Changes

- Updated dependencies [65f58d8]
- Updated dependencies [65f58d8]
- Updated dependencies [31faca1]
- Updated dependencies [31faca1]
- Updated dependencies [e3935f9]
- Updated dependencies [2b5b89c]
- Updated dependencies [6fa6d8c]
  - @proofoftech/flowsafe@0.26.2

## 0.0.23

### Patch Changes

- Updated dependencies [5a7afd1]
  - @proofoftech/flowsafe@0.26.1

## 0.0.22

### Patch Changes

- Updated dependencies [44d594d]
- Updated dependencies [44d594d]
- Updated dependencies [995cca1]
- Updated dependencies [44d594d]
- Updated dependencies [a51a1e7]
- Updated dependencies [3fe8b05]
- Updated dependencies [98f88cb]
- Updated dependencies [8d2cebc]
- Updated dependencies [6b77765]
  - @proofoftech/flowsafe@0.26.0

## 0.0.21

### Patch Changes

- Updated dependencies [e059fba]
- Updated dependencies [e50aaa6]
- Updated dependencies [9e35407]
- Updated dependencies [9e35407]
- Updated dependencies [4c673b4]
- Updated dependencies [9c66e63]
- Updated dependencies [12e9df9]
- Updated dependencies [fdda499]
  - @proofoftech/breakwater@0.17.1
  - @proofoftech/flowsafe@0.25.0

## 0.0.20

### Patch Changes

- Updated dependencies [b79f67b]
- Updated dependencies [549ab96]
- Updated dependencies [c3fdee4]
- Updated dependencies [8a8ef3a]
- Updated dependencies [9feb010]
- Updated dependencies [3b5b0ad]
- Updated dependencies [92be9d1]
- Updated dependencies [8a3c108]
- Updated dependencies [f8d0851]
- Updated dependencies [9d13a9c]
- Updated dependencies [b96f8dd]
- Updated dependencies [21df7fb]
- Updated dependencies [9feb010]
- Updated dependencies [5b467f2]
- Updated dependencies [3b5b0ad]
- Updated dependencies [5b467f2]
- Updated dependencies [3d5bd5b]
- Updated dependencies [aa48c2c]
- Updated dependencies [4d0fe16]
- Updated dependencies [049971f]
- Updated dependencies [65f7715]
  - @proofoftech/breakwater@0.17.0
  - @proofoftech/flowsafe@0.24.0

## 0.0.19

### Patch Changes

- Updated dependencies [11e8080]
- Updated dependencies [def857f]
- Updated dependencies [d8846de]
- Updated dependencies [d8846de]
- Updated dependencies [850f95b]
- Updated dependencies [2dbe0a5]
- Updated dependencies [f15367f]
- Updated dependencies [a885488]
- Updated dependencies [8c519ee]
- Updated dependencies [ccffeca]
- Updated dependencies [20cabc3]
- Updated dependencies [68c4c61]
- Updated dependencies [23eee3f]
- Updated dependencies [850f95b]
- Updated dependencies [ad61e7a]
- Updated dependencies [84bb66a]
- Updated dependencies [ccffeca]
- Updated dependencies [52cc784]
- Updated dependencies [cf7ad72]
- Updated dependencies [20cabc3]
  - @proofoftech/breakwater@0.16.0
  - @proofoftech/flowsafe@0.23.0

## 0.0.18

### Patch Changes

- 36c60c8: Require `@mastra/core` 1.67.0 exactly (previously 1.53.0). The peer is exact, so every consumer must move to 1.67.0 as well; this is breaking for consumers pinned to 1.53.0. 1.67.0 bundles for Cloudflare Workers and Vite again — mastra-ai/mastra#20638, the dynamic-import regression that held the pin at 1.53.0, closed upstream.

  `@mastra/cloudflare-d1` moves from 1.1.1 to 1.3.2, whose own peer requires a core newer than 1.53.0. FlowSafe's `@proofoftech/breakwater` peer floor rises to `>=0.15.0 <1.0.0` in step, that being the first Breakwater release built against the same core.

  The `@mastra/core` patch FlowSafe shipped under `patches/` is retired: 1.67.0 carries both fixes upstream (mastra-ai/mastra#23693, mastra-ai/mastra#23694). The patch file is gone from the published package, and so are the two refusals that required it — FlowSafe no longer refuses to construct a delivering notification dispatch tick, nor notification ingestion and dispatch requests, on an install whose core lacks the patch. Consequence for anyone running a core outside the declared peer without having applied the patch: a notification `source` named after an `Object.prototype` member is miscounted in the summary core renders, and its source delivery policy resolves the inherited member instead of the configured priority or default action. That configuration was unsupported before and remains so, but it now fails silently rather than loudly. Application roots that copied the patch into their own `patches/` should drop it along with the `patchedDependencies` entry or `postinstall` script that applied it.

  `createD1Storage({ domains })` composes the two storage domains 1.67.0 adds, `workflowDefinitions` and `knowledge`, through the same override seam as the other domains. `@mastra/cloudflare-d1` backs neither, so each resolves `undefined` unless a host supplies one through that seam.

  The workspace lockfile behind this release was resolved once with pnpm's seven-day minimum-release-age gate overridden for that resolution only. Five newly resolved versions were younger than the gate at resolution on 2026-09-19: `@mastra/core` 1.67.0 and `@mastra/schema-compat` 1.3.10 (published 2026-09-15), which the workspace's standing `@mastra/*` exclude admits with the gate on, and `posthog-node` 5.52.4 (2026-09-15), `@posthog/types` 1.412.2 (2026-09-17) and `@posthog/core` 1.55.0 (2026-09-18), which the override alone admitted. None of the five declares a lifecycle script or ships a native component; all five carry npm provenance attestations (SLSA v1, published from GitHub Actions); and `posthog-node`, with `@posthog/core` and `@posthog/types` beneath it, is a hard dependency of `@mastra/core` that ships inside a bundled Worker.

  The private `showcase` and `anchorage-agent-starter` packages move to the same core.

- Updated dependencies [06b52a2]
- Updated dependencies [3f30616]
- Updated dependencies [36c60c8]
- Updated dependencies [36cfdc2]
  - @proofoftech/breakwater@0.15.0
  - @proofoftech/flowsafe@0.22.0

## 0.0.17

### Patch Changes

- Updated dependencies [8fc708a]
- Updated dependencies [0e14950]
- Updated dependencies [7fec4af]
- Updated dependencies [f48a525]
- Updated dependencies [aa81302]
- Updated dependencies [8b7f087]
- Updated dependencies [7eb450f]
- Updated dependencies [c8c5039]
- Updated dependencies [4cb59a1]
- Updated dependencies [a027f13]
- Updated dependencies [f05e598]
- Updated dependencies [6f54bc6]
- Updated dependencies [6f54bc6]
- Updated dependencies [a086f24]
- Updated dependencies [647092e]
- Updated dependencies [e79b92a]
- Updated dependencies [37c0fee]
- Updated dependencies [6bd8bfc]
- Updated dependencies [323c2ce]
- Updated dependencies [8c43533]
  - @proofoftech/breakwater@0.14.0
  - @proofoftech/flowsafe@0.21.0

## 0.0.16

### Patch Changes

- Updated dependencies [1212ba5]
  - @proofoftech/flowsafe@0.20.0

## 0.0.15

### Patch Changes

- b85a872: Add a supported connector invocation boundary for trusted hosts and workflows. Direct calls now preserve Mastra validation and Breakwater grants without fabricated tool contexts, and validation failures expose no rejected values or schema messages.
- 8f4daae: Require `@mastra/core` 1.53.0 exactly (previously 1.50.0). The peer is exact, so every consumer must move to 1.53.0 as well; this is breaking for consumers pinned to 1.50.0. 1.53.0 is the newest release whose published output still bundles for Cloudflare Workers and Vite: 1.54.0 through 1.60.0 inline Node-only dynamic imports (`execa`, `@ast-grep/napi`) that fail to bundle (mastra-ai/mastra#20638). `@mastra/cloudflare-d1` stays at 1.1.1. FlowSafe's `@proofoftech/breakwater` peer floor rises to `>=0.13.0` in step, that being the first Breakwater release built against the same core.

  FlowSafe's durable agent runner now refuses every inherited entry point that can drive execution outside `RunnerRuntime`, mint a run id below the caller, or hand back runs the caller does not own: the run-recovery entry points 1.53.0 adds to `DurableAgent` (`recover`, `recoverActiveRuns`, `listActiveRuns`); the resume family (`resume`, `resumeStream`, `resumeGenerate`, `approveToolCall`, `declineToolCall`, `approveToolCallGenerate`, `declineToolCallGenerate`), which since 1.53.0 rehydrate from snapshot storage on a run-registry miss; the agent-level discovery member `listSuspendedRuns`; the network family (`network`, `resumeNetwork`, `approveNetworkToolCall`, `declineNetworkToolCall`), which drives the multi-agent loop's own workflow on the default engine; the AI SDK v4 legacy pair (`generateLegacy`, `streamLegacy`), which runs the agent's tools while skipping the authorization check every supported entry point calls; and `sendToolApproval`, whose continuation branch starts a run under a generated run id rather than resuming. `deleteRunSnapshots` is refused on a separate ground: the snapshot rows it deletes belong to deployment-scoped retention rather than to any caller. Nineteen entry points in all. That leaves `resumeViaRuntime` as the only resume path and the guarded `stream`/`generate`/`prepare` as the only execution entry points. Surface tripwires now classify every `DurableAgent` prototype member and every inherited `Agent` member, so a future peer bump surfaces new entry points on either.

  This is a behavior change for any consumer that called those methods on a FlowSafe durable agent: they now throw instead of executing. Their TYPE signatures narrow too — the overridden members return `Promise<never>`, and the generic overloads several of them carried (`network`, `generateLegacy`, `streamLegacy`, `sendToolApproval`) collapse to a single refusing signature, so a call that no longer type-checks is the intended signal rather than a regression. Nothing in the supported agent-host surface reaches them — route clients through the agent-host run routes.

- 5cbe01d: Align the package and documented Node.js runtime floor with the required `@mastra/core` peer dependency.
- Updated dependencies [80a801c]
- Updated dependencies [b85a872]
- Updated dependencies [fa0d11d]
- Updated dependencies [0447466]
- Updated dependencies [da6a0aa]
- Updated dependencies [8f4daae]
- Updated dependencies [66c19f1]
- Updated dependencies [5cbe01d]
  - @proofoftech/flowsafe@0.19.0
  - @proofoftech/breakwater@0.13.0

## 0.0.14

### Patch Changes

- Updated dependencies [e7fb658]
  - @proofoftech/flowsafe@0.18.0

## 0.0.13

### Patch Changes

- Updated dependencies [37175fa]
  - @proofoftech/breakwater@0.12.0
  - @proofoftech/flowsafe@0.17.0

## 0.0.12

### Patch Changes

- Updated dependencies [296207f]
  - @proofoftech/flowsafe@0.16.1

## 0.0.11

### Patch Changes

- Updated dependencies [1f6a13a]
  - @proofoftech/flowsafe@0.16.0

## 0.0.10

### Patch Changes

- Updated dependencies [2c097d8]
- Updated dependencies [34e8ae0]
  - @proofoftech/flowsafe@0.15.0

## 0.0.9

### Patch Changes

- Updated dependencies [fa12c05]
  - @proofoftech/flowsafe@0.14.0

## 0.0.8

### Patch Changes

- Updated dependencies [a16ed60]
- Updated dependencies [352b38c]
  - @proofoftech/breakwater@0.11.1
  - @proofoftech/flowsafe@0.13.1

## 0.0.7

### Patch Changes

- Updated dependencies [4f0fc9d]
- Updated dependencies [4f0fc9d]
  - @proofoftech/flowsafe@0.13.0
  - @proofoftech/breakwater@0.11.0

## 0.0.6

### Patch Changes

- Updated dependencies [3276c2a]
- Updated dependencies [b3b4b55]
- Updated dependencies [af29901]
  - @proofoftech/flowsafe@0.12.0
  - @proofoftech/breakwater@0.10.0

## 0.0.5

### Patch Changes

- Updated dependencies [52d6836]
- Updated dependencies [d78e779]
- Updated dependencies [d78e779]
  - @proofoftech/flowsafe@0.11.0
  - @proofoftech/breakwater@0.9.0

## 0.0.4

### Patch Changes

- Updated dependencies [f654696]
- Updated dependencies [cb0f861]
  - @proofoftech/flowsafe@0.10.0
  - @proofoftech/breakwater@0.8.0

## 0.0.3

### Patch Changes

- 3a259b8: Add first-class execution principals so automated work stops impersonating people.

  Every automated path previously fabricated a human to satisfy the one identity the platform had: the schedule tick, cron SLA maintenance, signal-provider delivery, and the suspension-reconcile bridge all minted `role: 'operator'`. That lost provenance and gave autonomous execution an operator's authority.

  Breakwater's `Actor` gains an optional `kind` (`human` | `service` | `agent` | `system`, absent meaning human), and both `RBACMiddleware` and `createGuardedAgent` gain `allowedPrincipalKinds`, defaulting to `['human']`. The gate checks kind before role and does not consult the role allowlist for a non-human kind, because an automated principal carries a role only to satisfy the required field — consulting it would either admit whatever role the host projected, or force hosts to allow that role and thereby admit real humans holding it. Both the processor gate and the direct-call gate enforce it. **An existing agent therefore denies every automated principal without a config change.**

  Flowsafe adds `ExecutionPrincipal`, with `purpose` required on every automated kind, and persists it in agent-run state and approval resume targets. `AgentMeta.allowedAutomation` declares which principal kinds may enter on which entry paths; absent or empty denies all automated entry, and an optional host authorizer can only narrow it further. `ApprovalActor` is unchanged and still means an authenticated human at the HTTP boundary or a reviewer deciding an approval — a human approval never transfers the decider's authority into the resumed run.

  The `@proofoftech/flowsafe/agent-host` entry point exports its automation policy types, including `AgentAutomationRule`, `AutomationCheck`, `AutomatedEntryRequest`, and `AutomatedEntryAuthorizer`, so public catalog and host signatures never require deep imports.

  `ApprovalService` gains `createAsPrincipal` and `supersedeStaleAsPrincipal` for trusted platform bridges. They replace the human role gate with a kind-and-tenant check rather than widening it. There is deliberately no principal-taking `decide`, `claim`, or `delegate`.

  `trustAutomationPrincipal()` returns a branded, frozen canonical clone rather than the caller's own object. Validating a principal and handing the same reference back left the vouch time-of-check/time-of-use: the caller kept a mutable alias and could rewrite a vouched `system` principal into `{kind:'human', role:'admin'}` before the service read `kind`. The trusted entries now recheck the own brand, the automated shape, the kind, and that every field is a plain data property — an accessor survives `Object.freeze` and would reopen the same hole — instead of trusting a parameter type that does not exist at runtime. `ExecutionPrincipal` fields are `readonly`.

  `AutomatedExecutionPrincipal` is added for duties that want provenance but derive no authority from the principal, so the trust brand is demanded only where it is read. `sweepSLA` and `SlaSweepMaintenanceOptions` take it, and `sweepSLA` refuses a human or malformed principal outright: it writes across every tenant, and a human there would stamp `principalKind: 'human'` onto cron escalations. `TRUSTED_AUTOMATION` is not on the package barrel — `trustAutomationPrincipal` is the sanctioned constructor.

  Audit correlation now carries `principalKind`, `principalId`, `purpose`, and `delegatedBy` alongside the existing tenant, run, thread, and entry-path fields.

  `x-flowsafe-actor` and `x-flowsafe-role` are retired from the wire. The principal is now the sole identity channel: a thread Durable Object projects `scope.actor` from it, so a host's separate `TenantContext.actor` can no longer disagree with what executes. Both header constants are removed from `@proofoftech/flowsafe/do-runner`; the topology strips the names on send and forward, and `createTenantResolver` still refuses them on inbound requests so a mixed-version client fails loudly.

  `queueApprovalForSuspension`, `reconcileApprovalsForSummary`, and `resumeRunWithRequeue` take a `systemActorId` string instead of a principal, and mint their own bookkeeping identity against the service's tenant binding. Hosts no longer perform a trust assertion for the platform's own bookkeeping. `ApprovalService` exposes its `tenantId` for that.

  The principal travels to a Durable Object in a trusted `x-flowsafe-principal` header that `createThreadTopology` stamps on every send and forward. A thread DO refuses a request that carries none rather than treating the caller as a human, and `createTenantResolver` refuses the header on inbound requests exactly as it does the tenant, actor, and role headers.

  BREAKING for in-flight state, deliberately and without an upgrade path: `AgentRunRecord` is version 2 and `agent-thread` resume targets now store an `ExecutionPrincipal`. Records written by the previous release fail closed, so a suspended agent run started before this upgrade cannot resume. A version-1 record cannot be upgraded honestly — a `schedule.fire` run stored `role: 'operator'`, so reading it back as a human would launder exactly the authority this change removes. Flowsafe's breakwater peer floor moves to `>=0.7.0`. `rejectReservedAgentContext` is removed from `@proofoftech/flowsafe/agent-host`; it was exported but never called on any path, and every real caller uses `sanitizeStoredAgentContext`.

  A thread Durable Object now requires the principal header on every request, so a deployment whose Worker and Durable Object resolve different `@proofoftech/flowsafe` versions returns 403 until both sides ship this release. Cloudflare's single-bundle model makes that skew unlikely, but there is no negotiation.

- Updated dependencies [3a259b8]
  - @proofoftech/breakwater@0.7.0
  - @proofoftech/flowsafe@0.9.0

## 0.0.2

### Patch Changes

- Updated dependencies [6670285]
- Updated dependencies [09a4406]
  - @proofoftech/flowsafe@0.8.0
  - @proofoftech/breakwater@0.6.0

## 0.0.1

### Patch Changes

- Updated dependencies [def3b37]
- Updated dependencies [def3b37]
  - @proofoftech/breakwater@0.5.0
  - @proofoftech/flowsafe@0.7.0
