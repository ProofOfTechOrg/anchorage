---
"@proofoftech/flowsafe": minor
---

A workflow step can start a child workflow with `childRuns().start`. It returns after admission, while the child runs its first leg independently. Flowsafe checks a supplied version pin against the host's version and applies depth and per-parent limits. Reusing a key in the same parent run returns the original child. Keys can use up to 128 UTF-8 bytes. Give each loop or `foreach` iteration a distinct key if it needs its own child. Use `childRuns().result(key)` to read the child's run summary.

The child inherits the parent's registered owner and the root's stored requester, if present. The host's context provider builds context for the child and receives the parent in `leg.parent`. The parent's request context stays with the parent.

Pass the Worker's workflow catalog and `beforeStart` policy to `createFlowsafeRunnerLifecycle()` to authorize child starts using the parent's registered owner. The `beforeStartChild` hook receives that owner's execution principal in `parent.owner`. Starts without a verified parent receipt and starts that target a durable agent are refused.

**Breaking type changes.** A `RunLeg` with `kind: 'start'` can include `parent` for a child workflow start. A custom `ChildRunTopology` must expose start-principal lookup and child-start resolution. Its `startChild` resolves without a summary once admission is acknowledged.
