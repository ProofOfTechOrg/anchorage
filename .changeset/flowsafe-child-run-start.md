---
"@proofoftech/flowsafe": minor
---

A workflow step can start a child workflow with `childRuns().start`. Flowsafe checks a supplied version pin against the host's version, applies depth and per-parent limits, and calls the host's `beforeStartChild` hook. Reusing a key in the same parent run returns the original child. Give each loop or `foreach` iteration a distinct key if it needs its own child. Use `childRuns().result(key)` to read the child's run summary.

The child inherits the parent's registered owner and the root's stored requester, if present. The host's context provider builds context for the child and receives the parent in `leg.parent`. The parent's request context stays with the parent.

**Breaking type change.** A `RunLeg` with `kind: 'start'` can include `parent` for a child workflow start.
