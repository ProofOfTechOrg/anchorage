---
"@proofoftech/flowsafe": minor
---

`POST /runs/:workflowId/:runId/resume-paused` with `expectedGeneration` continues a paused run from its next step or clears a pending pause. A stale generation returns `409 PAUSE_GENERATION_STALE`. `requestContextForRun` providers receive a new leg kind, `restart`. Exhaustive providers must handle the new kind.

Restart legs can use run-scoped connector grants. Suspension-bound grants still require their matching suspension. A restart that stops before Mastra's first snapshot write restores the pause with the same generation. Restarting at or after the run deadline returns `409 RUN_TERMINAL_CONFLICT` and leaves settlement to deadline maintenance.

The `beforeResume` host hook receives a final `action` argument. `/resume` passes `resume` and `/resume-paused` passes `restart`.
