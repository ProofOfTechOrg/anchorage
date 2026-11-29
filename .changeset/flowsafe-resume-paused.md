---
"@proofoftech/flowsafe": minor
---

`POST /runs/:workflowId/:runId/resume-paused` with `expectedGeneration` continues a paused run from its next step or clears a pending pause. A stale generation returns `409 PAUSE_GENERATION_STALE`. `requestContextForRun` providers receive a new leg kind, `restart`. Exhaustive providers must handle the new kind.
