---
"@proofoftech/flowsafe": minor
---

`RunSummary.suspensionKinds` names the suspended steps the run object resumes itself (`timer`, `question`, `children`). The approval bridges file no approval for them. A host with its own approval bridge must skip these kinds as it skips `suspensionTimers`.

Deploy a release with question support to every Worker and run object before any workflow suspends on a question. Earlier versions can file an approval for that suspension and resume it with approval data. Before downgrading, answer, expire, or terminate every question-suspended run. Once child waits are in use, let each wait finish or expire, or terminate its run before downgrading.
