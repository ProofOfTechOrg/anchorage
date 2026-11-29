---
"@proofoftech/flowsafe": patch
---

Admin JSON responses of the Flowsafe Worker and its maintenance object send `cache-control: no-store`. A maintenance duty whose error renders as an empty string records `unknown error`, so health readers no longer reject the record. `assertNoClientMemoryIds` walks wide arrays and objects without spreading them as call arguments, so a large body answers 400 or passes instead of a 500.
