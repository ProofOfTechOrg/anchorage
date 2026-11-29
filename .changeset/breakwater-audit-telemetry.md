---
"@proofoftech/breakwater": minor
---

Add `AuditLogger.stats()` for buffer retention and sink delivery, optional durability counters through `MetricsRecorder`, and `auditDurabilityHealth()` for deployments that monitor or require an external audit sink. Audit export and metrics failures remain isolated from guarded operations.
