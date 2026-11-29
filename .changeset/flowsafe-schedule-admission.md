---
"@proofoftech/flowsafe": minor
---

The schedule tick takes an optional `admit` hook that runs before a due fire is claimed. A refusal records one `skipped` trigger and audit event without starting a run or consulting the run cap, and can pause the schedule or ask for a bounded retry. A throw, malformed decision, or call that reaches `admitTimeoutMs` records `admission-unavailable`. A cron schedule advances and stays active, and a one-off stays active and retries every minute until the hook answers. A throw or malformed decision affects its own fire. After a call reaches `admitTimeoutMs`, the tick refuses later fires that need admission in that pass as `admission-unavailable` without calling the hook.

With `admit` configured, `passBudgetMs` (default 30 s) starts after deferred reconciliation. If the budget cuts an admission call short or expires before the call starts, the affected fire and remaining fires stay due for the next pass. The hook may be called for a fire that is never claimed, so it must be side-effect free or idempotent per scheduled fire.
