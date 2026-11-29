---
"@proofoftech/flowsafe": minor
---

The schedule tick takes an optional `admit` hook that runs before a due fire is claimed. A refusal records one `skipped` trigger and audit event without starting a run or consulting the run cap, and can pause the schedule or ask for a bounded retry. A hook that throws or times out refuses with `admission-unavailable`: a cron schedule advances and stays active, a one-off retries every minute until the hook answers, and no schedule is paused by an outage. A pass stops calling the hook after its first unavailable answer and stops firing when `passBudgetMs` (default 30 s) is spent. The hook may be called for a fire that is never claimed, so it must be side-effect free or idempotent per scheduled fire.
