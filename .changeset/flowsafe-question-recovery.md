---
"@proofoftech/flowsafe": minor
---

An answer that arrives before its question opens is kept and applied when the question opens. An expired question resumes the run with `answered: false`. If the runner restarts after storing an answer, it resumes the question once. Adds table `flowsafe_question_early_answers`.

**Breaking type change.** `QuestionAnswerResumeData` now has an expiry branch. Narrow on `answered` before reading `answers` or `answeredBy`, and accept both branches in the step’s resume schema.

Deploy every Worker and run object on this release before any workflow suspends on a question. Before downgrading, answer, expire or terminate every question-suspended run.
