---
"@proofoftech/flowsafe": minor
---

Flowsafe retains early answers and checks authorization and answer validity when the question opens. An expired question resumes the run with `answered: false`. The runner recovers stored question outcomes after a restart. Adds table `flowsafe_question_early_answers`.

`QuestionAnswerResumeData` represents answers and expiry. Narrow on `answered` before reading `answers` or `answeredBy`, and accept both branches in the step’s resume schema. A run that exhausts question resume retries fails with `QUESTION_RESUME_FAILED`.

Deploy every Worker and run object on this release before any workflow suspends on a question. Before downgrading, answer, expire or terminate every question-suspended run. Let pending early answers be processed or purge their runs while this release still manages retention.
