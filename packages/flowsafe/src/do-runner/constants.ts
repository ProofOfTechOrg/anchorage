// SPDX-License-Identifier: Apache-2.0

export const APPROVAL_ANSWERS_RESUME_KEY = 'flowsafe.approvalAnswers';
export const SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY = 'flowsafe.answersSchema';

export {
  isQuestionAnswerResumeData,
  QUESTION_ANSWER_RESUME_KEY,
  type QuestionAnswerResumeData,
  questionSuspendPayload,
} from './questions.js';
export type {
  SuspensionTimeoutEnvelope,
  SuspensionTimeoutResumeData,
} from './suspension-deadline.js';
export {
  isArmableSuspensionDeadlineMs,
  isSuspensionTimeoutResumeData,
  MAX_SUSPENSION_DEADLINE_MS,
  MIN_SUSPENSION_DEADLINE_MS,
  SUSPENSION_DEADLINE_PAYLOAD_KEY,
  SUSPENSION_TIMEOUT_RESUME_KEY,
  SUSPENSION_TIMER_PAYLOAD_KEY,
} from './suspension-deadline.js';
export {
  CHILDREN_RESUME_KEY,
  SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY,
  SUSPENSION_QUESTION_PAYLOAD_KEY,
} from './suspension-kinds.js';
