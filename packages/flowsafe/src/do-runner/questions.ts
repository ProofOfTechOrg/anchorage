// SPDX-License-Identifier: Apache-2.0

import {
  AnswersInvalidError,
  validateAnswerSchema,
  validateAnswers,
} from '../answer-schema.js';
import {
  decodeExecutionPrincipal,
  type ExecutionPrincipal,
  type ExecutionPrincipalKind,
  isExecutionPrincipalId,
  isExecutionPrincipalKind,
  isOwnedBy,
} from '../approval-api/principal.js';
import {
  type AnswerSchema,
  type AnswerValues,
  type ApprovalDatabase,
  HUMAN_NOTIFICATION_INTENTS_TABLE,
  type QuestionRecord,
} from '../approval-api/types.js';
import {
  ensureHumanNotificationSchema,
  prepareQuestionNotification,
} from '../human-notification-storage.js';
import { missingTableReadsEmpty } from './cause-chain.js';
import { DoStatusError } from './do-status-error.js';
import { QUESTION_ANSWER_RESUME_KEY } from './execution-context.js';
import { isPathSafeId } from './path-safe-id.js';
import {
  QUESTION_EARLY_ANSWERS_TABLE,
  QUESTIONS_TABLE,
} from './run-storage-tables.js';
import type { RunSummary } from './runtime.js';
import {
  isArmableSuspensionDeadlineMs,
  SUSPENSION_DEADLINE_PAYLOAD_KEY,
} from './suspension-deadline.js';
import { SUSPENSION_QUESTION_PAYLOAD_KEY } from './suspension-kinds.js';

export type { QuestionRecord };
export { QUESTION_ANSWER_RESUME_KEY };

/**
 * For a stored submission, resolve the submitter's current role before
 * authorizing. The principal's recorded role reflects submission time.
 */
export type AuthorizeAnswer = (
  question: QuestionRecord | EarlyQuestionAnswer,
  principal: ExecutionPrincipal,
  context?: { storedSubmission: true },
) => boolean | Promise<boolean>;

export interface QuestionAnswerResumeData {
  [QUESTION_ANSWER_RESUME_KEY]:
    | {
        questionId: string;
        answered: true;
        answers: AnswerValues;
        answeredBy: NonNullable<QuestionRecord['answeredBy']>;
      }
    | { questionId: string; answered: false; reason: 'expired' };
}

export class QuestionNotOpenError extends DoStatusError {
  readonly status = 409;
  readonly reason = { code: 'QUESTION_NOT_OPEN' };
}

class QuestionAlreadyAnsweredError extends DoStatusError {
  readonly status = 409;
  readonly reason = { code: 'already_answered' };
}

export type QuestionFingerprint = Pick<
  QuestionRecord,
  'stepKey' | 'suspendedAt' | 'resumeCount'
>;
/** Address of a retained answer before it binds to a question suspension. */
export type EarlyQuestionAnswer = Pick<
  QuestionRecord,
  'workflowId' | 'runId' | 'questionId'
> & { state: 'not-open' };
type QuestionAddress = Omit<EarlyQuestionAnswer, 'state'>;
type NewQuestion = QuestionAddress &
  QuestionFingerprint &
  Pick<QuestionRecord, 'schema'>;

function record(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

export function isQuestionId(value: unknown): value is string {
  return isPathSafeId(value) && value.length <= 128;
}

export function isQuestionFingerprint(
  value: unknown,
): value is QuestionFingerprint {
  const fields = record(value);
  return (
    typeof fields?.stepKey === 'string' &&
    fields.stepKey.length > 0 &&
    typeof fields.suspendedAt === 'number' &&
    Number.isSafeInteger(fields.suspendedAt) &&
    fields.suspendedAt >= 0 &&
    typeof fields.resumeCount === 'number' &&
    Number.isSafeInteger(fields.resumeCount) &&
    fields.resumeCount >= 0
  );
}

export function questionSuspendPayload(input: {
  questionId: string;
  schema: AnswerSchema;
  deadlineMs?: number;
}): Record<string, unknown> {
  if (!isQuestionId(input.questionId)) {
    throw new TypeError(
      'questionId must be path-safe and at most 128 characters',
    );
  }
  const { questionId, deadlineMs } = input;
  if (deadlineMs !== undefined && !isArmableSuspensionDeadlineMs(deadlineMs)) {
    throw new TypeError('question deadlineMs is outside the supported range');
  }
  const deadline = deadlineMs === undefined ? {} : { deadlineMs };
  return {
    [SUSPENSION_QUESTION_PAYLOAD_KEY]: {
      questionId,
      schema: validateAnswerSchema(input.schema),
      ...deadline,
    },
    ...(deadlineMs === undefined
      ? {}
      : { [SUSPENSION_DEADLINE_PAYLOAD_KEY]: deadlineMs }),
  };
}

export function isQuestionAnswerResumeData(
  value: unknown,
): value is QuestionAnswerResumeData {
  const answer = record(record(value)?.[QUESTION_ANSWER_RESUME_KEY]);
  if (!isQuestionId(answer?.questionId)) return false;
  if (answer?.answered === false) return answer.reason === 'expired';
  const answeredBy = record(answer?.answeredBy);
  const answers = record(answer?.answers);
  return (
    answer?.answered === true &&
    isExecutionPrincipalKind(answeredBy?.kind) &&
    isExecutionPrincipalId(answeredBy?.id) &&
    answers !== undefined &&
    Object.values(answers).every(
      (entry) =>
        typeof entry === 'string' ||
        typeof entry === 'boolean' ||
        (typeof entry === 'number' && Number.isFinite(entry)) ||
        (Array.isArray(entry) &&
          entry.every((item) => typeof item === 'string')),
    )
  );
}

export function currentQuestions(
  workflowId: string,
  summary: RunSummary,
): NewQuestion[] {
  if (summary.status !== 'suspended') return [];
  const payloads = record(summary.suspendPayload);
  const active = new Map<string, NewQuestion | null>();
  for (const path of summary.suspended ?? []) {
    const stepKey = path.join('.');
    const payload = record(payloads?.[stepKey]);
    if (!payload || !Object.hasOwn(payload, SUSPENSION_QUESTION_PAYLOAD_KEY))
      continue;
    const question = record(payload[SUSPENSION_QUESTION_PAYLOAD_KEY]);
    const questionId = question?.questionId;
    const suspendedAt = summary.suspendedAt?.[stepKey];
    if (!isQuestionId(questionId)) continue;
    if (active.has(questionId)) {
      active.set(questionId, null);
      continue;
    }
    if (
      typeof suspendedAt !== 'number' ||
      !Number.isSafeInteger(suspendedAt) ||
      suspendedAt < 0
    )
      continue;
    try {
      active.set(questionId, {
        workflowId,
        runId: summary.runId,
        questionId,
        stepKey,
        suspendedAt,
        resumeCount: summary.resumeCount?.[stepKey] ?? 0,
        schema: validateAnswerSchema(question?.schema),
      });
    } catch {
      active.set(questionId, null);
    }
  }
  return [...active.values()].filter((question) => question !== null);
}

export function sameQuestionSuspension(
  left: QuestionFingerprint,
  right: QuestionFingerprint,
): boolean {
  return (
    left.stepKey === right.stepKey &&
    left.suspendedAt === right.suspendedAt &&
    left.resumeCount === right.resumeCount
  );
}

interface QuestionRow {
  workflow_id: string;
  run_id: string;
  question_id: string;
  step_key: string;
  suspended_at: number;
  resume_count: number;
  schema: string;
  state: QuestionRecord['state'];
  answers: string | null;
  answered_by_kind: ExecutionPrincipalKind | null;
  answered_by_id: string | null;
  idempotency_key: string | null;
  delivery_state?: QuestionRecord['deliveryState'];
  created_at: string;
  updated_at: string;
}

const schemaReady = new WeakMap<ApprovalDatabase, Promise<void>>();

export function ensureQuestionSchema(db: ApprovalDatabase): Promise<void> {
  let ready = schemaReady.get(db);
  if (!ready) {
    ready = ensureHumanNotificationSchema(db)
      .then(async () => {
        await db
          .prepare(`CREATE TABLE IF NOT EXISTS ${QUESTIONS_TABLE} (
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        question_id TEXT NOT NULL,
        step_key TEXT NOT NULL,
        suspended_at INTEGER NOT NULL,
        resume_count INTEGER NOT NULL,
        schema TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('open', 'answered', 'expired', 'superseded')),
        answers TEXT,
        answered_by_kind TEXT,
        answered_by_id TEXT,
        idempotency_key TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (workflow_id, run_id, question_id, suspended_at, resume_count)
      )`)
          .run();
        await db
          .prepare(`CREATE TABLE IF NOT EXISTS ${QUESTION_EARLY_ANSWERS_TABLE} (
        workflow_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        question_id TEXT NOT NULL,
        answers TEXT NOT NULL,
        answered_by_kind TEXT NOT NULL,
        answered_by_id TEXT NOT NULL,
        answered_by_context TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        received_at TEXT NOT NULL,
        step_key TEXT,
        suspended_at INTEGER,
        resume_count INTEGER,
        PRIMARY KEY (workflow_id, run_id, question_id)
      )`)
          .run();
      })
      .catch((error: unknown) => {
        schemaReady.delete(db);
        throw error;
      });
    schemaReady.set(db, ready);
  }
  return ready;
}

const MATCH_SUSPENSION =
  'q.workflow_id = ? AND q.run_id = ? AND q.question_id = ? AND q.suspended_at = ? AND q.resume_count = ?';
const MATCH_ADDRESS = 'workflow_id = ? AND run_id = ? AND question_id = ?';
const MAX_EARLY_ANSWERS_PER_RUN = 32;
const MAX_EARLY_ANSWER_BYTES = 16_384;
const utf8 = new TextEncoder();
const RECORD_ID_SQL =
  'json_array(q.workflow_id, q.run_id, q.question_id, q.suspended_at, q.resume_count)';
const SELECT_QUESTION = `SELECT q.*, n.state AS delivery_state FROM ${QUESTIONS_TABLE} AS q
  LEFT JOIN ${HUMAN_NOTIFICATION_INTENTS_TABLE} AS n
  ON n.operation_key = 'question:' || ${RECORD_ID_SQL} || ':created'`;
const LATEST_FIRST =
  "ORDER BY (q.state = 'open') DESC, q.created_at DESC, q.suspended_at DESC, q.resume_count DESC";

function questionRecord(row: QuestionRow): QuestionRecord {
  return {
    workflowId: row.workflow_id,
    runId: row.run_id,
    questionId: row.question_id,
    stepKey: row.step_key,
    suspendedAt: row.suspended_at,
    resumeCount: row.resume_count,
    schema: JSON.parse(row.schema) as AnswerSchema,
    state: row.state,
    ...(row.answers === null
      ? {}
      : { answers: JSON.parse(row.answers) as AnswerValues }),
    ...(row.answered_by_kind === null || row.answered_by_id === null
      ? {}
      : {
          answeredBy: { kind: row.answered_by_kind, id: row.answered_by_id },
        }),
    ...(row.delivery_state ? { deliveryState: row.delivery_state } : {}),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function questionKey(
  question: QuestionAddress &
    Pick<QuestionFingerprint, 'suspendedAt' | 'resumeCount'>,
) {
  return [
    question.workflowId,
    question.runId,
    question.questionId,
    question.suspendedAt,
    question.resumeCount,
  ] as const;
}

async function readQuestions(
  db: ApprovalDatabase,
  where: string,
  bindings: readonly unknown[],
  limit = '',
): Promise<QuestionRow[]> {
  try {
    const { results } = await db
      .prepare(`${SELECT_QUESTION} WHERE ${where} ${LATEST_FIRST} ${limit}`)
      .bind(...bindings)
      .all<QuestionRow>();
    return results;
  } catch (error) {
    if (missingTableReadsEmpty(error, QUESTIONS_TABLE)) return [];
    throw error;
  }
}

export async function getQuestion(
  db: ApprovalDatabase,
  workflowId: string,
  runId: string,
  questionId: string,
  expected?: QuestionFingerprint,
): Promise<QuestionRecord | null> {
  const address = [workflowId, runId, questionId];
  const [row] = await readQuestions(
    db,
    expected
      ? `${MATCH_SUSPENSION} AND q.step_key = ?`
      : 'q.workflow_id = ? AND q.run_id = ? AND q.question_id = ?',
    expected
      ? [
          ...address,
          expected.suspendedAt,
          expected.resumeCount,
          expected.stepKey,
        ]
      : address,
    'LIMIT 1',
  );
  return row ? questionRecord(row) : null;
}

export async function listQuestions(
  db: ApprovalDatabase,
  workflowId: string,
  runId: string,
): Promise<QuestionRecord[]> {
  const rows = await readQuestions(db, 'q.workflow_id = ? AND q.run_id = ?', [
    workflowId,
    runId,
  ]);
  return rows.map(questionRecord);
}

export async function getQuestionForNotification(
  db: ApprovalDatabase,
  recordId: string,
): Promise<QuestionRecord | null> {
  const [row] = await readQuestions(
    db,
    `q.workflow_id = json_extract(?1, '$[0]')
    AND q.run_id = json_extract(?1, '$[1]')
    AND q.question_id = json_extract(?1, '$[2]')
    AND q.suspended_at = json_extract(?1, '$[3]')
    AND q.resume_count = json_extract(?1, '$[4]')`,
    [recordId],
  );
  return row ? questionRecord(row) : null;
}

export async function openQuestion(
  db: ApprovalDatabase,
  question: NewQuestion,
  humanNotifications = false,
): Promise<void> {
  if (typeof db.batch !== 'function') {
    throw new Error('question suspensions require a D1 database with batch');
  }
  await ensureQuestionSchema(db);
  const at = new Date().toISOString();
  const key = questionKey(question);
  await db.batch([
    db
      .prepare(`INSERT OR IGNORE INTO ${QUESTIONS_TABLE}
      (workflow_id, run_id, question_id, suspended_at, resume_count, step_key, schema, state, created_at, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, 'open', ?, ?)`)
      .bind(...key, question.stepKey, JSON.stringify(question.schema), at, at),
    ...(humanNotifications
      ? [prepareQuestionNotification(db, JSON.stringify(key), at)]
      : []),
    db
      .prepare(`UPDATE ${QUESTION_EARLY_ANSWERS_TABLE}
      SET suspended_at = ?, resume_count = ?, step_key = ?
      WHERE ${MATCH_ADDRESS} AND step_key IS NULL
      AND EXISTS (SELECT 1 FROM ${QUESTIONS_TABLE} AS q WHERE ${MATCH_SUSPENSION} AND q.step_key = ?)`)
      .bind(
        question.suspendedAt,
        question.resumeCount,
        question.stepKey,
        question.workflowId,
        question.runId,
        question.questionId,
        ...key,
        question.stepKey,
      ),
    db
      .prepare(`UPDATE ${QUESTIONS_TABLE} AS old SET state = 'superseded', updated_at = ?
      WHERE old.workflow_id = ? AND old.run_id = ? AND old.question_id = ?
      AND old.state = 'open' AND (old.suspended_at <> ? OR old.resume_count <> ?)
      AND EXISTS (SELECT 1 FROM ${QUESTIONS_TABLE} AS q WHERE ${MATCH_SUSPENSION} AND q.step_key = ?)`)
      .bind(at, ...key, ...key, question.stepKey),
  ]);
}

interface EarlyAnswerRow {
  answers: string;
  answered_by_kind: ExecutionPrincipalKind;
  answered_by_id: string;
  answered_by_context: string;
  idempotency_key: string;
}

class EarlyAnswerLimitError extends DoStatusError {
  readonly status = 409;
  readonly reason = { code: 'EARLY_ANSWER_LIMIT' };
}

export async function retainEarlyAnswer(
  db: ApprovalDatabase,
  address: QuestionAddress,
  principal: ExecutionPrincipal,
  answers: unknown,
  idempotencyKey: string,
): Promise<EarlyQuestionAnswer> {
  const values = record(answers);
  if (!values) throw new AnswersInvalidError([]);
  const encoded = JSON.stringify(values);
  if (
    encoded.length > MAX_EARLY_ANSWER_BYTES ||
    utf8.encode(encoded).length > MAX_EARLY_ANSWER_BYTES
  )
    throw new AnswersInvalidError([]);
  await ensureQuestionSchema(db);
  const { workflowId, runId, questionId } = address;
  const key = [workflowId, runId, questionId] as const;
  const { kind, id, ...context } = principal;
  const actorContext = JSON.stringify(context);
  const saved = await db
    .prepare(`INSERT OR IGNORE INTO ${QUESTION_EARLY_ANSWERS_TABLE}
      (workflow_id, run_id, question_id, answers, answered_by_kind, answered_by_id,
        answered_by_context, idempotency_key, received_at)
      SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?
      WHERE NOT EXISTS (SELECT 1 FROM ${QUESTIONS_TABLE} WHERE ${MATCH_ADDRESS})
      AND (SELECT COUNT(*) FROM ${QUESTION_EARLY_ANSWERS_TABLE} WHERE workflow_id = ? AND run_id = ?) < ${MAX_EARLY_ANSWERS_PER_RUN}
      RETURNING idempotency_key`)
    .bind(
      ...key,
      encoded,
      kind,
      id,
      actorContext,
      idempotencyKey,
      new Date().toISOString(),
      ...key,
      workflowId,
      runId,
    )
    .first<{ idempotency_key: string }>();
  if (!saved) {
    if (await getQuestion(db, workflowId, runId, questionId))
      throw new QuestionNotOpenError(
        'question requires a suspension fingerprint',
      );
    const previous = await db
      .prepare(`SELECT * FROM ${QUESTION_EARLY_ANSWERS_TABLE}
        WHERE ${MATCH_ADDRESS}`)
      .bind(...key)
      .first<EarlyAnswerRow>();
    if (!previous)
      throw new EarlyAnswerLimitError('too many early answers for this run');
    if (
      previous.idempotency_key !== idempotencyKey ||
      previous.answered_by_kind !== kind ||
      previous.answered_by_id !== id ||
      previous.answered_by_context !== actorContext ||
      previous.answers !== encoded
    )
      throw new QuestionAlreadyAnsweredError(
        'an early answer is already retained',
      );
  }
  return { workflowId, runId, questionId, state: 'not-open' };
}

export async function readEarlyAnswer(
  db: ApprovalDatabase,
  question: QuestionAddress & QuestionFingerprint,
): Promise<
  | {
      state: 'ready';
      answers: unknown;
      principal: ExecutionPrincipal;
      idempotencyKey: string;
    }
  | { state: 'invalid'; principal?: ExecutionPrincipal }
  | null
> {
  let row: EarlyAnswerRow | null;
  try {
    row = await db
      .prepare(`SELECT * FROM ${QUESTION_EARLY_ANSWERS_TABLE} AS q
      WHERE ${MATCH_SUSPENSION} AND step_key = ?`)
      .bind(...questionKey(question), question.stepKey)
      .first<EarlyAnswerRow>();
  } catch (error) {
    if (missingTableReadsEmpty(error, QUESTION_EARLY_ANSWERS_TABLE))
      return null;
    throw error;
  }
  if (!row) return null;
  let principal: ExecutionPrincipal | undefined;
  try {
    principal = decodeExecutionPrincipal(
      JSON.stringify({
        ...record(JSON.parse(row.answered_by_context)),
        kind: row.answered_by_kind,
        id: row.answered_by_id,
      }),
    );
    if (!principal) return { state: 'invalid' };
    const answers: unknown = JSON.parse(row.answers);
    return {
      state: 'ready',
      answers,
      principal,
      idempotencyKey: row.idempotency_key,
    };
  } catch {
    return { state: 'invalid', principal };
  }
}

export async function deleteEarlyAnswer(
  db: ApprovalDatabase,
  question: QuestionAddress & QuestionFingerprint,
): Promise<void> {
  await db
    .prepare(
      `DELETE FROM ${QUESTION_EARLY_ANSWERS_TABLE} AS q WHERE ${MATCH_SUSPENSION} AND step_key = ?`,
    )
    .bind(...questionKey(question), question.stepKey)
    .run();
}

export async function expireQuestion(
  db: ApprovalDatabase,
  question: QuestionAddress & QuestionFingerprint,
): Promise<QuestionRecord | null> {
  const key = questionKey(question);
  await db
    .prepare(`UPDATE ${QUESTIONS_TABLE} AS q SET state = 'expired', updated_at = ?
    WHERE ${MATCH_SUSPENSION} AND step_key = ? AND state = 'open'`)
    .bind(new Date().toISOString(), ...key, question.stepKey)
    .run();
  return getQuestion(
    db,
    question.workflowId,
    question.runId,
    question.questionId,
    question,
  );
}

export async function supersedeQuestion(
  db: ApprovalDatabase,
  question: QuestionRecord,
): Promise<void> {
  await db
    .prepare(`UPDATE ${QUESTIONS_TABLE} AS q SET state = 'superseded', updated_at = ?
    WHERE ${MATCH_SUSPENSION} AND step_key = ? AND state = 'answered'`)
    .bind(new Date().toISOString(), ...questionKey(question), question.stepKey)
    .run();
}

export async function supersedeOpenQuestions(
  db: ApprovalDatabase,
  workflowId: string,
  runId: string,
): Promise<void> {
  try {
    await db
      .prepare(`UPDATE ${QUESTIONS_TABLE} SET state = 'superseded', updated_at = ?
      WHERE workflow_id = ? AND run_id = ? AND state = 'open'`)
      .bind(new Date().toISOString(), workflowId, runId)
      .run();
  } catch (error) {
    if (!missingTableReadsEmpty(error, QUESTIONS_TABLE)) throw error;
  }
}

function sameAnswers(left: AnswerValues, right: AnswerValues): boolean {
  return (
    Object.keys(left).length === Object.keys(right).length &&
    Object.entries(left).every(
      ([id, value]) =>
        Object.hasOwn(right, id) &&
        JSON.stringify(value) === JSON.stringify(right[id]),
    )
  );
}

export async function answerQuestion(
  db: ApprovalDatabase,
  question: QuestionRecord,
  principal: ExecutionPrincipal,
  answers: unknown,
  idempotencyKey: string,
): Promise<QuestionRecord> {
  const validated = validateAnswers(question.schema, answers);
  const key = questionKey(question);
  const row = await db
    .prepare(`UPDATE ${QUESTIONS_TABLE} AS q
    SET state = 'answered', answers = ?, answered_by_kind = ?, answered_by_id = ?,
        idempotency_key = ?, updated_at = ?
    WHERE ${MATCH_SUSPENSION} AND step_key = ? AND state = 'open' RETURNING *`)
    .bind(
      JSON.stringify(validated),
      principal.kind,
      principal.id,
      idempotencyKey,
      new Date().toISOString(),
      ...key,
      question.stepKey,
    )
    .first<QuestionRow>();
  if (row) {
    return questionRecord({ ...row, delivery_state: question.deliveryState });
  }
  const [stored] = await readQuestions(db, MATCH_SUSPENSION, key);
  if (!stored || stored.state !== 'answered') {
    throw new QuestionNotOpenError('question is not open');
  }
  const answered = questionRecord(stored);
  if (
    stored.idempotency_key !== idempotencyKey ||
    !answered.answeredBy ||
    !isOwnedBy(answered.answeredBy, principal) ||
    !answered.answers ||
    !sameAnswers(answered.answers, validated)
  ) {
    throw new QuestionAlreadyAnsweredError('question is already answered');
  }
  return answered;
}
