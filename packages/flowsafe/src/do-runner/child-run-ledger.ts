// SPDX-License-Identifier: Apache-2.0

import { missingTableReadsEmpty } from './cause-chain.js';
import type {
  ChildRunOutcome,
  ChildRunRefusalCode,
  ChildRunTerminalStatus,
} from './child-runs.js';
import { exceedsRunInputDepth } from './run-input-depth.js';
import type { RunTerminalErrorEnvelope } from './run-lifecycle.js';
import type { RunStatus } from './run-terminal-state.js';
import {
  RUN_TERMINAL_STATUSES,
  type SnapshotDatabase,
} from './workflow-snapshot-row.js';

export const CHILD_RUNS_TABLE = 'flowsafe_child_runs';
export const UNRESOLVED_CHILD_RUNS_SQL =
  "state IN ('starting', 'started', 'indeterminate')";

const CHILD_RUNS_DDL = `CREATE TABLE IF NOT EXISTS ${CHILD_RUNS_TABLE} (
  parent_workflow_id TEXT NOT NULL,
  parent_run_id TEXT NOT NULL,
  child_key TEXT NOT NULL,
  child_workflow_id TEXT NOT NULL,
  child_run_id TEXT NOT NULL UNIQUE,
  version_pin TEXT,
  input_digest TEXT NOT NULL,
  root_run_id TEXT NOT NULL,
  depth INTEGER NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('starting', 'started', 'terminal', 'indeterminate', 'refused')),
  terminal_status TEXT CHECK (terminal_status IN (${RUN_TERMINAL_STATUSES.map((status) => `'${status}'`).join(', ')})),
  outcome TEXT,
  delivered_at INTEGER,
  cancel_requested_at INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (parent_workflow_id, parent_run_id, child_key)
)`;

interface ChildRunParentAddress {
  parentWorkflowId: string;
  parentRunId: string;
}

interface ChildRunAddress extends ChildRunParentAddress {
  childKey: string;
}

interface NewChildRun extends ChildRunAddress {
  childWorkflowId: string;
  childRunId: string;
  versionPin?: string;
  inputDigest: string;
  // An unresolved dispatch must retry with the request context and deadline the host approved.
  dispatchDigest?: string;
  rootRunId: string;
  depth: number;
}

interface ChildRunLedgerRow {
  parent_workflow_id: string;
  parent_run_id: string;
  child_key: string;
  child_workflow_id: string;
  child_run_id: string;
  version_pin: string | null;
  input_digest: string;
  root_run_id: string;
  depth: number;
  state: 'starting' | 'started' | 'terminal' | 'indeterminate' | 'refused';
  terminal_status: ChildRunTerminalStatus | null;
  outcome: string | null;
  delivered_at: number | null;
  cancel_requested_at: number | null;
  created_at: number;
  updated_at: number;
}

export interface ChildRunLedgerEntry extends NewChildRun {
  state: ChildRunLedgerRow['state'];
  terminalStatus?: ChildRunTerminalStatus;
  outcome?: ChildRunOutcome;
  refusalCode?: ChildRunRefusalCode;
  deliveredAt?: number;
  cancelRequestedAt?: number;
  createdAt: number;
  updatedAt: number;
}

const MAX_CHILD_RESULT_BYTES = 16_384;
const MAX_CHILD_ERROR_MESSAGE_LENGTH = 4_096;
const encoder = new TextEncoder();

function boundedErrorMessage(message: string): string {
  if (message.length <= MAX_CHILD_ERROR_MESSAGE_LENGTH) return message;
  const end = MAX_CHILD_ERROR_MESSAGE_LENGTH - 1;
  const last = message.charCodeAt(end - 1);
  return `${message.slice(0, last >= 0xd800 && last <= 0xdbff ? end - 1 : end)}…`;
}

function entryFromRow(row: ChildRunLedgerRow): ChildRunLedgerEntry {
  return {
    parentWorkflowId: row.parent_workflow_id,
    parentRunId: row.parent_run_id,
    childKey: row.child_key,
    childWorkflowId: row.child_workflow_id,
    childRunId: row.child_run_id,
    ...(row.version_pin === null ? {} : { versionPin: row.version_pin }),
    inputDigest: row.input_digest,
    rootRunId: row.root_run_id,
    depth: row.depth,
    state: row.state,
    ...(row.terminal_status === null
      ? {}
      : { terminalStatus: row.terminal_status }),
    ...ledgerOutcome(row),
    ...(row.delivered_at === null ? {} : { deliveredAt: row.delivered_at }),
    ...(row.cancel_requested_at === null
      ? {}
      : { cancelRequestedAt: row.cancel_requested_at }),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function ledgerOutcome(row: ChildRunLedgerRow): {
  dispatchDigest?: string;
  refusalCode?: ChildRunRefusalCode;
  outcome?: ChildRunOutcome;
} {
  if (row.outcome === null) return {};
  const value = JSON.parse(row.outcome);
  if (row.state === 'starting' || row.state === 'indeterminate')
    return { dispatchDigest: value.dispatchDigest };
  if (row.state === 'refused') return { refusalCode: value.refusalCode };
  const outcome: ChildRunOutcome = value;
  if ('result' in outcome && exceedsRunInputDepth(outcome.result)) {
    const { result, ...rest } = outcome;
    return {
      outcome: {
        ...rest,
        resultOmitted: 'too-deep',
        resultBytes: encoder.encode(JSON.stringify(result)).length,
      },
    };
  }
  return { outcome };
}

const PARENT_MATCH = 'parent_workflow_id = ? AND parent_run_id = ?';
const ACCEPTED_CHILD = "state <> 'refused'";

export class ChildRunLedger {
  readonly #db: SnapshotDatabase;
  #schema?: Promise<void>;

  constructor(db: SnapshotDatabase) {
    this.#db = db;
  }

  initialize(): Promise<void> {
    this.#schema ??= this.#db
      .prepare(CHILD_RUNS_DDL)
      .run()
      .then(() => undefined)
      .catch((error: unknown) => {
        this.#schema = undefined;
        throw error;
      });
    return this.#schema;
  }

  async reserve(
    child: NewChildRun,
    now = Date.now(),
    options: {
      maxChildrenPerRun?: number;
      refusalCode?: ChildRunRefusalCode;
    } = {},
  ): Promise<{ entry: ChildRunLedgerEntry; existing: boolean }> {
    await this.initialize();
    const { results } = await this.#db
      .prepare(
        `WITH candidate(parent_workflow, parent_run, start_key, workflow, run, pin,
            digest, dispatch_digest, root, depth, timestamp, denied, cap) AS (
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ), admission AS (
          SELECT candidate.*, COALESCE(denied, CASE WHEN cap IS NOT NULL AND (
            SELECT COUNT(*) FROM ${CHILD_RUNS_TABLE}
            WHERE parent_workflow_id = candidate.parent_workflow
              AND parent_run_id = candidate.parent_run AND ${ACCEPTED_CHILD}
          ) >= cap THEN 'CHILD_LIMIT_EXCEEDED' END) AS refusal
          FROM candidate
        )
        INSERT INTO ${CHILD_RUNS_TABLE}
          (parent_workflow_id, parent_run_id, child_key, child_workflow_id,
           child_run_id, version_pin, input_digest, root_run_id, depth, state,
           outcome, created_at, updated_at)
        SELECT parent_workflow, parent_run, start_key, workflow, run, pin, digest, root, depth,
           CASE WHEN refusal IS NULL THEN 'starting' ELSE 'refused' END,
           CASE WHEN refusal IS NOT NULL THEN json_object('refusalCode', refusal)
             WHEN dispatch_digest IS NOT NULL THEN json_object('dispatchDigest', dispatch_digest)
           END,
           timestamp, timestamp
        FROM admission WHERE 1
        ON CONFLICT (parent_workflow_id, parent_run_id, child_key) DO NOTHING
        RETURNING *`,
      )
      .bind(
        child.parentWorkflowId,
        child.parentRunId,
        child.childKey,
        child.childWorkflowId,
        child.childRunId,
        child.versionPin ?? null,
        child.inputDigest,
        child.dispatchDigest ?? null,
        child.rootRunId,
        child.depth,
        now,
        options.refusalCode ?? null,
        options.maxChildrenPerRun ?? null,
      )
      .all<ChildRunLedgerRow>();
    const inserted = results[0];
    if (inserted) return { entry: entryFromRow(inserted), existing: false };
    const existing = await this.get(child);
    if (!existing) throw new Error('child run reservation is missing');
    return { entry: existing, existing: true };
  }

  async get(
    address: ChildRunAddress,
  ): Promise<ChildRunLedgerEntry | undefined> {
    const [entry] = await this.#select(`${PARENT_MATCH} AND child_key = ?`, [
      address.parentWorkflowId,
      address.parentRunId,
      address.childKey,
    ]);
    return entry;
  }

  async getByRunId(
    childRunId: string,
  ): Promise<ChildRunLedgerEntry | undefined> {
    const [entry] = await this.#select('child_run_id = ?', [childRunId]);
    return entry;
  }

  list(parent: ChildRunParentAddress): Promise<ChildRunLedgerEntry[]> {
    return this.#select(`${PARENT_MATCH} ORDER BY child_key`, [
      parent.parentWorkflowId,
      parent.parentRunId,
    ]);
  }

  listStarting(parent: ChildRunParentAddress): Promise<ChildRunLedgerEntry[]> {
    return this.#select(`${PARENT_MATCH} AND state = 'starting'`, [
      parent.parentWorkflowId,
      parent.parentRunId,
    ]);
  }

  listUnresolved(
    parent: ChildRunParentAddress,
  ): Promise<ChildRunLedgerEntry[]> {
    return this.#select(`${PARENT_MATCH} AND ${UNRESOLVED_CHILD_RUNS_SQL}`, [
      parent.parentWorkflowId,
      parent.parentRunId,
    ]);
  }

  async requestCancellation(
    parent: ChildRunParentAddress,
    childRunIds: readonly string[],
    now = Date.now(),
  ): Promise<ChildRunLedgerEntry[]> {
    const { results } = await this.#db
      .prepare(
        `UPDATE ${CHILD_RUNS_TABLE} SET cancel_requested_at = COALESCE(cancel_requested_at, ?)
         WHERE ${PARENT_MATCH} AND ${UNRESOLVED_CHILD_RUNS_SQL}
           AND child_run_id IN (SELECT value FROM json_each(?)) RETURNING *`,
      )
      .bind(
        now,
        parent.parentWorkflowId,
        parent.parentRunId,
        JSON.stringify(childRunIds),
      )
      .all<ChildRunLedgerRow>();
    return results.map(entryFromRow);
  }

  listTerminal(
    parent: ChildRunParentAddress,
    keys: readonly string[],
  ): Promise<ChildRunLedgerEntry[]> {
    return this.#select(
      `${PARENT_MATCH} AND state = 'terminal' AND child_key IN (${keys.map(() => '?').join(', ')})`,
      [parent.parentWorkflowId, parent.parentRunId, ...keys],
    );
  }

  async countAccepted(parent: ChildRunParentAddress): Promise<number> {
    await this.initialize();
    const { results } = await this.#db
      .prepare(
        `SELECT COUNT(*) AS count FROM ${CHILD_RUNS_TABLE}
         WHERE ${PARENT_MATCH} AND ${ACCEPTED_CHILD}`,
      )
      .bind(parent.parentWorkflowId, parent.parentRunId)
      .all<{ count: number }>();
    const result = results[0];
    if (!result) throw new Error('child run count is missing');
    return result.count;
  }

  async #select(
    where: string,
    values: unknown[],
  ): Promise<ChildRunLedgerEntry[]> {
    try {
      const { results } = await this.#db
        .prepare(`SELECT * FROM ${CHILD_RUNS_TABLE} WHERE ${where}`)
        .bind(...values)
        .all<ChildRunLedgerRow>();
      return results.map(entryFromRow);
    } catch (error) {
      if (missingTableReadsEmpty(error, CHILD_RUNS_TABLE)) return [];
      throw error;
    }
  }

  markStarted(childRunId: string, now = Date.now()): Promise<boolean> {
    return this.#update(
      childRunId,
      "state = 'started', outcome = NULL, updated_at = ?",
      [now],
      "state = 'starting'",
    );
  }

  resolveStarting(
    childRunId: string,
    state: 'admitted' | 'absent',
    now = Date.now(),
  ): Promise<boolean> {
    return state === 'admitted'
      ? this.markStarted(childRunId, now)
      : this.markRefused(childRunId, now, 'HOST_REFUSED');
  }

  markRefused(
    childRunId: string,
    now = Date.now(),
    code?: ChildRunRefusalCode,
  ): Promise<boolean> {
    return this.#update(
      childRunId,
      "state = 'refused', outcome = ?, updated_at = ?",
      [code === undefined ? null : JSON.stringify({ refusalCode: code }), now],
      "state = 'starting'",
    );
  }

  markIndeterminate(childRunId: string, now = Date.now()): Promise<boolean> {
    return this.#update(
      childRunId,
      "state = 'indeterminate', updated_at = ?",
      [now],
      "state IN ('starting', 'started')",
    );
  }

  refuseCancelledStart(childRunId: string, now = Date.now()): Promise<boolean> {
    return this.#update(
      childRunId,
      "state = 'refused', outcome = json_object('refusalCode', 'HOST_REFUSED'), updated_at = ?",
      [now],
      `(state = 'starting' OR (state = 'indeterminate' AND json_extract(outcome, '$.dispatchDigest') IS NOT NULL))
       AND cancel_requested_at IS NOT NULL`,
    );
  }

  settle(
    childRunId: string,
    summary: {
      status: RunStatus;
      result?: unknown;
      error?: string;
      errorEnvelope?: RunTerminalErrorEnvelope;
    },
    now = Date.now(),
  ): Promise<boolean> {
    const status = RUN_TERMINAL_STATUSES.find(
      (terminalStatus) => terminalStatus === summary.status,
    );
    if (status === undefined) {
      throw new Error('child run outcome must be terminal');
    }
    const { result, error, errorEnvelope } = summary;
    const errorDetails =
      errorEnvelope ?? (error === undefined ? undefined : { message: error });
    const envelope = errorDetails && {
      ...errorDetails,
      message: boundedErrorMessage(errorDetails.message),
    };
    const resultJson = JSON.stringify(result);
    const resultBytes =
      resultJson === undefined ? 0 : encoder.encode(resultJson).length;
    const parsedResult: unknown =
      resultJson === undefined || resultBytes > MAX_CHILD_RESULT_BYTES
        ? undefined
        : JSON.parse(resultJson);
    const outcome: ChildRunOutcome = {
      status,
      ...(envelope === undefined ? {} : { errorEnvelope: envelope }),
      ...(resultBytes > MAX_CHILD_RESULT_BYTES
        ? { resultOmitted: 'too-large', resultBytes }
        : exceedsRunInputDepth(parsedResult)
          ? { resultOmitted: 'too-deep', resultBytes }
          : parsedResult === undefined
            ? {}
            : { result: parsedResult }),
    };
    return this.#update(
      childRunId,
      "state = 'terminal', terminal_status = ?, outcome = ?, updated_at = ?",
      [status, JSON.stringify(outcome), now],
      UNRESOLVED_CHILD_RUNS_SQL,
    );
  }

  async markDelivered(
    childRunIds: readonly string[],
    now = Date.now(),
  ): Promise<void> {
    if (childRunIds.length === 0) return;
    await this.initialize();
    await this.#db
      .prepare(
        `UPDATE ${CHILD_RUNS_TABLE} SET delivered_at = ?
         WHERE child_run_id IN (${childRunIds.map(() => '?').join(', ')})
           AND state = 'terminal' AND delivered_at IS NULL`,
      )
      .bind(now, ...childRunIds)
      .run();
  }

  async #update(
    childRunId: string,
    assignments: string,
    values: unknown[],
    guard: string,
  ): Promise<boolean> {
    const { results } = await this.#db
      .prepare(
        `UPDATE ${CHILD_RUNS_TABLE} SET ${assignments}
        WHERE child_run_id = ? AND ${guard} RETURNING child_run_id`,
      )
      .bind(...values, childRunId)
      .all();
    return results.length === 1;
  }
}
