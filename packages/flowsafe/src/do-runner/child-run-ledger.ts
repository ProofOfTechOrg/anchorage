// SPDX-License-Identifier: Apache-2.0

import { missingTableReadsEmpty } from './cause-chain.js';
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
  rootRunId: string;
  depth: number;
}

type ChildRunTerminalStatus = (typeof RUN_TERMINAL_STATUSES)[number];

type ChildRunOutcome = {
  status: ChildRunTerminalStatus;
  errorEnvelope?: { code?: RunTerminalErrorEnvelope['code']; message: string };
} & (
  | { result?: unknown }
  | { resultOmitted: 'too-large'; resultBytes: number }
);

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
  deliveredAt?: number;
  cancelRequestedAt?: number;
  createdAt: number;
  updatedAt: number;
}

const MAX_CHILD_RESULT_BYTES = 16_384;
const encoder = new TextEncoder();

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
    ...(row.outcome === null ? {} : { outcome: JSON.parse(row.outcome) }),
    ...(row.delivered_at === null ? {} : { deliveredAt: row.delivered_at }),
    ...(row.cancel_requested_at === null
      ? {}
      : { cancelRequestedAt: row.cancel_requested_at }),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

const PARENT_MATCH = 'parent_workflow_id = ? AND parent_run_id = ?';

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
  ): Promise<{ entry: ChildRunLedgerEntry; existing: boolean }> {
    await this.initialize();
    const { results } = await this.#db
      .prepare(
        `INSERT INTO ${CHILD_RUNS_TABLE}
          (parent_workflow_id, parent_run_id, child_key, child_workflow_id,
           child_run_id, version_pin, input_digest, root_run_id, depth, state,
           created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'starting', ?, ?)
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
        child.rootRunId,
        child.depth,
        now,
        now,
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
      "state = 'started', updated_at = ?",
      [now],
      "state = 'starting'",
    );
  }

  markRefused(childRunId: string, now = Date.now()): Promise<boolean> {
    return this.#update(
      childRunId,
      "state = 'refused', updated_at = ?",
      [now],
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
    const envelope =
      errorEnvelope ?? (error === undefined ? undefined : { message: error });
    const resultJson = JSON.stringify(result);
    const resultBytes =
      resultJson === undefined ? 0 : encoder.encode(resultJson).length;
    const outcome: ChildRunOutcome = {
      status,
      ...(envelope === undefined ? {} : { errorEnvelope: envelope }),
      ...(resultBytes > MAX_CHILD_RESULT_BYTES
        ? { resultOmitted: 'too-large', resultBytes }
        : resultJson === undefined
          ? {}
          : { result: JSON.parse(resultJson) }),
    };
    return this.#update(
      childRunId,
      "state = 'terminal', terminal_status = ?, outcome = ?, updated_at = ?",
      [status, JSON.stringify(outcome), now],
      UNRESOLVED_CHILD_RUNS_SQL,
    );
  }

  markDelivered(childRunId: string, now = Date.now()): Promise<boolean> {
    return this.#update(
      childRunId,
      'delivered_at = ?',
      [now],
      "state = 'terminal' AND delivered_at IS NULL",
    );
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
