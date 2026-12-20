// Durable run engine. Runs live in MongoDB. A worker takes a lease on a run before executing it.
// Each state change (claim, step commit, decision) is a single conditional write that bumps the
// version; step commits also check the version and the lease owner. History-only appends use
// updateOne. Side effects go to an `effects` collection with a unique index on (runId, stepId).
import { Collection, Db, MongoServerError } from 'mongodb';
import { Clock, Hook, RefundInput, Step, StepContext, withRetry } from './agent.js';

export type RunStatus = 'queued' | 'running' | 'awaiting_approval' | 'succeeded' | 'rejected';
export type Decision = 'approved' | 'rejected';

export interface HistoryEntry { at: number; worker: string; type: string; step?: string; detail?: string }
export interface Approval { id: string; reason: string; requestedAt: number; decision?: Decision; by?: string }
export interface RunDoc {
  _id: string; status: RunStatus; input: RefundInput;
  cursor: number;                   // index of the next step to run
  outputs: Record<string, unknown>; // committed step outputs
  version: number;                  // bumped by every claim, commit and decision
  lease: { owner: string; expiresAt: number } | null;
  approval: Approval | null;
  history: HistoryEntry[];
}
export interface EffectDoc { runId: string; stepId: string; key: string; state: 'started' | 'done'; result?: unknown; worker: string }

export class LeaseLost extends Error {}

export const setup = (db: Db) => db.collection<EffectDoc>('effects').createIndex({ runId: 1, stepId: 1 }, { unique: true });

export class RunEngine {
  private runs: Collection<RunDoc>;
  private effects: Collection<EffectDoc>;

  constructor(db: Db, private steps: Step[], readonly worker: string, private clock: Clock,
    private hook: Hook = () => {}, private leaseMs = 30_000) {
    this.runs = db.collection('runs');
    this.effects = db.collection('effects');
  }

  async start(runId: string, input: RefundInput) {
    await this.runs.insertOne({
      _id: runId, status: 'queued', input, cursor: 0, outputs: {}, version: 0, lease: null, approval: null,
      history: [this.entry('created', `order ${input.orderId}`)],
    });
  }

  /** Claims the run and executes steps until it pauses, finishes or loses the lease. */
  async work(runId: string): Promise<'idle' | 'paused' | 'done' | 'lease_lost'> {
    let run = await this.claim(runId);
    if (!run) return 'idle';
    try {
      while (run.cursor < this.steps.length) {
        const step = this.steps[run.cursor];
        const res = await step.run(this.context(run, step.id));
        const set: Record<string, unknown> = { [`outputs.${step.id}`]: res.output, cursor: run.cursor + 1 };
        const log = [this.entry('step', res.note, step.id)];
        if (res.approvalRequired) {
          // The policy result and the pause are a single write, so no state exists in which the
          // cursor is past the policy step but the run is not paused.
          set.status = 'awaiting_approval';
          set.lease = null;
          set.approval = { id: `${step.id}@v${run.version}`, reason: res.approvalRequired, requestedAt: this.clock.now() };
          log.push(this.entry('paused', 'status awaiting_approval, lease released', step.id));
        } else {
          set['lease.expiresAt'] = this.clock.now() + this.leaseMs;
        }
        run = await this.commit(run, set, log);
        await this.hook('after_commit', step.id, this.worker);
        if (run.status === 'awaiting_approval') return 'paused';
      }
      await this.commit(run, { status: 'succeeded', lease: null }, [this.entry('succeeded')]);
      return 'done';
    } catch (err) {
      if (!(err instanceof LeaseLost)) throw err; // a crash: the lease expires and another worker resumes
      await this.log(runId, this.entry('lease_lost', err.message));
      return 'lease_lost';
    }
  }

  /** Records a person's decision. A duplicate or stale delivery changes nothing and returns false. */
  async decide(runId: string, approvalId: string, decision: Decision, by: string): Promise<boolean> {
    const run = await this.runs.findOneAndUpdate(
      { _id: runId, status: 'awaiting_approval', 'approval.id': approvalId },
      { $set: { status: decision === 'approved' ? 'queued' : 'rejected', 'approval.decision': decision, 'approval.by': by },
        $inc: { version: 1 }, $push: { history: this.entry('approval', `${decision} by ${by}`) } },
    );
    if (!run) await this.log(runId, this.entry('approval', `duplicate delivery ignored: ${decision} by ${by}`));
    return run !== null;
  }

  /** Takes the lease if the run is runnable and nobody holds a live lease. Atomic in MongoDB. */
  private claim(runId: string) {
    const now = this.clock.now();
    return this.runs.findOneAndUpdate(
      { _id: runId, status: { $in: ['queued', 'running'] }, $or: [{ lease: null }, { 'lease.expiresAt': { $lte: now } }] },
      {
        $set: { status: 'running', lease: { owner: this.worker, expiresAt: now + this.leaseMs } },
        $inc: { version: 1 },
        $push: { history: this.entry('claimed', `lease for ${this.leaseMs / 1000}s`) },
      },
      { returnDocument: 'after' },
    );
  }

  /** Applies a step result only if this worker still holds the lease at the version it read. */
  private async commit(run: RunDoc, set: Record<string, unknown>, log: HistoryEntry[]): Promise<RunDoc> {
    const next = await this.runs.findOneAndUpdate(
      { _id: run._id, version: run.version, 'lease.owner': this.worker },
      { $set: set as Partial<RunDoc>, $inc: { version: 1 }, $push: { history: { $each: log } } },
      { returnDocument: 'after' },
    );
    if (!next) throw new LeaseLost(`commit at v${run.version} rejected: another worker took over the run`);
    return next;
  }

  private context(run: RunDoc, stepId: string): StepContext {
    return {
      input: run.input, outputs: run.outputs as Record<string, any>,
      read: async (tool, call) => {
        const out = await withRetry(call, this.clock, this.onRetry(run, stepId));
        await this.log(run._id, this.entry('call', `${tool} ok`, stepId));
        return out;
      },
      effect: (tool, call) => this.effect(run, stepId, tool, call),
    };
  }

  /** A later attempt reuses a recorded result, or repeats the call with the same key if none was recorded. */
  private async effect<T>(run: RunDoc, stepId: string, tool: string, call: (key: string) => Promise<T>): Promise<T> {
    const key = `${run._id}:${stepId}`;
    try {
      await this.effects.insertOne({ runId: run._id, stepId, key, state: 'started', worker: this.worker });
    } catch (err) {
      if (!(err instanceof MongoServerError && err.code === 11000)) throw err;
      const prev = (await this.effects.findOne({ runId: run._id, stepId }))!;
      if (prev.state === 'done') {
        await this.log(run._id, this.entry('effect', `${tool} already done by ${prev.worker}, reusing result`, stepId));
        return prev.result as T;
      }
      await this.log(run._id, this.entry('effect',
        `${tool} started by ${prev.worker} without a recorded result, repeating with the same idempotency key`, stepId));
    }
    // Fencing check: narrows the window for a worker whose lease was taken; the idempotency key closes it.
    if (!(await this.runs.countDocuments({ _id: run._id, version: run.version, 'lease.owner': this.worker }))) {
      throw new LeaseLost(`lease at v${run.version} is gone, ${tool} not called`);
    }
    await this.hook('before_effect', stepId, this.worker);
    const result = await withRetry(() => call(key), this.clock, this.onRetry(run, stepId));
    await this.hook('after_effect', stepId, this.worker);
    const { modifiedCount } = await this.effects.updateOne({ runId: run._id, stepId, state: 'started' }, { $set: { state: 'done', result } });
    const note = modifiedCount ? `applied, idempotency key ${key}` : 'returned, but another worker had already recorded the result';
    await this.log(run._id, this.entry('effect', `${tool} ${note}`, stepId));
    return result;
  }

  private onRetry(run: RunDoc, stepId: string) {
    return (attempt: number, err: Error, waitMs: number) =>
      this.log(run._id, this.entry('retry', `${err.message}; retry ${attempt} in ${waitMs}ms`, stepId));
  }

  private entry(type: string, detail?: string, step?: string): HistoryEntry {
    return { at: this.clock.now(), worker: this.worker, type, ...(step && { step }), ...(detail && { detail }) };
  }

  private log(runId: string, entry: HistoryEntry) { return this.runs.updateOne({ _id: runId }, { $push: { history: entry } }); }
}
