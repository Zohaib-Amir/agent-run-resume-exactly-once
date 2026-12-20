// A deliberately naive prototype engine, kept for comparison. It runs the same agent and tools as
// engine.ts but takes shortcuts that are easy to take in a first version:
//  1. runs live in a Map and are saved whole (last write wins); no lease, no version check
//  2. progress is saved after a step finishes, and tool calls are retried without an idempotency
//     key, so a crash or a lost response after a refund repeats the refund
//  3. the policy result and the approval pause are two separate saves
//  4. the approval wait is a callback in process memory: a restart forgets it, and two deliveries
//     that arrive together both resume the run
import { Clock, Hook, RefundInput, Step, StepContext, withRetry } from './agent.js';

interface NaiveRun { id: string; status: string; input: RefundInput; cursor: number; outputs: Record<string, unknown> }

const roundTrip = () => Promise.resolve(); // stands in for a database call

export class NaiveEngine {
  private store = new Map<string, NaiveRun>();
  private waiting = new Map<string, (approved: boolean) => Promise<void>>();

  constructor(private steps: Step[], private clock: Clock, private hook: Hook = () => {}) {}

  status(id: string) { return this.store.get(id)?.status; }

  start(id: string, input: RefundInput) { return this.save({ id, status: 'queued', input, cursor: 0, outputs: {} }); }

  async work(id: string, resuming = false) {
    const run = await this.load(id);
    if (run.status !== 'queued' && !resuming) return;
    run.status = 'running';
    await this.save(run);
    while (run.cursor < this.steps.length) {
      const step = this.steps[run.cursor];
      const res = await step.run(this.context(run, step.id));
      run.outputs[step.id] = res.output;
      run.cursor++;
      await this.save(run);
      await this.hook('after_commit', step.id, 'naive');
      if (res.approvalRequired) {
        run.status = 'awaiting_approval';
        await this.save(run);
        this.waiting.set(id, (approved) => (approved ? this.work(id, true) : this.save({ ...run, status: 'rejected' })));
        return;
      }
    }
    run.status = 'succeeded';
    await this.save(run);
  }

  async decide(id: string, decision: 'approved' | 'rejected') {
    const resume = this.waiting.get(id);
    if (!resume) return; // nobody is waiting, for example after a restart: the decision is dropped
    await resume(decision === 'approved');
    this.waiting.delete(id);
  }

  /** Simulated process restart: in-memory waits are gone, runs left 'running' are queued again. */
  restart() {
    this.waiting.clear();
    for (const run of this.store.values()) if (run.status === 'running') run.status = 'queued';
  }

  private async load(id: string) { await roundTrip(); return structuredClone(this.store.get(id)!); }
  private async save(run: NaiveRun) { await roundTrip(); this.store.set(run.id, structuredClone(run)); }

  private context(run: NaiveRun, stepId: string): StepContext {
    return {
      input: run.input, outputs: run.outputs as Record<string, any>,
      read: (_tool, call) => withRetry(call, this.clock, () => {}),
      effect: async (_tool, call) => {
        await this.hook('before_effect', stepId, 'naive');
        const result = await withRetry(() => call(), this.clock, () => {});
        await this.hook('after_effect', stepId, 'naive');
        return result;
      },
    };
  }
}
