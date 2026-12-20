import { describe, expect, it } from 'vitest';
import { MongoServerError } from 'mongodb';
import { Hook, SimulatedCrash } from '../src/agent.js';
import { EffectDoc } from '../src/engine.js';
import { Faults, HOUR } from '../src/sim.js';
import { LEASE_MS, ORDER_1240, ORDER_45, hardenedRun, naiveRun, useMongo } from './helpers.js';

const freshDb = useMongo();
const CRASH_AFTER_REFUND: Faults = { crash: { point: 'after_effect', step: 'refund' } };

describe('approval pause', () => {
  it('refunds under the limit without asking for approval', async () => {
    const r = hardenedRun(await freshDb(), ORDER_45);
    await r.start();
    expect(await r.worker('w1').work(r.runId)).toBe('done');
    expect(await r.load()).toMatchObject({ status: 'succeeded', approval: null });
    expect(r.world.refunds).toHaveLength(1);
  });

  it('stops a €1,240 refund in awaiting_approval and keeps its state for any worker', async () => {
    const r = hardenedRun(await freshDb(), ORDER_1240);
    await r.start();
    expect(await r.worker('w1').work(r.runId)).toBe('paused');
    r.world.clock.advance(2 * HOUR);
    expect(await r.worker('w2').work(r.runId)).toBe('idle'); // nothing runs until someone decides
    expect(await r.load()).toMatchObject({
      status: 'awaiting_approval', lease: null, cursor: 3, outputs: { propose: { amountCents: 124_000 } },
    });
    expect(r.world.refunds).toHaveLength(0);
  });

  it('resumes once and refunds once when the approval is delivered twice', async () => {
    const r = hardenedRun(await freshDb(), ORDER_1240);
    await r.start();
    await r.worker('w1').work(r.runId);
    r.world.clock.advance(2 * HOUR);
    const accepted = await Promise.all([r.decide(), r.decide()]);
    expect(accepted.filter(Boolean)).toHaveLength(1);
    const outcomes = await Promise.all([r.worker('w2').work(r.runId), r.worker('w3').work(r.runId)]);
    expect(outcomes.sort()).toEqual(['done', 'idle']);
    expect(r.world.refunds).toHaveLength(1);
    const approvals = (await r.load()).history.filter((h) => h.type === 'approval').map((h) => h.detail);
    expect(approvals.sort()).toEqual(['approved by sim-approver', 'duplicate delivery ignored: approved by sim-approver']);
  });

  it('does not refund when the approval is rejected', async () => {
    const r = hardenedRun(await freshDb(), ORDER_1240);
    await r.start();
    await r.worker('w1').work(r.runId);
    expect(await r.decide('rejected')).toBe(true);
    expect(await r.worker('w2').work(r.runId)).toBe('idle');
    expect((await r.load()).status).toBe('rejected');
    expect(r.world.refunds).toHaveLength(0);
  });
});

describe('crash after a side effect', () => {
  it('crash after the refund call, before the step commit: hardened refunds once, naive twice', async () => {
    const h = hardenedRun(await freshDb(), ORDER_45, structuredClone(CRASH_AFTER_REFUND));
    await h.start();
    await expect(h.worker('w1').work(h.runId)).rejects.toThrow(SimulatedCrash);
    expect(await h.worker('w2').work(h.runId)).toBe('idle'); // w1's lease has not expired yet
    h.world.clock.advance(LEASE_MS + 1);
    expect(await h.worker('w2').work(h.runId)).toBe('done');
    expect(h.world.refundCalls).toBe(2); // the repeat call is answered from the idempotency key
    expect(h.world.refunds).toHaveLength(1);

    const n = naiveRun(ORDER_45, structuredClone(CRASH_AFTER_REFUND));
    await n.start();
    await expect(n.engine.work(n.runId)).rejects.toThrow(SimulatedCrash);
    n.engine.restart();
    await n.engine.work(n.runId);
    expect(n.engine.status(n.runId)).toBe('succeeded');
    expect(n.world.refunds).toHaveLength(2);
  });

  it('a refund whose response is lost is retried with the same key: hardened 1 refund, naive 2', async () => {
    const h = hardenedRun(await freshDb(), ORDER_45, { lostRefundResponse: true });
    await h.start();
    expect(await h.worker('w1').work(h.runId)).toBe('done');
    expect(h.world.refunds).toHaveLength(1);

    const n = naiveRun(ORDER_45, { lostRefundResponse: true });
    await n.start();
    await n.engine.work(n.runId);
    expect(n.world.refunds).toHaveLength(2);
  });

  it('documents the limit: if the payment API ignores idempotency keys, the same crash refunds twice', async () => {
    const h = hardenedRun(await freshDb(), ORDER_45, structuredClone(CRASH_AFTER_REFUND));
    h.world.honoursIdempotencyKeys = false;
    await h.start();
    await expect(h.worker('w1').work(h.runId)).rejects.toThrow(SimulatedCrash);
    h.world.clock.advance(LEASE_MS + 1);
    await h.worker('w2').work(h.runId);
    expect(h.world.refunds).toHaveLength(2);
    const notes = (await h.load()).history.map((e) => e.detail ?? '');
    expect(notes.some((d) => d.includes('without a recorded result'))).toBe(true); // detected, not prevented
  });
});

describe('two workers, one run', () => {
  it('two workers claiming the same run at once: one wins and the refund API is called once', async () => {
    const db = await freshDb();
    const r = hardenedRun(db, ORDER_45);
    await r.start();
    const outcomes = await Promise.all([r.worker('w1').work(r.runId), r.worker('w2').work(r.runId)]);
    expect(outcomes.sort()).toEqual(['done', 'idle']);
    expect(r.world.refundCalls).toBe(1);
    expect(await db.collection('effects').countDocuments({ runId: r.runId })).toBe(1);
  });

  it('a worker that stalls past its lease is fenced off and the refund still happens once', async () => {
    const db = await freshDb();
    const r = hardenedRun(db, ORDER_45);
    let stalled!: () => void;
    let release!: () => void;
    const reached = new Promise<void>((res) => (stalled = res));
    const gate = new Promise<void>((res) => (release = res));
    const stall: Hook = async (point) => {
      if (point === 'before_effect') { stalled(); await gate; } // e.g. a long GC pause
    };
    await r.start();
    const slow = r.worker('worker-a', stall).work(r.runId);
    await reached;
    r.world.clock.advance(LEASE_MS + 1);
    expect(await r.worker('worker-b').work(r.runId)).toBe('done');
    release();
    expect(await slow).toBe('lease_lost');
    expect(r.world.refunds).toHaveLength(1);
    expect(await db.collection('effects').countDocuments({ runId: r.runId })).toBe(1);
    expect((await r.load()).history.some((h) => h.worker === 'worker-a' && h.type === 'lease_lost')).toBe(true);
  });

  it('the effects collection rejects a second record for the same run and step', async () => {
    const effects = (await freshDb()).collection<EffectDoc>('effects');
    const doc = { runId: 'r1', stepId: 'refund', key: 'r1:refund', state: 'started' as const, worker: 'w1' };
    await effects.insertOne({ ...doc });
    await expect(effects.insertOne({ ...doc, worker: 'w2' })).rejects.toSatisfy(
      (err) => err instanceof MongoServerError && err.code === 11000);
  });
});

describe('history and restarts', () => {
  it('records the parallel lookups, the retried timeout and the policy decision', async () => {
    const r = hardenedRun(await freshDb(), ORDER_1240, { timeouts: { 'customers.get': 1 } });
    await r.start();
    await r.worker('w1').work(r.runId);
    const lines = (await r.load()).history.map((h) => `${h.type} ${h.step ?? ''}: ${h.detail ?? ''}`);
    expect(lines).toEqual(expect.arrayContaining([
      'retry lookups: customers.get timed out (simulated); retry 1 in 200ms',
      'call lookups: orders.get ok',
      'call lookups: customers.get ok',
      'step lookups: orders.get and customers.get ran in parallel',
      'step policy: €1,240.00 is over the €100.00 limit, approval required',
      'paused policy: status awaiting_approval, lease released',
    ]));
  });

  it('restart during the approval wait: hardened resumes after approval, naive drops it and stays stuck', async () => {
    const h = hardenedRun(await freshDb(), ORDER_1240);
    await h.start();
    await h.worker('w1').work(h.runId);
    h.world.clock.advance(2 * HOUR); // a restart here loses nothing: no run state is in memory
    await h.decide();
    expect(await h.worker('w2').work(h.runId)).toBe('done');
    expect(h.world.refunds).toHaveLength(1);

    const n = naiveRun(ORDER_1240);
    await n.start();
    await n.engine.work(n.runId);
    n.engine.restart();
    await n.engine.decide(n.runId, 'approved');
    await n.engine.work(n.runId);
    expect(n.engine.status(n.runId)).toBe('awaiting_approval');
    expect(n.world.refunds).toHaveLength(0);
  });

  it('crash between the policy step and the pause: naive refunds over the limit unapproved, hardened stays paused', async () => {
    const crash: Faults = { crash: { point: 'after_commit', step: 'policy' } };
    const h = hardenedRun(await freshDb(), ORDER_1240, structuredClone(crash));
    await h.start();
    await expect(h.worker('w1').work(h.runId)).rejects.toThrow(SimulatedCrash);
    h.world.clock.advance(LEASE_MS + 1);
    expect(await h.worker('w2').work(h.runId)).toBe('idle');
    expect((await h.load()).status).toBe('awaiting_approval');
    expect(h.world.refunds).toHaveLength(0);

    const n = naiveRun(ORDER_1240, structuredClone(crash));
    await n.start();
    await expect(n.engine.work(n.runId)).rejects.toThrow(SimulatedCrash);
    n.engine.restart();
    await n.engine.work(n.runId);
    expect(n.world.refunds).toMatchObject([{ amountCents: 124_000, approvedBefore: false }]);
  });
});
