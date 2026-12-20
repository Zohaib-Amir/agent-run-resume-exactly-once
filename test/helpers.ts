import { afterAll, beforeAll } from 'vitest';
import { Db, MongoClient } from 'mongodb';
import { MongoMemoryServer } from 'mongodb-memory-server';
import { Hook, Order, refundAgent } from '../src/agent.js';
import { Decision, RunDoc, RunEngine, setup } from '../src/engine.js';
import { NaiveEngine } from '../src/naive.js';
import { Faults, SimWorld, sampleInput } from '../src/sim.js';

export const ORDER_1240: Order = { id: 'SIM-ORDER-1240', totalCents: 124_000 };
export const ORDER_45: Order = { id: 'SIM-ORDER-45', totalCents: 4_500 };
export const LEASE_MS = 30_000;

/** One in-memory MongoDB per test file; every call returns a fresh database. */
export function useMongo() {
  let server: MongoMemoryServer;
  let client: MongoClient;
  let n = 0;
  beforeAll(async () => {
    server = await MongoMemoryServer.create(); // the first run downloads a mongod binary
    client = await MongoClient.connect(server.getUri());
  }, 300_000);
  afterAll(async () => {
    await client?.close();
    await server?.stop();
  });
  return async () => {
    const db = client.db(`test-${++n}`);
    await setup(db);
    return db;
  };
}

/** One simulated run on the hardened engine, with helpers to make workers and deliver decisions. */
export function hardenedRun(db: Db, order: Order, faults: Faults = {}) {
  const world = new SimWorld(order, faults);
  const runId = `run-${order.id}`;
  const worker = (name: string, hook: Hook = world.hook) =>
    new RunEngine(db, refundAgent(world), name, world.clock, hook, LEASE_MS);
  const load = async () => (await db.collection<RunDoc>('runs').findOne({ _id: runId }))!;
  return {
    world, runId, worker, load,
    start: () => worker('api').start(runId, sampleInput(order.id)),
    decide: async (decision: Decision = 'approved') => {
      const { approval } = await load();
      world.approvalsDelivered++;
      return worker('api').decide(runId, approval!.id, decision, 'sim-approver');
    },
  };
}

export function naiveRun(order: Order, faults: Faults = {}) {
  const world = new SimWorld(order, faults);
  const engine = new NaiveEngine(refundAgent(world), world.clock, world.hook);
  const runId = `run-${order.id}`;
  return { world, engine, runId, start: () => engine.start(runId, sampleInput(order.id)) };
}
