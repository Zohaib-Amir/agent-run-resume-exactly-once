// Simulated world shared by the tests, the chaos script and the trace: a virtual clock, a seeded
// RNG, in-memory stand-ins for the order, customer and payment services, fault injection, and an
// in-memory MongoDB. All data here is simulated.
import { Db, MongoClient } from 'mongodb';
import { MongoMemoryServer } from 'mongodb-memory-server';
import { Clock, Hook, HookPoint, Order, Refund, RefundInput, SimulatedCrash, TimeoutError, Tools } from './agent.js';

export const HOUR = 3_600_000;

export class SimClock implements Clock {
  private t = 0;
  now() { return this.t; }
  advance(ms: number) { this.t += ms; }
  async sleep(ms: number) { this.t += ms; }
}

/** mulberry32: small and seedable, enough for picking faults. */
export function rng(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export interface Faults {
  timeouts?: Record<string, number>; // tool -> number of calls that time out before one succeeds
  lostRefundResponse?: boolean;      // the refund is applied, then the response is lost
  crash?: { point: HookPoint | 'while_waiting'; step: string };
}

export class SimWorld implements Tools {
  clock = new SimClock();
  refunds: (Refund & { approvedBefore: boolean })[] = []; // the simulated payment ledger
  refundCalls = 0;
  approvalsDelivered = 0; // set by whoever delivers approvals, read when a refund is applied
  crashed = false;
  honoursIdempotencyKeys = true; // set to false to see what the engine cannot fix on its own
  private byKey = new Map<string, Refund>();

  constructor(public order: Order, public faults: Faults = {}) {}

  private maybeTimeout(tool: string) {
    const left = this.faults.timeouts?.[tool] ?? 0;
    if (left === 0) return;
    this.faults.timeouts![tool] = left - 1;
    throw new TimeoutError(`${tool} timed out (simulated)`);
  }

  async getOrder(id: string) { this.maybeTimeout('orders.get'); return { ...this.order, id }; }
  async getCustomer(id: string) { this.maybeTimeout('customers.get'); return { id, refundsLast90Days: 0 }; }

  /** Same idempotency key, same refund: the contract payment APIs with idempotency keys document. */
  async refund(orderId: string, amountCents: number, idempotencyKey?: string): Promise<Refund> {
    this.refundCalls++;
    const key = this.honoursIdempotencyKeys ? idempotencyKey : undefined;
    const seen = key && this.byKey.get(key);
    if (seen) return seen;
    const refund = { id: `sim_re_${this.refunds.length + 1}`, orderId, amountCents };
    this.refunds.push({ ...refund, approvedBefore: this.approvalsDelivered > 0 });
    if (key) this.byKey.set(key, refund);
    if (this.faults.lostRefundResponse) {
      this.faults.lostRefundResponse = false;
      throw new TimeoutError('payments.refund response lost after the refund was applied (simulated)');
    }
    return refund;
  }

  /** Crashes the worker once, at the planned point. */
  hook: Hook = (point, stepId) => {
    const c = this.faults.crash;
    if (this.crashed || c?.point !== point || c.step !== stepId) return;
    this.crashed = true;
    throw new SimulatedCrash(`worker crashed at ${point} of ${stepId} (simulated)`);
  };
}

export const sampleInput = (orderId: string): RefundInput =>
  ({ orderId, customerId: 'SIM-CUSTOMER-7', reason: 'parcel never arrived (simulated)' });

/** Named sample runs for `npm run trace`. */
export const SAMPLES: Record<string, { order: Order; faults: Faults }> = {
  'sample-1240': { order: { id: 'SIM-ORDER-1240', totalCents: 124_000 }, faults: { timeouts: { 'customers.get': 1 } } },
  'sample-45': { order: { id: 'SIM-ORDER-45', totalCents: 4_500 }, faults: {} },
};

export async function withMemoryMongo<T>(fn: (db: Db) => Promise<T>): Promise<T> {
  const server = await MongoMemoryServer.create(); // the first run downloads a mongod binary
  const client = await MongoClient.connect(server.getUri());
  try { return await fn(client.db('demo')); } finally { await client.close(); await server.stop(); }
}
