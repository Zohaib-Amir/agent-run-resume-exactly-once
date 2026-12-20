// The sample refund agent and the step contract both engines run it through.
// No model is called: the "propose" step is a fixed rule standing in for a model decision,
// so every run is reproducible without API keys.

export const LIMIT_CENTS = 10_000; // refunds above €100 need a person to approve them

export interface Clock { now(): number; sleep(ms: number): Promise<void> }

export type HookPoint = 'before_effect' | 'after_effect' | 'after_commit';
/** Test seam: the chaos script and the tests use it to crash or stall a worker at a known point. */
export type Hook = (point: HookPoint, stepId: string, worker: string) => void | Promise<void>;

export interface RefundInput { orderId: string; customerId: string; reason: string }
export interface Order { id: string; totalCents: number }
export interface Refund { id: string; orderId: string; amountCents: number }
export interface Tools {
  getOrder(id: string): Promise<Order>;
  getCustomer(id: string): Promise<{ id: string; refundsLast90Days: number }>;
  refund(orderId: string, amountCents: number, idempotencyKey?: string): Promise<Refund>;
}

export interface StepContext {
  input: RefundInput;
  outputs: Record<string, any>;
  /** A call without side effects, retried on timeout. */
  read<T>(tool: string, call: () => Promise<T>): Promise<T>;
  /** A call with a side effect. The engine decides whether it passes an idempotency key. */
  effect<T>(tool: string, call: (idempotencyKey?: string) => Promise<T>): Promise<T>;
}
export interface StepResult { output: unknown; note: string; approvalRequired?: string }
export interface Step { id: string; run(ctx: StepContext): Promise<StepResult> }

export class TimeoutError extends Error {}
export class SimulatedCrash extends Error {}

export const eur = (cents: number) => '€' + (cents / 100).toLocaleString('en-US', { minimumFractionDigits: 2 });

export async function withRetry<T>(call: () => Promise<T>, clock: Clock,
  onRetry: (attempt: number, err: Error, waitMs: number) => unknown, attempts = 3): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await call();
    } catch (err) {
      if (!(err instanceof TimeoutError) || attempt >= attempts) throw err;
      const waitMs = 200 * 2 ** (attempt - 1);
      await onRetry(attempt, err, waitMs);
      await clock.sleep(waitMs);
    }
  }
}

export const refundAgent = (tools: Tools): Step[] => [
  { id: 'lookups', async run(ctx) {
    const [order, customer] = await Promise.all([
      ctx.read('orders.get', () => tools.getOrder(ctx.input.orderId)),
      ctx.read('customers.get', () => tools.getCustomer(ctx.input.customerId)),
    ]);
    return { output: { order, customer }, note: 'orders.get and customers.get ran in parallel' };
  } },
  { id: 'propose', async run(ctx) {
    const amountCents: number = ctx.outputs.lookups.order.totalCents;
    return { output: { amountCents }, note: `scripted proposal, no model call: refund ${eur(amountCents)}` };
  } },
  { id: 'policy', async run(ctx) {
    const { amountCents } = ctx.outputs.propose;
    if (amountCents <= LIMIT_CENTS) {
      return { output: { approval: 'not_needed' }, note: `${eur(amountCents)} is within the ${eur(LIMIT_CENTS)} limit` };
    }
    const reason = `${eur(amountCents)} is over the ${eur(LIMIT_CENTS)} limit, approval required`;
    return { output: { approval: 'required' }, note: reason, approvalRequired: reason };
  } },
  { id: 'refund', async run(ctx) {
    const { amountCents } = ctx.outputs.propose;
    const refund = await ctx.effect('payments.refund', (key) => tools.refund(ctx.input.orderId, amountCents, key));
    return { output: refund, note: `refund ${refund.id} for ${eur(refund.amountCents)}` };
  } },
];
