// Seeded crash injection. The same simulated scenarios run through the naive and the hardened
// engine. Outcomes are judged from outside the engines: from the simulated payment ledger and
// the final run status.
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { Db } from 'mongodb';
import { LIMIT_CENTS, SimulatedCrash, eur, refundAgent } from './agent.js';
import { RunDoc, RunEngine, setup } from './engine.js';
import { NaiveEngine } from './naive.js';
import { Faults, HOUR, SimWorld, rng, sampleInput, withMemoryMongo } from './sim.js';

export interface Scenario { id: string; totalCents: number; faults: Faults; duplicateApproval: boolean; racingWorker: boolean }

const CRASHES: Faults['crash'][] = [
  { point: 'after_commit', step: 'lookups' }, { point: 'after_commit', step: 'policy' },
  { point: 'before_effect', step: 'refund' }, { point: 'after_effect', step: 'refund' },
  { point: 'while_waiting', step: 'policy' },
];

export function scenarios(seed: number, count: number): Scenario[] {
  const r = rng(seed);
  const pick = <T>(xs: T[]) => xs[Math.floor(r() * xs.length)];
  return Array.from({ length: count }, (_, i) => ({
    id: `chaos-${seed}-${i}`,
    totalCents: r() < 0.5 ? 500 + Math.floor(r() * 9_500) : 10_001 + Math.floor(r() * 240_000),
    faults: {
      timeouts: r() < 0.2 ? { [pick(['orders.get', 'customers.get'])]: 1 } : {},
      lostRefundResponse: r() < 0.1,
      crash: r() < 0.4 ? pick(CRASHES) : undefined,
    },
    duplicateApproval: r() < 0.3,
    racingWorker: r() < 0.15,
  }));
}

/** What the driver needs from either engine. */
type Driven = Record<'start' | 'work' | 'approve', () => Promise<unknown>> &
  { restart(): void; status(): Promise<string | undefined> };

const LEASE_MS = 30_000;
const survive = (p: Promise<unknown>) => p.catch((err) => { if (!(err instanceof SimulatedCrash)) throw err; });

/** Drives one run to the end: dead workers are replaced, approvals arrive 2 simulated hours later. */
async function drive(e: Driven, sc: Scenario, world: SimWorld) {
  await e.start();
  await Promise.all([survive(e.work()), sc.racingWorker && survive(e.work())]);
  for (let round = 0; round < 5; round++) {
    const status = await e.status();
    if (status === 'succeeded' || status === 'rejected') return;
    if (status === 'awaiting_approval') {
      if (sc.faults.crash?.point === 'while_waiting' && !world.crashed) {
        world.crashed = true;
        e.restart(); // the process restarts during the wait
      }
      world.clock.advance(2 * HOUR);
      world.approvalsDelivered++;
      await Promise.all([survive(e.approve()), sc.duplicateApproval && survive(e.approve())]);
    } else {
      e.restart(); // the last worker died mid-run
    }
    await survive(e.work());
  }
}

function naive(sc: Scenario, world: SimWorld): Driven {
  const engine = new NaiveEngine(refundAgent(world), world.clock, world.hook);
  return {
    start: () => engine.start(sc.id, sampleInput(world.order.id)),
    work: () => engine.work(sc.id),
    approve: () => engine.decide(sc.id, 'approved'),
    restart: () => engine.restart(),
    status: async () => engine.status(sc.id),
  };
}

function hardened(sc: Scenario, world: SimWorld, db: Db): Driven {
  let n = 0;
  const engine = (worker = `worker-${++n}`) => new RunEngine(db, refundAgent(world), worker, world.clock, world.hook, LEASE_MS);
  const load = () => db.collection<RunDoc>('runs').findOne({ _id: sc.id });
  return {
    start: () => engine('api').start(sc.id, sampleInput(world.order.id)),
    work: () => engine().work(sc.id), // every attempt is a fresh worker
    approve: async () => engine('api').decide(sc.id, (await load())!.approval!.id, 'approved', 'sim-approver'),
    restart: () => world.clock.advance(LEASE_MS + 1), // the dead worker's lease runs out
    status: async () => (await load())?.status,
  };
}

export interface Tally { duplicateRefunds: number; stuckRuns: number; overLimitUnapproved: number; crashes: number }

export async function runChaos(db: Db, seed: number, count: number) {
  await setup(db);
  const empty = (): Tally => ({ duplicateRefunds: 0, stuckRuns: 0, overLimitUnapproved: 0, crashes: 0 });
  const result = { seed, scenarios: scenarios(seed, count), naive: empty(), hardened: empty() };
  for (const sc of result.scenarios) {
    for (const kind of ['naive', 'hardened'] as const) {
      const world = new SimWorld({ id: `SIM-ORDER-${sc.id}`, totalCents: sc.totalCents }, structuredClone(sc.faults));
      const engine = kind === 'naive' ? naive(sc, world) : hardened(sc, world, db);
      await drive(engine, sc, world);
      const [t, status] = [result[kind], await engine.status()];
      t.duplicateRefunds += Math.max(0, world.refunds.length - 1);
      t.overLimitUnapproved += world.refunds.filter((r) => r.amountCents > LIMIT_CENTS && !r.approvedBefore).length;
      t.stuckRuns += status === 'succeeded' || status === 'rejected' ? 0 : 1;
      t.crashes += world.crashed ? 1 : 0;
    }
  }
  return result;
}

export function report({ seed, scenarios: s, naive, hardened }: Awaited<ReturnType<typeof runChaos>>): string[] {
  const count = (f: (x: Scenario) => unknown) => s.filter(f).length;
  const row = (label: string, k: keyof Tally) => label.padEnd(38) + String(naive[k]).padStart(8) + String(hardened[k]).padStart(10);
  return [
    `seed ${seed}, ${s.length} simulated refund runs, ${count((x) => x.totalCents > LIMIT_CENTS)} over the ${eur(LIMIT_CENTS)} approval limit`,
    `faults planned: ${count((x) => x.faults.crash)} worker crashes, ${count((x) => Object.keys(x.faults.timeouts!).length)} lookup timeouts, ` +
      `${count((x) => x.faults.lostRefundResponse)} lost refund responses, ${count((x) => x.duplicateApproval)} duplicate approvals, ` +
      `${count((x) => x.racingWorker)} racing workers`,
    '',
    ''.padEnd(38) + 'naive'.padStart(8) + 'hardened'.padStart(10),
    row('duplicate refunds', 'duplicateRefunds'),
    row('stuck runs', 'stuckRuns'),
    row('over-limit refunds without approval', 'overLimitUnapproved'),
    row('injected crashes that fired', 'crashes'),
  ];
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { values } = parseArgs({ options: { seed: { type: 'string', default: '7' }, runs: { type: 'string', default: '500' } } });
  const [seed, runs] = [Number(values.seed), Number(values.runs)];
  if (!Number.isInteger(seed) || !Number.isInteger(runs) || runs < 1) throw new Error('usage: npm run chaos -- --seed <int> --runs <int>');
  console.log(report(await withMemoryMongo((db) => runChaos(db, seed, runs))).join('\n'));
}
