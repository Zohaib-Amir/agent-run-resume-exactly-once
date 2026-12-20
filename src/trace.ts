// Runs one named, simulated sample through the hardened engine on an in-memory MongoDB, then
// prints the history stored on the run document.
import { pathToFileURL } from 'node:url';
import { Db } from 'mongodb';
import { eur, refundAgent } from './agent.js';
import { RunDoc, RunEngine, setup } from './engine.js';
import { HOUR, SAMPLES, SimWorld, sampleInput, withMemoryMongo } from './sim.js';

export async function runSample(db: Db, runId: string) {
  const sample = SAMPLES[runId];
  await setup(db);
  const world = new SimWorld(sample.order, structuredClone(sample.faults));
  const engine = (worker: string) => new RunEngine(db, refundAgent(world), worker, world.clock);
  const load = async () => (await db.collection<RunDoc>('runs').findOne({ _id: runId }))!;
  await engine('api').start(runId, sampleInput(sample.order.id));
  await engine('worker-a').work(runId);
  const paused = await load();
  if (paused.status === 'awaiting_approval') {
    world.clock.advance(2 * HOUR);
    world.approvalsDelivered++;
    // Delivered twice, as a retried webhook would be. Only the first delivery changes the run.
    await engine('api').decide(runId, paused.approval!.id, 'approved', 'sim-approver');
    await engine('api').decide(runId, paused.approval!.id, 'approved', 'sim-approver');
    await engine('worker-b').work(runId);
  }
  return { run: await load(), world };
}

const elapsed = (ms: number) => `+${ms >= HOUR ? `${Math.floor(ms / HOUR)}h ` : ''}${((ms % HOUR) / 1000).toFixed(1)}s`;

export function formatTrace(run: RunDoc, world: SimWorld): string[] {
  return [
    `run ${run._id}: simulated order ${world.order.id}, ${eur(world.order.totalCents)}`,
    '',
    // Parallel calls write history concurrently, so show it in clock order (the sort is stable).
    ...run.history.toSorted((a, b) => a.at - b.at).map((h) =>
      (elapsed(h.at).padEnd(10) + h.worker.padEnd(10) + `${h.type} ${h.step ?? ''}`.padEnd(18) + (h.detail ?? '')).trimEnd()),
    '',
    `status ${run.status}, version ${run.version}, refunds in the simulated payment ledger: ${world.refunds.length}`,
  ];
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  const runId = process.argv[2];
  if (!SAMPLES[runId]) {
    console.error(`usage: npm run trace -- <runId>\nsample runs: ${Object.keys(SAMPLES).join(', ')}`);
    process.exit(1);
  }
  const { run, world } = await withMemoryMongo((db) => runSample(db, runId));
  console.log(formatTrace(run, world).join('\n'));
}
