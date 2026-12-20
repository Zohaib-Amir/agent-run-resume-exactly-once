import { describe, expect, it } from 'vitest';
import { report, runChaos } from '../src/chaos.js';
import { formatTrace, runSample } from '../src/trace.js';
import { useMongo } from './helpers.js';

const freshDb = useMongo();

describe('chaos script', () => {
  it('gives the same numbers for the same seed, and the hardened engine has none of the three failures', async () => {
    const first = await runChaos(await freshDb(), 7, 60);
    const second = await runChaos(await freshDb(), 7, 60);
    expect(report(second)).toEqual(report(first));
    expect(first.hardened).toMatchObject({ duplicateRefunds: 0, stuckRuns: 0, overLimitUnapproved: 0 });
    expect(first.naive.duplicateRefunds).toBeGreaterThan(0);
  }, 60_000);
});

describe('trace', () => {
  it('shows the retried timeout, the policy decision, the pause, the approval 2h later and one refund', async () => {
    const { run, world } = await runSample(await freshDb(), 'sample-1240');
    const text = formatTrace(run, world).join('\n');
    expect(text).toMatch(/retry lookups\s+customers\.get timed out/);
    expect(text).toMatch(/step policy\s+€1,240\.00 is over the €100\.00 limit/);
    expect(text).toMatch(/paused policy\s+status awaiting_approval/);
    expect(text).toMatch(/\+2h 0\.2s\s+api\s+approval\s+approved by sim-approver/);
    expect(text).toMatch(/duplicate delivery ignored/);
    expect(run.status).toBe('succeeded');
    expect(world.refunds).toHaveLength(1);
  });
});
