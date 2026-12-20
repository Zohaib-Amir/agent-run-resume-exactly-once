# agent-run-resume-exactly-once

A TypeScript run engine for tool-calling agents on MongoDB. Runs survive crashes, pause for approval without process state, and refund once. `src/naive.ts` is a deliberately naive in-memory engine running the same scripted agent, for comparison. All data is simulated; no model or API key is used.

## Run it

Needs Node 22.12+. MongoDB runs in memory via mongodb-memory-server (the first run downloads mongod).

```
npm ci && npm test
npm run chaos -- --seed 7 --runs 500
npm run trace -- sample-1240
```

`npm test` runs 15 tests, including a crash after the refund call (hardened: 1 refund, naive: 2), two workers racing, and a duplicate approval.

`npm run chaos` gives both engines the same seeded crashes, timeouts, lost responses and duplicate deliveries:

```
                                         naive  hardened
duplicate refunds                          163         0
stuck runs                                  21         0
over-limit refunds without approval          9         0
injected crashes that fired                189       189
```

`npm run trace` runs a simulated €1,240 refund (limit €100) and prints its stored history: parallel lookups, a retried timeout, the policy decision, the pause, approval two simulated hours later, an ignored duplicate, one refund.

## How it works

In `src/engine.ts`, `claim` takes a lease with one `findOneAndUpdate`; `commit` writes a step only if lease and version still match. Policy result and pause are one write. Each side effect gets a row in `effects` (unique on runId+stepId) and an idempotency key.

## Limits and next steps

- Exactly-once needs the downstream API to honour the idempotency key; a test shows two refunds when it does not.
- No lease heartbeat, dead-letter state or re-claim cap for crashed runs. Simulated (not enforced) tool timeouts get up to 3 attempts.
- Chaos numbers count injected failure paths, not production rates. Next: a payment sandbox and real run logs.
