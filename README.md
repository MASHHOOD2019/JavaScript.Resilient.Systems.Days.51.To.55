# JavaScript Resilient Systems - Days 51 to 55

Resilient JavaScript for plant gateways, dashboards and client-facing industrial tools.

## Day 51: Offline-First Telemetry Outbox

[`day-51-telemetry-outbox/`](day-51-telemetry-outbox/) - a plant gateway
loses its uplink for an hour and a naive sender either drops telemetry or
floods the server on reconnect. The outbox pattern stores first, sends
second, and deletes only on acknowledgement.

Research basis: the transactional outbox pattern - store the message
first, relay it second, and treat delivery as at-least-once so the
receiver must deduplicate by idempotency key. Sources:
https://microservices.io/patterns/data/transactional-outbox.html
and https://encore.dev/articles/transactional-outbox-pattern

Design: idempotency-key deduplication retained after acknowledgement and
across snapshot restore, FIFO ordering per device so one poison message
blocks only its own device, full-jitter exponential backoff with injected
clock and RNG for deterministic tests, a dead-letter path after maximum
attempts that unblocks the device, and a hard capacity bound that rejects
the newest message explicitly instead of silently dropping unacknowledged
critical data. State serialises to a versioned JSON snapshot.

Tests: 9/9 node:test cases pass, including exact backoff values under a
fake clock and RNG.

```bash
cd day-51-telemetry-outbox
node --test
```

![Day 51 actual test output](docs/screenshots/day-51-output.svg)

## Day 53: Priority Task Pool (JavaScript)

[`day-53-priority-task-pool/`](day-53-priority-task-pool/) - a plant
dashboard polling fifty gateways with `Promise.all` opens fifty
requests at once, and a plain FIFO queue makes an alarm poll wait
behind routine trend polls. This pool bounds concurrency, runs urgent
work first, and still guarantees routine work is not starved forever.

Research basis: production async schedulers combine a concurrency cap
with per-attempt timeouts and cooperative cancellation through
AbortSignal, because a promise cannot be stopped from outside - the
work must receive the signal. Priority scheduling without aging
starves low-priority work under sustained load, so effective priority
must grow with waiting time. Sources:
https://frontendcasebook.com/guides/coding/concurrency-limit/ and
https://zudojs.oyinlola.site/learn/js-concurrency

Design: each dispatch picks the queued task with the highest effective
priority (base priority plus aging steps from an injectable clock, so
tests are deterministic), ties breaking FIFO. Per-task timeout and
external AbortSignal both abort the task's signal, reject it and free
the slot immediately; a task that ignores its signal is abandoned and
its late settlement ignored, never double-counted. Queued tasks
cancelled by a shared signal never start. Queue capacity is a hard
bound with explicit backpressure rejection, duplicate IDs are rejected
while queued or running, every task settles individually, and stats
plus an idle() drain promise make the pool observable.

Tests: 15/15 node:test cases pass, including cap tracking, aging
anti-starvation with an aging-disabled control, and timeout freeing a
slot from a hung task.

```bash
cd day-53-priority-task-pool
node --test pool.test.mjs
```

![Day 53 actual test output](docs/screenshots/day-53-output.svg)

## Contributors

- **Mashhood Ali** ([@MASHHOOD2019](https://github.com/MASHHOOD2019)) - author and maintainer.

## License

MIT. See [LICENSE](LICENSE).
