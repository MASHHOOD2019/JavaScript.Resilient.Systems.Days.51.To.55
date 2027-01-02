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

## Day 55: Circuit Breaker with Bulkhead and Fallback (JavaScript)

[`day-55-circuit-breaker/`](day-55-circuit-breaker/) - A dependency-free circuit breaker in `breaker.mjs`: closed, open and half-open states, failure ratio and slow-call ratio over a rolling count window, a bounded half-open probe limit, a bulkhead concurrency limit, value or function fallbacks, a frozen metrics snapshot, and an injectable clock so every transition is testable without timers.

Research basis: Microsoft's Azure guidance describes the circuit breaker as preventing continuous requests to a malfunctioning or unavailable dependency, which protects the dependency from overload and lets the caller degrade gracefully instead of waiting on timeouts (https://learn.microsoft.com/en-us/azure/well-architected/performance-efficiency/design-patterns). Resilience4j documents the same three-state machine with a sliding window, opening when the failure rate or the slow-call rate reaches a configured threshold, only calculating rates after a minimum number of calls, rejecting calls while open, and permitting a configurable number of probe calls in half-open state to decide whether to close or re-open (https://resilience4j.readme.io/v1.0.0/docs/circuitbreaker). This implementation follows that model directly, including the minimum-calls guard and separate slow-call tracking.

Design: Outcomes land in a rolling window capped at `windowSize`, and the breaker opens only once `minimumCalls` outcomes exist and either the failure ratio or the slow ratio reaches its threshold, so a single early failure cannot trip it and old failures age out as successes arrive. While open, calls fail fast with `CircuitOpenError` and never invoke the downstream function; after `openDurationMs` the next call moves the breaker to half-open, where at most `halfOpenProbes` probes run, a failing probe re-opens and restarts the cooldown, and enough successful probes close the breaker with a cleared window. A bulkhead caps concurrent in-flight calls with `BulkheadRejectedError`, fallbacks can be a fixed value, a function of the error, or a per-call override, and `metrics()` returns a frozen snapshot of totals, rejections, window ratios and state. All time reads go through the injectable `now` clock, which the tests drive manually.

Tests: 16/16 passing with `node --test`, covering pass-through, the minimum-calls guard, tripping exactly at the failure ratio, fail-fast while open, window rollover, slow-call tripping, cooldown and probe recovery, probe failure re-opening, the half-open probe limit, bulkhead rejection, both fallback forms, the frozen metrics snapshot, configuration validation, and reset.

```bash
node --test day-55-circuit-breaker/breaker.test.mjs
```

![Day 55 actual test output](docs/screenshots/day-55-output.svg)

## Contributors

- **Mashhood Ali** ([@MASHHOOD2019](https://github.com/MASHHOOD2019)) - author and maintainer.

## License

MIT. See [LICENSE](LICENSE).
