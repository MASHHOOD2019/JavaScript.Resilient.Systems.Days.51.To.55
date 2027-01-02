import { test } from "node:test";
import assert from "node:assert/strict";
import { CircuitBreaker, CircuitOpenError, BulkheadRejectedError } from "./breaker.mjs";

function fakeClock(start = 0) {
  let t = start;
  return { now: () => t, advance: (ms) => { t += ms; } };
}
const ok = (v = "ok") => async () => v;
const fail = () => async () => { throw new Error("downstream down"); };

async function trip(breaker, times = 4) {
  for (let i = 0; i < times; i++) await assert.rejects(breaker.execute(fail()));
}

test("closed breaker passes calls through and returns values", async () => {
  const b = new CircuitBreaker();
  assert.equal(await b.execute(ok(42)), 42);
  assert.equal(b.state, "closed");
});

test("failures below minimumCalls do not trip the breaker", async () => {
  const b = new CircuitBreaker({ minimumCalls: 5, windowSize: 10 });
  await trip(b, 4);
  assert.equal(b.state, "closed");
});

test("failure ratio at threshold over the window opens the breaker", async () => {
  const b = new CircuitBreaker({ minimumCalls: 4, windowSize: 10, failureRatio: 0.5 });
  await b.execute(ok()); await b.execute(ok());
  await assert.rejects(b.execute(fail()));
  assert.equal(b.state, "closed"); // 1/3 failures, below ratio
  await assert.rejects(b.execute(fail()));
  assert.equal(b.state, "open"); // 2/4 = 0.5 reaches threshold
});

test("open breaker fails fast without invoking the function", async () => {
  const clock = fakeClock();
  const b = new CircuitBreaker({ minimumCalls: 2, windowSize: 4, now: clock.now });
  await trip(b, 2);
  let called = false;
  await assert.rejects(
    b.execute(async () => { called = true; }),
    (e) => e instanceof CircuitOpenError && e.code === "CIRCUIT_OPEN");
  assert.equal(called, false);
  assert.equal(b.metrics().rejectedOpen, 1);
});

test("rolling window forgets old failures as successes arrive", async () => {
  const b = new CircuitBreaker({ minimumCalls: 4, windowSize: 4, failureRatio: 0.75 });
  await assert.rejects(b.execute(fail()));
  await assert.rejects(b.execute(fail()));
  await b.execute(ok()); await b.execute(ok());
  assert.equal(b.state, "closed");
  assert.equal(b.metrics().windowFailureRatio, 0.5);
  await b.execute(ok()); await b.execute(ok());
  assert.equal(b.metrics().windowFailureRatio, 0);
});

test("slow calls trip the breaker via slow ratio", async () => {
  const clock = fakeClock();
  const b = new CircuitBreaker({
    minimumCalls: 2, windowSize: 4, slowCallMs: 100, slowRatio: 0.5, now: clock.now,
  });
  await b.execute(async () => { clock.advance(150); return "slow"; });
  assert.equal(b.state, "closed");
  await b.execute(async () => { clock.advance(150); return "slow"; });
  assert.equal(b.state, "open");
  assert.equal(b.metrics().slowCalls, 2);
});

test("fast successes do not count as slow", async () => {
  const clock = fakeClock();
  const b = new CircuitBreaker({ slowCallMs: 100, now: clock.now });
  await b.execute(async () => { clock.advance(50); });
  assert.equal(b.metrics().slowCalls, 0);
  assert.equal(b.state, "closed");
});

test("after cooldown, successful probes close the breaker", async () => {
  const clock = fakeClock();
  const b = new CircuitBreaker({
    minimumCalls: 2, windowSize: 4, openDurationMs: 1000, halfOpenProbes: 2, now: clock.now,
  });
  await trip(b, 2);
  clock.advance(999);
  assert.equal(b.state, "open");
  clock.advance(1);
  assert.equal(b.state, "half-open");
  assert.equal(await b.execute(ok("probe1")), "probe1");
  assert.equal(b.state, "half-open");
  assert.equal(await b.execute(ok("probe2")), "probe2");
  assert.equal(b.state, "closed");
  assert.equal(b.metrics().windowCalls, 0);
});

test("a failing probe re-opens and restarts the cooldown", async () => {
  const clock = fakeClock();
  const b = new CircuitBreaker({
    minimumCalls: 2, windowSize: 4, openDurationMs: 1000, halfOpenProbes: 2, now: clock.now,
  });
  await trip(b, 2);
  clock.advance(1000);
  await assert.rejects(b.execute(fail()));
  assert.equal(b.state, "open");
  clock.advance(999);
  assert.equal(b.state, "open");
  clock.advance(1);
  assert.equal(b.state, "half-open");
});

test("half-open probe limit rejects extra concurrent probes", async () => {
  const clock = fakeClock();
  const b = new CircuitBreaker({
    minimumCalls: 2, windowSize: 4, openDurationMs: 10, halfOpenProbes: 1, now: clock.now,
  });
  await trip(b, 2);
  clock.advance(10);
  let release;
  const probe = b.execute(() => new Promise((res) => { release = res; }));
  await assert.rejects(b.execute(ok()), CircuitOpenError);
  assert.equal(b.metrics().rejectedHalfOpen, 1);
  release("recovered");
  assert.equal(await probe, "recovered");
  assert.equal(b.state, "closed");
});

test("bulkhead rejects calls beyond the concurrency limit", async () => {
  const b = new CircuitBreaker({ maxConcurrent: 2 });
  const releases = [];
  const pending = [1, 2].map(() =>
    b.execute(() => new Promise((res) => releases.push(res))));
  await assert.rejects(
    b.execute(ok()),
    (e) => e instanceof BulkheadRejectedError && e.code === "BULKHEAD_REJECTED");
  assert.equal(b.metrics().rejectedBulkhead, 1);
  releases.forEach((r) => r("done"));
  assert.deepEqual(await Promise.all(pending), ["done", "done"]);
  assert.equal(b.metrics().inFlight, 0);
});

test("fallback value is returned on failure and while open", async () => {
  const b = new CircuitBreaker({
    minimumCalls: 2, windowSize: 4, fallback: "cached",
  });
  assert.equal(await b.execute(fail()), "cached");
  assert.equal(await b.execute(fail()), "cached");
  assert.equal(b.state, "open");
  assert.equal(await b.execute(ok("live")), "cached");
  assert.equal(b.metrics().fallbackUsed, 3);
});

test("fallback function receives the error; per-call override wins", async () => {
  const b = new CircuitBreaker({ fallback: (e) => `fb:${e.message}` });
  assert.equal(await b.execute(fail()), "fb:downstream down");
  assert.equal(await b.execute(fail(), "override"), "override");
});

test("metrics snapshot reports totals and is frozen", async () => {
  const b = new CircuitBreaker({ minimumCalls: 10, windowSize: 10 });
  await b.execute(ok());
  await assert.rejects(b.execute(fail()));
  const m = b.metrics();
  assert.equal(m.calls, 2);
  assert.equal(m.successes, 1);
  assert.equal(m.failures, 1);
  assert.equal(m.windowFailureRatio, 0.5);
  assert.equal(Object.isFrozen(m), true);
});

test("invalid configuration is rejected", () => {
  assert.throws(() => new CircuitBreaker({ failureRatio: 0 }), RangeError);
  assert.throws(() => new CircuitBreaker({ failureRatio: 1.5 }), RangeError);
  assert.throws(() => new CircuitBreaker({ windowSize: 0 }), RangeError);
  assert.throws(() => new CircuitBreaker({ minimumCalls: 11, windowSize: 10 }), RangeError);
  assert.throws(() => new CircuitBreaker({ maxConcurrent: 0 }), RangeError);
  assert.throws(() => new CircuitBreaker({ now: 5 }), TypeError);
});

test("reset closes the breaker and clears metrics", async () => {
  const b = new CircuitBreaker({ minimumCalls: 2, windowSize: 4 });
  await trip(b, 2);
  assert.equal(b.state, "open");
  b.reset();
  assert.equal(b.state, "closed");
  assert.equal(b.metrics().calls, 0);
  assert.equal(await b.execute(ok("back")), "back");
});
