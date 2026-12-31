// Day 53 priority task pool tests. Run: node --test pool.test.mjs
// Deterministic by construction: manual deferreds gate every task, aging
// uses an injected fake clock, and the only real timers are the short
// timeouts under test themselves.

import assert from "node:assert/strict";
import { test } from "node:test";

import {
  PriorityTaskPool,
  QueueFullError,
  DuplicateTaskError,
  TaskTimeoutError,
  TaskCancelledError,
} from "./pool.mjs";

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

const tick = () => new Promise((resolve) => setImmediate(resolve));
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test("concurrency cap is never exceeded", async () => {
  const pool = new PriorityTaskPool({ concurrency: 3 });
  let active = 0;
  let maxActive = 0;
  const gates = Array.from({ length: 10 }, () => deferred());

  const submissions = gates.map((gate, i) =>
    pool.submit({
      id: `poll-${i}`,
      run: async () => {
        active += 1;
        maxActive = Math.max(maxActive, active);
        await gate.promise;
        active -= 1;
        return i;
      },
    }),
  );

  await tick();
  assert.equal(pool.stats().running, 3);
  assert.equal(pool.stats().queued, 7);

  // Release one at a time; each completion must admit exactly one more.
  for (const gate of gates) {
    gate.resolve();
    await tick();
    assert.ok(pool.stats().running <= 3, "cap exceeded while draining");
  }
  assert.deepEqual(await Promise.all(submissions), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  assert.equal(maxActive, 3);
  assert.deepEqual(pool.stats(), {
    queued: 0, running: 0, completed: 10, failed: 0, timedOut: 0, cancelled: 0,
  });
});

test("higher priority runs sooner once a slot frees", async () => {
  const pool = new PriorityTaskPool({ concurrency: 1, agingIntervalMs: Infinity });
  const order = [];
  const blocker = deferred();
  const record = (name) => () => {
    order.push(name);
    return name;
  };

  const first = pool.submit({ id: "blocker", priority: 0, run: () => blocker.promise });
  const low = pool.submit({ id: "telemetry", priority: 1, run: record("telemetry") });
  const alarm = pool.submit({ id: "alarm", priority: 10, run: record("alarm") });
  const mid = pool.submit({ id: "status", priority: 5, run: record("status") });

  blocker.resolve("done");
  assert.equal(await first, "done");
  await Promise.all([low, alarm, mid]);
  assert.deepEqual(order, ["alarm", "status", "telemetry"]);
});

test("equal priorities run FIFO by submission order", async () => {
  const pool = new PriorityTaskPool({ concurrency: 1, agingIntervalMs: Infinity });
  const order = [];
  const blocker = deferred();

  const first = pool.submit({ id: "blocker", run: () => blocker.promise });
  const rest = ["a", "b", "c", "d"].map((name) =>
    pool.submit({
      id: name,
      priority: 7,
      run: () => {
        order.push(name);
        return name;
      },
    }),
  );

  blocker.resolve();
  await first;
  await Promise.all(rest);
  assert.deepEqual(order, ["a", "b", "c", "d"]);
});

test("aging prevents starvation of a long-waiting low-priority task", async () => {
  let clockMs = 0;
  const pool = new PriorityTaskPool({
    concurrency: 1,
    agingIntervalMs: 100, // +1 effective priority per 100 ms waited
    agingStep: 1,
    now: () => clockMs,
  });
  const order = [];
  const blocker = deferred();

  const first = pool.submit({ id: "blocker", priority: 99, run: () => blocker.promise });
  const low = pool.submit({
    id: "routine-poll",
    priority: 0,
    run: () => order.push("routine-poll"),
  });

  clockMs = 1_000; // routine poll has waited 10 aging intervals: effective 10
  const fresh = pool.submit({
    id: "fresh-alarm",
    priority: 5, // higher base priority, but effective only 5
    run: () => order.push("fresh-alarm"),
  });

  blocker.resolve();
  await first;
  await Promise.all([low, fresh]);
  assert.deepEqual(order, ["routine-poll", "fresh-alarm"]);
});

test("with aging disabled the fresh high-priority task wins (control)", async () => {
  let clockMs = 0;
  const pool = new PriorityTaskPool({
    concurrency: 1,
    agingIntervalMs: Infinity,
    now: () => clockMs,
  });
  const order = [];
  const blocker = deferred();

  const first = pool.submit({ id: "blocker", run: () => blocker.promise });
  const low = pool.submit({ id: "low", priority: 0, run: () => order.push("low") });
  clockMs = 60_000;
  const high = pool.submit({ id: "high", priority: 5, run: () => order.push("high") });

  blocker.resolve();
  await first;
  await Promise.all([low, high]);
  assert.deepEqual(order, ["high", "low"]);
});

test("timeout aborts the task, rejects it and frees the slot", async () => {
  const pool = new PriorityTaskPool({ concurrency: 1 });
  const hung = deferred();
  let hungSignal = null;

  const timedOut = pool.submit({
    id: "hung-device",
    timeoutMs: 20,
    run: ({ signal }) => {
      hungSignal = signal;
      return hung.promise; // ignores its signal: must still free the slot
    },
  });
  const next = pool.submit({ id: "next-poll", run: () => "polled" });

  await assert.rejects(timedOut, (err) => {
    assert.ok(err instanceof TaskTimeoutError);
    assert.equal(err.taskId, "hung-device");
    assert.equal(err.timeoutMs, 20);
    return true;
  });
  assert.equal(hungSignal.aborted, true);
  assert.equal(await next, "polled"); // slot was freed despite the hung task
  assert.deepEqual(pool.stats(), {
    queued: 0, running: 0, completed: 1, failed: 0, timedOut: 1, cancelled: 0,
  });

  // Late settlement of the abandoned task changes nothing.
  hung.resolve("too late");
  await tick();
  assert.equal(pool.stats().completed, 1);
  assert.equal(pool.stats().timedOut, 1);
});

test("pool default timeout applies and a task can override it", async () => {
  const pool = new PriorityTaskPool({ concurrency: 2, timeoutMs: 15 });
  const slow = pool.submit({ id: "slow", run: () => delay(200) });
  const patient = pool.submit({
    id: "patient",
    timeoutMs: null, // opt out of the pool default
    run: async () => {
      await delay(40);
      return "finished";
    },
  });

  await assert.rejects(slow, TaskTimeoutError);
  assert.equal(await patient, "finished");
  assert.equal(pool.stats().timedOut, 1);
  assert.equal(pool.stats().completed, 1);
});

test("external abort cancels queued tasks (never started) and signals running ones", async () => {
  const pool = new PriorityTaskPool({ concurrency: 1 });
  const controller = new AbortController();
  let runningSignal = null;
  let queuedStarted = false;

  const running = pool.submit({
    id: "running",
    signal: controller.signal,
    run: ({ signal }) => {
      runningSignal = signal;
      return new Promise(() => {}); // only cancellation can end this
    },
  });
  const queued = pool.submit({
    id: "queued",
    signal: controller.signal,
    run: () => {
      queuedStarted = true;
    },
  });
  const survivor = pool.submit({ id: "survivor", run: () => "still polled" });

  controller.abort();
  await assert.rejects(running, TaskCancelledError);
  await assert.rejects(queued, (err) => err.name === "AbortError");
  assert.equal(runningSignal.aborted, true);
  assert.equal(queuedStarted, false);
  assert.equal(await survivor, "still polled");
  assert.deepEqual(pool.stats(), {
    queued: 0, running: 0, completed: 1, failed: 0, timedOut: 0, cancelled: 2,
  });
});

test("pool-wide signal cancels everything and rejects later submissions", async () => {
  const controller = new AbortController();
  const pool = new PriorityTaskPool({ concurrency: 1, signal: controller.signal });
  let queuedStarted = false;

  const running = pool.submit({ id: "r", run: () => new Promise(() => {}) });
  const queued = pool.submit({
    id: "q",
    run: () => {
      queuedStarted = true;
    },
  });

  controller.abort();
  await assert.rejects(running, TaskCancelledError);
  await assert.rejects(queued, TaskCancelledError);
  assert.equal(queuedStarted, false);

  await assert.rejects(pool.submit({ id: "late", run: () => 1 }), TaskCancelledError);
  assert.equal(pool.stats().cancelled, 3);
});

test("queue capacity bound rejects with backpressure; immediate start is exempt", async () => {
  const pool = new PriorityTaskPool({ concurrency: 1, capacity: 2 });
  const blocker = deferred();

  const first = pool.submit({ id: "running", run: () => blocker.promise });
  const q1 = pool.submit({ id: "q1", run: () => 1 });
  const q2 = pool.submit({ id: "q2", run: () => 2 });
  await assert.rejects(pool.submit({ id: "overflow", run: () => 3 }), (err) => {
    assert.ok(err instanceof QueueFullError);
    assert.equal(err.capacity, 2);
    return true;
  });
  assert.equal(pool.stats().queued, 2);

  blocker.resolve();
  assert.deepEqual(await Promise.all([first, q1, q2]), [undefined, 1, 2]);

  // Capacity 0: a task that can start now runs, one that must wait rejects.
  const noWait = new PriorityTaskPool({ concurrency: 1, capacity: 0 });
  const gate = deferred();
  const immediate = noWait.submit({ id: "now", run: () => gate.promise.then(() => "now") });
  await assert.rejects(noWait.submit({ id: "wait", run: () => "wait" }), QueueFullError);
  gate.resolve();
  assert.equal(await immediate, "now");
});

test("duplicate id is rejected while queued or running, reusable after settling", async () => {
  const pool = new PriorityTaskPool({ concurrency: 1 });
  const blocker = deferred();

  const running = pool.submit({ id: "device-7", run: () => blocker.promise.then(() => "ok") });
  await assert.rejects(
    pool.submit({ id: "device-7", run: () => "dup" }),
    DuplicateTaskError,
  );
  const queued = pool.submit({ id: "device-8", run: () => "queued-ok" });
  await assert.rejects(
    pool.submit({ id: "device-8", run: () => "dup" }),
    (err) => err instanceof DuplicateTaskError && err.taskId === "device-8",
  );

  blocker.resolve();
  assert.equal(await running, "ok");
  assert.equal(await queued, "queued-ok");
  // Next polling cycle reuses the same device id.
  assert.equal(await pool.submit({ id: "device-7", run: () => "again" }), "again");
});

test("one failure does not sink other tasks (async reject and sync throw)", async () => {
  const pool = new PriorityTaskPool({ concurrency: 2 });
  const boom = new Error("device unreachable");

  const results = await Promise.allSettled([
    pool.submit({ id: "ok-1", run: async () => "a" }),
    pool.submit({ id: "bad-async", run: async () => { throw boom; } }),
    pool.submit({ id: "bad-sync", run: () => { throw boom; } }),
    pool.submit({ id: "ok-2", run: () => "d" }),
  ]);

  assert.deepEqual(
    results.map((r) => r.status),
    ["fulfilled", "rejected", "rejected", "fulfilled"],
  );
  assert.equal(results[0].value, "a");
  assert.equal(results[1].reason, boom);
  assert.equal(results[2].reason, boom);
  assert.equal(results[3].value, "d");
  assert.deepEqual(pool.stats(), {
    queued: 0, running: 0, completed: 2, failed: 2, timedOut: 0, cancelled: 0,
  });
});

test("invalid constructor options throw", () => {
  const bad = [
    [{ concurrency: 0 }, RangeError],
    [{ concurrency: -1 }, RangeError],
    [{ concurrency: 1.5 }, RangeError],
    [{ concurrency: "3" }, TypeError],
    [{ capacity: -1 }, RangeError],
    [{ capacity: 2.5 }, RangeError],
    [{ timeoutMs: -5 }, RangeError],
    [{ timeoutMs: "soon" }, TypeError],
    [{ agingIntervalMs: 0 }, RangeError],
    [{ agingIntervalMs: -100 }, RangeError],
    [{ agingStep: -1 }, RangeError],
    [{ agingStep: Infinity }, RangeError],
    [{ now: 42 }, TypeError],
    [{ signal: {} }, TypeError],
    [null, TypeError],
    [[], TypeError],
  ];
  for (const [options, errorType] of bad) {
    assert.throws(() => new PriorityTaskPool(options), errorType, JSON.stringify(options));
  }
  // Boundary-valid options construct fine.
  assert.ok(new PriorityTaskPool({
    concurrency: 1, capacity: 0, timeoutMs: 0, agingIntervalMs: Infinity, agingStep: 0,
  }));
  assert.ok(new PriorityTaskPool({ capacity: Infinity }));
});

test("invalid tasks reject without disturbing the pool", async () => {
  const pool = new PriorityTaskPool({ concurrency: 1 });
  const badTasks = [
    null,
    { run: () => 1 }, // missing id
    { id: "  ", run: () => 1 },
    { id: 7, run: () => 1 },
    { id: "x" }, // missing run
    { id: "x", run: "poll" },
    { id: "x", priority: NaN, run: () => 1 },
    { id: "x", priority: Infinity, run: () => 1 },
    { id: "x", timeoutMs: -1, run: () => 1 },
    { id: "x", signal: {}, run: () => 1 },
  ];
  for (const task of badTasks) {
    // TypeError for wrong types, RangeError for out-of-range values.
    await assert.rejects(
      pool.submit(task),
      (err) => err instanceof TypeError || err instanceof RangeError,
    );
  }
  assert.deepEqual(pool.stats(), {
    queued: 0, running: 0, completed: 0, failed: 0, timedOut: 0, cancelled: 0,
  });
  assert.equal(await pool.submit({ id: "healthy", run: () => "ok" }), "ok");
});

test("idle() resolves only when queued and running both drain", async () => {
  const pool = new PriorityTaskPool({ concurrency: 1 });
  await pool.idle(); // already idle

  const gate = deferred();
  let idleResolved = false;
  const first = pool.submit({ id: "a", run: () => gate.promise });
  const second = pool.submit({ id: "b", run: () => "b" });
  const idlePromise = pool.idle().then(() => {
    idleResolved = true;
  });

  await tick();
  assert.equal(idleResolved, false);
  gate.resolve("a");
  assert.deepEqual(await Promise.all([first, second]), ["a", "b"]);
  await idlePromise;
  assert.equal(idleResolved, true);
});
