// Day 53: bounded-concurrency priority task pool for plant API polling.
//
// A plant gateway polls many devices/APIs, but the network and the devices
// behind it tolerate only a fixed number of in-flight requests. Alarm polls
// must jump ahead of routine telemetry, routine polls must not starve under
// a stream of alarms, a hung device must not hold a slot forever, and a
// producer that outruns the gateway must get an explicit "queue full"
// rejection instead of unbounded memory growth.
//
// Design decisions
// ----------------
// * Scheduling: whenever a slot frees, the queued task with the highest
//   *effective* priority starts; ties break FIFO by submission sequence.
//   Effective priority = priority + floor(waitedMs / agingIntervalMs) *
//   agingStep, evaluated at dispatch time from an injectable clock, so a
//   long-waiting low-priority poll eventually outranks fresh high-priority
//   work (anti-starvation) and tests stay deterministic.
// * Timeout / external abort of a running task: the task's AbortSignal is
//   aborted, its submit() promise rejects, and the slot is freed
//   immediately. A task that ignores its signal is abandoned, not awaited:
//   one hung device can never wedge the pool. Its late settlement is
//   ignored (no double counting, no unhandled rejection). Cooperative
//   tasks should stop work when their signal aborts.
// * Capacity bounds *queued* (waiting) tasks only; a task that can start
//   immediately never counts against it. Capacity 0 therefore means
//   "run now or reject".
// * submit() never throws synchronously: validation, duplicate-id, queue
//   full, cancellation and timeout all reject the returned promise, so
//   Promise.allSettled() over a batch behaves uniformly. Constructor
//   option errors throw, because a misconfigured pool should fail at
//   startup, not on the first poll.
// * Results settle individually: one task's failure, timeout or
//   cancellation never rejects or cancels any other task.
// * Duplicate ids are rejected only while the original is queued or
//   running; an id may be reused once its task has settled (the next
//   polling cycle reuses the same device id).
//
// Zero dependencies, Node >= 20 (AbortController, node:test era APIs only).

export class QueueFullError extends Error {
  constructor(capacity) {
    super(`task queue is full (capacity ${capacity} queued tasks)`);
    this.name = "QueueFullError";
    this.code = "ERR_POOL_QUEUE_FULL";
    this.capacity = capacity;
  }
}

export class DuplicateTaskError extends Error {
  constructor(id) {
    super(`task id already queued or running: ${JSON.stringify(id)}`);
    this.name = "DuplicateTaskError";
    this.code = "ERR_POOL_DUPLICATE_ID";
    this.taskId = id;
  }
}

export class TaskTimeoutError extends Error {
  constructor(id, timeoutMs) {
    super(`task ${JSON.stringify(id)} timed out after ${timeoutMs} ms`);
    this.name = "TaskTimeoutError";
    this.code = "ERR_POOL_TASK_TIMEOUT";
    this.taskId = id;
    this.timeoutMs = timeoutMs;
  }
}

export class TaskCancelledError extends Error {
  constructor(id) {
    super(`task ${JSON.stringify(id)} was cancelled before it completed`);
    // AbortError is the name callers already check for from fetch() etc.
    this.name = "AbortError";
    this.code = "ERR_POOL_TASK_CANCELLED";
    this.taskId = id;
  }
}

function isAbortSignal(value) {
  return (
    value !== null &&
    typeof value === "object" &&
    typeof value.aborted === "boolean" &&
    typeof value.addEventListener === "function" &&
    typeof value.removeEventListener === "function"
  );
}

function validateTimeout(value, label) {
  if (value === null || value === Infinity) return null; // no timeout
  if (typeof value !== "number" || Number.isNaN(value)) {
    throw new TypeError(`${label} must be a number of milliseconds, null, or Infinity`);
  }
  if (value < 0 || !Number.isFinite(value)) {
    throw new RangeError(`${label} must be >= 0 (0, null or Infinity disables it)`);
  }
  return value === 0 ? null : value;
}

export class PriorityTaskPool {
  #concurrency;
  #capacity;
  #timeoutMs;
  #agingIntervalMs;
  #agingStep;
  #now;
  #poolSignal;

  #queue = []; // waiting entries, unordered; best is picked at dispatch
  #active = new Map(); // id -> entry, for queued AND running (duplicate guard)
  #running = 0;
  #nextSeq = 0;
  #counts = { completed: 0, failed: 0, timedOut: 0, cancelled: 0 };
  #idleWaiters = [];
  #pumping = false;

  /**
   * @param {object} [options]
   * @param {number} [options.concurrency=4] max tasks running at once (> 0)
   * @param {number} [options.capacity=1000] max queued tasks; Infinity = unbounded
   * @param {number|null} [options.timeoutMs=null] default per-task timeout;
   *   null/0/Infinity disables. A task may override with its own timeoutMs.
   * @param {number} [options.agingIntervalMs=1000] wait time per aging step;
   *   Infinity disables aging.
   * @param {number} [options.agingStep=1] effective-priority gain per interval
   * @param {() => number} [options.now=Date.now] clock, injectable for tests
   * @param {AbortSignal} [options.signal] pool-wide cancellation: queued
   *   tasks are cancelled, running tasks are signalled and rejected, and
   *   later submissions reject immediately.
   */
  constructor(options = {}) {
    if (options === null || typeof options !== "object" || Array.isArray(options)) {
      throw new TypeError("PriorityTaskPool options must be an object");
    }
    const {
      concurrency = 4,
      capacity = 1000,
      timeoutMs = null,
      agingIntervalMs = 1000,
      agingStep = 1,
      now = Date.now,
      signal = null,
    } = options;

    if (typeof concurrency !== "number" || Number.isNaN(concurrency)) {
      throw new TypeError("concurrency must be a number");
    }
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new RangeError("concurrency must be a positive integer");
    }
    if (typeof capacity !== "number" || Number.isNaN(capacity)) {
      throw new TypeError("capacity must be a number");
    }
    if (capacity !== Infinity && (!Number.isInteger(capacity) || capacity < 0)) {
      throw new RangeError("capacity must be a non-negative integer or Infinity");
    }
    if (typeof agingIntervalMs !== "number" || Number.isNaN(agingIntervalMs)) {
      throw new TypeError("agingIntervalMs must be a number");
    }
    if (agingIntervalMs !== Infinity && !(agingIntervalMs > 0)) {
      throw new RangeError("agingIntervalMs must be > 0, or Infinity to disable aging");
    }
    if (typeof agingStep !== "number" || Number.isNaN(agingStep)) {
      throw new TypeError("agingStep must be a number");
    }
    if (!Number.isFinite(agingStep) || agingStep < 0) {
      throw new RangeError("agingStep must be a finite number >= 0");
    }
    if (typeof now !== "function") {
      throw new TypeError("now must be a function returning milliseconds");
    }
    if (signal !== null && !isAbortSignal(signal)) {
      throw new TypeError("signal must be an AbortSignal");
    }

    this.#concurrency = concurrency;
    this.#capacity = capacity;
    this.#timeoutMs = validateTimeout(timeoutMs, "timeoutMs");
    this.#agingIntervalMs = agingIntervalMs;
    this.#agingStep = agingStep;
    this.#now = now;
    this.#poolSignal = signal;

    if (signal !== null && !signal.aborted) {
      signal.addEventListener("abort", () => this.#cancelAll(), { once: true });
    }
  }

  /**
   * Queue a task. Resolves/rejects with the task's own outcome only.
   * @param {{id: string, priority?: number, timeoutMs?: number|null,
   *          signal?: AbortSignal,
   *          run: (ctx: {signal: AbortSignal}) => unknown}} task
   *   Higher priority runs sooner. `run` receives a signal that aborts on
   *   timeout, on the task's own signal, or on the pool signal.
   * @returns {Promise<unknown>}
   */
  submit(task) {
    let entry;
    try {
      entry = this.#validateTask(task);
    } catch (err) {
      return Promise.reject(err);
    }

    if (this.#poolSignal?.aborted || entry.signal?.aborted) {
      this.#counts.cancelled += 1;
      return Promise.reject(new TaskCancelledError(entry.id));
    }
    if (this.#active.has(entry.id)) {
      return Promise.reject(new DuplicateTaskError(entry.id));
    }
    // A task that can start immediately does not consume queue capacity.
    const startsNow = this.#running < this.#concurrency && this.#queue.length === 0;
    if (!startsNow && this.#queue.length >= this.#capacity) {
      return Promise.reject(new QueueFullError(this.#capacity));
    }

    const promise = new Promise((resolve, reject) => {
      entry.resolve = resolve;
      entry.reject = reject;
    });
    entry.enqueuedAt = this.#now();
    entry.seq = this.#nextSeq++;
    this.#active.set(entry.id, entry);
    this.#queue.push(entry);

    if (entry.signal !== null) {
      entry.onExternalAbort = () => this.#cancel(entry);
      entry.signal.addEventListener("abort", entry.onExternalAbort, { once: true });
    }
    this.#pump();
    return promise;
  }

  /** Current queue depth, in-flight count and lifetime outcome counters. */
  stats() {
    return {
      queued: this.#queue.length,
      running: this.#running,
      completed: this.#counts.completed,
      failed: this.#counts.failed,
      timedOut: this.#counts.timedOut,
      cancelled: this.#counts.cancelled,
    };
  }

  /** Resolves once nothing is queued or running. */
  idle() {
    if (this.#queue.length === 0 && this.#running === 0) return Promise.resolve();
    return new Promise((resolve) => this.#idleWaiters.push(resolve));
  }

  #validateTask(task) {
    if (task === null || typeof task !== "object" || Array.isArray(task)) {
      throw new TypeError("task must be an object {id, priority, run}");
    }
    const { id, priority = 0, run, signal = null } = task;
    if (typeof id !== "string" || id.trim().length === 0) {
      throw new TypeError("task.id must be a non-empty string");
    }
    if (typeof priority !== "number" || !Number.isFinite(priority)) {
      throw new TypeError("task.priority must be a finite number (higher runs sooner)");
    }
    if (typeof run !== "function") {
      throw new TypeError("task.run must be a function ({signal}) => value/Promise");
    }
    if (signal !== null && !isAbortSignal(signal)) {
      throw new TypeError("task.signal must be an AbortSignal");
    }
    const timeoutMs =
      task.timeoutMs === undefined
        ? this.#timeoutMs
        : validateTimeout(task.timeoutMs, "task.timeoutMs");
    return {
      id,
      priority,
      run,
      signal,
      timeoutMs,
      seq: -1,
      enqueuedAt: 0,
      state: "queued", // queued -> running -> settled
      controller: null,
      timer: null,
      onExternalAbort: null,
      resolve: null,
      reject: null,
    };
  }

  #effectivePriority(entry, atMs) {
    if (this.#agingIntervalMs === Infinity || this.#agingStep === 0) {
      return entry.priority;
    }
    const waitedMs = Math.max(0, atMs - entry.enqueuedAt);
    return entry.priority + Math.floor(waitedMs / this.#agingIntervalMs) * this.#agingStep;
  }

  // Index of the next task to run: highest effective priority, FIFO on ties.
  #pickNextIndex() {
    const atMs = this.#now();
    let best = 0;
    let bestEffective = this.#effectivePriority(this.#queue[0], atMs);
    for (let i = 1; i < this.#queue.length; i += 1) {
      const candidate = this.#queue[i];
      const effective = this.#effectivePriority(candidate, atMs);
      if (
        effective > bestEffective ||
        (effective === bestEffective && candidate.seq < this.#queue[best].seq)
      ) {
        best = i;
        bestEffective = effective;
      }
    }
    return best;
  }

  #pump() {
    if (this.#pumping) return; // re-entrant submit() from inside run()
    this.#pumping = true;
    try {
      while (this.#running < this.#concurrency && this.#queue.length > 0) {
        const [entry] = this.#queue.splice(this.#pickNextIndex(), 1);
        // A shared AbortSignal fires its listeners one by one: cancelling
        // a running task must not start a queued task whose own abort
        // listener has not run yet. Aborted tasks never start.
        if (this.#poolSignal?.aborted || entry.signal?.aborted) {
          this.#settle(entry, "cancelled", new TaskCancelledError(entry.id));
          continue;
        }
        this.#start(entry);
      }
    } finally {
      this.#pumping = false;
    }
    // A run() that submitted more work synchronously while we were pumping
    // is picked up here, still under the concurrency cap.
    if (this.#running < this.#concurrency && this.#queue.length > 0) this.#pump();
  }

  #start(entry) {
    entry.state = "running";
    entry.controller = new AbortController();
    this.#running += 1;

    if (entry.timeoutMs !== null) {
      entry.timer = setTimeout(() => {
        entry.controller.abort();
        this.#settle(entry, "timedOut", new TaskTimeoutError(entry.id, entry.timeoutMs));
      }, entry.timeoutMs);
    }

    let result;
    try {
      result = entry.run({ signal: entry.controller.signal });
    } catch (err) {
      // Synchronous throw: settle on a microtask so submit() has returned
      // its promise before any rejection is delivered.
      queueMicrotask(() => this.#settle(entry, "failed", err));
      return;
    }
    // Handlers are attached unconditionally, so a task abandoned by
    // timeout/cancel can never surface as an unhandled rejection.
    Promise.resolve(result).then(
      (value) => this.#settle(entry, "completed", value),
      (err) => {
        // If our own signal aborted, the task is reporting the timeout /
        // cancellation we already settled; #settle is a no-op then.
        this.#settle(entry, "failed", err);
      },
    );
  }

  #cancel(entry) {
    if (entry.state === "queued") {
      const index = this.#queue.indexOf(entry);
      if (index !== -1) this.#queue.splice(index, 1);
      this.#settle(entry, "cancelled", new TaskCancelledError(entry.id));
    } else if (entry.state === "running") {
      entry.controller.abort(); // signal the work first, then free the slot
      this.#settle(entry, "cancelled", new TaskCancelledError(entry.id));
    }
  }

  #cancelAll() {
    // Snapshot: #cancel mutates the queue and settles entries. Queued
    // tasks go first, so freeing a running slot can never start a task
    // that is itself about to be cancelled.
    const entries = [...this.#active.values()];
    for (const entry of entries) if (entry.state === "queued") this.#cancel(entry);
    for (const entry of entries) if (entry.state === "running") this.#cancel(entry);
  }

  // Single settlement gate: exactly one outcome is ever recorded per task,
  // whichever of completion / failure / timeout / cancel arrives first.
  #settle(entry, outcome, valueOrError) {
    if (entry.state === "settled") return;
    const wasRunning = entry.state === "running";
    entry.state = "settled";
    if (entry.timer !== null) {
      clearTimeout(entry.timer);
      entry.timer = null;
    }
    if (entry.signal !== null && entry.onExternalAbort !== null) {
      entry.signal.removeEventListener("abort", entry.onExternalAbort);
      entry.onExternalAbort = null;
    }
    this.#active.delete(entry.id);
    if (wasRunning) this.#running -= 1;
    this.#counts[outcome] += 1;

    if (outcome === "completed") entry.resolve(valueOrError);
    else entry.reject(valueOrError);

    this.#pump();
    if (this.#queue.length === 0 && this.#running === 0 && this.#idleWaiters.length > 0) {
      const waiters = this.#idleWaiters.splice(0);
      for (const resolve of waiters) resolve();
    }
  }
}

export default PriorityTaskPool;
