// Day 55: Circuit breaker with bulkhead, slow-call detection and fallback.
//
// States: closed (calls flow, outcomes recorded in a rolling count window),
// open (calls fail fast until the cooldown elapses), half-open (a bounded
// number of probe calls decide whether to close again or re-open).
// The clock is injectable so every transition is testable without timers.

export class CircuitOpenError extends Error {
  constructor(message = "circuit breaker is open") {
    super(message);
    this.name = "CircuitOpenError";
    this.code = "CIRCUIT_OPEN";
  }
}

export class BulkheadRejectedError extends Error {
  constructor(message = "bulkhead concurrency limit reached") {
    super(message);
    this.name = "BulkheadRejectedError";
    this.code = "BULKHEAD_REJECTED";
  }
}

function checkRatio(name, value) {
  if (typeof value !== "number" || Number.isNaN(value) || value <= 0 || value > 1) {
    throw new RangeError(`${name} must be a number in (0, 1]`);
  }
}
function checkPositiveInt(name, value) {
  if (!Number.isInteger(value) || value < 1) {
    throw new RangeError(`${name} must be a positive integer`);
  }
}
function checkNonNegative(name, value) {
  if (typeof value !== "number" || Number.isNaN(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative number`);
  }
}

export class CircuitBreaker {
  #state = "closed";
  #window = []; // rolling outcomes: { failed, slow }
  #openedAt = null;
  #inFlight = 0;
  #probesInFlight = 0;
  #probeSuccesses = 0;
  #totals = {
    calls: 0, successes: 0, failures: 0, slowCalls: 0,
    rejectedOpen: 0, rejectedBulkhead: 0, rejectedHalfOpen: 0,
    fallbackUsed: 0, transitionsToOpen: 0,
  };

  constructor({
    failureRatio = 0.5,
    slowRatio = 0.5,
    windowSize = 10,
    minimumCalls = 5,
    slowCallMs = 1000,
    openDurationMs = 30000,
    halfOpenProbes = 2,
    maxConcurrent = 10,
    fallback = null,
    now = () => Date.now(),
  } = {}) {
    checkRatio("failureRatio", failureRatio);
    checkRatio("slowRatio", slowRatio);
    checkPositiveInt("windowSize", windowSize);
    checkPositiveInt("minimumCalls", minimumCalls);
    checkPositiveInt("halfOpenProbes", halfOpenProbes);
    checkPositiveInt("maxConcurrent", maxConcurrent);
    checkNonNegative("slowCallMs", slowCallMs);
    checkNonNegative("openDurationMs", openDurationMs);
    if (minimumCalls > windowSize) {
      throw new RangeError("minimumCalls must not exceed windowSize");
    }
    if (typeof now !== "function") throw new TypeError("now must be a function");
    Object.assign(this, {
      failureRatio, slowRatio, windowSize, minimumCalls, slowCallMs,
      openDurationMs, halfOpenProbes, maxConcurrent, fallback, now,
    });
  }

  get state() {
    this.#maybeHalfOpen();
    return this.#state;
  }

  #maybeHalfOpen() {
    if (this.#state === "open" && this.now() - this.#openedAt >= this.openDurationMs) {
      this.#state = "half-open";
      this.#probeSuccesses = 0;
      this.#probesInFlight = 0;
    }
  }

  #open() {
    this.#state = "open";
    this.#openedAt = this.now();
    this.#probeSuccesses = 0;
    this.#totals.transitionsToOpen += 1;
  }

  #close() {
    this.#state = "closed";
    this.#openedAt = null;
    this.#window = [];
    this.#probeSuccesses = 0;
  }

  #record(failed, slow) {
    this.#window.push({ failed, slow });
    if (this.#window.length > this.windowSize) this.#window.shift();
    if (this.#window.length < this.minimumCalls) return;
    const failures = this.#window.filter((o) => o.failed).length;
    const slows = this.#window.filter((o) => o.slow).length;
    if (failures / this.#window.length >= this.failureRatio ||
        slows / this.#window.length >= this.slowRatio) {
      this.#open();
    }
  }

  async #applyFallback(error, override) {
    const fb = override !== undefined ? override : this.fallback;
    if (fb === null || fb === undefined) throw error;
    this.#totals.fallbackUsed += 1;
    return typeof fb === "function" ? fb(error) : fb;
  }

  async execute(fn, fallbackOverride = undefined) {
    if (typeof fn !== "function") throw new TypeError("execute expects a function");
    this.#maybeHalfOpen();

    if (this.#state === "open") {
      this.#totals.rejectedOpen += 1;
      return this.#applyFallback(new CircuitOpenError(), fallbackOverride);
    }
    const isProbe = this.#state === "half-open";
    if (isProbe && this.#probesInFlight + this.#probeSuccesses >= this.halfOpenProbes) {
      this.#totals.rejectedHalfOpen += 1;
      return this.#applyFallback(
        new CircuitOpenError("half-open probe limit reached"), fallbackOverride);
    }
    if (this.#inFlight >= this.maxConcurrent) {
      this.#totals.rejectedBulkhead += 1;
      return this.#applyFallback(new BulkheadRejectedError(), fallbackOverride);
    }

    this.#inFlight += 1;
    if (isProbe) this.#probesInFlight += 1;
    this.#totals.calls += 1;
    const started = this.now();
    try {
      const result = await fn();
      const slow = this.now() - started > this.slowCallMs;
      this.#totals.successes += 1;
      if (slow) this.#totals.slowCalls += 1;
      if (isProbe) {
        if (slow && this.slowRatio <= 1 / this.halfOpenProbes) {
          this.#open();
        } else {
          this.#probeSuccesses += 1;
          if (this.#probeSuccesses >= this.halfOpenProbes) this.#close();
        }
      } else {
        this.#record(false, slow);
      }
      return result;
    } catch (error) {
      const slow = this.now() - started > this.slowCallMs;
      this.#totals.failures += 1;
      if (slow) this.#totals.slowCalls += 1;
      if (isProbe) this.#open();
      else this.#record(true, slow);
      return this.#applyFallback(error, fallbackOverride);
    } finally {
      this.#inFlight -= 1;
      if (isProbe) this.#probesInFlight -= 1;
    }
  }

  metrics() {
    this.#maybeHalfOpen();
    const n = this.#window.length;
    const failures = this.#window.filter((o) => o.failed).length;
    const slows = this.#window.filter((o) => o.slow).length;
    return Object.freeze({
      state: this.#state,
      ...this.#totals,
      inFlight: this.#inFlight,
      windowCalls: n,
      windowFailureRatio: n === 0 ? 0 : failures / n,
      windowSlowRatio: n === 0 ? 0 : slows / n,
      openedAt: this.#openedAt,
    });
  }

  reset() {
    this.#close();
    this.#inFlight = 0;
    this.#probesInFlight = 0;
    for (const key of Object.keys(this.#totals)) this.#totals[key] = 0;
  }
}
