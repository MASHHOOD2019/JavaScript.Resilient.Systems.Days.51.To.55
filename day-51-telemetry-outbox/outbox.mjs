// outbox.mjs
// Offline-first telemetry outbox for plant gateways.
//
// A gateway on a factory floor loses its uplink regularly; readings taken
// during the outage must not be lost, duplicated, or reordered per device,
// and one faulty device must not stall telemetry from every other device.
// This outbox provides:
//
//   * idempotency-key dedupe   - re-enqueueing the same reading is a no-op,
//                                even after it was acked (keys are retained
//                                in the snapshot)
//   * FIFO per device          - only the head message of each device is
//                                eligible for sending, so a device's
//                                readings can never arrive out of order
//   * poison isolation         - a head message in backoff blocks only its
//                                own device, never the whole outbox
//   * exponential backoff with full jitter (delay = rng() * cap, the AWS
//     Architecture Blog scheme), with injected RNG and clock so behaviour
//     is deterministic under test and reproducible in the field
//   * dead-lettering           - after maxAttempts failures a message moves
//                                to the dead-letter list with its reason,
//                                unblocking its device queue
//   * bounded capacity         - overflow policy is explicit: the newest
//                                message is rejected and the caller is told;
//                                unacked messages (critical or not) are
//                                never silently dropped to make room
//   * snapshot / restore       - the whole state serialises to JSON so a
//                                gateway can persist it across reboots
//
// No dependencies; Node >= 18 ESM.

export class OutboxValidationError extends Error {
  constructor(message) {
    super(message);
    this.name = 'OutboxValidationError';
  }
}

const SNAPSHOT_VERSION = 1;

function requireNonEmptyString(value, field) {
  if (typeof value !== 'string' || value.length === 0) {
    throw new OutboxValidationError(`${field} must be a non-empty string`);
  }
}

export class TelemetryOutbox {
  #capacity;
  #maxAttempts;
  #baseDelayMs;
  #maxDelayMs;
  #rng;
  #clock;
  #messages = []; // pending, in enqueue (seq) order
  #deadLetters = [];
  #seenKeys = new Set();
  #nextSeq = 1;

  constructor({
    capacity = 1000,
    maxAttempts = 5,
    baseDelayMs = 1000,
    maxDelayMs = 60000,
    rng = Math.random,
    clock = () => Date.now(),
  } = {}) {
    if (!Number.isInteger(capacity) || capacity < 1) {
      throw new OutboxValidationError('capacity must be an integer >= 1');
    }
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new OutboxValidationError('maxAttempts must be an integer >= 1');
    }
    if (!(baseDelayMs > 0) || !Number.isFinite(baseDelayMs)) {
      throw new OutboxValidationError('baseDelayMs must be a finite number > 0');
    }
    if (!(maxDelayMs >= baseDelayMs) || !Number.isFinite(maxDelayMs)) {
      throw new OutboxValidationError('maxDelayMs must be finite and >= baseDelayMs');
    }
    if (typeof rng !== 'function' || typeof clock !== 'function') {
      throw new OutboxValidationError('rng and clock must be functions');
    }
    this.#capacity = capacity;
    this.#maxAttempts = maxAttempts;
    this.#baseDelayMs = baseDelayMs;
    this.#maxDelayMs = maxDelayMs;
    this.#rng = rng;
    this.#clock = clock;
  }

  /**
   * Enqueue a reading. Returns one of:
   *   { status: 'enqueued', seq }
   *   { status: 'duplicate' }                    - key already seen
   *   { status: 'rejected', reason: 'capacity' } - outbox full, newest refused
   * A rejected message's key is NOT recorded, so the caller may retry the
   * same reading later once space frees up.
   */
  enqueue({ idempotencyKey, deviceId, payload, critical = false } = {}) {
    requireNonEmptyString(idempotencyKey, 'idempotencyKey');
    requireNonEmptyString(deviceId, 'deviceId');
    if (payload === undefined) {
      throw new OutboxValidationError('payload is required');
    }
    if (typeof critical !== 'boolean') {
      throw new OutboxValidationError('critical must be a boolean');
    }
    if (this.#seenKeys.has(idempotencyKey)) {
      return { status: 'duplicate' };
    }
    if (this.#messages.length >= this.#capacity) {
      return { status: 'rejected', reason: 'capacity' };
    }
    const now = this.#clock();
    const message = {
      seq: this.#nextSeq++,
      idempotencyKey,
      deviceId,
      payload,
      critical,
      attempts: 0,
      enqueuedAt: now,
      nextAttemptAt: now,
      lastError: null,
    };
    this.#messages.push(message);
    this.#seenKeys.add(idempotencyKey);
    return { status: 'enqueued', seq: message.seq };
  }

  /**
   * Messages eligible to send right now: the head of each device queue
   * whose backoff has expired, in global enqueue order. A device whose
   * head is still backing off contributes nothing, but other devices do.
   */
  peekReady(limit = Infinity) {
    if (!(limit >= 0)) {
      throw new OutboxValidationError('limit must be >= 0');
    }
    const now = this.#clock();
    const headSeenForDevice = new Set();
    const ready = [];
    for (const message of this.#messages) {
      if (headSeenForDevice.has(message.deviceId)) continue;
      headSeenForDevice.add(message.deviceId);
      if (message.nextAttemptAt <= now) {
        ready.push({ ...message });
        if (ready.length >= limit) break;
      }
    }
    return ready;
  }

  /** Acknowledge successful delivery; removes the message. */
  ack(idempotencyKey) {
    requireNonEmptyString(idempotencyKey, 'idempotencyKey');
    const index = this.#messages.findIndex((m) => m.idempotencyKey === idempotencyKey);
    if (index === -1) return false;
    this.#messages.splice(index, 1);
    return true;
  }

  /**
   * Record a failed send attempt. Applies full-jitter exponential backoff,
   * or dead-letters the message once maxAttempts is reached.
   * Returns { status: 'retry', attempts, nextAttemptAt, delayMs },
   *         { status: 'dead-lettered', attempts, reason }, or
   *         { status: 'unknown' } for a key that is not pending.
   */
  markFailed(idempotencyKey, error) {
    requireNonEmptyString(idempotencyKey, 'idempotencyKey');
    const index = this.#messages.findIndex((m) => m.idempotencyKey === idempotencyKey);
    if (index === -1) return { status: 'unknown' };
    const message = this.#messages[index];
    message.attempts += 1;
    message.lastError = error instanceof Error ? error.message : String(error ?? 'send failed');

    if (message.attempts >= this.#maxAttempts) {
      this.#messages.splice(index, 1);
      const dead = {
        ...message,
        deadLetteredAt: this.#clock(),
        reason: `max attempts (${this.#maxAttempts}) exhausted: ${message.lastError}`,
      };
      this.#deadLetters.push(dead);
      return { status: 'dead-lettered', attempts: message.attempts, reason: dead.reason };
    }

    const cap = Math.min(
      this.#maxDelayMs,
      this.#baseDelayMs * 2 ** (message.attempts - 1),
    );
    const delayMs = Math.floor(this.#rng() * cap); // full jitter: uniform in [0, cap)
    message.nextAttemptAt = this.#clock() + delayMs;
    return {
      status: 'retry',
      attempts: message.attempts,
      delayMs,
      nextAttemptAt: message.nextAttemptAt,
    };
  }

  deadLetters() {
    return this.#deadLetters.map((d) => ({ ...d }));
  }

  stats() {
    const devices = new Set(this.#messages.map((m) => m.deviceId));
    return {
      pending: this.#messages.length,
      criticalPending: this.#messages.filter((m) => m.critical).length,
      devices: devices.size,
      deadLettered: this.#deadLetters.length,
      seenKeys: this.#seenKeys.size,
      capacity: this.#capacity,
    };
  }

  /** Serialise full state (pending, dead letters, dedupe keys) to JSON. */
  serialize() {
    return JSON.stringify({
      version: SNAPSHOT_VERSION,
      nextSeq: this.#nextSeq,
      messages: this.#messages,
      deadLetters: this.#deadLetters,
      seenKeys: [...this.#seenKeys],
    });
  }

  /**
   * Restore an outbox from serialize() output. Runtime options (capacity,
   * backoff, rng, clock) are supplied fresh, since functions cannot be
   * serialised; message state comes from the snapshot.
   */
  static restore(snapshotJson, options = {}) {
    let data;
    try {
      data = JSON.parse(snapshotJson);
    } catch {
      throw new OutboxValidationError('snapshot is not valid JSON');
    }
    if (data === null || typeof data !== 'object' || data.version !== SNAPSHOT_VERSION) {
      throw new OutboxValidationError(`unsupported snapshot version: ${data?.version}`);
    }
    if (!Array.isArray(data.messages) || !Array.isArray(data.deadLetters) ||
        !Array.isArray(data.seenKeys) || !Number.isInteger(data.nextSeq)) {
      throw new OutboxValidationError('snapshot is malformed');
    }
    const outbox = new TelemetryOutbox(options);
    if (data.messages.length > outbox.#capacity) {
      throw new OutboxValidationError('snapshot exceeds configured capacity');
    }
    outbox.#messages = data.messages.map((m) => ({ ...m }));
    outbox.#deadLetters = data.deadLetters.map((d) => ({ ...d }));
    outbox.#seenKeys = new Set(data.seenKeys);
    outbox.#nextSeq = data.nextSeq;
    return outbox;
  }
}
