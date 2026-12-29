// Tests for outbox.mjs using node:test. Clock and RNG are injected fakes,
// so every backoff value below is exact, not probabilistic.

import { test } from 'node:test';
import assert from 'node:assert/strict';

import { TelemetryOutbox, OutboxValidationError } from './outbox.mjs';

function makeOutbox(overrides = {}) {
  let now = 1_000_000;
  const outbox = new TelemetryOutbox({
    capacity: 10,
    maxAttempts: 3,
    baseDelayMs: 1000,
    maxDelayMs: 8000,
    rng: () => 0.5,
    clock: () => now,
    ...overrides,
  });
  return { outbox, advance: (ms) => { now += ms; }, now: () => now };
}

const msg = (key, device = 'dev-a', extra = {}) => ({
  idempotencyKey: key,
  deviceId: device,
  payload: { tempC: 61.5 },
  ...extra,
});

test('enqueue then peekReady returns the message, ack removes it', () => {
  const { outbox } = makeOutbox();
  assert.deepEqual(outbox.enqueue(msg('k1')), { status: 'enqueued', seq: 1 });
  const ready = outbox.peekReady();
  assert.equal(ready.length, 1);
  assert.equal(ready[0].idempotencyKey, 'k1');
  assert.equal(outbox.ack('k1'), true);
  assert.equal(outbox.peekReady().length, 0);
  assert.equal(outbox.ack('k1'), false); // second ack is a harmless no-op
  assert.equal(outbox.stats().pending, 0);
});

test('duplicate idempotency key is deduped, even after ack', () => {
  const { outbox } = makeOutbox();
  outbox.enqueue(msg('k1'));
  assert.deepEqual(outbox.enqueue(msg('k1')), { status: 'duplicate' });
  outbox.ack('k1');
  // A gateway retrying after a reboot must not re-send an acked reading.
  assert.deepEqual(outbox.enqueue(msg('k1')), { status: 'duplicate' });
  assert.equal(outbox.stats().pending, 0);
});

test('FIFO per device: only the head of each device is eligible', () => {
  const { outbox } = makeOutbox();
  outbox.enqueue(msg('a1', 'dev-a'));
  outbox.enqueue(msg('a2', 'dev-a'));
  outbox.enqueue(msg('b1', 'dev-b'));
  assert.deepEqual(
    outbox.peekReady().map((m) => m.idempotencyKey),
    ['a1', 'b1'],
  );
  outbox.ack('a1');
  assert.deepEqual(
    outbox.peekReady().map((m) => m.idempotencyKey),
    ['a2', 'b1'],
  );
});

test('poison message in backoff blocks only its own device', () => {
  const { outbox, advance } = makeOutbox();
  outbox.enqueue(msg('a1', 'dev-a'));
  outbox.enqueue(msg('a2', 'dev-a'));
  outbox.enqueue(msg('b1', 'dev-b'));
  const failed = outbox.markFailed('a1', new Error('uplink down'));
  assert.equal(failed.status, 'retry');
  // dev-a contributes nothing (a1 backing off, a2 queued behind it);
  // dev-b is unaffected.
  assert.deepEqual(outbox.peekReady().map((m) => m.idempotencyKey), ['b1']);
  advance(failed.delayMs);
  assert.deepEqual(
    outbox.peekReady().map((m) => m.idempotencyKey),
    ['a1', 'b1'],
  );
});

test('full-jitter exponential backoff uses injected RNG and cap', () => {
  const { outbox, now } = makeOutbox({ maxAttempts: 10 });
  outbox.enqueue(msg('k1'));
  // rng = 0.5: delays are 0.5 * min(8000, 1000 * 2^(attempt-1)).
  const expected = [500, 1000, 2000, 4000, 4000]; // cap bites at attempt 5
  for (const delay of expected) {
    const result = outbox.markFailed('k1', 'boom');
    assert.equal(result.status, 'retry');
    assert.equal(result.delayMs, delay);
    assert.equal(result.nextAttemptAt, now() + delay);
  }
});

test('max attempts dead-letters with reason and unblocks the device', () => {
  const { outbox } = makeOutbox(); // maxAttempts = 3
  outbox.enqueue(msg('a1', 'dev-a'));
  outbox.enqueue(msg('a2', 'dev-a'));
  assert.equal(outbox.markFailed('a1', 'timeout').status, 'retry');
  assert.equal(outbox.markFailed('a1', 'timeout').status, 'retry');
  const third = outbox.markFailed('a1', new Error('timeout'));
  assert.equal(third.status, 'dead-lettered');
  assert.match(third.reason, /max attempts \(3\) exhausted: timeout/);
  const dead = outbox.deadLetters();
  assert.equal(dead.length, 1);
  assert.equal(dead[0].idempotencyKey, 'a1');
  assert.equal(dead[0].attempts, 3);
  // The next message for the device is now the head and ready.
  assert.deepEqual(outbox.peekReady().map((m) => m.idempotencyKey), ['a2']);
  assert.deepEqual(outbox.markFailed('a1', 'again'), { status: 'unknown' });
});

test('capacity overflow rejects newest, never drops unacked critical', () => {
  const { outbox } = makeOutbox({ capacity: 2 });
  outbox.enqueue(msg('crit', 'dev-a', { critical: true }));
  outbox.enqueue(msg('norm', 'dev-b'));
  assert.deepEqual(outbox.enqueue(msg('late', 'dev-c')), {
    status: 'rejected',
    reason: 'capacity',
  });
  // Both originals are still pending; the critical one was not evicted.
  assert.equal(outbox.stats().pending, 2);
  assert.equal(outbox.stats().criticalPending, 1);
  // Rejected key was not recorded: after an ack frees space it enqueues.
  outbox.ack('norm');
  assert.equal(outbox.enqueue(msg('late', 'dev-c')).status, 'enqueued');
});

test('serialize/restore round-trips pending, dead letters and dedupe', () => {
  const { outbox, advance } = makeOutbox();
  outbox.enqueue(msg('k1', 'dev-a'));
  outbox.enqueue(msg('k2', 'dev-a'));
  outbox.enqueue(msg('k3', 'dev-b'));
  outbox.markFailed('k3', 'down');
  outbox.markFailed('k3', 'down');
  outbox.markFailed('k3', 'down'); // dead-lettered
  outbox.ack('k1');

  const snapshot = outbox.serialize();
  const restored = TelemetryOutbox.restore(snapshot, {
    capacity: 10,
    maxAttempts: 3,
    baseDelayMs: 1000,
    maxDelayMs: 8000,
    rng: () => 0.5,
    clock: () => 2_000_000,
  });
  assert.deepEqual(restored.stats(), outbox.stats());
  assert.deepEqual(restored.peekReady().map((m) => m.idempotencyKey), ['k2']);
  assert.equal(restored.deadLetters().length, 1);
  // Dedupe survives the reboot, including for the acked and dead keys.
  assert.deepEqual(restored.enqueue(msg('k1')), { status: 'duplicate' });
  assert.deepEqual(restored.enqueue(msg('k3')), { status: 'duplicate' });
  // Sequence numbers continue, they do not restart and collide.
  assert.equal(restored.enqueue(msg('k4', 'dev-c')).seq, 4);
  advance(0); // keep linter quiet about unused helper in this scope
});

test('validation rejects malformed input and snapshots', () => {
  const { outbox } = makeOutbox();
  assert.throws(() => outbox.enqueue({ deviceId: 'd', payload: 1 }), OutboxValidationError);
  assert.throws(() => outbox.enqueue(msg('k', '')), OutboxValidationError);
  assert.throws(
    () => outbox.enqueue({ idempotencyKey: 'k', deviceId: 'd' }),
    OutboxValidationError,
  );
  assert.throws(() => new TelemetryOutbox({ capacity: 0 }), OutboxValidationError);
  assert.throws(
    () => new TelemetryOutbox({ baseDelayMs: 5000, maxDelayMs: 1000 }),
    OutboxValidationError,
  );
  assert.throws(() => TelemetryOutbox.restore('not json'), OutboxValidationError);
  assert.throws(
    () => TelemetryOutbox.restore(JSON.stringify({ version: 99 })),
    OutboxValidationError,
  );
});
