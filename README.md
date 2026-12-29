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

## Contributors

- **Mashhood Ali** ([@MASHHOOD2019](https://github.com/MASHHOOD2019)) - author and maintainer.

## License

MIT. See [LICENSE](LICENSE).
