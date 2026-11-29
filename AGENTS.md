# Repository Instructions

## Project

The purpose of this repository is to show a visual representation
of the outbox pattern and a code example to see it in action.
Requirements at @docs/REQUIREMENTS.md

## Commands

- `npm start` — run the demo at <http://localhost:3000> (`PORT` env var overrides).
- `npm test` — run the test suite (`node:test`, no dependencies).

## Architecture

Zero runtime dependencies; requires Node.js >= 22.13 (uses built-in `node:sqlite`).

1. `OrderService.createOrder` inserts the `orders` row and the `outbox` row in one
   SQLite transaction. It never calls Kafka.
2. `OutboxRelay` polls `outbox` rows where `published_at IS NULL`, sends them to the
   broker, then sets `published_at`. On a broker failure it increments `attempts` and
   stops the batch (keeps ordering); the row is retried on the next poll.
3. `InMemoryBroker` stands in for Kafka (same `send({ topic, key, value })` shape as a
   producer wrapper) and delivers asynchronously to subscribers.
4. `OrderConsumer` is idempotent by order id, because delivery is at-least-once.
5. Every component emits `step` events on a shared `EventEmitter`; the server streams
   them over SSE (`/api/events`) and the canvas page animates them in order.

## Coding Conventions

- Use Javascript for new application code.

## Stack

- Node.js
- Javascript

## Repository Structure

- `src/db.js` — SQLite schema and `inTransaction` helper
- `src/orderService.js` — business write + outbox insert (atomic)
- `src/outboxRelay.js` — polling publisher
- `src/broker.js` — in-memory Kafka stand-in
- `src/consumer.js` — idempotent consumer
- `src/app.js` — wiring shared by server and tests
- `src/server.js` — HTTP API, SSE stream, static files
- `public/` — Canvas animation (`index.html`, `app.js`, `style.css`)
- `test/` — unit and HTTP tests

## Testing

- Add or update tests when application code changes.
