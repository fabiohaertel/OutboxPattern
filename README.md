# Outbox Pattern Demo

A visual, runnable example of the **Transactional Outbox Pattern**. An order and its
`OrderCreated` event are written to the database in one transaction. A separate relay
then publishes the event to a (simulated) Kafka topic. A browser animation on an HTML5
Canvas shows each step as it happens.

## Requirements

- [Node.js](https://nodejs.org/) **22.13 or newer**. The demo uses the built-in `node:sqlite` module.

There are no other dependencies, so you don't need to run `npm install`.

## Build

There is no build step. The project is plain JavaScript that runs directly on Node.js.

## Run

```sh
git clone <repository-url>
cd OutboxPattern
npm start
```

Open <http://localhost:3000> in your browser.

To use a different port, set `PORT`:

```sh
# macOS / Linux
PORT=8080 npm start
```

```powershell
# Windows PowerShell
$env:PORT = 8080; npm start
```

## Try it

- **Place order**: the normal flow. The order and outbox rows commit together, the relay publishes the event, and the consumer processes it.
- **Place order + crash before commit**: the transaction rolls back. No order, no event, nothing published.
- **Kafka: UP / DOWN**: simulates a broker outage. Outbox rows stay `PENDING` and are retried in order once Kafka is back up.
- **Speed**: changes how fast the animation plays.

## Test

```sh
npm test
```

## How it works

1. `OrderService` inserts the `orders` row and the `outbox` row in a single SQLite transaction. It never calls Kafka.
2. `OutboxRelay` polls the `outbox` table for unpublished rows, sends them to the broker, and marks them published.
3. `InMemoryBroker` stands in for Kafka (topic `orders`).
4. `OrderConsumer` is idempotent, because delivery is at-least-once.

See [docs/REQUIREMENTS.md](docs/REQUIREMENTS.md) for the full specification.

## Project structure

```text
src/      application code (DB, order service, relay, broker, consumer, HTTP server)
public/   web page and canvas animation
test/     unit and HTTP tests
docs/     requirements
```
