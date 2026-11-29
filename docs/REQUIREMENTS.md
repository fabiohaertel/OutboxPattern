# REQUIREMENTS.md

## Outbox Pattern

The Outbox Pattern will guarantee that the DB write and Kafka event will be atomically written (either both or none).

### UI Requirements

A simple webpage with an animation that shows the Outbox Pattern in action.
Use HTML5 Canvas for the animation.

- The canvas shows the Order Service, the Database (with the `orders` and `outbox`
  tables), the Outbox Relay, Kafka (topic `orders`, partition 0) and a Consumer,
  connected by arrows in the order data flows.
- Each step is animated as a token moving between components, and the diagram's
  tables, Kafka log and consumer count update when the token arrives.
- The transaction boundary is drawn around both tables: blue while open, green on
  commit, red on rollback. Uncommitted rows are faded until commit.
- Outbox rows show their status: `UNCOMMITTED`, `PENDING` (with retry count) or `SENT`.
- When Kafka is down, the Kafka box is marked `BROKER DOWN` and failed sends bounce back.
- Controls:
  - Customer name and amount inputs.
  - **Place order** — normal flow.
  - **Place order + crash before commit** — simulates a failure inside the transaction.
  - **Kafka: UP / DOWN** toggle — simulates a broker outage.
  - **Speed** slider for the animation.
- An event log lists each step as it is animated.
- Steps play in order, one at a time; a large backlog plays faster so the
  animation catches up.
- The page supports light and dark mode and scales to the window width.

### Functional Requirements

#### Atomic write

- Creating an order inserts the `orders` row and an `OrderCreated` row in the `outbox`
  table in **one local database transaction**.
- The order service never publishes to Kafka directly.
- If anything fails before commit, the transaction is rolled back: neither the order
  nor the event exists, and nothing is published.
- Invalid input (empty customer, non-positive or non-numeric amount) is rejected
  without touching the database.

#### Outbox relay

- A relay polls the `outbox` table (every 1.5 s by default) for rows where
  `published_at` is null, oldest first, in batches of up to 10.
- Each row is sent to Kafka with the order id as the message key; on success the row's
  `published_at` is set.
- On a send failure the row's `attempts` counter is incremented, it stays pending, and
  the batch stops so events keep their original order. The row is retried on the next poll.
- Overlapping polls must not publish the same row twice.

#### Delivery guarantees

- Delivery to Kafka is **at-least-once**: a crash between sending and marking a row
  published can cause a resend.
- The consumer is idempotent: it processes each order id once and counts and skips
  duplicates.

#### Kafka

- Kafka is simulated in memory (topic `orders`) behind a producer-style
  `send({ topic, key, value })` interface, so a real Kafka client can replace it later.
- The broker can be switched unavailable/available at runtime to simulate an outage.
- Messages are delivered to subscribers asynchronously, after the producer gets its ack.

#### HTTP API

| Method | Path          | Purpose                                                                                        |
| ------ | ------------- | ---------------------------------------------------------------------------------------------- |
| GET    | `/`           | Serves the webpage (static files from `public/`, no path traversal).                           |
| GET    | `/api/state`  | Latest 20 orders, outbox rows and Kafka messages; broker status; consumed count.               |
| GET    | `/api/events` | Server-Sent Events stream of every step, used to drive the animation.                          |
| POST   | `/api/orders` | `{ customer, amount, failBeforeCommit? }` → `201` committed, `400` invalid, `500` rolled back. |
| POST   | `/api/broker` | `{ available }` → sets the simulated broker status.                                            |

#### Non-functional

- Node.js >= 22.13 and JavaScript only, with no runtime dependencies (uses the
  built-in `node:sqlite`, in-memory database).
- Automated tests (`node:test`) cover atomic commit, rollback, input validation, relay
  publishing, broker outage and recovery with ordering, duplicate handling,
  overlapping polls, and the HTTP API.
