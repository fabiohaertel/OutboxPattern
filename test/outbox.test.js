import { test } from 'node:test';
import assert from 'node:assert/strict';
import { setImmediate as tick } from 'node:timers/promises';
import { createApp } from '../src/app.js';
import { SimulatedDbFailure } from '../src/orderService.js';

const count = (db, table) => db.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get().n;
const pending = (db) => db.prepare('SELECT COUNT(*) AS n FROM outbox WHERE published_at IS NULL').get().n;

function recordSteps(app) {
  const steps = [];
  app.bus.on('step', (s) => steps.push(s.type));
  return steps;
}

test('createOrder writes the order and its outbox event in one transaction', () => {
  const app = createApp();
  const steps = recordSteps(app);

  const { orderId, outboxId } = app.orders.createOrder({ customer: 'Ada', amount: 10 });

  assert.equal(count(app.db, 'orders'), 1);
  assert.equal(count(app.db, 'outbox'), 1);
  const row = app.db.prepare('SELECT * FROM outbox WHERE id = ?').get(outboxId);
  assert.equal(row.aggregate_id, orderId);
  assert.equal(row.event_type, 'OrderCreated');
  assert.equal(row.published_at, null);
  assert.deepEqual(JSON.parse(row.payload), {
    orderId, customer: 'Ada', amount: 10, createdAt: JSON.parse(row.payload).createdAt,
  });
  assert.deepEqual(steps, ['tx.begin', 'tx.order.inserted', 'tx.outbox.inserted', 'tx.commit']);
});

test('a failure before commit rolls back both the order and the event', async () => {
  const app = createApp();
  const steps = recordSteps(app);

  assert.throws(
    () => app.orders.createOrder({ customer: 'Ada', amount: 10 }, { failBeforeCommit: true }),
    SimulatedDbFailure
  );

  assert.equal(count(app.db, 'orders'), 0);
  assert.equal(count(app.db, 'outbox'), 0);
  assert.deepEqual(steps, ['tx.begin', 'tx.order.inserted', 'tx.rollback']);

  await app.relay.pollOnce();
  assert.equal(app.broker.messages('orders').length, 0, 'nothing must reach Kafka');
});

test('createOrder rejects invalid input without touching the database', () => {
  const app = createApp();
  assert.throws(() => app.orders.createOrder({ customer: '', amount: 10 }), TypeError);
  assert.throws(() => app.orders.createOrder({ customer: 'Ada', amount: -1 }), TypeError);
  assert.throws(() => app.orders.createOrder({ customer: 'Ada', amount: NaN }), TypeError);
  assert.equal(count(app.db, 'orders'), 0);
});

test('relay publishes pending events and marks them published', async () => {
  const app = createApp();
  app.orders.createOrder({ customer: 'Ada', amount: 10 });
  app.orders.createOrder({ customer: 'Grace', amount: 20 });

  const result = await app.relay.pollOnce();
  await tick();

  assert.deepEqual(result, { published: 2, failed: 0 });
  assert.equal(pending(app.db), 0);
  const messages = app.broker.messages('orders');
  assert.deepEqual(messages.map((m) => JSON.parse(m.value).customer), ['Ada', 'Grace']);
  assert.equal(app.consumer.processed.size, 2);
});

test('when Kafka is down, orders still commit and events are retried later', async () => {
  const app = createApp();
  app.broker.setAvailable(false);
  app.orders.createOrder({ customer: 'Ada', amount: 10 });
  app.orders.createOrder({ customer: 'Grace', amount: 20 });

  const failed = await app.relay.pollOnce();
  assert.deepEqual(failed, { published: 0, failed: 1 });
  assert.equal(count(app.db, 'orders'), 2);
  assert.equal(pending(app.db), 2);
  assert.equal(app.db.prepare('SELECT attempts FROM outbox WHERE id = 1').get().attempts, 1);

  app.broker.setAvailable(true);
  const recovered = await app.relay.pollOnce();
  assert.deepEqual(recovered, { published: 2, failed: 0 });
  assert.equal(pending(app.db), 0);
  assert.deepEqual(
    app.broker.messages('orders').map((m) => JSON.parse(m.value).customer),
    ['Ada', 'Grace'],
    'events keep their original order'
  );
});

test('consumer ignores duplicate deliveries (at-least-once safety)', async () => {
  const app = createApp();
  const { orderId } = app.orders.createOrder({ customer: 'Ada', amount: 10 });
  const payload = app.db.prepare('SELECT payload FROM outbox').get().payload;

  await app.broker.send({ topic: 'orders', key: String(orderId), value: payload });
  await app.broker.send({ topic: 'orders', key: String(orderId), value: payload });
  await tick();

  assert.equal(app.consumer.processed.size, 1);
  assert.equal(app.consumer.duplicates, 1);
});

test('overlapping polls do not publish the same row twice', async () => {
  const app = createApp();
  app.orders.createOrder({ customer: 'Ada', amount: 10 });

  await Promise.all([app.relay.pollOnce(), app.relay.pollOnce()]);
  assert.equal(app.broker.messages('orders').length, 1);
});
