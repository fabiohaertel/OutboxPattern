import { EventEmitter } from 'node:events';
import { createDatabase } from './db.js';
import { OrderService, ORDERS_TOPIC } from './orderService.js';
import { InMemoryBroker } from './broker.js';
import { OutboxRelay } from './outboxRelay.js';
import { OrderConsumer } from './consumer.js';

/**
 * Wires the pieces together. Returns plain objects so tests and the server share it.
 * @param {{ relayIntervalMs?: number }} [options]
 */
export function createApp({ relayIntervalMs = 1500 } = {}) {
  const bus = new EventEmitter();
  const db = createDatabase();
  const broker = new InMemoryBroker();
  const orders = new OrderService(db, bus);
  const relay = new OutboxRelay(db, broker, bus, { intervalMs: relayIntervalMs });
  const consumer = new OrderConsumer(bus);
  broker.subscribe(ORDERS_TOPIC, consumer.handle);

  const state = () => ({
    orders: db.prepare('SELECT * FROM orders ORDER BY id DESC LIMIT 20').all(),
    outbox: db.prepare('SELECT * FROM outbox ORDER BY id DESC LIMIT 20').all(),
    kafka: broker.messages(ORDERS_TOPIC).slice(-20).reverse(),
    brokerAvailable: broker.available,
    consumed: consumer.processed.size,
  });

  return { bus, db, broker, orders, relay, consumer, state };
}
