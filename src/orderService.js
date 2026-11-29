import { inTransaction } from './db.js';

export const ORDERS_TOPIC = 'orders';

export class SimulatedDbFailure extends Error {
  constructor() {
    super('Simulated crash after the order insert, before commit');
    this.name = 'SimulatedDbFailure';
  }
}

/**
 * Writes business data and its event in the SAME local transaction.
 * The service never talks to Kafka directly: that is the whole point of the pattern.
 */
export class OrderService {
  /**
   * @param {import('node:sqlite').DatabaseSync} db
   * @param {import('node:events').EventEmitter} bus  receives step events for the UI
   */
  constructor(db, bus) {
    this.db = db;
    this.bus = bus;
    this.insertOrder = db.prepare(
      'INSERT INTO orders (customer, amount, created_at) VALUES (?, ?, ?)'
    );
    this.insertOutbox = db.prepare(
      `INSERT INTO outbox (aggregate_type, aggregate_id, event_type, topic, payload, created_at)
       VALUES ('order', ?, 'OrderCreated', ?, ?, ?)`
    );
  }

  /**
   * @param {{ customer: string, amount: number }} order
   * @param {{ failBeforeCommit?: boolean }} [options]
   * @returns {{ orderId: number, outboxId: number }}
   */
  createOrder({ customer, amount }, { failBeforeCommit = false } = {}) {
    if (typeof customer !== 'string' || customer.trim() === '') {
      throw new TypeError('customer must be a non-empty string');
    }
    if (!Number.isFinite(amount) || amount <= 0) {
      throw new TypeError('amount must be a positive number');
    }

    const now = new Date().toISOString();
    this.bus.emit('step', { type: 'tx.begin', customer, amount });

    try {
      const result = inTransaction(this.db, () => {
        const orderId = Number(this.insertOrder.run(customer, amount, now).lastInsertRowid);
        this.bus.emit('step', { type: 'tx.order.inserted', orderId });

        if (failBeforeCommit) throw new SimulatedDbFailure();

        const payload = JSON.stringify({ orderId, customer, amount, createdAt: now });
        const outboxId = Number(
          this.insertOutbox.run(orderId, ORDERS_TOPIC, payload, now).lastInsertRowid
        );
        this.bus.emit('step', { type: 'tx.outbox.inserted', orderId, outboxId });
        return { orderId, outboxId };
      });

      this.bus.emit('step', { type: 'tx.commit', ...result });
      return result;
    } catch (err) {
      this.bus.emit('step', { type: 'tx.rollback', reason: err.message });
      throw err;
    }
  }
}
