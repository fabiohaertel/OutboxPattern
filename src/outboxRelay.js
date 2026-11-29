/**
 * Message relay: polls the outbox table for unpublished rows, sends them to the
 * broker, and marks them published. If the broker is down the rows stay pending
 * and are retried on the next poll, so no event is ever lost (at-least-once).
 */
export class OutboxRelay {
  /**
   * @param {import('node:sqlite').DatabaseSync} db
   * @param {{ send: (msg: { topic: string, key: string, value: string }) => Promise<unknown> }} producer
   * @param {import('node:events').EventEmitter} bus
   * @param {{ intervalMs?: number, batchSize?: number }} [options]
   */
  constructor(db, producer, bus, { intervalMs = 1500, batchSize = 10 } = {}) {
    this.db = db;
    this.producer = producer;
    this.bus = bus;
    this.intervalMs = intervalMs;
    this.timer = null;
    this.running = false;

    this.selectPending = db.prepare(
      'SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT ?'
    );
    this.batchSize = batchSize;
    this.markPublished = db.prepare('UPDATE outbox SET published_at = ? WHERE id = ?');
    this.incrementAttempts = db.prepare('UPDATE outbox SET attempts = attempts + 1 WHERE id = ?');
  }

  /**
   * Runs a single poll cycle. Stops at the first failure so ordering is preserved.
   * @returns {Promise<{ published: number, failed: number }>}
   */
  async pollOnce() {
    if (this.running) return { published: 0, failed: 0 };
    this.running = true;
    try {
      const rows = this.selectPending.all(this.batchSize);
      this.bus.emit('step', { type: 'relay.poll', pending: rows.length });

      let published = 0;
      for (const row of rows) {
        this.bus.emit('step', { type: 'relay.picked', outboxId: row.id, orderId: row.aggregate_id });
        try {
          const { offset } = await this.producer.send({
            topic: row.topic,
            key: String(row.aggregate_id),
            value: row.payload,
          });
          // If the process crashes right here, the row is re-sent on restart.
          // That is why consumers must be idempotent.
          this.markPublished.run(new Date().toISOString(), row.id);
          published++;
          this.bus.emit('step', { type: 'relay.published', outboxId: row.id, orderId: row.aggregate_id, offset });
        } catch (err) {
          this.incrementAttempts.run(row.id);
          this.bus.emit('step', { type: 'relay.failed', outboxId: row.id, orderId: row.aggregate_id, reason: err.message });
          return { published, failed: 1 };
        }
      }
      return { published, failed: 0 };
    } finally {
      this.running = false;
    }
  }

  start() {
    if (this.timer) return;
    this.timer = setInterval(() => {
      this.pollOnce().catch((err) => this.bus.emit('step', { type: 'relay.error', reason: err.message }));
    }, this.intervalMs);
  }

  stop() {
    clearInterval(this.timer);
    this.timer = null;
  }
}
