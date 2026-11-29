/**
 * Idempotent downstream consumer: the relay guarantees at-least-once delivery,
 * so duplicates are possible and are skipped by order id.
 */
export class OrderConsumer {
  constructor(bus) {
    this.bus = bus;
    this.processed = new Set();
    this.duplicates = 0;
  }

  handle = ({ key, value, offset }) => {
    const event = JSON.parse(value);
    if (this.processed.has(key)) {
      this.duplicates++;
      this.bus.emit('step', { type: 'consumer.duplicate', orderId: event.orderId, offset });
      return;
    }
    this.processed.add(key);
    this.bus.emit('step', { type: 'consumer.received', orderId: event.orderId, offset });
  };
}
