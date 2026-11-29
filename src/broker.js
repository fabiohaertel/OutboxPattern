export class BrokerUnavailableError extends Error {
  constructor() {
    super('Kafka broker is unavailable');
    this.name = 'BrokerUnavailableError';
  }
}

/**
 * Minimal in-memory stand-in for a Kafka cluster.
 * It has the same shape a real producer wrapper would have (`send`), so it can be
 * swapped for e.g. a kafkajs producer without touching the relay.
 */
export class InMemoryBroker {
  constructor() {
    this.available = true;
    /** @type {Map<string, Array<{ offset: number, key: string, value: string }>>} */
    this.topics = new Map();
    /** @type {Map<string, Array<(message: object) => void>>} */
    this.subscribers = new Map();
  }

  setAvailable(available) {
    this.available = Boolean(available);
  }

  /**
   * @param {{ topic: string, key: string, value: string }} message
   * @returns {Promise<{ topic: string, offset: number }>}
   */
  async send({ topic, key, value }) {
    if (!this.available) throw new BrokerUnavailableError();

    const log = this.topics.get(topic) ?? [];
    this.topics.set(topic, log);
    const record = { offset: log.length, key, value };
    log.push(record);

    // Deliver asynchronously, like a real broker: the producer gets its ack first.
    for (const handler of this.subscribers.get(topic) ?? []) {
      setImmediate(() => handler({ topic, ...record }));
    }
    return { topic, offset: record.offset };
  }

  subscribe(topic, handler) {
    const handlers = this.subscribers.get(topic) ?? [];
    handlers.push(handler);
    this.subscribers.set(topic, handlers);
  }

  messages(topic) {
    return [...(this.topics.get(topic) ?? [])];
  }
}
