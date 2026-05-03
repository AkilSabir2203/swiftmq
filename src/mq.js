import { Queue, createConsumerName } from './queue.js';

/**
 * High-level MQ facade for SwiftMQ users.
 */
export class MQ {
  /**
   * Creates a new MQ instance.
   */
  constructor(options = {}) {
    this.queue = options.queue ?? new Queue();
    this.defaultGroup = options.defaultGroup ?? 'default-group';
  }

  /**
   * Publishes a message to a queue.
   * @param {string} queueName - Queue name mapped to a Redis stream.
   * @param {unknown} message - Message payload.
   * @returns {Promise<string>} The created stream entry ID.
   */
  async publish(queueName, message) {
    return this.queue.publish(queueName, message);
  }

  /**
   * Subscribes to a queue with a default consumer group and unique consumer name.
   * @param {string} queueName - Queue name mapped to a Redis stream.
   * @param {(message: object) => Promise<void>|void} handler - Message handler invoked per item.
   * @param {object} [options] - Optional subscription settings.
   * @param {string} [options.group] - Consumer group name.
   * @returns {Promise<void>} Resolves when the subscription stops.
   */
  async subscribe(queueName, handler, options = {}) {
    const group = options.group ?? this.defaultGroup;
    const consumer = options.consumer ?? createConsumerName();

    return this.queue.subscribe(queueName, group, consumer, handler);
  }

  /**
   * Stops all queue activity and closes shared connections.
   * @returns {Promise<void>} Resolves after shutdown completes.
   */
  async shutdown() {
    await this.queue.shutdown();
  }
}
