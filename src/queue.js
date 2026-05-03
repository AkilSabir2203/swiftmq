import { randomUUID } from 'node:crypto';
import { getRedis, closeRedis } from './redis.js';

function sleep(ms) {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

function normalizeMessagePayload(message) {
  if (message === null || message === undefined) {
    return null;
  }

  return JSON.stringify(message);
}

function parseStreamFields(fields) {
  const parsed = {};

  for (let index = 0; index < fields.length; index += 2) {
    const key = fields[index];
    const value = fields[index + 1];

    if (key !== undefined) {
      parsed[key] = value;
    }
  }

  return parsed;
}

function parseStreamMessage(item) {
  const [id, fields] = item;
  const payload = parseStreamFields(fields);

  if (typeof payload.message === 'string') {
    try {
      payload.message = JSON.parse(payload.message);
    } catch {
      // Keep the original string when the payload is not valid JSON.
    }
  }

  return {
    id,
    ...payload
  };
}

/**
 * Encapsulates Redis Stream operations for SwiftMQ.
 */
export class Queue {
  /**
   * Creates a new Queue instance.
   */
  constructor() {
    this.redis = getRedis();
    this.activeSubscriptions = new Set();
  }

  /**
   * Publishes a message to a Redis stream.
   * @param {string} stream - Redis stream name.
   * @param {unknown} message - Message payload to serialize and publish.
   * @returns {Promise<string>} The created stream entry ID.
   */
  async publish(stream, message) {
    const payload = normalizeMessagePayload(message);

    if (payload === null) {
      throw new Error('Cannot publish an empty message.');
    }

    return this.redis.xadd(stream, '*', 'message', payload);
  }

  async ensureGroup(stream, group) {
    try {
      await this.redis.xgroup('CREATE', stream, group, '$', 'MKSTREAM');
    } catch (error) {
      if (error && typeof error.message === 'string' && error.message.includes('BUSYGROUP')) {
        return;
      }

      throw error;
    }
  }

  async readBatch(stream, group, consumer) {
    return this.redis.xreadgroup(
      'GROUP',
      group,
      consumer,
      'COUNT',
      10,
      'BLOCK',
      1000,
      'STREAMS',
      stream,
      '>'
    );
  }

  async processMessage(stream, group, handler, item) {
    const parsedMessage = parseStreamMessage(item);

    try {
      await handler(parsedMessage);
      await this.redis.xack(stream, group, parsedMessage.id);
    } catch (error) {
      console.error('[swiftmq][queue] message processing failed', error);
    }
  }

  /**
   * Subscribes to a Redis stream using a consumer group.
   * @param {string} stream - Redis stream name.
   * @param {string} group - Consumer group name.
   * @param {string} consumer - Consumer name.
   * @param {(message: object) => Promise<void>|void} handler - Message handler invoked per item.
   * @returns {Promise<void>} Resolves when the subscription stops.
   */
  async subscribe(stream, group, consumer, handler) {
    await this.ensureGroup(stream, group);

    const subscriptionKey = `${stream}:${group}:${consumer}`;
    this.activeSubscriptions.add(subscriptionKey);

    try {
      while (this.activeSubscriptions.has(subscriptionKey)) {
        try {
          const response = await this.readBatch(stream, group, consumer);

          if (!response || response.length === 0) {
            await sleep(0);
            continue;
          }

          const [, items] = response[0];

          for (const item of items) {
            await this.processMessage(stream, group, handler, item);
          }
        } catch (error) {
          console.error('[swiftmq][queue] subscribe loop error', error);
          await sleep(1000);
        }
      }
    } finally {
      this.activeSubscriptions.delete(subscriptionKey);
    }
  }

  /**
   * Stops a running subscription loop.
   * @param {string} stream - Redis stream name.
   * @param {string} group - Consumer group name.
   * @param {string} consumer - Consumer name.
   */
  unsubscribe(stream, group, consumer) {
    this.activeSubscriptions.delete(`${stream}:${group}:${consumer}`);
  }

  /**
   * Shuts down the Redis connection used by this queue.
   * @returns {Promise<void>} Resolves after shutdown completes.
   */
  async shutdown() {
    this.activeSubscriptions.clear();
    await closeRedis();
  }
}

/**
 * Generates a unique consumer name for subscriptions.
 * @returns {string} A unique consumer identifier.
 */
export function createConsumerName() {
  return `consumer-${Date.now()}-${randomUUID()}`;
}
