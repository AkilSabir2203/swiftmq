import Redis from 'ioredis';

let redisInstance = null;

function createRedisOptions(url) {
  const options = {
    lazyConnect: false,
    maxRetriesPerRequest: null,
    enableReadyCheck: true,
    retryStrategy(times) {
      return Math.min(times * 100, 2000);
    }
  };

  if (url.startsWith('rediss://')) {
    options.tls = {
      rejectUnauthorized: false
    };
  }

  return options;
}

function logConnectionEvent(event, details) {
  const suffix = details ? ` ${details}` : '';
  console.info(`[swiftmq][redis] ${event}${suffix}`);
}

/**
 * Returns a shared Redis client instance.
 * @returns {Redis} The singleton Redis client.
 */
export function getRedis() {
  if (redisInstance) {
    return redisInstance;
  }

  const url = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
  const options = createRedisOptions(url);

  redisInstance = new Redis(url, options);

  redisInstance.on('connect', () => logConnectionEvent('connected', url));
  redisInstance.on('ready', () => logConnectionEvent('ready'));
  redisInstance.on('close', () => logConnectionEvent('closed'));
  redisInstance.on('reconnecting', (delay) => logConnectionEvent('reconnecting', `in ${delay}ms`));
  redisInstance.on('error', (error) => {
    console.error('[swiftmq][redis] error', error);
  });

  return redisInstance;
}

/**
 * Closes the shared Redis client gracefully.
 * @returns {Promise<void>} Resolves after the client disconnects.
 */
export async function closeRedis() {
  if (!redisInstance) {
    return;
  }

  const client = redisInstance;
  redisInstance = null;

  try {
    await client.quit();
  } catch (error) {
    console.warn('[swiftmq][redis] graceful shutdown failed, forcing disconnect', error);
    client.disconnect();
  }
}
