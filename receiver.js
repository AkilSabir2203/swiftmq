import 'dotenv/config.js';
import Redis from 'ioredis';
import { Redis as UpstashRedis } from '@upstash/redis';

const upstashUrl = process.env.UPSTASH_REDIS_REST_URL;
const upstashToken = process.env.UPSTASH_REDIS_REST_TOKEN;
const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';
const queueKey = 'simple-queue';

function createRedisClient() {
  if (upstashUrl && upstashToken) {
    return new UpstashRedis({ url: upstashUrl, token: upstashToken });
  }

  const client = new Redis(redisUrl, {
    maxRetriesPerRequest: null,
    enableReadyCheck: true,
    retryStrategy(times) {
      return Math.min(times * 100, 2000);
    }
  });

  client.on('connect', () => console.info('[receiver] connected to Redis'));
  client.on('error', (err) => console.error('[receiver] redis error', err && err.message ? err.message : err));

  return client;
}

function waitForReady(client, timeout = 5000) {
  return new Promise((resolve, reject) => {
    // Upstash client doesn't have event-based ready; attempt a ping
    if (client?.ping && typeof client.ping === 'function' && client.constructor?.name === 'Redis') {
      // ioredis instance
      if (client.status === 'ready') return resolve();

      const onReady = () => { cleanup(); resolve(); };
      const onError = (e) => { cleanup(); reject(e); };
      const onClose = () => { cleanup(); reject(new Error('connection closed before ready')); };

      const cleanup = () => {
        clearTimeout(timer);
        client.off('ready', onReady);
        client.off('error', onError);
        client.off('close', onClose);
      };

      client.on('ready', onReady);
      client.on('error', onError);
      client.on('close', onClose);

      const timer = setTimeout(() => { cleanup(); reject(new Error('timeout waiting for redis ready')); }, timeout);
      return;
    }

    // Fallback: try ping loop for upstash-like clients
    let done = false;
    const timer = setTimeout(() => {
      done = true;
      reject(new Error('timeout waiting for redis ready'));
    }, timeout);

    (async function tryPing() {
      while (!done) {
        try {
          await client.ping();
          clearTimeout(timer);
          done = true;
          return resolve();
        } catch (e) {
          await new Promise((r) => setTimeout(r, 250));
        }
      }
    })();
  });
}

async function main() {
  const redis = createRedisClient();

  try {
    try {
      await waitForReady(redis, 5000);
    } catch (err) {
      console.error('[receiver] cannot connect to redis:', err && err.message ? err.message : err);
      process.exitCode = 1;
      try { await redis.quit(); } catch { redis.disconnect(); }
      return;
    }

    console.info('[receiver] draining queue', queueKey);

    while (true) {
      const raw = await redis.lpop(queueKey);
      if (raw === null) break;

      let parsed = raw;
      try { parsed = JSON.parse(raw); } catch {}

      console.log('[receiver] popped:', parsed);
    }

    // Ensure queue is empty
    await redis.del(queueKey);
    console.info('[receiver] queue cleared and connection closing');
  } catch (error) {
    console.error('[receiver] unexpected error', error && error.message ? error.message : error);
    process.exitCode = 1;
  } finally {
    try {
      if (redis && typeof redis.quit === 'function') await redis.quit();
      else if (redis && typeof redis.disconnect === 'function') redis.disconnect();
      else if (redis && typeof redis.close === 'function') await redis.close();
    } catch (e) {
      // ignore
    }
  }
}

main().catch((e) => { console.error('[receiver] fatal', e); process.exit(1); });
