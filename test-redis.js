import 'dotenv/config.js';
import { Redis } from '@upstash/redis';

const redis = new Redis({
  url: process.env.UPSTASH_REDIS_REST_URL,
  token: process.env.UPSTASH_REDIS_REST_TOKEN,
});

async function runTest() {
  try {
    console.log("Testing connection...");

    // 1. Push a test message
    const testMessage = { flightId: "AI-123", status: "delayed" };
    await redis.rpush('test-queue', JSON.stringify(testMessage));
    console.log("Successfully pushed to 'test-queue'");

    // 2. Retrieve the message
    const msg = await redis.lpop('test-queue');
    if (msg) {
      console.log("Successfully popped from 'test-queue':", msg);
    } else {
      console.log("No message found in test-queue");
    }

  } catch (error) {
    console.error("Test failed! Details:", error.message);
  }
}

runTest();