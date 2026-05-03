/**
 * Basic example demonstrating swiftmq publish/subscribe API
 */

import MQ from '../src/index.js';

const mq = new MQ();

async function main() {
  // Set up graceful shutdown
  const shutdown = async () => {
    console.log('\nShutting down...');
    await mq.shutdown();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  // Subscribe to 'orders' queue before publishing
  const subscriber = mq.subscribe('orders', async (message) => {
    console.log('[subscriber] received order:', message);
  });

  // Give subscriber time to set up consumer group
  await new Promise((r) => setTimeout(r, 500));

  // Publish some messages
  const orders = [
    { orderId: 'ORD-001', item: 'Laptop', qty: 1, price: 999.99 },
    { orderId: 'ORD-002', item: 'Mouse', qty: 5, price: 29.99 },
    { orderId: 'ORD-003', item: 'Keyboard', qty: 2, price: 79.99 }
  ];

  for (const order of orders) {
    const msgId = await mq.publish('orders', order);
    console.log('[publisher] published:', order.orderId, 'msg-id:', msgId);
  }

  console.log('[publisher] waiting for messages to be processed...');
  await new Promise((r) => setTimeout(r, 2000));

  await shutdown();
}

main().catch((err) => {
  console.error('[example] fatal error:', err);
  process.exit(1);
});
