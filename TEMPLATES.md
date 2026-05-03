# SwiftMQ Code Templates

Ready-to-use code templates for common SwiftMQ patterns. Copy and adapt these to your needs.

---

## Table of Contents

1. [Basic Publisher](#basic-publisher)
2. [Basic Subscriber](#basic-subscriber)
3. [Multi-Event Subscriber](#multi-event-subscriber)
4. [Publisher with Error Handling](#publisher-with-error-handling)
5. [Subscriber with Error Handling](#subscriber-with-error-handling)
6. [Request-Response Pattern](#request-response-pattern)
7. [Saga Pattern (Distributed Transaction)](#saga-pattern-distributed-transaction)
8. [Competing Consumers (Scaled Service)](#competing-consumers-scaled-service)
9. [Event Aggregator](#event-aggregator)
10. [Dead Letter Queue](#dead-letter-queue)
11. [Testing Template](#testing-template)

---

## Basic Publisher

The simplest way to publish messages.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

async function publishOrder() {
  try {
    const msgId = await mq.publish('orders', {
      orderId: 'ORD-123',
      customerId: 'CUST-456',
      amount: 99.99,
      timestamp: new Date().toISOString()
    });
    
    console.log('Message published:', msgId);
  } catch (error) {
    console.error('Failed to publish:', error);
  } finally {
    await mq.shutdown();
  }
}

publishOrder();
```

---

## Basic Subscriber

Simple message listener.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

async function startListener() {
  console.log('Waiting for messages...');
  
  await mq.subscribe('orders', async (message) => {
    console.log('Received:', message);
    // Message is auto-acknowledged when handler completes
  });
}

process.on('SIGINT', async () => {
  await mq.shutdown();
  process.exit(0);
});

startListener();
```

---

## Multi-Event Subscriber

Listen to different event types in the same queue.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

const eventHandlers = {
  'order.created': async (payload) => {
    console.log('Order created:', payload.orderId);
    // Handle order creation
  },
  'order.cancelled': async (payload) => {
    console.log('Order cancelled:', payload.orderId);
    // Handle order cancellation
  },
  'order.shipped': async (payload) => {
    console.log('Order shipped:', payload.orderId);
    // Handle shipment
  }
};

async function startListener() {
  await mq.subscribe('order-events', async (message) => {
    const handler = eventHandlers[message.type];
    
    if (!handler) {
      console.warn('Unknown event type:', message.type);
      return;
    }
    
    await handler(message.payload);
  }, {
    group: 'order-processor-group'
  });
}

process.on('SIGINT', async () => {
  await mq.shutdown();
  process.exit(0);
});

startListener();
```

---

## Publisher with Error Handling

Publish with retry logic and detailed logging.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

async function publishWithRetry(queue, message, maxRetries = 3) {
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      const msgId = await mq.publish(queue, message);
      console.log(`✓ Published (attempt ${attempt}):`, msgId);
      return msgId;
    } catch (error) {
      console.error(`✗ Publish failed (attempt ${attempt}):`, error.message);
      
      if (attempt === maxRetries) {
        console.error('All retries exhausted');
        throw error;
      }
      
      // Exponential backoff
      const delay = Math.pow(2, attempt - 1) * 1000;
      console.log(`Retrying in ${delay}ms...`);
      await new Promise((r) => setTimeout(r, delay));
    }
  }
}

async function main() {
  try {
    await publishWithRetry('critical-events', {
      eventType: 'payment.processed',
      transactionId: 'TXN-789',
      amount: 299.99
    });
  } catch (error) {
    console.error('Failed to publish after retries');
    process.exitCode = 1;
  } finally {
    await mq.shutdown();
  }
}

main();
```

---

## Subscriber with Error Handling

Handle errors gracefully without losing messages.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

async function processMessage(message) {
  const startTime = Date.now();
  
  try {
    // Your business logic here
    console.log('Processing:', message);
    
    // Simulate processing
    await new Promise((r) => setTimeout(r, 500));
    
    const duration = Date.now() - startTime;
    console.log(`✓ Processed in ${duration}ms`);
    
  } catch (error) {
    // Log detailed error info
    console.error('Message processing failed:', {
      messageId: message.id,
      error: error.message,
      stack: error.stack,
      payload: message
    });
    
    // Don't re-throw: let message stay in queue for retry
    // Handler completion = acknowledgement
    // But you could optionally:
    // - Send to dead letter queue
    // - Increment retry counter
    // - Alert monitoring system
  }
}

async function startListener() {
  await mq.subscribe('tasks', processMessage, {
    group: 'task-processor-group',
    consumer: `worker-${process.env.WORKER_ID || '1'}`
  });
}

process.on('SIGINT', async () => {
  console.log('Shutting down gracefully...');
  await mq.shutdown();
  process.exit(0);
});

startListener().catch(console.error);
```

---

## Request-Response Pattern

Service A requests, Service B responds.

```javascript
// ============ SERVICE A (REQUESTER) ============
import MQ from 'swiftmq';

const mq = new MQ();

async function requestPriceCheck(productId) {
  const correlationId = `REQ-${Date.now()}`;
  const replyQueue = `reply-${correlationId}`;
  
  // Listen for reply
  const replyPromise = new Promise((resolve) => {
    mq.subscribe(replyQueue, (reply) => {
      resolve(reply);
    }, { group: `reply-group-${correlationId}` });
  });
  
  // Send request
  await mq.publish('price-requests', {
    type: 'price.check',
    correlationId,
    productId,
    replyTo: replyQueue
  });
  
  // Wait for response (with timeout)
  const response = await Promise.race([
    replyPromise,
    new Promise((_, reject) => 
      setTimeout(() => reject(new Error('Response timeout')), 5000)
    )
  ]);
  
  console.log('Price response:', response);
  return response;
}

// ============ SERVICE B (RESPONDER) ============

async function startPriceService() {
  await mq.subscribe('price-requests', async (message) => {
    if (message.type === 'price.check') {
      const { correlationId, productId, replyTo } = message;
      
      // Fetch price
      const price = await fetchProductPrice(productId);
      
      // Reply back
      await mq.publish(replyTo, {
        correlationId,
        price,
        timestamp: new Date().toISOString()
      });
    }
  }, { group: 'price-service-group' });
}

async function fetchProductPrice(productId) {
  // Simulate API call
  return Math.random() * 1000;
}
```

---

## Saga Pattern (Distributed Transaction)

Multi-step transaction with rollback support.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

// ============ ORCHESTRATOR (Order Service) ============

async function createOrderSaga(orderId, customerId, items, amount) {
  const sagaId = `SAGA-${Date.now()}`;
  
  // Step 1: Reserve Inventory
  await mq.publish('order-saga', {
    sagaId,
    orderId,
    step: 'RESERVE_INVENTORY',
    payload: { items }
  });
  
  console.log(`[Saga ${sagaId}] Started`);
}

// ============ INVENTORY SERVICE ============

async function startInventoryService() {
  await mq.subscribe('order-saga', async (message) => {
    if (message.step !== 'RESERVE_INVENTORY') return;
    
    const { sagaId, orderId, payload } = message;
    
    try {
      const reserved = await reserveInventory(payload.items);
      
      if (!reserved) {
        // Step failed: compensate
        await mq.publish('order-saga', {
          sagaId,
          orderId,
          step: 'ROLLBACK_INVENTORY'
        });
        return;
      }
      
      // Success: proceed to next step
      await mq.publish('order-saga', {
        sagaId,
        orderId,
        step: 'PROCESS_PAYMENT',
        payload: { amount: message.payload.amount }
      });
    } catch (error) {
      console.error(`[Saga ${sagaId}] Inventory failed:`, error.message);
      
      // Rollback
      await mq.publish('order-saga', {
        sagaId,
        orderId,
        step: 'ROLLBACK_ALL'
      });
    }
  }, { group: 'inventory-saga-group' });
}

// ============ PAYMENT SERVICE ============

async function startPaymentService() {
  await mq.subscribe('order-saga', async (message) => {
    if (message.step !== 'PROCESS_PAYMENT') return;
    
    const { sagaId, orderId, payload } = message;
    
    try {
      const paid = await processPayment(orderId, payload.amount);
      
      if (!paid) {
        // Rollback previous steps
        await mq.publish('order-saga', {
          sagaId,
          orderId,
          step: 'ROLLBACK_INVENTORY'
        });
        return;
      }
      
      // All done
      await mq.publish('order-saga', {
        sagaId,
        orderId,
        step: 'COMPLETE'
      });
      
      console.log(`[Saga ${sagaId}] Order complete`);
    } catch (error) {
      console.error(`[Saga ${sagaId}] Payment failed:`, error.message);
      
      await mq.publish('order-saga', {
        sagaId,
        orderId,
        step: 'ROLLBACK_ALL'
      });
    }
  }, { group: 'payment-saga-group' });
}

async function reserveInventory(items) {
  return true; // Stub
}

async function processPayment(orderId, amount) {
  return true; // Stub
}
```

---

## Competing Consumers (Scaled Service)

Multiple workers processing the same queue.

```javascript
import MQ from 'swiftmq';
import os from 'os';

const mq = new MQ();
const workerId = process.env.WORKER_ID || `${os.hostname()}-${process.pid}`;

async function processTask(message) {
  console.log(`[${workerId}] Processing:`, message);
  
  // Simulate work
  const duration = Math.random() * 2000;
  await new Promise((r) => setTimeout(r, duration));
  
  console.log(`[${workerId}] Completed in ${duration}ms`);
}

async function startWorker() {
  console.log(`[${workerId}] Starting...`);
  
  await mq.subscribe('tasks', processTask, {
    group: 'task-processors',      // Same group for all workers
    consumer: workerId              // Unique consumer per worker
  });
}

process.on('SIGINT', async () => {
  console.log(`[${workerId}] Shutting down...`);
  await mq.shutdown();
  process.exit(0);
});

startWorker().catch(console.error);
```

**Run multiple workers:**
```bash
WORKER_ID=worker-1 node worker.js
WORKER_ID=worker-2 node worker.js
WORKER_ID=worker-3 node worker.js
```

---

## Event Aggregator

Listen to events from multiple sources and aggregate.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

const aggregatedData = {
  ordersProcessed: 0,
  paymentsProcessed: 0,
  shipmentsProcessed: 0,
  lastUpdated: null
};

async function aggregateEvents() {
  // Listen to order events
  mq.subscribe('order-events', async (message) => {
    if (message.type === 'order.created') {
      aggregatedData.ordersProcessed++;
      aggregatedData.lastUpdated = new Date();
      logMetrics();
    }
  }, { group: 'metrics-aggregator', consumer: 'order-listener' });
  
  // Listen to payment events
  mq.subscribe('payment-events', async (message) => {
    if (message.type === 'payment.processed') {
      aggregatedData.paymentsProcessed++;
      aggregatedData.lastUpdated = new Date();
      logMetrics();
    }
  }, { group: 'metrics-aggregator', consumer: 'payment-listener' });
  
  // Listen to shipment events
  mq.subscribe('shipment-events', async (message) => {
    if (message.type === 'shipment.created') {
      aggregatedData.shipmentsProcessed++;
      aggregatedData.lastUpdated = new Date();
      logMetrics();
    }
  }, { group: 'metrics-aggregator', consumer: 'shipment-listener' });
}

function logMetrics() {
  console.log('=== Metrics ===');
  console.log('Orders:', aggregatedData.ordersProcessed);
  console.log('Payments:', aggregatedData.paymentsProcessed);
  console.log('Shipments:', aggregatedData.shipmentsProcessed);
  console.log('Updated:', aggregatedData.lastUpdated);
}

// Expose metrics endpoint (Express example)
import express from 'express';

const app = express();

app.get('/metrics', (req, res) => {
  res.json(aggregatedData);
});

process.on('SIGINT', async () => {
  await mq.shutdown();
  process.exit(0);
});

aggregateEvents();
app.listen(3000, () => console.log('Metrics server on :3000'));
```

---

## Dead Letter Queue

Handle failed messages that can't be processed.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();
const MAX_RETRIES = 3;

// Track retry counts (in production, use a database)
const retryCount = new Map();

async function processMessageWithDLQ(message) {
  const messageKey = message.id;
  const attempts = retryCount.get(messageKey) || 0;
  
  try {
    // Your business logic
    console.log(`Processing (attempt ${attempts + 1}):`, message);
    
    // Simulate failure
    if (Math.random() > 0.7) {
      throw new Error('Simulated processing error');
    }
    
    console.log('✓ Successfully processed');
    retryCount.delete(messageKey);
    
  } catch (error) {
    console.error('✗ Processing failed:', error.message);
    
    retryCount.set(messageKey, attempts + 1);
    
    if (attempts + 1 >= MAX_RETRIES) {
      // Send to dead letter queue
      console.error(`Moving to DLQ after ${MAX_RETRIES} attempts`);
      
      await mq.publish('dead-letter-queue', {
        originalQueue: 'critical-tasks',
        originalMessage: message,
        failureReason: error.message,
        attempts: attempts + 1,
        timestamp: new Date().toISOString()
      });
      
      retryCount.delete(messageKey);
    } else {
      console.log(`Will retry (${attempts + 1}/${MAX_RETRIES})`);
      // Don't ack: message stays in queue
      throw error;
    }
  }
}

async function processCriticalTasks() {
  await mq.subscribe('critical-tasks', processMessageWithDLQ, {
    group: 'critical-processors'
  });
}

// Monitor DLQ
async function monitorDLQ() {
  await mq.subscribe('dead-letter-queue', async (message) => {
    console.error('⚠️  DLQ Alert:', {
      originalQueue: message.originalQueue,
      messageId: message.originalMessage.id,
      reason: message.failureReason,
      attempts: message.attempts
    });
    
    // Alert admin, log to monitoring system, etc.
  }, { group: 'dlq-monitor' });
}

process.on('SIGINT', async () => {
  await mq.shutdown();
  process.exit(0);
});

processCriticalTasks();
monitorDLQ();
```

---

## Testing Template

Unit test for SwiftMQ-based service.

```javascript
import assert from 'assert';
import MQ from 'swiftmq';

describe('Order Service', () => {
  let mq;
  
  beforeEach(() => {
    mq = new MQ();
  });
  
  afterEach(async () => {
    await mq.shutdown();
  });
  
  it('should publish and receive order events', async () => {
    const receivedMessages = [];
    
    // Subscribe to capture messages
    const subscriber = mq.subscribe('orders', (msg) => {
      receivedMessages.push(msg);
    });
    
    // Give subscriber time to set up
    await new Promise((r) => setTimeout(r, 100));
    
    // Publish event
    await mq.publish('orders', {
      orderId: 'TEST-001',
      amount: 99.99
    });
    
    // Wait for processing
    await new Promise((r) => setTimeout(r, 500));
    
    // Verify
    assert.equal(receivedMessages.length, 1);
    assert.equal(receivedMessages[0].orderId, 'TEST-001');
    assert.equal(receivedMessages[0].amount, 99.99);
  });
  
  it('should handle multiple messages', async () => {
    const receivedMessages = [];
    
    mq.subscribe('orders', (msg) => {
      receivedMessages.push(msg);
    });
    
    await new Promise((r) => setTimeout(r, 100));
    
    // Publish multiple messages
    for (let i = 1; i <= 5; i++) {
      await mq.publish('orders', {
        orderId: `TEST-${i}`,
        amount: i * 10
      });
    }
    
    await new Promise((r) => setTimeout(r, 1000));
    
    assert.equal(receivedMessages.length, 5);
  });
  
  it('should filter by event type', async () => {
    const orderEvents = [];
    const paymentEvents = [];
    
    mq.subscribe('order-events', (msg) => {
      if (msg.type === 'order.created') {
        orderEvents.push(msg);
      }
    });
    
    mq.subscribe('payment-events', (msg) => {
      if (msg.type === 'payment.processed') {
        paymentEvents.push(msg);
      }
    });
    
    await new Promise((r) => setTimeout(r, 100));
    
    await mq.publish('order-events', {
      type: 'order.created',
      orderId: 'ORD-001'
    });
    
    await mq.publish('payment-events', {
      type: 'payment.processed',
      transactionId: 'TXN-001'
    });
    
    await new Promise((r) => setTimeout(r, 1000));
    
    assert.equal(orderEvents.length, 1);
    assert.equal(paymentEvents.length, 1);
  });
});
```

**Run tests:**
```bash
npm test -- test/order-service.test.js
```

---

## Tips for Using Templates

1. **Copy & Adapt**: Use these as starting points, modify for your use case
2. **Error Handling**: Always add try-catch blocks in production
3. **Logging**: Add meaningful logs for debugging and monitoring
4. **Consumer Groups**: Use consistent group names across instances
5. **Graceful Shutdown**: Always handle SIGINT/SIGTERM
6. **Idempotency**: Design handlers to be safely retried
7. **Monitoring**: Log metrics, errors, and processing times
8. **Testing**: Test both success and failure paths

---

## Common Patterns Summary

| Pattern | Use Case | Complexity |
|---------|----------|-----------|
| Basic Pub/Sub | Simple events | Low |
| Multi-Event | Different event types | Low |
| Request-Response | Synchronous queries | Medium |
| Saga | Distributed transactions | High |
| Competing Consumers | Horizontal scaling | Medium |
| Event Aggregator | Metrics & monitoring | Medium |
| Dead Letter Queue | Error handling | Medium |

---

Happy coding! 🚀
