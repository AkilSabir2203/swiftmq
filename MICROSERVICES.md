# SwiftMQ in Microservices - Step-by-Step Guide

This guide walks through how to use SwiftMQ to build a distributed microservices application with event-driven communication.

## Overview: E-Commerce Microservices Example

We'll build a simplified e-commerce system with these services:
- **Order Service**: Creates orders and publishes `order.created` events
- **Payment Service**: Listens for orders and publishes `payment.processed` events
- **Inventory Service**: Listens for orders and publishes `inventory.reserved` events
- **Notification Service**: Listens for various events and sends notifications

```
┌──────────────────┐
│ Order Service    │
│  (Publisher)     │
└────────┬─────────┘
         │ publishes: order.created
         │
    ┌────▼─────────────────────────────┐
    │  Redis Streams (swiftmq)          │
    │  order-events, payment-events,    │
    │  inventory-events, notify-events  │
    └────┬─────────────────────────────┘
         │
    ┌────┴─────────────────────────────┐
    │                                   │
 ┌──▼──────────────┐  ┌──────────────┐ │  ┌──────────────┐
 │ Payment Service │  │ Inventory Sv │ │  │ Notification │
 │ (Subscriber)    │  │ (Subscriber) │ │  │  (Subscriber)│
 └─────────────────┘  └──────────────┘ │  └──────────────┘
                                        │
                          (all subscribe to events)
```

---

## Step 1: Install SwiftMQ

```bash
npm install swiftmq
```

Or if you're using Upstash Redis (cloud), ensure your `.env` has:
```env
UPSTASH_REDIS_REST_URL=https://your-upstash-url
UPSTASH_REDIS_REST_TOKEN=your-token
```

Or for local Redis:
```env
REDIS_URL=redis://localhost:6379
```

---

## Step 2: Create Your First Service - Order Service

**File: `services/order-service.js`**

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

/**
 * Order Service - Creates orders and publishes events
 */
async function createOrder(orderId, customerId, items, amount) {
  const orderData = {
    orderId,
    customerId,
    items,
    amount,
    status: 'created',
    createdAt: new Date().toISOString()
  };

  try {
    // Publish the order.created event
    const msgId = await mq.publish('order-events', {
      type: 'order.created',
      payload: orderData
    });

    console.log(`✓ Order ${orderId} created and published (msg: ${msgId})`);
    return { success: true, orderId, msgId };
  } catch (error) {
    console.error(`✗ Failed to create order ${orderId}:`, error.message);
    return { success: false, error: error.message };
  }
}

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log('\nShutting down Order Service...');
  await mq.shutdown();
  process.exit(0);
});

// Example: Create some orders
(async () => {
  console.log('Order Service started...\n');

  await createOrder('ORD-001', 'CUST-101', ['Laptop'], 999.99);
  await createOrder('ORD-002', 'CUST-102', ['Mouse', 'Keyboard'], 79.98);
  await createOrder('ORD-003', 'CUST-103', ['Monitor'], 299.99);

  console.log('\nWaiting for shutdown signal (Ctrl+C)...');
})();
```

**Run it:**
```bash
node services/order-service.js
```

---

## Step 3: Create Second Service - Payment Service

**File: `services/payment-service.js`**

This service subscribes to order events and processes payments.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

/**
 * Payment Service - Listens for order.created events
 * and processes payments
 */
async function startPaymentService() {
  console.log('Payment Service started. Waiting for orders...\n');

  // Subscribe to order-events
  await mq.subscribe('order-events', async (message) => {
    if (message.type !== 'order.created') {
      console.log(`[Payment] Ignoring event type: ${message.type}`);
      return;
    }

    const { orderId, amount, customerId } = message.payload;

    console.log(`[Payment] Processing payment for order ${orderId}...`);

    // Simulate payment processing
    await new Promise((r) => setTimeout(r, 1000));

    // Publish payment.processed event
    const paymentEvent = {
      type: 'payment.processed',
      payload: {
        orderId,
        customerId,
        amount,
        paymentId: `PAY-${Date.now()}`,
        status: 'paid',
        processedAt: new Date().toISOString()
      }
    };

    await mq.publish('payment-events', paymentEvent);

    console.log(`[Payment] ✓ Payment processed for order ${orderId}\n`);
  }, {
    group: 'payment-service-group',
    consumer: `payment-worker-${process.env.WORKER_ID || '1'}`
  });
}

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log('\nShutting down Payment Service...');
  await mq.shutdown();
  process.exit(0);
});

startPaymentService().catch((err) => {
  console.error('Payment Service error:', err);
  process.exit(1);
});
```

**Run it (in another terminal):**
```bash
node services/payment-service.js
```

---

## Step 4: Create Third Service - Inventory Service

**File: `services/inventory-service.js`**

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

async function startInventoryService() {
  console.log('Inventory Service started. Waiting for orders...\n');

  await mq.subscribe('order-events', async (message) => {
    if (message.type !== 'order.created') return;

    const { orderId, items } = message.payload;

    console.log(`[Inventory] Reserving items for order ${orderId}: ${items.join(', ')}`);

    // Simulate inventory check
    await new Promise((r) => setTimeout(r, 800));

    // Publish inventory.reserved event
    const inventoryEvent = {
      type: 'inventory.reserved',
      payload: {
        orderId,
        items,
        reservationId: `RES-${Date.now()}`,
        status: 'reserved',
        reservedAt: new Date().toISOString()
      }
    };

    await mq.publish('inventory-events', inventoryEvent);

    console.log(`[Inventory] ✓ Items reserved for order ${orderId}\n`);
  }, {
    group: 'inventory-service-group',
    consumer: `inventory-worker-${process.env.WORKER_ID || '1'}`
  });
}

process.on('SIGINT', async () => {
  console.log('\nShutting down Inventory Service...');
  await mq.shutdown();
  process.exit(0);
});

startInventoryService().catch((err) => {
  console.error('Inventory Service error:', err);
  process.exit(1);
});
```

**Run it:**
```bash
node services/inventory-service.js
```

---

## Step 5: Create Final Service - Notification Service

**File: `services/notification-service.js`**

This service listens to multiple event queues and sends notifications.

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

async function sendEmail(to, subject, body) {
  console.log(`[Email] Sending to ${to}: ${subject}`);
  // In real app: call email provider API
}

async function startNotificationService() {
  console.log('Notification Service started. Listening for all events...\n');

  // Listen for order creation
  mq.subscribe('order-events', async (message) => {
    if (message.type === 'order.created') {
      const { customerId, orderId, amount } = message.payload;
      await sendEmail(
        `customer-${customerId}@example.com`,
        'Order Confirmation',
        `Your order ${orderId} for $${amount} has been received.`
      );
      console.log(`[Notification] ✓ Order confirmation sent\n`);
    }
  }, { group: 'notification-group', consumer: 'order-notifier' });

  // Listen for payments
  mq.subscribe('payment-events', async (message) => {
    if (message.type === 'payment.processed') {
      const { orderId, customerId, paymentId } = message.payload;
      await sendEmail(
        `customer-${customerId}@example.com`,
        'Payment Received',
        `Payment ${paymentId} for order ${orderId} has been processed.`
      );
      console.log(`[Notification] ✓ Payment confirmation sent\n`);
    }
  }, { group: 'notification-group', consumer: 'payment-notifier' });

  // Listen for inventory
  mq.subscribe('inventory-events', async (message) => {
    if (message.type === 'inventory.reserved') {
      const { orderId, customerId } = message.payload;
      await sendEmail(
        `customer-${customerId}@example.com`,
        'Order Confirmed & Shipping Soon',
        `Your order ${orderId} items are reserved and shipping soon.`
      );
      console.log(`[Notification] ✓ Shipping notification sent\n`);
    }
  }, { group: 'notification-group', consumer: 'inventory-notifier' });
}

process.on('SIGINT', async () => {
  console.log('\nShutting down Notification Service...');
  await mq.shutdown();
  process.exit(0);
});

startNotificationService().catch((err) => {
  console.error('Notification Service error:', err);
  process.exit(1);
});
```

**Run it:**
```bash
node services/notification-service.js
```

---

## Step 6: Run the Complete Microservices System

Open **4 separate terminals** and run in order:

**Terminal 1 - Notification Service** (listens to all events):
```bash
node services/notification-service.js
```

**Terminal 2 - Payment Service** (listens to orders, publishes payments):
```bash
node services/payment-service.js
```

**Terminal 3 - Inventory Service** (listens to orders, publishes inventory):
```bash
node services/inventory-service.js
```

**Terminal 4 - Order Service** (publishes orders):
```bash
node services/order-service.js
```

---

## Expected Output Flow

When everything is running:

```
Order Service creates orders:
✓ Order ORD-001 created and published

Payment Service processes:
[Payment] Processing payment for order ORD-001...
[Payment] ✓ Payment processed for order ORD-001

Inventory Service reserves:
[Inventory] Reserving items for order ORD-001...
[Inventory] ✓ Items reserved for order ORD-001

Notification Service sends notifications:
[Email] Sending to customer-CUST-101@example.com: Order Confirmation
[Notification] ✓ Order confirmation sent
[Email] Sending to customer-CUST-101@example.com: Payment Received
[Notification] ✓ Payment confirmation sent
[Email] Sending to customer-CUST-101@example.com: Order Confirmed & Shipping Soon
[Notification] ✓ Shipping notification sent
```

---

## Advanced Patterns

### Pattern 1: Service-to-Service Request/Response

```javascript
// Order Service publishes a request
await mq.publish('price-check-requests', {
  type: 'price.check',
  correlationId: 'REQ-001',
  productId: 'PROD-123',
  replyTo: 'order-service-replies'
});

// Price Service listens and replies
mq.subscribe('price-check-requests', async (message) => {
  const { correlationId, productId } = message;
  const price = await fetchPrice(productId);
  
  // Reply back to original sender
  await mq.publish('order-service-replies', {
    correlationId,
    price,
    timestamp: new Date().toISOString()
  });
});
```

### Pattern 2: Saga Pattern (Distributed Transactions)

```javascript
// Order Service initiates saga
const msgId = await mq.publish('order-saga', {
  sagaId: 'SAGA-001',
  orderId: 'ORD-001',
  step: 'INITIATE'
});

// Each service completes a step and publishes next
// Payment Service
mq.subscribe('order-saga', async (msg) => {
  if (msg.step === 'INITIATE') {
    const result = await processPayment(msg.orderId);
    if (!result.success) {
      // Saga fails - publish compensating transaction
      await mq.publish('order-saga', { ...msg, step: 'ROLLBACK' });
    } else {
      // Proceed to next step
      await mq.publish('order-saga', { ...msg, step: 'RESERVE_INVENTORY' });
    }
  }
});
```

### Pattern 3: Service Scaling (Multiple Workers)

```bash
# Start multiple payment workers for parallel processing
WORKER_ID=1 node services/payment-service.js
WORKER_ID=2 node services/payment-service.js
WORKER_ID=3 node services/payment-service.js
```

Each worker uses the same consumer group but different consumer IDs. Redis Streams distributes messages among them automatically.

---

## Best Practices

### 1. **Use Meaningful Event Names**
```javascript
// ✓ Good
await mq.publish('order-events', {
  type: 'order.created',
  payload: { ... }
});

// ✗ Avoid
await mq.publish('event', { ... });
```

### 2. **Include Metadata in Events**
```javascript
const event = {
  type: 'order.created',
  correlationId: 'REQ-123',     // Track across services
  timestamp: new Date().toISOString(),
  version: 1,                    // For schema evolution
  payload: { ... }
};
```

### 3. **Idempotent Event Handlers**
```javascript
// If handler fails halfway, it retries. Make it idempotent!
mq.subscribe('orders', async (message) => {
  const { orderId } = message.payload;
  
  // Bad: might charge twice if it retries
  // await chargeCard(customerId, amount);
  
  // Good: check if already processed
  if (await isOrderProcessed(orderId)) return;
  
  await chargeCard(customerId, amount);
  await markOrderProcessed(orderId);
});
```

### 4. **Use Separate Event Queues**
```javascript
// Organize by domain/service
await mq.publish('order-events', event);        // For orders
await mq.publish('payment-events', event);      // For payments
await mq.publish('user-events', event);         // For users
```

### 5. **Graceful Shutdown**
```javascript
process.on('SIGINT', async () => {
  console.log('Gracefully shutting down...');
  
  // Wait for in-flight messages to complete
  // Stop accepting new messages
  await mq.shutdown();
  
  process.exit(0);
});
```

### 6. **Error Handling and Monitoring**
```javascript
mq.subscribe('orders', async (message) => {
  try {
    // Process message
    await processOrder(message);
  } catch (error) {
    // Log for monitoring/alerting
    console.error('Order processing failed:', {
      messageId: message.id,
      orderId: message.payload.orderId,
      error: error.message
    });
    
    // Message stays in queue for retry
    // Don't re-throw unless you want to fail the handler
  }
}, { group: 'order-group' });
```

---

## Testing Your Microservices

### Manual Testing

```bash
# Terminal 1: Start all services
node services/notification-service.js &
node services/payment-service.js &
node services/inventory-service.js &

# Terminal 2: Trigger orders
node services/order-service.js
```

### Automated Testing Example

**File: `test/integration.test.js`**

```javascript
import MQ from 'swiftmq';
import assert from 'assert';

describe('Order Microservices', () => {
  let mq;

  beforeEach(() => {
    mq = new MQ();
  });

  afterEach(async () => {
    await mq.shutdown();
  });

  it('should process a complete order flow', async () => {
    const results = [];

    // Collect events
    mq.subscribe('payment-events', (msg) => {
      results.push(msg.type);
    });

    // Publish order
    await mq.publish('order-events', {
      type: 'order.created',
      payload: { orderId: 'TEST-001' }
    });

    // Wait for processing
    await new Promise((r) => setTimeout(r, 2000));

    // Verify
    assert(results.includes('payment.processed'));
  });
});
```

---

## Deployment Checklist

- [ ] Set `REDIS_URL` or Upstash credentials in environment
- [ ] Use unique `WORKER_ID` for each service instance
- [ ] Implement health checks (ping Redis regularly)
- [ ] Set up monitoring for error logs
- [ ] Configure alerts for failed events
- [ ] Use process managers (PM2, Docker, Kubernetes)
- [ ] Test graceful shutdown behavior
- [ ] Document event schemas per service
- [ ] Plan consumer group management strategy

---

## Summary

**To build a microservices app with SwiftMQ:**

1. **Initialize MQ** in each service
2. **Publish domain events** from business logic
3. **Subscribe to events** that matter to your service
4. **Keep event handlers idempotent** (safe to retry)
5. **Use consumer groups** to manage message processing
6. **Scale horizontally** by running multiple workers
7. **Monitor and alert** on failures
8. **Implement graceful shutdown** for reliability

Happy building! 🚀
