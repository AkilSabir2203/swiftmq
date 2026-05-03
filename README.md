# swiftmq

A RabbitMQ-style message broker for Node.js built on Redis Streams. Provides a simple, intuitive API for pub/sub messaging with automatic consumer groups, durable processing, and message acknowledgements.

## Features

- **Simple API**: RabbitMQ-like `publish()` and `subscribe()` methods
- **Durable Processing**: Uses Redis Streams consumer groups for message acknowledgement
- **Automatic Management**: Automatically creates consumer groups and unique consumer IDs
- **Error Resilience**: Graceful error handling and connection management
- **JSON Serialization**: Automatic message serialization and deserialization
- **Production Ready**: Connection pooling, retry logic, and graceful shutdown

## Installation

```bash
npm install swiftmq
```

## Quick Start

```javascript
import MQ from 'swiftmq';

const mq = new MQ();

// Subscribe to a queue
void mq.subscribe('orders', async (message) => {
  console.log('Processing order:', message);
  // Message is automatically acknowledged on handler completion
});

// Publish a message
await mq.publish('orders', {
  orderId: 'ORD-12345',
  customerId: 'CUST-789',
  amount: 99.99,
  createdAt: new Date().toISOString()
});

// Graceful shutdown
process.on('SIGINT', async () => {
  await mq.shutdown();
  process.exit(0);
});
```

## Configuration

### Environment Variables

```bash
# Point to your Redis instance
REDIS_URL=redis://localhost:6379

# Or for TLS connections
REDIS_URL=rediss://your-redis-server.com:6380

# For Upstash Redis
UPSTASH_REDIS_REST_URL=https://...
UPSTASH_REDIS_REST_TOKEN=...
```

## API Reference

### Constructor: `new MQ(options?)`

Creates a new message broker instance.

```javascript
const mq = new MQ({
  defaultGroup: 'my-group'  // Optional: defaults to 'default-group'
});
```

### `publish(queueName, message): Promise<string>`

Publishes a message to a queue. Returns the Redis stream message ID.

```javascript
const msgId = await mq.publish('order-events', {
  type: 'order.created',
  orderId: 'ORD-001'
});
console.log('Message ID:', msgId);
```

### `subscribe(queueName, handler, options?): Promise<void>`

Subscribes to a queue and processes messages with the provided handler.

```javascript
await mq.subscribe('order-events', async (message) => {
  console.log('Message:', message);
  // Handler completion = automatic message acknowledgement
}, {
  group: 'custom-group',      // Optional consumer group name
  consumer: 'worker-1'         // Optional consumer name
});
```

The handler:
- Receives parsed JSON objects as messages
- Can be async or sync
- Message is auto-acknowledged on successful completion
- Errors are logged; failed messages are retried

### `shutdown(): Promise<void>`

Gracefully closes all subscriptions and the Redis connection.

```javascript
await mq.shutdown();
```

## How It Works

SwiftMQ uses Redis Streams under the hood:

1. **Publishing**: Uses `XADD` to append messages to a stream
2. **Consuming**: Uses `XREADGROUP` for consumer group-based message consumption
3. **Acknowledgement**: Uses `XACK` to mark messages as processed
4. **Durability**: Consumer groups retain unacknowledged messages for recovery

## Example: Order Processing System

See [examples/basic.js](examples/basic.js) for a complete working example.

Run it:

```bash
npm run test:example
```

## Architecture

```
┌─────────────────────┐
│   Application       │
│  (Your Code)        │
└──────────┬──────────┘
           │
      MQ API (mq.js)
      publish / subscribe
           │
      ┌────▼─────────────┐
      │  Queue (queue.js) │
      │  XADD / XREADGROUP
      │  XACK             │
      └────┬──────────────┘
           │
      ┌────▼──────────────┐
      │ Redis Connection  │
      │ (redis.js)        │
      │ Singleton Pattern │
      └───────┬───────────┘
              │
          Redis Streams
          (REDIS_URL)
```

## Error Handling

SwiftMQ handles common errors gracefully:

- **Connection Failures**: Retries with exponential backoff
- **Message Processing Errors**: Logs errors; message remains for retry
- **Malformed Messages**: Logs error; continues processing other messages
- **Graceful Shutdown**: Waits for in-flight messages before closing

## Performance Considerations

- Messages are processed serially per consumer (order preserved)
- Multiple subscribers on the same queue act as competing consumers
- Each subscriber gets a unique consumer ID automatically
- Use separate queues for different workload priorities

## Development

```bash
# Install dependencies
npm install

# Run syntax checks
npm test

# Run example
npm run test:example
```

## License

ISC © Akil Sabir

## Contributing

Contributions are welcome! Please open an issue or submit a pull request.
