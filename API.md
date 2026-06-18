# xk6-pulsar API Reference

```javascript
import { Producer, Consumer, AdminClient } from "k6/x/pulsar";
```

## Constants

### TLS versions

```javascript
TLS_1_0 / TLS_1_1 / TLS_1_2 / TLS_1_3;
```

### SASL mechanisms

```javascript
SASL_NONE; // no authentication
SASL_PLAIN; // PLAIN mechanism
```

### Schema types

```javascript
SCHEMA_TYPE_STRING;
SCHEMA_TYPE_BYTES;
SCHEMA_TYPE_JSON;
```

### Message routing

```javascript
ROUTING_KEY;
ROUTING_SINGLE_PARTITION;
ROUTING_ROUND_ROBIN;
ROUTING_CUSTOM;
```

### Element types

```javascript
KEY; // message key
VALUE; // message payload
```

### Time constants (nanoseconds)

```javascript
NANOSECOND; // 1
MICROSECOND; // 1_000
MILLISECOND; // 1_000_000
SECOND; // 1_000_000_000
MINUTE; // 60_000_000_000
HOUR; // 3_600_000_000_000
```

---

## Producer

```javascript
new Producer(config);
```

### ProducerConfig

| Field                | Type   | Required | Default  | Description                                                                                                                       |
| -------------------- | ------ | -------- | -------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `serviceURL`         | string | **Yes**  | —        | Pulsar broker URL, e.g. `pulsar://localhost:6650`                                                                                 |
| `topic`              | string | **Yes**  | —        | Fully-qualified topic name                                                                                                        |
| `name`               | string | No       | —        | Logical producer name                                                                                                             |
| `compressionType`    | string | No       | `"none"` | `"lz4"`, `"zstd"`, or `"snappy"`                                                                                                  |
| `maxPendingMessages` | number | No       | 1000     | Max outbound messages queued before blocking                                                                                      |
| `batchingDelayMs`    | number | No       | 10       | Max time (ms) to wait before flushing a batch                                                                                     |
| `logLevel`           | string | No       | `"warn"` | Pulsar client log level: `"debug"`, `"info"`, `"warn"`, or `"error"`. Defaults suppress the chatty connection/discovery messages. |

### Methods

#### `produce({ messages })`

Send one or more messages. Throws on send failure.

```javascript
producer.produce({
  messages: [
    { properties: { example: "test" }, data: JSON.stringify("hello") },
    { properties: { example: "test" }, data: JSON.stringify({ x: 1 }) },
  ],
});
```

- `messages[].properties` — object with key value mappings, optional
- `messages[].data` — string (serialize objects with `JSON.stringify`)

#### `close()`

Flush pending messages, then close the producer and underlying client.

### Example

```javascript
import { Producer } from "k6/x/pulsar";
import { sleep } from "k6";

const producer = new Producer({
  serviceURL: "pulsar://localhost:6650",
  topic: "persistent://public/default/my-topic",
  compressionType: "snappy",
});

export default function () {
  producer.produce({
    messages: [
      {
        properties: { "message-id": `msg-${__ITER}` },
        value: JSON.stringify({ n: __ITER }),
      },
    ],
  });
  sleep(1);
}

export function teardown() {
  producer.close();
}
```

---

## Consumer

```javascript
new Consumer(config);
```

### ConsumerConfig

| Field                | Type    | Required | Default       | Description                                                                                                                                                                               |
| -------------------- | ------- | -------- | ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `serviceURL`         | string  | **Yes**  | —             | Pulsar broker URL                                                                                                                                                                         |
| `topic`              | string  | **Yes**  | —             | Topic to subscribe to                                                                                                                                                                     |
| `subscription`       | string  | **Yes**  | —             | Subscription name                                                                                                                                                                         |
| `type`               | string  | No       | `"exclusive"` | `"exclusive"`, `"shared"`, `"key_shared"`, or `"failover"`                                                                                                                                |
| `initialPosition`    | string  | No       | `"latest"`    | `"latest"` or `"earliest"`                                                                                                                                                                |
| `logLevel`           | string  | No       | `"warn"`      | Pulsar client log level: `"debug"`, `"info"`, `"warn"`, or `"error"`. Defaults suppress the chatty connection/discovery messages.                                                         |

### Methods

#### `consume(config?)` → `Message[]`

Block until `maxMessages` messages arrive or `timeoutMs` elapses. Every received message is automatically acknowledged.

```javascript
const messages = consumer.consume({ maxMessages: 10, timeoutMs: 5000 });
```

| Parameter     | Type   | Default | Description                      |
| ------------- | ------ | ------- | -------------------------------- |
| `maxMessages` | number | `1`     | Upper bound on messages returned |
| `timeoutMs`   | number | `1000`  | How long to wait for messages    |

Returns an array of objects:

```typescript
{
  key: string,
  value: string,
  topic: string,
  properties: Record<string, string>, // message headers (e.g. correlation ids)
  publishTime: number,                // broker publish time, epoch milliseconds
  eventTime: number                   // application event time, epoch ms (0 if unset)
}
```

#### `close()`

Close the consumer and underlying client.

#### `unsubscribe()`

Delete the subscription from the broker, then close the consumer and underlying client. Use this for cleanup (e.g. in `teardown`) so the run does not leave a lingering subscription on the topic. Throws on failure.

### Example

```javascript
import { Consumer } from "k6/x/pulsar";
import { check } from "k6";

const consumer = new Consumer({
  serviceURL: "pulsar://localhost:6650",
  topic: "persistent://public/default/my-topic",
  subscription: "load-test-sub",
  initialPosition: "earliest",
});

export default function () {
  const msgs = consumer.consume({ maxMessages: 5, timeoutMs: 3000 });
  check(msgs, { "got messages": (m) => m.length > 0 });
}

export function teardown() {
  consumer.close();
}
```

---

## AdminClient

Uses the [Pulsar Admin REST API](https://pulsar.apache.org/admin-rest-api/) directly over HTTP. No Pulsar client library connection is made.

```javascript
new AdminClient(config);
```

### AdminClientConfig

| Field        | Type   | Required | Default     | Description                                                                                                            |
| ------------ | ------ | -------- | ----------- | ---------------------------------------------------------------------------------------------------------------------- |
| `serviceURL` | string | **Yes**  | —           | Pulsar broker URL (used to derive `webURL` when not set)                                                               |
| `webURL`     | string | No       | derived     | Admin REST base URL, e.g. `http://localhost:8080`. Derived by replacing `pulsar://` → `http://` and `:6650` → `:8080`. |
| `tenant`     | string | No       | `"public"`  | Tenant used by `listTopics`                                                                                            |
| `namespace`  | string | No       | `"default"` | Namespace used by `listTopics`                                                                                         |

### Methods

#### `createTopic({ topic, numPartitions?, replicationFactor? })`

Create a topic. When `numPartitions` is 1 (default) a non-partitioned topic is created. When `numPartitions > 1` a partitioned topic is created via `PUT .../partitions`.

```javascript
admin.createTopic({
  topic: "persistent://public/default/events",
  numPartitions: 4,
});
```

#### `deleteTopic(topic)`

Delete a topic.

```javascript
admin.deleteTopic("persistent://public/default/events");
```

#### `listTopics()` → `TopicInfo[]`

List all persistent topics in the configured tenant/namespace.

```javascript
const topics = admin.listTopics();
// [{ topic: 'persistent://public/default/events', partitions: 1 }, ...]
```

#### `close()`

No-op. Included for API symmetry; the HTTP client holds no persistent connections.

### Example

```javascript
import { AdminClient } from "k6/x/pulsar";
import { check, sleep } from "k6";

const admin = new AdminClient({ serviceURL: "pulsar://localhost:6650" });

export function setup() {
  admin.createTopic({
    topic: "persistent://public/default/load-test",
    numPartitions: 5,
  });
  sleep(1);
}

export default function () {
  const topics = admin.listTopics();
  check(topics, { "topics exist": (t) => t.length > 0 });
}

export function teardown() {
  admin.deleteTopic("persistent://public/default/load-test");
  admin.close();
}
```

---

## Metrics

| Metric                     | Type    | Description                              |
| -------------------------- | ------- | ---------------------------------------- |
| `pulsar_produced_messages` | Counter | Total messages sent by all producers     |
| `pulsar_consumed_messages` | Counter | Total messages received by all consumers |
| `pulsar_producer_errors`   | Counter | Total producer send errors               |
| `pulsar_consumer_errors`   | Counter | Total consumer receive errors            |

### Thresholds example

```javascript
export const options = {
  thresholds: {
    pulsar_produced_messages: ["count > 10000"],
    pulsar_producer_errors: ["count == 0"],
    pulsar_consumer_errors: ["count == 0"],
  },
};
```

---

## Error handling

All constructor and method failures throw a Go error surfaced as a JavaScript exception. Wrap calls in `try/catch` where partial failures are acceptable:

```javascript
try {
  producer.produce({ messages: [{ key: "k", value: "v" }] });
} catch (e) {
  console.error("produce failed:", e.message);
}
```

---

## Best practices

1. **Create clients once per VU** — instantiate `Producer`/`Consumer` in module scope (outside `export default`), not inside the iteration function.
2. **Always call `close()` in `teardown`** — prevents connection leaks.
3. **Use compression for large payloads** — `snappy` offers a good throughput/ratio balance.
4. **Use unique subscription names** — avoids subscription conflicts between concurrent test runs.
5. **Add `sleep()` after `createTopic`** — allow Pulsar metadata to propagate before producing/consuming.

---

## Complete load test example

```javascript
import { Producer, Consumer, AdminClient } from "k6/x/pulsar";
import { check, sleep } from "k6";

export const options = {
  vus: 10,
  duration: "1m",
  thresholds: {
    pulsar_produced_messages: ["count > 50000"],
    pulsar_producer_errors: ["count == 0"],
    pulsar_consumer_errors: ["count == 0"],
  },
};

const TOPIC = "persistent://public/default/load-test";

const producer = new Producer({
  serviceURL: "pulsar://localhost:6650",
  topic: TOPIC,
  compressionType: "snappy",
});

const consumer = new Consumer({
  serviceURL: "pulsar://localhost:6650",
  topic: TOPIC,
  subscription: `sub-${Date.now()}`,
  initialPosition: "earliest",
});

const admin = new AdminClient({ serviceURL: "pulsar://localhost:6650" });

export function setup() {
  admin.createTopic({ topic: TOPIC, numPartitions: 5 });
  sleep(2);
}

export default function () {
  producer.produce({
    messages: [
      {
        key: `${__VU}-${__ITER}`,
        value: JSON.stringify({ vu: __VU, iter: __ITER }),
      },
    ],
  });

  const msgs = consumer.consume({ maxMessages: 1, timeoutMs: 5000 });
  check(msgs, { consumed: (m) => m.length > 0 });

  sleep(1);
}

export function teardown() {
  producer.close();
  consumer.close();
  admin.deleteTopic(TOPIC);
  admin.close();
}
```
