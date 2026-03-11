## Kafka Producer Tuning Guide
- We already know that the Kafka node would be using one of these files: `broker.properties`, `controller.properties`, `server.properties`
- `consumer.properties` contains the configuration properties that Consumer app can utilize via Kafka client/driver to tune the Consumer.
- `producer.properties` contains the configuration properties that Producer app can utilize via Kafka client/driver to tune the Producer.
- The console producer is simply a command line tool. Under the hood it uses the Kafka Client library/driver.
- When we develop our application using Java, Spring Boot etc., we will be including the same Kafka Client lib as well.
- So, it's not like the Kafka console producer itself writes the message to the topic, instead whenever we type message, console producer gives the message to the driver.
- Similarly, Java, Spring boot app when produces messages to the Kafka topic, these messages will be first sent to driver & then this driver sends further to the kafka topic.

### 🎯 Goals of Producer Tuning
- Optimize throughput
- Minimize latency
- Ensure reliability and durability
- Balance resource usage (CPU, memory, network)

---

### ⚙️ Key Producer Configurations

- Refer: [Apache Kafka Official Producer config AK 4.1.x](https://kafka.apache.org/41/configuration/producer-configs/)
- Refer: [Apache Kafka Official Producer config AK 4.2.x](https://kafka.apache.org/42/configuration/producer-configs/)

### 1. `acks`
- **Default:** `1`
- **Description:** Number of acknowledgments the producer requires before considering a request complete.
- **Values:**
    - `0` → Fire-and-forget (fastest, least reliable)
    - `1` → Leader acknowledgment (balanced)
    - `all` → All in-sync replicas (highest durability)
- **Recommendation:** Use `all` for critical data, `1` for performance-sensitive workloads.

---

### 2. `batch.size`
- **Default:** `16384` (16 KB)
- **Description:** Maximum amount of bytes the driver can hold per batch before sending.
- **Tuning:**
    - Increase (e.g., 32 KB – 128 KB) for higher throughput.
    - Smaller values reduce latency but increase overhead.

---

### 3. `linger.ms`
- **Default:** `0`
- **Description:** Max amount of time the driver can wait to collect the messages from the application before sending a batch.
- **Tuning:**
    - Increase (e.g., 5–50 ms) to allow batching and improve throughput.
    - Lower values reduce latency.

---

### 4. `compression.type`
- **Default:** `none`
- **Options:** `none`, `gzip`, `snappy`, `lz4`, `zstd`
- **Recommendation:**
    - `lz4` or `zstd` for best balance of speed and compression ratio.
    - Compression reduces network usage but increases CPU load.

---

### 5. `max.in.flight.requests.per.connection`
- **Default:** `5`
- **Description:** Number of unacknowledged requests allowed per connection.
- **Tuning:**
    - Lower to `1` for strict ordering guarantees.
    - Higher values improve throughput but may reorder messages on retries.

---

### 6. `retries`
- **Default:** `2147483647` (effectively unlimited)
- **Description:** Number of retry attempts on transient errors.
- **Recommendation:** Keep high, but combine with `delivery.timeout.ms` to avoid infinite retries.

---

### 7. `delivery.timeout.ms`
- **Default:** `120000` (2 minutes)
- **Description:** Upper bound on message delivery time (includes retries).
- **Recommendation:** Adjust based on SLA requirements.

---

### 8. `buffer.memory`
- **Default:** `33554432` (32 MB)
- **Description:** Total memory available to the producer for buffering.
- **Tuning:**
    - Increase for high-throughput workloads.
    - Monitor to avoid `BufferExhaustedException`.

---

### 9. `enable.idempotence`
- **Default:** `false`
- **Description:** Ensures exactly-once semantics when enabled.
- **Recommendation:** Set to `true` for critical workloads.

---

### 📊 Tuning Matrix

| Parameter                | Default          | Low Latency Focus | High Throughput Focus | High Durability Focus |
|--------------------------|------------------|-------------------|-----------------------|-----------------------|
| `acks`                   | 1                | 1                 | 1                     | all                   |
| `batch.size`             | 16384 (16 KB)    | 16 KB             | 64 KB+                | 32 KB                 |
| `linger.ms`              | 0                | 0–5 ms            | 20–50 ms              | 5–20 ms               |
| `compression.type`       | none             | none/lz4          | lz4/zstd              | gzip/zstd             |
| `max.in.flight.requests` | 5                | 5                 | 5                     | 1                     |
| `retries`                | 2147483647       | moderate          | high                  | high                  |
| `delivery.timeout.ms`    | 120000 (2 min)   | short             | medium                | long                  |
| `buffer.memory`          | 33554432 (32 MB) | 32 MB             | 64 MB+                | 64 MB+                |
| `enable.idempotence`     | false            | false             | false                 | true                  |

---

### 🔍 Monitoring & Best Practices
- Track producer metrics (`record-send-rate`, `record-error-rate`, `buffer-available-bytes`).
- Use **idempotent producers** (`enable.idempotence=true`) for exactly-once semantics.
- Tune incrementally: start with defaults, adjust based on workload and SLA.
- Test under realistic load before deploying changes.

---

### ✅ Quick Reference Config (Balanced Setup)

```properties
acks=all
batch.size=65536
linger.ms=20
compression.type=lz4
max.in.flight.requests.per.connection=5
retries=2147483647
delivery.timeout.ms=120000
buffer.memory=67108864
enable.idempotence=true