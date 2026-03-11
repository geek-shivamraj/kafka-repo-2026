## Kafka Consumer Tuning Guide

- We already know that the Kafka node would be using one of these files: `broker.properties`, `controller.properties`, `server.properties`
- `consumer.properties` contains the configuration properties that Consumer app can utilize via Kafka client/driver to tune the Consumer.

### Consumer - Push or Pull ?

**Question:** The connection btw Kafka broker & Consumer is TCP connection then why can this Kafka Server not Push the messages using this connection ?

**Ans:** Actually it's not very hard to push messages but there is a problem with this push approach.
- For kafka, each & every message has to be delivered to the consumer & it expects some kind of acknowledgement from the consumer.
- If we skip this whole acknowledgement step, the consumer may not be able to keep up with the producer speed. In this case, we will be losing lots of messages. That's the issue.
- For kafka, each & every message has to be processed safely & reliably using Acknowledgement. That's why, Kafka server will not push the message instead, it lets the consumer ask for the message i.e., PULL 

### 🎯 Goals of Consumer Tuning
- Achieve predictable latency
- Balance throughput and fairness across consumers
- Ensure reliability and durability
- Optimize resource usage (CPU, memory, network)

---

### ⚙️ Key Consumer Configurations

- Refer: [Apache Kafka Official Consumer config AK 4.1.x](https://kafka.apache.org/41/configuration/consumer-configs/)
- Refer: [Apache Kafka Official Consumer config AK 4.2.x](https://kafka.apache.org/42/configuration/consumer-configs/)

### 1. `fetch.min.bytes`
- **Default:** `1`
- **Description:** Minimum amount of data the server should return for a fetch request.
- **Tuning:**
    - Increase (e.g., 1024–65536) to improve throughput.
    - Lower values reduce latency but increase overhead.

---

### 2. `fetch.max.bytes`
- **Default:** `52428800` (50 MB)
- **Description:** Maximum amount of data returned per fetch request.
- **Recommendation:** Adjust based on message size and memory limits.

---

### 3. `max.partition.fetch.bytes`
- **Default:** `1048576` (1 MB)
- **Description:** Maximum bytes fetched per partition in a single request.
- **Tuning:**
    - Increase for large messages.
    - Keep balanced to avoid memory pressure.

---

### 4. `max.poll.records`
- **Default:** `500`
- **Description:** Maximum number of records returned in a single poll.
- **Tuning:**
    - Increase for batch processing.
    - Decrease for low-latency processing.

---

### 5. `max.poll.interval.ms`
- **Default:** `300000` (5 minutes)
- **Description:** Maximum delay between `poll()` calls before consumer is considered dead.
- **Recommendation:** Increase if processing takes longer than 5 minutes.

---

### 6. `session.timeout.ms`
- **Default:** `10000` (10 seconds)
- **Description:** Timeout used to detect consumer failures.
- **Recommendation:** Adjust based on heartbeat frequency and cluster stability.

---

### 7. `heartbeat.interval.ms`
- **Default:** `3000` (3 seconds)
- **Description:** Interval at which the consumer sends heartbeats to the group coordinator.
- **Recommendation:** Typically set to 1/3 of `session.timeout.ms`.

---

### 8. `enable.auto.commit`
- **Default:** `true`
- **Description:** Whether offsets are committed automatically.
- **Recommendation:** Set to `false` for manual offset management in critical workloads.

---

### 9. `auto.offset.reset`
- **Default:** `latest`
- **Options:** `latest`, `earliest`, `none`
- **Recommendation:** Use `earliest` for replay scenarios, `latest` for real-time processing.

---

### 📊 Tuning Matrix (with Defaults)

| Parameter                   | Default        | Low Latency Focus | High Throughput Focus | High Durability Focus |
|-----------------------------|----------------|-------------------|-----------------------|-----------------------|
| `fetch.min.bytes`           | 1              | 1                 | 1024–65536            | 1024–65536            |
| `fetch.max.bytes`           | 50 MB          | 10 MB             | 50 MB+                | 50 MB+                |
| `max.partition.fetch.bytes` | 1 MB           | 1 MB              | 5 MB+                 | 5 MB+                 |
| `max.poll.records`          | 500            | 100–500           | 1000+                 | 500–1000              |
| `max.poll.interval.ms`      | 300000 (5 min) | short             | medium                | long                  |
| `session.timeout.ms`        | 10000 (10 sec) | 6–10 sec          | 10–30 sec             | 30 sec+               |
| `heartbeat.interval.ms`     | 3000 (3 sec)   | 1–3 sec           | 3–5 sec               | 3–5 sec               |
| `enable.auto.commit`        | true           | true              | false                 | false                 |
| `auto.offset.reset`         | latest         | latest            | earliest              | earliest              |

---

### 🔍 Monitoring & Best Practices
- Track consumer lag (`records-lag-max`, `records-consumed-rate`).
- Use **manual offset commits** for critical workloads.
- Tune `fetch.min.bytes` and `linger.ms` together for balanced throughput.
- Monitor GC and memory usage when increasing fetch sizes.
- Test under realistic load before deploying changes.

---

### ✅ Quick Reference Config (Balanced Setup)

```properties
fetch.min.bytes=1024
fetch.max.bytes=52428800
max.partition.fetch.bytes=1048576
max.poll.records=1000
max.poll.interval.ms=300000
session.timeout.ms=10000
heartbeat.interval.ms=3000
enable.auto.commit=false
auto.offset.reset=earliest