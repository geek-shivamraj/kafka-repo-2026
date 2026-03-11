# Kafka Offset Tracking

### Goal

Understand how Kafka tracks **consumer group offsets** and how consumers resume from the last committed position.

## 🔑 What is an Offset?
- An **offset** is a unique sequential ID assigned to each message within a partition.
- It represents the position of a record in the partition log.
- Offsets are **per partition** (each partition has its own sequence starting at 0).

---

## 📊 Offset Tracking in Consumer Groups
- Each **consumer group** tracks the **last committed offset** for every partition it consumes.
- This allows Kafka to know **where to resume** if a consumer restarts or fails.
- Offsets are stored in a special internal topic: `__consumer_offsets`.

## Easy Term understanding
- Kafka maintains a (kind of) ledger for each consumer group the very first time it subscribes to a topic.
- This ledger tracks which message have been delivered.
  - When consumers restart, Kafka uses this ledger to resume from where they left off.
  - Helps ensure reliable processing without duplicates.

---

## 🚦 How It Works
1. **Consumer reads messages** from a partition.
2. After processing, the consumer **commits the offset** (either automatically or manually).
3. Kafka stores this offset in `__consumer_offsets`.
4. On restart, the consumer group resumes from the **last committed offset**.

---

## ⚙️ Commit Strategies
- **Automatic commit**: Consumer periodically commits offsets at intervals.
- **Manual commit**: Application explicitly commits offsets after processing.
- **Synchronous vs Asynchronous**:
  - *Sync*: Waits for commit confirmation.
  - *Async*: Fire-and-forget, faster but less reliable.

---

## 🖼️ Example Scenario

### Topic: Orders (3 partitions)
### Consumer Group: OrdersGroup

**Offsets in each partition:**
- Partition 0 → Messages [0,1,2,3,4] 
- Partition 1 → Messages [0,1,2,3,4] 
- Partition 2 → Messages [0,1,2,3,4]

**Consumer Group Tracking:**
- Consumer A → Partition 0, last committed offset = 2 
- Consumer B → Partition 1, last committed offset = 3 
- Consumer C → Partition 2, last committed offset = 1


- If Consumer A restarts → it resumes from offset 2 in Partition 0.
- If Consumer B fails → another consumer in the group takes over Partition 1, starting from offset 3.

---

## ✅ Key Takeaways
- Offsets are **per partition** and **tracked per consumer group**.
- Stored in Kafka’s internal topic `__consumer_offsets`.
- Committing offsets ensures **fault tolerance and exactly-once/at-least-once semantics**.
- Consumers always resume from the **last committed offset**.

---
### Create a topic with 2 partitions

```bash
docker exec -it kafka bash

./kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic offset-tracking-topic \
  --create \
  --partitions 2
```

### Start a producer

Produce **5 messages with a key** so they are consistently routed to the same partition.

```bash
docker exec -it kafka bash

./kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic offset-tracking-topic \
  --property parse.key=true \
  --property key.separator=:
```

Example input:

```
1:a
2:a
3:a
4:a
5:a
```

### Start a consumer group with 2 consumers

> We intentionally do **not** use `--from-beginning`.
> Consumers will read **only new messages**.

#### Terminal 1

```bash
docker exec -it kafka bash

./kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic offset-tracking-topic \
  --property print.offset=true \
  --property print.key=true \
  --group cg
```

#### Terminal 2

```bash
docker exec -it kafka bash

./kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic offset-tracking-topic \
  --property print.offset=true \
  --property print.key=true \
  --group cg
```

### Describe the consumer group

```bash
docker exec -it kafka bash

./kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group cg
```
We can observe the following columns

* **LOG-END-OFFSET**

  * The **latest offset** available in the partition
  * Represents **the total data currently available** in Kafka for that partition

* **CURRENT-OFFSET**

  * The **last offset committed** by the consumer group
  * Indicates **how much data the consumer group has processed**

* **LAG**

  * The difference between `LOG-END-OFFSET` and `CURRENT-OFFSET`
  * Shows **how far behind the consumer group is**

```
LAG = LOG-END-OFFSET − CURRENT-OFFSET
```

> Lag tells us whether consumers are keeping up with producers.



