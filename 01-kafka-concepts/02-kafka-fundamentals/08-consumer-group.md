## Kafka Consumer Groups

### 📌 What is a Consumer Group?
- A **consumer group** is a collection of consumers that work together to consume messages from topics.
- Each consumer in the group is assigned one or more partitions.
- Kafka ensures that **each partition is consumed & each message is processed by only one consumer within the group**.
- Multiple consumer groups can independently consume the same topic.
- From both the Application & Kafka's perspective, the group behaves as one consumer.

---

### 🔹 Without Consumer Groups
When consumers are **not part of a group**:
- Each consumer acts independently.
- Every consumer receives **all messages from all partitions**.
- This leads to **duplicate processing** across consumers.
- In this case, by default each new consumer creation will also create associated Anonymous Customer Group (Refer below).

![img.png](img/img4.png)

---

### 🔹 With Consumer Groups
When consumers are part of the **same group**:
- Kafka distributes partitions among consumers.
- Each partition is consumed by **exactly one consumer** in the group.
- Ensures **parallelism without duplication**.

---

## ⚖️ Behavior Scenarios

### 1️⃣ Single Partition
- **Without Consumer Group**:  
  All consumers read the same messages from the single partition.
- **With Consumer Group**:  
  Only one consumer in the group gets assigned the partition. Others remain idle.

---

### 2️⃣ Multiple Partitions, Equal Consumers
- **Without Consumer Group**:  
  Each consumer reads **all partitions**, causing duplication.
- **With Consumer Group**:  
  Each consumer gets assigned one partition. Perfect parallelism.

---

### 3️⃣ Multiple Partitions, Fewer Consumers
- **Without Consumer Group**:  
  Each consumer still reads all partitions → duplication.
- **With Consumer Group**:  
  Consumers are assigned multiple partitions each.  
  Example: 4 partitions, 2 consumers → each consumer handles 2 partitions.

---

### 4️⃣ Multiple Partitions, More Consumers
- **Without Consumer Group**:  
  All consumers read all partitions → duplication.
- **With Consumer Group**:  
  Some consumers remain idle because partitions ≤ consumers.  
  Example: 3 partitions, 5 consumers → only 3 consumers get work, 2 stay idle.

---

### 📊 Summary Table

| Scenario                        | Without Consumer Group            | With Consumer Group                         |
|---------------------------------|-----------------------------------|---------------------------------------------|
| 1 Partition, Multiple Consumers | All consumers read same messages  | Only 1 consumer reads, others idle          |
| Multiple Partitions = Consumers | All consumers read all partitions | Each consumer gets 1 partition              |
| Multiple Partitions > Consumers | All consumers read all partitions | Consumers share partitions (multiple each)  |
| Multiple Partitions < Consumers | All consumers read all partitions | Extra consumers idle, partitions not shared |

---

### ✅ Key Takeaways
- **Without consumer groups** → duplication of work, no scaling.
- **With consumer groups** → efficient scaling, parallelism, and no duplication.
- Best practice: Always use consumer groups for scalable and coordinated consumption.


---

## 🛠 Service Example: Inventory & Payment

### 📌 Problem Statement
Two microservices:
- **Inventory-Service** → updates stock levels when an order is placed.
- **Payment-Service** → processes payments for the order.  
  
Both consume events from the `orders` topic.

---

### 🔹 Case 1: Single Instance of Each Service

### Without Consumer Group
- Both services consume **all messages** independently.
- ✅ Works fine because duplication is intended (each service needs the event).
- ⚠️ Scaling later causes duplication issues.

### With Consumer Group
- Each service has its **own consumer group**:
  - `inventory-group`
  - `payment-group`
- Kafka ensures:
  - All messages go to **one consumer in each group**.
  - No duplication across instances within the same group.

✅ Both services still process all events, scaling is safe.

---

### 🔹 Case 2: Multiple Instances of Each Service

### Without Consumer Group
- Suppose 3 instances of `inventory-service` and 2 instances of `payment-service`.
- All instances read **all partitions** → duplication.
- Example: One order event processed 3 times by inventory and 2 times by payment.

⚠️ Leads to inconsistent stock updates and multiple payment charges.

### With Consumer Group
- Each service runs under its own group:
  - `inventory-group` (3 consumers)
  - `payment-group` (2 consumers)
- Kafka distributes partitions among consumers in each group:
  - Each order event is processed **exactly once per service group**.
  - Within the group, consumers share the load.

✅ Scaling works correctly:
  - Inventory updates happen once per order.
  - Payment is charged once per order.
  - Workload is balanced across instances.

---

### List all the consumer groups
```bash
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
```

```bash
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic order-events
```

Step 2: Start the console consumer.

```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic order-events \
  --property print.offset=true \
  --property print.key=true \
  --group inventory-group
```

```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic order-events \
  --property print.offset=true \
  --property print.key=true \
  --group payment-group
```

Step 3: Start the console producer.
We will send messages **with a key**, using the format `key:value`
(`:` is used as the key separator).

```bash
./kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator=:
```

### 📊 Example Table

| Scenario                           | Without Consumer Group                           | With Consumer Group                                      |
|------------------------------------|--------------------------------------------------|----------------------------------------------------------|
| 1 instance of each service         | Both services process all events (OK)            | Each service processes all events via its own group (OK) |
| Multiple instances of each service | Duplication: same event processed multiple times | Each event processed once per service, load balanced     |

---

## Kafka Anonymous Consumer Group

### Overview
- Every Kafka consumer belong to a **consumer group** & is identified by `group.id`.
- If `group.id` is **not set or specified**, Kafka creates an **anonymous group** with a random UUID.
- Anonymous groups are **ephemeral**: they do not retain offsets after the consumer disconnects.
- They are useful for **testing** or **one-off consumers**, but not recommended for production.
- Kafka automatically removes inactive groups.
  - (Default 7 days based on offsets.retention.minutes)

Example: No group specified here

```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order-events
```
```bash
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
```
![img.png](img/img4.png)

---

### Characteristics of Anonymous Groups
- **Random UUID** assigned as group ID.
- **Offsets are not stored** in Kafka; once the consumer disconnects, progress is lost.
- **Not visible** in consumer group listings.
- **Temporary existence**: they vanish after the consumer session ends.
- **No fault tolerance**: if the consumer crashes, it restarts from the beginning.

---

### Example Scenario

Imagine you have a topic called `orders` with 100 messages.

1. You start a consumer **without specifying `group.id`**.
   - Kafka assigns a random UUID as the group ID.
   - The consumer reads all 100 messages.

2. You stop the consumer and start it again (still without `group.id`).
   - Kafka generates a **new random UUID**.
   - Since offsets were not retained, the consumer **re-reads all 100 messages from the beginning**.

3. Contrast this with a named group (e.g., `group.id=order-service`).
   - The consumer reads 100 messages.
   - When restarted, it resumes from the **last committed offset**, not from the beginning.

---

### Comparison: Anonymous vs Named Groups

| Feature                  | Anonymous Group            | Named Group (`group.id` set) |
|--------------------------|----------------------------|------------------------------|
| Group ID                 | Random UUID                | User-defined string          |
| Offset Retention         | No (ephemeral)             | Yes (stored in Kafka)        |
| Fault Tolerance          | None                       | Supported                    |
| Visibility in Group List | Not visible                | Visible                      |
| Lifecycle                | Ends with consumer session | Persistent across sessions   |
| Use Case                 | Testing, one-off consumers | Production, long-lived apps  |

---

### Notes
- Anonymous groups are **temporary** and disappear once the consumer disconnects.
- They are best suited for **quick experiments** or **debugging**.
- For production workloads, always set a **stable `group.id`** to enable offset tracking, scaling, and fault tolerance.

---

Consumer group Scaling