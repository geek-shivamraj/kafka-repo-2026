
## Partition & Message Key

Question: Why does message ordering matter in Kafka Topic ?
- We can observe that when we've multiple consumers in the same group trying to consume from topic having 1 partition, then only 1 consumer will get all the data and other consumer will sit idle.
- We could have probably expected the messages should have been distributed between these 2 consumers, however it doesn't seem to be behaving like that WHY ? 

**Answer**
- We've to understand Partition concept to understand above behavior
- First we've to understand that Kafka is an event streaming platform & message ordering is very important in kafka. It's an append-only immutable structure i.e., message are appended & delivered in the same order to the consumer.
- i.e., the basic expectation is the Applications need to process all the events in the order it happened.
- Scenario:
  - There is a banking application. A customer deposits $$1000 cheque, then the customer immediately wants to withdraw $50 cash from his account.
  - So the application raised 2 events: deposit $$1000, withdraw $50. Image we've multiple instance of transaction-service is running as same consumer group.
  - Now image this deposit event is consumed by c1 & while it is getting processed, c2 consumes the withdrawal then while processing c2 will give error: insufficient balance as c1 is yet to update the account balance in db.
  - Now that is the PROBLEM.
- Solution:
  - That's why we've to process all the events one by one & that's why Kafka doesn't randomly distribute the message among instances or consumers in same consumer group.

Observation:
- Now from above, we may feel in case we've topic with 1000s of events, then we can't horizontally scale i.e., we'll just have 1 consumer to process all these events.
- But the ANSWER is NO
- Kafka gives SOLUTION for this i.e., **PARTITION CONCEPT**
- Using Partition concept, Kafka solves both the scalability issue & the ordering issue at the same time.

### Imp. Points
- Offset belongs to the Partition not to the topic so, whenever we add message to a partition, only then partition specific offset will increase.
- There is a very good chance that one partition may have more messages compared to another partition but if we want proper distribution, we've to choose key carefully.
- For e.g., 
  - Use accountId as key for bank account related events
  - Use orderId as key for order related event.
  
---

### 🔑 What is a Partition?
A **partition** in Kafka is the fundamental unit of parallelism and scalability.
- Topic is a logical construct/absraction. Partitions are physical construct.
  - Storage units where data is actually written & read.
- A **topic** is divided into one or more partitions.
- Each partition is an **ordered, immutable sequence of records**.
- Messages inside a partition are strictly ordered, but across partitions, Kafka does not guarantee global ordering.
- In a cluster, partitions of a topic can be distributed across different broker nodes or part of same node.
- In cluster mode, each and every node will be given a unique ID (node.id=1, 2, 3...)

## 📊 Example: Orders Topic with 3 Partitions

Imagine a topic called **Orders** with **3 partitions**:

| Partition   | Messages (ordered)          | Consumer   |
|-------------|-----------------------------|------------|
| Partition 0 | Order#1 → Order#4 → Order#7 | Consumer A |
| Partition 1 | Order#2 → Order#5 → Order#8 | Consumer B |
| Partition 2 | Order#3 → Order#6 → Order#9 | Consumer C |

### Flow:
1. **Producers** send messages to the topic. Kafka decides which partition to place each message in (based on key, round-robin, or custom logic).
2. **Consumers** in a consumer group divide the partitions among themselves.
3. **Ordering** is preserved **within a partition**, but not across partitions.

---

### 🚦 Analogy
Think of a **highway with multiple lanes**:
- Each lane = a partition.
- Cars in a lane maintain order.
- Multiple lanes allow more cars to move simultaneously, increasing throughput.
- If one lane is blocked, traffic can reroute (replication ensures resilience).

---

### ⚠️ Challenges & Trade-offs
- **Key-based partitioning**: Ensures related messages go to the same partition (e.g., all orders from Customer#123). But uneven distribution can cause *hot partitions*.
- **Consumer scaling**: Number of consumers in a group cannot exceed number of partitions.
- **Global ordering**: Not possible across partitions, only within a single partition.

### ✅ Summary
- Partitions = scalability + parallelism.
- Ordering is guaranteed only **within a partition**.
- Consumers in a group share partitions for load balancing.
- Replication ensures fault tolerance.

### Commands
- Create a topic (Default Partition & Replication factor is 1 here)

```bash
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic payment-events
```

- Topic with multiple Partition & Replication factor
  - We can increase partition later using --alter, but we can't reduce them.

```bash
./kafka-topics.sh --create --bootstrap-server localhost:9092 --topic order-events \
--partitions 3 \
--replication-factor 2
```

---

### 🔑 What is a Key?
A **key** in Kafka is an optional attribute attached to a message by the producer.
- Kafka uses the key to decide **which partition** the message should go to.


- If a key is provided → Kafka applies a **hash function** on the key and maps it to a partition.
  - The partition is then calculated using: partition = `hash(key) % number_of_partitions`
  - Kafka uses the **murmur2** hash function by default.
  - The modulo ensures the result maps into the available partition range.
- If no key is provided → Kafka usually distributes messages in a **round-robin** fashion across partitions.

### 🔑 Where Partition is Calculated
- The **Kafka producer client** (Java, Python, etc.) is responsible for deciding the partition.
- The **broker does not calculate partitions**; it simply stores the record in the partition specified by the producer.

### 📊 How It Works
1. **Producer sends a record** → includes topic, key (optional), and value.
2. **Kafka client library** decides the partition:
   - If a **key** is provided:
     ```
     partition = (murmur2(keyBytes) & 0x7fffffff) % numPartitions
     ```
   - If **no key** is provided:
     - The producer uses **round-robin (sticky partitioner)** to distribute messages.
3. The producer attaches the **partition number** to the record metadata.
4. The **broker** receives the record and appends it to the correct partition log.

### 🚦 Key Takeaways
- **Partitioning logic lives in the producer client**.
- **Brokers don’t decide partitions**; they only store records in the assigned partition.
- **Same key → same partition → ordering preserved**.
- Developers can override the default partitioner with a **custom partitioner class** if needed.

---

### 📊 Example: Key-based Partitioning

| Message | Key (Customer ID) | Hash(key) (example) | Partition Calculation | Final Partition |
|---------|-------------------|---------------------|-----------------------|-----------------|
| Order#1 | Cust123           | 123456789           | 123456789 % 3 = 0     | Partition 0     |
| Order#2 | Cust456           | 987654321           | 987654321 % 3 = 1     | Partition 1     |
| Order#3 | Cust123           | 123456789           | 123456789 % 3 = 0     | Partition 0     |
| Order#4 | Cust789           | 555555555           | 555555555 % 3 = 2     | Partition 2     |

### Observations
- **Cust123** always maps to **Partition 0** because its hash value modulo 3 is consistently 0.
- **Cust456** maps to **Partition 1**.
- **Cust789** maps to **Partition 2**.
- This guarantees **ordering per key** while distributing load across partitions.
- Different customers can be processed in parallel across partitions.

---

### 🚦 Why Keys Matter
- **Ordering Guarantee**: Messages with the same key always go to the same partition → ordering preserved for that key.
- **Load Balancing**: Keys should be chosen carefully to avoid *hot partitions* (too many messages mapped to one partition).
- **Business Logic**: Keys often represent entities like *Customer ID*, *Account ID*, or *Product ID* to group related events.

---

## Kafka Partition Leaders

## 🔑 What is a Leader?
- In Kafka, each partition has a **leader replica** and zero or more **follower replicas**.
- The **leader** handles all read and write requests for that partition.
- Followers replicate the leader’s data for fault tolerance.

### 🚦 Key Points
- **Leader per partition**: Always exactly one leader per partition.
- **Single partition topic**: Only one leader exists for the entire topic.
- **Multiple partitions topic**: Each partition has its own leader, so multiple leaders exist across the cluster.
- **Failover**: If a leader fails, one of the followers is promoted to leader.

---

## Null Key Demo

### Goal

Send messages **without a key** to a **2-partition topic** and observe how Kafka distributes the messages across partitions and consumers.

---

### Create a topic with 2 partitions

```bash
docker exec -it kafka bash

./kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --topic null-key-topic \
  --create \
  --partitions 2
```

### Start a consumer group with 2 consumers

#### Terminal 1

```bash
docker exec -it kafka bash

./kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic null-key-topic \
  --property print.offset=true \
  --property print.key=true \
  --group null-key-group
```

#### Terminal 2

```bash
docker exec -it kafka bash

./kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic null-key-topic \
  --property print.offset=true \
  --property print.key=true \
  --group null-key-group
```

### Start a producer

Produce one message every **50 milliseconds**. Messages are sent **without a key**.

```bash
i=1
while true; do
  echo "msg$i"
  i=$((i+1))
  sleep 0.05
done | ./kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic null-key-topic \
  --timeout 0
```

---

## Kafka Partition Rebalancing

### 🔑 What is Rebalancing?
Partition rebalancing is the process of **redistributing topic partitions among consumers in a consumer group** whenever there are changes in group membership or topic metadata.
- Ensures balanced workload.
- Provides fault tolerance.
- Can temporarily pause consumption.

---

## 📊 When Does Rebalancing Occur?
Rebalancing is triggered when:
- A **new consumer joins** the group.
- A **consumer leaves or fails**.
- **Partition count changes** for a topic.
- **Session timeout or max poll interval exceeded** → consumer considered dead.

---

## 🚦 How Rebalancing Works
1. **Coordinator detects change** in consumer group membership or topic partitions.
2. **All consumers pause consumption** temporarily.
3. **Partitions are reassigned** among active consumers.
4. **Consumers resume processing** with new assignments.

---

## ⚠️ Challenges
- **Temporary pause**: Consumers stop processing during rebalance → latency increases.
- **Frequent rebalances**: If consumers join/leave often, performance degrades.
- **Unbalanced load**: Poor partitioning or key choice can still cause uneven distribution.

---

## 🛠️ Best Practices
- **Use cooperative rebalancing** (Kafka 2.4+) → allows incremental reassignment, reducing downtime.
- **Tune session timeouts** → avoid unnecessary rebalances due to slow consumers.
- **Monitor consumer group stability** → minimize frequent membership changes.
- **Partition assignment strategies**:
  - **Range** → assigns consecutive partitions to consumers.
  - **Round-robin** → distributes partitions evenly.
  - **Sticky** → minimizes partition movement during rebalances.

---

### 📊 Consumer Group Scaling Rules
1. **Number of consumers ≤ number of partitions**
   - Each consumer can read from one or more partitions.
   - If consumers > partitions, some consumers will remain idle.

2. **Adding consumers** → partitions are redistributed (rebalance).
3. **Removing consumers** → remaining consumers take over partitions.

---

## 🖼️ Example Scenario

### Topic: Orders (6 partitions)
### Consumer Group: OrdersGroup

**Before Rebalance (2 consumers):**
- Consumer A → Partitions 0,1,2 
- Consumer B → Partitions 3,4,5

**After Consumer C joins:**
- Consumer A → Partitions 0,1 
- Consumer B → Partitions 2,3 
- Consumer C → Partitions 4,5

**After Consumer B leaves:**
- Consumer A → Partitions 0,1,2 
- Consumer C → Partitions 3,4,5

### 🚦 Observations
- Adding a consumer triggers **rebalance** → partitions reassigned.
- **Number of consumers ≤ number of partitions** → all consumers get work.
- If **consumers > partitions**, extra consumers remain idle.

---

## ✅ Summary
- **Rebalancing = partition redistribution among consumers.**
- Triggered by consumer group changes or partition count changes.
- Ensures balanced workload and fault tolerance.
- Can cause temporary pauses → mitigate with cooperative rebalancing and stable consumer groups.

---

## Modifying Partitions in Kafka

### 🔑 What Does It Mean?
- Kafka topics are divided into **partitions**.
- Modifying partitions means **increasing the number of partitions** for a topic.
- **Important**: Kafka does **not allow decreasing** the number of partitions once created.

---

### 📊 Why Modify Partitions?
- **Scaling throughput**: More partitions → more parallelism → more consumers can process data simultaneously.
- **Load balancing**: Helps distribute workload evenly across consumers.
- **Future-proofing**: Allows handling higher message volume.

---

### 🚦 How to Modify Partitions
You can use the Kafka CLI (`kafka-topics.sh`) or Admin APIs.

### CLI Example
```bash
# Increase partitions for topic "Orders" from 3 to 6
kafka-topics.sh --bootstrap-server localhost:9092 \
  --alter --topic Orders --partitions 6
```

### Caveats
- Cannot reduce partitions: Once created, you can only increase.
- **Ordering impact**: Increasing partitions may break ordering guarantees if keys are not chosen carefully.
- Rebalancing required: Consumers in the group will rebalance to handle new partitions.
- Data stays in old partitions: Existing data is not moved; new partitions start empty.


### Recommendation or Solution

- Design upfront properly
- Accept the message ordering issues for a short period of time
- Stop the producer. Drain the existing partitions. Start the producer.
- Create a new topic with 4 partitions
  - Let the producer send message to the new topic
  - Let the consumer consume new topic once they have processed old topic messages.
