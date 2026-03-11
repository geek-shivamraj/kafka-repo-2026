## Kafka Message Storage, Serialization & Deserialization

### 🗄️ How Kafka Stores Messages in Topics

- Message is same as Event or Record.
- **Topic:** A logical category where messages are published.
- **Partitions:** Each topic is split into partitions for scalability and parallelism.
- **Message Structure:**
  - **Key (optional):** Used for partitioning and ordering.
  - **Value:** The actual payload (data).
  - **Metadata:** Includes offset, timestamp, headers.
- **Storage:**
  - Messages are stored sequentially in a **commit log**.
  - Each message gets a unique **offset** within its partition.
  - Data is persisted on disk and replicated across brokers for durability.
- **Retention:**
  - Configurable (`log.retention.hours`, `log.retention.bytes`).
  - Messages remain available until retention policy deletes them, regardless of consumption.
- **Format:**
  - Kafka stores both **key** and **value** as **byte arrays (binary data)**.
  - The broker does not interpret or enforce any serialization format.

---

## 🔄 Serialization in Kafka

Serialization converts objects into byte arrays for transmission.

### Default: Console Producer / Console Consumer
- Tools for learning & testing.
- Treat messages as String by default
- Under the hood:
  - Producer ⇒ String → byte[]
  - Consumer ⇒ byte[] → String


### Kafka Client Library built-in Serializers
- **StringSerializer** → Converts strings to UTF-8 bytes.
- **IntegerSerializer** → Converts integers to 4-byte arrays.
- **LongSerializer** → Converts longs to 8-byte arrays.
- **ByteArraySerializer** → Sends raw byte arrays.

### Common Formats
- **JSON Serialization**
  - Human-readable, widely supported.
  - Larger payload size, slower parsing.
- **Avro Serialization**
  - Compact binary format.
  - Schema-based, supports evolution.
- **Protobuf Serialization**
  - Efficient, schema-based, language-neutral.
- **Custom Serializer**
  - Implement `org.apache.kafka.common.serialization.Serializer<T>`.

---

## 🔄 Deserialization in Kafka

Deserialization converts byte arrays back into objects.

### Kafka Client Library built-in Deserializers
- **StringDeserializer** → Converts UTF-8 bytes to strings.
- **IntegerDeserializer** → Converts 4-byte arrays to integers.
- **LongDeserializer** → Converts 8-byte arrays to longs.
- **ByteArrayDeserializer** → Returns raw byte arrays.

### Common Formats
- **JSON Deserializer**
  - Converts JSON strings into objects using libraries (Jackson, Gson).
- **Avro Deserializer**
  - Uses schema registry to interpret Avro-encoded data.
- **Protobuf Deserializer**
  - Converts Protobuf binary into structured objects.
- **Custom Deserializer**
  - Implement `org.apache.kafka.common.serialization.Deserializer<T>`.

---

## 📊 Comparison of Serialization Formats

| Format    | Pros                       | Cons                         | Use Case           |
|-----------|----------------------------|------------------------------|--------------------|
| String    | Simple, human-readable     | Larger size, slower parsing  | Logs, text data    |
| JSON      | Widely supported, flexible | Verbose, slower performance  | APIs, integration  |
| Avro      | Compact, schema evolution  | Requires schema registry     | Big data pipelines |
| Protobuf  | Efficient, cross-language  | Requires schema definition   | Microservices      |
| ByteArray | Fast, minimal overhead     | No structure, manual parsing | Binary payloads    |

---

## 🧩 Where Serialization/Deserialization Info Is Stored

- **Producer side**: Converts objects into byte arrays before sending (serialization).
- **Broker side**: Stores those byte arrays as-is, without modification.
- **Consumer side**: Converts byte arrays back into objects (deserialization).
- This separation allows Kafka to remain format-agnostic and highly flexible.


- **Broker:**
  - Stores only **raw bytes** (binary data) for the key, value, headers, and metadata (offset, timestamp).
  - Does not store or interpret serialization/deserialization information.
  - The broker is completely agnostic to the format — it doesn’t know if the payload is JSON, Avro, Protobuf, or plain text.

- **Producer Config:**
  - Defines the `Serializer` classes for key and value.
  - Example:
    ```properties
    key.serializer=org.apache.kafka.common.serialization.StringSerializer
    value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
    ```

- **Consumer Config:**
  - Defines the `Deserializer` classes for key and value.
  - Example:
    ```properties
    key.deserializer=org.apache.kafka.common.serialization.StringDeserializer
    value.deserializer=io.confluent.kafka.serializers.KafkaAvroDeserializer
    ```

- **Implication:**
  - You can store any type of data (text, JSON, Avro, Protobuf, images, etc.) as long as you provide the right serializer/deserializer pair.
  - Producers and consumers must agree on the serialization format; otherwise, consumers won’t be able to interpret the data correctly.
  - Kafka stores everything as bytes (binary). It doesn't understand String, Integer, JSON etc.
  - Serialization / deserialization is handled by applications (not brokers)


- **Schema Registry (Optional):**
  - Stores schema definitions for Avro, Protobuf, or JSON Schema.
  - Producer embeds a **schema ID** in the message payload.
  - Consumer fetches schema using that ID to correctly deserialize.
  - Enables schema evolution and compatibility checks.

---

![img_1.png](img/img2.png)

![img_2.png](img/img3.png)

---

## ✅ Best Practices
- Use **Avro or Protobuf** with a schema registry for schema evolution.
- Ensure producer and consumer agree on serialization format.
- Avoid `StringSerializer` for large-scale systems (inefficient).
- Monitor payload size and serialization overhead.
- Remember: Kafka itself is **format-agnostic** — serialization logic lives in clients and registries.

---

