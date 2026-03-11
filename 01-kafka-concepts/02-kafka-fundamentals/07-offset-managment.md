
- We can see Kafka topic as append only immutable structure i.e., whenever the message are sent to the topic, Kafka will be storing the messages in the order it receives.

- It's super important for Kafka so that it can deliver the messages only in the order it received.
- We can imagine topic as array data structure starting from zero index/offset so whenever kafka receives the message then it will keep on appending the messages & increasing the offset.
- so the first message will be at offset: 0, then so on. When consumer asks for messages, using this offset, th messages are delivered in the same order in which they were added to this topic.
- Offset max value => Long.MAX_VALUE
- Consider an app which produces 1M messages / second.
  - It will take ~292,000 years to reach Long.MAX_VALUE

## Print Offset


### Start Kafka with a clean state

- Go to the directory `01-kafka-setup` directory and restart Kafka to ensure a clean demo.
- Restarting Kafka ensures there are no leftover topics or offsets from earlier runs.

```bash
docker compose down
docker compose up
```

### Access the container
- Ensure that you are in the `/opt/kafka/bin` directory.

```bash
docker exec -it kafka bash
```

### Create a topic

```bash
./kafka-topics.sh --bootstrap-server localhost:9092 --topic demo-topic --create
```

### Start a console consumer

```bash
./kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic demo-topic \
    --property print.offset=true
```
- This property `print.offset=true` enables offset printing along with each message

## Print Timestamp

```bash
./kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic demo-topic \
    --property print.offset=true \
    --property print.timestamp=true \
    --from-beginning
```

### Start a console producer
- Open another terminal (or another shell in the container)

```bash
./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic demo-topic
```
- Type some messages to observe the consumer output.


---