## Running Kafka using Docker Compose

- [Kafka Official Image](https://hub.docker.com/r/apache/kafka)
- [Provectus: Kafka UI](https://github.com/provectus/kafka-ui/tree/master)
- [Provectus: Kafka Doc Configuration](https://github.com/provectus/kafka-ui-docs)

### Way 1: With Docker
Use the provided **Docker Compose YAML** to start Kafka. Wait until the Kafka container is fully up and running. 

```bash
docker compose up
```
- You can use `-d` option to run in the detached mode.

### Way 2: Without Docker
- [Apache Kafka Download](https://kafka.apache.org/community/downloads/)
- [Download Provectus: Kafka UI JAR](https://github.com/provectus/kafka-ui/releases)

### Zookeeper Mode (Legacy setup)
- In this mode, Kafka depends on ZooKeeper for metadata and cluster coordination.
- You must have both processes running: ZooKeeper first, then Kafka

1. Start Zookeeper
- Linux:
    ```bash
      ./bin/zookeeper-server-start.sh ./config/zookeeper.properties
    ```
  
- Windows
    ```bash
    ./bin/windows/zookeeper-server-start.bat ./config/zookeeper.properties
    ```

2. Start Kafka Broker
- Linux: 
   ```bash
      ./bin/kafka-server-start.sh ./config/server.properties
    ```

- Windows
    ```bash
      ./bin/windows/kafka-server-start.bat ./config/server.properties
    ```

### Kraft Mode (Zookeeper-less, modern setup)
- Linux
```bash
  ./bin/kafka-server-start.sh ./config/kraft/server.properties
```

- Windows
```bash
  ./bin/windows/kafka-server-start.bat ./config/kraft/server.properties
```

## Accessing the Kafka container

- Exec into the Kafka container

```bash
docker exec -it kafka bash
```

- You will land in:

```
/opt/kafka/bin
```

## Kafka CLI tools

- List the available command-line tools

```bash
ls -l
```

- You will see Kafka CLI scripts such as

* `kafka-topics.sh`
* `kafka-console-producer.sh`
* `kafka-console-consumer.sh`


### Important note about PATH

This directory is **not part of the `PATH` environment variable**. So, you must invoke tools/scripts using `./`:

```bash
./kafka-topics.sh
```

## Kafka configuration files

- Kafka configuration files are located at

```
/opt/kafka/config
```

- Key files you may notice:

* `server.properties`
* `broker.properties`
* `controller.properties`
* `producer.properties`
* `consumer.properties`

## Official configuration reference

Please refer to the official documentation [https://kafka.apache.org/41/configuration/](https://kafka.apache.org/41/configuration/)