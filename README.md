# Spring Boot + Kafka producer/consumer

Two independent Java 21 / Spring Boot 4.2.0 / Gradle 9.9.3 projects, each with its own wrapper and Dockerfile:

- `producer/`: accepts one JSON message per `POST /messages` and publishes its string value to Kafka.
- `consumer/`: subscribes to `messages` and writes one JSON log record per message to stdout, with the message value in `payload`.

![Architecture: REST client through Nginx and two producers to Kafka and the consumer, with Kafka UI and persistent storage](docs/architecture.svg)

## Run everything

Install Docker with Docker Compose v2 and start the Docker engine. No host JDK or Gradle installation is needed for the container setup.

```sh
docker compose up --build -d
# Wait until both producers have started before sending requests:
docker compose logs -f producer-1 producer-2
```

Compose starts a Kafka broker in KRaft mode (no ZooKeeper), creates the `messages` topic with three partitions, runs two producer instances and one consumer, and exposes Nginx on port 8080. The first image build downloads Gradle and Java dependencies and runs each project's tests. Nginx can return 502 briefly while producers start.

Open [the welcome page](http://localhost:8080) to send messages from your browser and inspect the `X-Producer` header in the displayed result. Browsing to `/messages` redirects to this page; `POST /messages` remains the publishing endpoint.

Send one message:

```sh
curl -i http://localhost:8080/messages \
  -H 'Content-Type: application/json' \
  -d '{"message":"Hello Kafka!"}'
```

A successful response is HTTP 200 with broker metadata, for example:

```json
{"topic":"messages","partition":0,"offset":0}
```

The actual partition and offset vary. Success is returned after Kafka acknowledges the publication. Blank, missing, or longer-than-10,000-character messages return HTTP 400; Kafka publication failures return HTTP 503.

Watch the consumer:

```sh
docker compose logs -f consumer
# Look for "message":"Received message" and "payload":"Hello Kafka!".
```

Verify round-robin balancing by repeating the request and inspecting the `X-Producer` response header for the upstream producer IP and port. Both producer instances are private to the Compose network. Nginx can try the other producer for `GET` and `HEAD` requests. Each `POST` request gets one upstream attempt.

```sh
for i in 1 2 3 4; do
  curl -si http://localhost:8080/messages \
    -H 'Content-Type: application/json' \
    -d "{\"message\":\"Message $i\"}"
  printf '\n'
done
```

## Kafka UI

[Kafbat Kafka UI](https://ui.docs.kafbat.io/overview/getting-started) starts with the full Compose stack and is available at [http://localhost:8082](http://localhost:8082). Select the `local` cluster to inspect topics, messages, consumer groups, and offsets. It connects to the broker at `kafka:29092` inside the Compose network and waits for topic initialization.

To start just the UI and its Kafka dependencies:

```sh
docker compose up -d kafka-ui
```

The UI is bound to loopback and has no login for local development. Its image uses the upstream `latest` tag; run `docker compose pull kafka-ui` followed by `docker compose up -d kafka-ui` to update it.

## Run the projects separately

Install JDK 21. Start Kafka and initialize the topic:

```sh
docker compose up -d kafka
docker compose run --rm kafka-init
```

In separate terminals:

```sh
cd producer
./gradlew bootRun
```

```sh
cd consumer
./gradlew bootRun
```

The host defaults use `localhost:9092`; Docker services use `kafka:29092`. Host-run producer defaults to port 8080, so stop the Compose load balancer first if it is running. Use `SERVER_PORT=8081 ./gradlew bootRun` to choose a different producer port.

Configuration environment variables:

| Variable | Default | Used by |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Both |
| `KAFKA_TOPIC` | `messages` | Both |
| `KAFKA_GROUP_ID` | `message-printer` | Consumer |
| `SERVER_PORT` | `8080` | Producer |

If changing the topic, create that topic first and configure both applications consistently. Automatic topic creation is disabled.

## Tests

Each project has integration tests using an embedded Kafka broker; Docker is not needed. The producer tests check REST validation and that one request publishes one message. The consumer test checks that a real Kafka record is printed.

```sh
(cd producer && ./gradlew clean build)
(cd consumer && ./gradlew clean build)
```

Windows users can use `gradlew.bat`.

## Stop and reset

```sh
docker compose down       # preserves messages and consumer offsets
docker compose down -v    # deletes local Kafka data and offsets
```

This is a local development setup: one broker, replication factor one, plaintext Kafka, and no API authentication. Ports are bound to loopback. The consumer commits offsets after processing; a crash can cause a message to print again. Producer idempotence handles broker retries, but repeating an HTTP request can publish another message, and a failed or timed-out request can have an uncertain outcome. This is not end-to-end exactly-once delivery.

Version references: [Spring Boot requirements](https://docs.spring.io/spring-boot/system-requirements.html), [Apache Kafka Docker guide](https://kafka.apache.org/41/getting-started/docker/).
