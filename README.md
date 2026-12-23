# module-ballerinax-activemq.classic

[![Build](https://github.com/ballerina-platform/module-ballerinax-activemq.classic/actions/workflows/ci.yml/badge.svg)](https://github.com/ballerina-platform/module-ballerinax-activemq.classic/actions/workflows/ci.yml)
[![Security Scan](https://github.com/ballerina-platform/module-ballerinax-activemq.classic/actions/workflows/security-scan.yml/badge.svg)](https://github.com/ballerina-platform/module-ballerinax-activemq.classic/actions/workflows/security-scan.yml)
[![GraalVM Check](https://github.com/ballerina-platform/module-ballerinax-activemq.classic/actions/workflows/build-with-bal-test-graalvm.yml/badge.svg)](https://github.com/ballerina-platform/module-ballerinax-activemq.classic/actions/workflows/build-with-bal-test-graalvm.yml)
[![GitHub Last Commit](https://img.shields.io/github/last-commit/ballerina-platform/module-ballerinax-activemq.classic.svg)](https://github.com/ballerina-platform/module-ballerinax-activemq.classic/commits/main)
[![GitHub Issues](https://img.shields.io/github/issues/ballerina-platform/ballerina-library/module/activemq.svg?label=Open%20Issues)](https://github.com/ballerina-platform/ballerina-library/labels/module%2Factivemq)

Ballerina connector for the Apache ActiveMQ (Classic) message broker.

## Setup guide

This guide covers everything needed to get the connector running locally — from starting
a broker to sending your first message.

### Prerequisites

| Requirement | Version | Notes |
|---|---|---|
| [Ballerina Swan Lake](https://ballerina.io/downloads/) | 2201.14.2 or later | `bal` CLI must be on `PATH` |
| Java (JDK) | 25 | Set `JAVA_HOME` |
| [Docker](https://docs.docker.com/get-docker/) | any recent version | Only needed for the local broker |

### 1. Start an ActiveMQ broker

The fastest way to get a broker running is Docker:

```bash
docker run -d \
  --name activemq-local \
  -p 127.0.0.1:61616:61616 \
  -p 127.0.0.1:8161:8161 \
  -e ACTIVEMQ_ADMIN_LOGIN=admin \
  -e ACTIVEMQ_ADMIN_PASSWORD=admin \
  apache/activemq-classic:6.2.0
```

Wait until the broker is ready (the web console at <http://localhost:8161> becomes
accessible, admin / admin).  You can also run the compose file that ships with
the repository — it starts both a plain and an SSL-enabled broker:

```bash
docker compose -f ballerina/tests/resources/docker-compose.yaml up -d
```

### 2. Add the dependency

In your `Ballerina.toml`:

```toml
[[dependency]]
org = "ballerinax"
name = "activemq.classic"
version = "0.1.0"
```

### 3. Send a message to a queue

```ballerina
import ballerinax/activemq.classic;

public function main() returns error? {
    classic:MessageProducer producer = check new ("tcp://localhost:61616",
        username = "admin",
        password = "admin"
    );

    check producer->send("{'item':'book','qty':2}", {queueName: "orders.queue"},
            properties = {"region": "APAC"});

    check producer->close();
}
```

The payload comes first. Optional settings, such as `correlationId` and `priority`, are named
arguments. The broker assigns the `messageId`.

To forward a received message, send its payload and any settings you want to keep. Other settings
aren't copied:

```ballerina
check producer->send(message.payload, {queueName: "next.queue"}, priority = 7);
```

A producer can also be configured with a default `destination`, letting you omit it on every
`send()` call unless you need to override it for a specific message:

```ballerina
classic:MessageProducer producer = check new ("tcp://localhost:61616",
    destination = {queueName: "orders.queue"}
);
check producer->send("{'item':'book','qty':2}");
```

### 4. Receive a message from a queue

A `MessageConsumer` is bound to a single queue or topic for its whole lifetime:

```ballerina
import ballerinax/activemq.classic;
import ballerina/io;

public function main() returns error? {
    classic:MessageConsumer consumer = check new ("tcp://localhost:61616",
        username = "admin",
        password = "admin",
        destination = {queueName: "orders.queue"}
    );

    record {|*classic:Message; string payload;|}? msg = check consumer->receive(5000);
    if msg is classic:Message {
        io:println("Received: ", msg.payload);
    }

    check consumer->close();
}
```

The `payload` field's declared type in the target record determines how the message body is
converted — `string`/`xml` for a `TextMessage`, `byte[]` for a `BytesMessage`, or a `map`/record
shape for a `MapMessage`. Omit the explicit type (`classic:Message? msg = check consumer->receive(5000);`)
to get the default representation instead: `byte[]` for a `TextMessage` or `BytesMessage`, and
`map<classic:Property>` for a `MapMessage`.

> **Note (ActiveMQ limitation):** In `AUTO_ACKNOWLEDGE` mode, the default, and in `DUPS_OK_ACKNOWLEDGE` mode,
> the ActiveMQ client acknowledges a message before `receive` returns it. If the payload can't be converted, or
> your code fails while processing the message, **the message is lost**: it isn't redelivered or sent to
> `ActiveMQ.DLQ`, and `redeliveryPolicy` has no effect. A `Listener` service doesn't have this limitation.
>
> To avoid losing messages, use one of these modes:
>
> - `ackMode = classic:SESSION_TRANSACTED`: call `'commit()` once the message is processed, and `'rollback()`
>   after any error, including one from `receive`.
> - `ackMode = classic:CLIENT_ACKNOWLEDGE`: call `acknowledge()` once the message is processed, and `recover()`
>   after any error, including one from `receive`.
>
> `'rollback()` and `recover()` have every message you haven't settled redelivered, and dead-lettered once the
> redeliveries of the one received last run out. Call them before the next `'commit()` or `acknowledge()`, which
> settle every message received so far, including one that failed.
>
> A message whose payload can't be converted is handled in the same way: it's retried until its redeliveries run
> out, although it fails each time. ActiveMQ has no way to reject a single received message.

To exchange JSON, send `value.toJsonString()` and receive it as a `string`. A `json` object sent
directly becomes a `MapMessage`, which drops nested values and can't be received as `json`.

### 5. Subscribe with a Listener service

The `Listener` delivers each message pushed to a queue (or topic) to the `onMessage`
remote method:

```ballerina
import ballerinax/activemq.classic;
import ballerina/log;

listener classic:Listener mqListener = check new ("tcp://localhost:61616",
    username = "admin",
    password = "admin"
);

@classic:ServiceConfig {
    queueName: "orders.queue"
}
service classic:Service on mqListener {
    remote function onMessage(classic:Message message) returns error? {
        string text = check string:fromBytes(check message.payload.ensureType());
        log:printInfo("Processing order: " + text);
    }
}
```

Use `topicName` instead of `queueName` to subscribe to a JMS topic.

`onMessage`'s parameter can also narrow `Message`'s `payload` field to a specific type, the same
way `MessageConsumer.receive()` does:

```ballerina
service classic:Service on mqListener {
    remote function onMessage(record {|*classic:Message; string payload;|} message) returns error? {
        log:printInfo("Processing order: " + message.payload);
    }
}
```

The `payload` field's declared type determines the conversion — see [section 4](#4-receive-a-message-from-a-queue)
for the full set of supported combinations. A payload that can't be converted to the requested
type is reported to `onError` (if defined).

If `onMessage` returns an error or panics, or the payload can't be converted, the messages the session
hasn't settled yet are handed back, in every `sessionAckMode`. They are redelivered as the
`redeliveryPolicy` allows (6 times by default) and then dead-lettered: by default, a persistent message
goes to `ActiveMQ.DLQ` and a non-persistent message is discarded. The broker also discards a non-durable
topic subscription's messages, because it doesn't keep them. A message that `onMessage` already acknowledged or committed stays settled:
a later failure doesn't undo it. So `onMessage` can run more than once for a message, and should be safe
to repeat. A returned error and a conversion failure also go to `onError`; a panic is logged.

### 6. Publish to a topic

Use a `Topic` destination when calling `send`:

```ballerina
check producer->send("order placed", {topicName: "order.events"}, correlationId = "evt-001");
```

### 7. Transactions

Producers, listeners and consumers can take part in a Ballerina `transaction` block.

**Producer.** Set `transacted` to `true` and send inside a block. Messages are delivered on commit and
discarded on rollback.

```ballerina
classic:MessageProducer producer = check new ("tcp://localhost:61616", transacted = true);
transaction {
    check producer->send("order A", {queueName: "orders.queue"});
    check producer->send("audit A", {queueName: "audit.queue"});
    check commit;
}
```

**Listener.** Use `sessionAckMode: SESSION_TRANSACTED` and call `acknowledge()` first in the block.
Nothing is settled until the block commits.

```ballerina
remote function onMessage(classic:Message message, classic:Caller caller) returns error? {
    transaction {
        check caller->acknowledge(message);
        check producer->send("processed".toBytes(), {queueName: "results.queue"});
        check commit;
    }
}
```

The session joins the block only at `acknowledge()`, so call it before any conditional logic. A
`rollback` before `acknowledge()` doesn't cover the message. If `onMessage` returns an error or panics,
unsettled messages are redelivered. If it returns normally without settling the message, for example
after an early `rollback` or a caught error, call `caller->'rollback()` after the block, or the next
commit acknowledges the message.

**Consumer.** Use `ackMode: SESSION_TRANSACTED`. Receiving or acknowledging inside a block joins it.

```ballerina
classic:MessageConsumer consumer = check new ("tcp://localhost:61616",
    ackMode = classic:SESSION_TRANSACTED, destination = {queueName: "orders.queue"});
transaction {
    classic:Message? message = check consumer->receive(5000);
    if message is classic:Message {
        check producer->send("processed".toBytes(), {queueName: "results.queue"});
    }
    check commit;
}
```

Good to know:
- A commit or rollback covers everything the session has received since its last one, including
  messages received before the block.
- Producers commit first. If one fails, the rest roll back and the messages are redelivered.
- Commits aren't atomic across sessions or with a database, so handle duplicates.
- If ActiveMQ fails to commit, other resources in the same block, such as a database, can still commit,
  depending on the runtime version. A message sent in that block is then lost. If the database write
  and the message must both happen, use the outbox pattern: store the message with the database write,
  and send it in a separate step.
- Outside a block, transacted listeners and consumers settle with `'commit()` and `'rollback()`.
- `receive()` on a non-transacted consumer isn't part of the block.

These return a `classic:Error`:
- sending outside a block with a transacted producer;
- sending or acknowledging inside a block without a transacted session;
- calling `'commit()` or `'rollback()` inside a block;
- acknowledging another consumer's message inside a block;
- using the same producer or consumer in two blocks at once, or a consumer inside and outside a block at
  once.

### 8. SSL / TLS connection

Pass a `secureSocket` block to connect over `ssl://`:

```ballerina
classic:MessageProducer producer = check new ("ssl://localhost:61617",
    secureSocket = {
        cert: "/path/to/broker.pem",                 // broker's CA certificate
        key: {
            certFile: "/path/to/client-cert.pem",
            keyFile:  "/path/to/client.key"
        }
    }
);
```

Alternatively, use `classic:TrustStore` / `classic:KeyStore` (`.jks` / `.p12` files)
instead of PEM paths. The `format` field defaults to `classic:JKS`; set it to
`classic:PKCS12` for `.p12` files.

### 9. Message selector

Configure a consumer to receive only messages whose properties match a JMS selector
expression:

```ballerina
// Only receive messages where the "region" property equals "APAC"
classic:MessageConsumer consumer = check new ("tcp://localhost:61616",
    destination = {queueName: "orders.queue"},
    messageSelector = "region = 'APAC'"
);
classic:Message? msg = check consumer->receive(5000);
```

The same `messageSelector` field is available in `@ServiceConfig` for listener services.

### 10. Tuning prefetch and redelivery

`PrefetchPolicy` controls how many messages the broker pushes to the client ahead of demand
(higher values trade memory for throughput); `RedeliveryPolicy` controls retry behavior for a
message that's handed back with `'rollback()` or `recover()`, or after a `Listener` service fails to process it:

```ballerina
classic:MessageConsumer consumer = check new ("tcp://localhost:61616",
    ackMode = classic:SESSION_TRANSACTED,
    destination = {queueName: "orders.queue"},
    prefetchPolicy = {queuePrefetchSize: 100},
    redeliveryPolicy = {maximumRedeliveries: 3, initialRedeliveryDelay: 2000}
);
```

Here, the broker prefetches up to 100 messages for this consumer, and a message that's rolled
back is redelivered up to 3 times, waiting 2 seconds before the first retry. Both configurations
are also accepted by `MessageProducer` and `Listener`. A `MessageConsumer` in `AUTO_ACKNOWLEDGE` or
`DUPS_OK_ACKNOWLEDGE` mode never redelivers a message, so `redeliveryPolicy` has no effect there (see
[section 4](#4-receive-a-message-from-a-queue)).

### 11. Observability

The connector reports traces and metrics in the form of the Ballerina standard for event
integrations. Enable observability in `Ballerina.toml`:

```toml
[build-options]
observabilityIncluded = true
```

Then turn on tracing and metrics in `Config.toml`, and import the providers you report to (for
example, `import ballerinax/jaeger as _;` and `import ballerinax/prometheus as _;`):

```toml
[ballerina.observe]
tracingEnabled = true
tracingProvider = "jaeger"
metricsEnabled = true
metricsReporter = "prometheus"
```

**Traces**

- Every producer, consumer and `Caller` call has a span, and so does each `onMessage` and
  `onError` run. Spans carry the standard tags, such as `event.stage`, `event.outcome`,
  `destination.name` and `server.address`.
- `send` writes the trace context into the `traceparent`, `tracestate` and `baggage` message properties.
  The handler span of a `Listener` service that receives the message becomes its child.
- A `transaction` block that sends or settles messages gets a `Transaction:commit` or
  `Transaction:rollback` span, with `event.stage` `published` for a session that only sends and
  `settled` for one that receives.
- A `receive` span, and a producer's `Transaction:commit` span, link to the `send` spans of their
  messages. An `acknowledge`, `commit`, `rollback` or `recover` links to the span that received each message
  it settles, which links on to the `send`. Its span has the settlement's `event.outcome`, and
  `event.batch_size` when it settles several messages; `event_total` counts each message's outcome.

**Metrics**

| Metric | What it reports |
|---|---|
| `event_total` | Messages that were published, received or settled, by `event.stage` and `event.outcome` |
| `event_bytes_transferred_total` | Payload bytes sent and received |
| `event_inprogress` | Messages handed to the application and not yet settled (`inprogress.kind="inflight"`), and messages a `MessageConsumer` has prefetched but `receive` hasn't returned yet (`inprogress.kind="buffered"`) |
| `event_links_active` | Connections to the broker that are up (`link.kind="connection"`) |
| `event_databinding_duration_seconds` | Time to bind a payload to the type a `Listener` service's `onMessage` asks for |
| `event_internal_operation_duration_seconds` | Time a `failover:` connection takes to reconnect |

Message IDs and other per-message values are never metric labels. Metrics are tagged with the
destination name without its options (such as `?consumer.exclusive=true`), and temporary queues and
topics are tagged `temporary_queue` and `temporary_topic`. Other names aren't shortened any further,
so each distinct name becomes its own metric series: use stable destination names, not ones made per
request.

### Broker containers (for local development)

| Container | Port | Purpose |
|---|---|---|
| `activemq-local` | `61616` (OpenWire) | Plain TCP — used by all non-SSL examples |
| `activemq-ssl-test-server` | `61617` (OpenWire/SSL) | SSL — mounts a pre-generated keystore; started by the compose file |
| Web console | `8161` | Admin UI at <http://localhost:8161> (admin / admin) |

### Stop the broker

```bash
docker stop activemq-local && docker rm activemq-local
# or, if started via compose:
docker compose -f ballerina/tests/resources/docker-compose.yaml down
```

---

## Running integration tests

### Prerequisites

- Docker must be running.
- Java 25.

### Start the broker and run tests

```bash
./gradlew build
```

The Gradle build automatically starts an ActiveMQ Classic 6.2.0 container, runs the
integration tests, and stops the container.  If Docker is not available, or the build runs
on Windows, Gradle doesn't start the broker and prints `ActiveMQ broker startup skipped`. The
integration tests that require a live broker then fail.

### Run only the integration tests (broker already running)

```bash
cd ballerina && bal test
```

To run only a specific group:

```bash
bal test --groups integration   # All new integration tests
bal test --groups client        # Client send/receive tests
bal test --groups ssl           # SSL connection tests
```

### Start the broker manually for local development

```bash
./gradlew startActiveMQBroker
```

The task waits until the broker's web console (port 8161) responds before returning.

### Stop the broker manually

```bash
./gradlew stopActiveMQBroker
```

### Test configuration

Most integration tests use the broker URLs and credentials defined as constants in
`ballerina/tests/test_config.bal`. The connection tests also read `brokerUrl`, `username` and
`password` from `ballerina/tests/Config.toml` (gitignored) when it exists. To override them, copy
the committed example and adjust:

```bash
cp ballerina/tests/Config.toml.example ballerina/tests/Config.toml
```

The default values target the Docker broker started by Gradle and require no changes
for local development.

### Broker containers

| Container | Port | Purpose |
|---|---|---|
| `activemq-test-server` | `61616` | Plain OpenWire — used by all non-SSL tests |
| `activemq-ssl-test-server` | `61617` | SSL OpenWire — used by SSL tests; mounts a pre-generated keystore/truststore and a custom `activemq.xml` |

## Build from the source

### Setting up the prerequisites

1. Download and install Java SE Development Kit (JDK) version 25. You can download it from either of the following sources:

    * [Oracle JDK](https://www.oracle.com/java/technologies/downloads/)
    * [OpenJDK](https://adoptium.net/)

   > **Note:** After installation, remember to set the `JAVA_HOME` environment variable to the directory where JDK was installed.

2. Download and install [Ballerina Swan Lake](https://ballerina.io/).

3. Export Github Personal access token with read package permissions as follows,

    ```bash
    export packageUser=<Username>
    export packagePAT=<Personal access token>
    ```

### Build options

Execute the commands below to build from the source.

1. To build the package:

   ```bash
   ./gradlew clean build
   ```

2. To run the tests:

   ```bash
   ./gradlew clean test
   ```

3. To build without the tests:

   ```bash
   ./gradlew clean build -x test
   ```

4. To run tests against different environments:

   ```bash
   ./gradlew clean test -Pgroups=<Comma separated groups/test cases>
   ```

5. To debug the package with a remote debugger:

   ```bash
   ./gradlew clean build -Pdebug=<port>
   ```

6. To debug with the Ballerina language:

   ```bash
   ./gradlew clean build -PbalJavaDebug=<port>
   ```

7. Publish the generated artifacts to the local Ballerina Central repository:

    ```bash
    ./gradlew clean build -PpublishToLocalCentral=true
    ```

8. Publish the generated artifacts to the Ballerina Central repository:

   ```bash
   ./gradlew clean build -PpublishToCentral=true
   ```

## Contribute to Ballerina

As an open-source project, Ballerina welcomes contributions from the community.

For more information, go to the [contribution guidelines](https://github.com/ballerina-platform/ballerina-lang/blob/master/CONTRIBUTING.md).

## Code of conduct

All the contributors are encouraged to read the [Ballerina Code of Conduct](https://ballerina.io/code-of-conduct).

## Useful links

* For example demonstrations of the usage, go to [Ballerina By Examples](https://ballerina.io/learn/by-example/).
* Chat live with us via our [Discord server](https://discord.gg/ballerinalang).
* Post all technical questions on Stack Overflow with the [#ballerina](https://stackoverflow.com/questions/tagged/ballerina) tag.
