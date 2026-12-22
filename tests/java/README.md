# Java SDK compatibility suite and quick-start

This directory contains a live compatibility suite for the official Java Service Bus SDK
(`com.azure:azure-messaging-servicebus`) against a freshly started `servicebus-lite` broker. It is
also the copyable quick-start for Java clients.

## Pinned versions and toolchain

| Component | Version |
| --- | --- |
| Java runtime | Eclipse Temurin JDK `21.0.13.1+2` (LTS, `x64`, Linux verified) |
| Maven | Apache Maven `3.9.11` (downloaded and SHA-512 verified by [`mvnw`](mvnw)) |
| Azure Service Bus SDK | `com.azure:azure-messaging-servicebus:7.19.2` |
| Test framework | JUnit Jupiter `5.11.4` |
| Compiler target | Java 21 (`maven.compiler.release=21`) |

The Maven project pins the SDK, compiler, surefire plugin and JUnit versions in [`pom.xml`](pom.xml).
The CI job in [`.github/workflows/test.yml`](../../.github/workflows/test.yml) installs Temurin 21.0.13
and runs this suite as an independent job with readiness and cleanup.

## Supported local transport and connection string

Use the documented local emulator connection string with `UseDevelopmentEmulator=true`:

```text
Endpoint=sb://127.0.0.1:15673;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

- The supported messaging transport is **AMQP 1.0 over plain TCP**, without TLS. Java
  `ServiceBusClientBuilder.transportType(AmqpTransportType.AMQP)` is the default and is set
  explicitly in the tests.
- `UseDevelopmentEmulator=true` makes the Java SDK use plain TCP and the default local port
  behavior. Do not use `AMQP_WEB_SOCKETS`; the listener does not accept WebSocket upgrades, and the
  suite verifies that WebSocket sends fail within a short timeout.
- The HTTP administration endpoint is `http://127.0.0.1:15303` on the local test ports (or
  `http://127.0.0.1:5300` with default broker settings). It is used by the test harness only to
  create and delete disposable queues/topics/subscriptions for messaging scenarios.
- The tests install a JVM `SecurityManager` loopback guard (`LoopbackGuard`) that records and
  rejects any non-loopback socket connect. One test attempts an SDK send to `192.0.2.1:15673` and
  verifies the attempt is blocked and recorded, proving the suite does not reach external services.

Override the test ports with `SERVICEBUSLITE_TEST_AMQP_PORT` and
`SERVICEBUSLITE_TEST_ADMIN_PORT`; defaults are `15673` and `15303`.

## Copyable quick-start

Create `Quickstart.java` from [`src/main/java/io/servicebuslite/sdk/Quickstart.java`](src/main/java/io/servicebuslite/sdk/Quickstart.java)
and add `com.azure:azure-messaging-servicebus:7.19.2` to your classpath:

```java
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import com.azure.messaging.servicebus.ServiceBusReceivedMessage;
import com.azure.messaging.servicebus.ServiceBusReceiverClient;
import com.azure.messaging.servicebus.ServiceBusSenderClient;
import com.azure.messaging.servicebus.models.ServiceBusReceiveMode;
import java.time.Duration;

public final class Quickstart {
    private static final String CONNECTION_STRING =
            "Endpoint=sb://127.0.0.1:15673;SharedAccessKeyName=RootManageSharedAccessKey;"
                    + "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    public static void main(String[] args) {
        String queue = args.length > 0 ? args[0] : "orders";

        try (ServiceBusSenderClient sender = new ServiceBusClientBuilder()
                .connectionString(CONNECTION_STRING)
                .sender()
                .queueName(queue)
                .buildClient()) {
            sender.sendMessage(new ServiceBusMessage("hello from the Java quick-start"));
        }

        try (ServiceBusReceiverClient receiver = new ServiceBusClientBuilder()
                .connectionString(CONNECTION_STRING)
                .receiver()
                .queueName(queue)
                .receiveMode(ServiceBusReceiveMode.PEEK_LOCK)
                .buildClient()) {
            for (ServiceBusReceivedMessage message : receiver.receiveMessages(1, Duration.ofSeconds(10))) {
                System.out.println("Received: " + message.getBody().toString());
                receiver.complete(message);
            }
        }
    }
}
```

## Run the live suite

Build the broker or use an installed `servicebus-lite` executable, then run:

```bash
export JAVA_HOME=/path/to/jdk-21.0.13.1+2
export PATH="$JAVA_HOME/bin:$PATH"
tests/java/run-live.sh /path/to/servicebus-lite
```

`run-live.sh` starts a fresh broker on AMQP `15673` and HTTP `15303`, polls
`http://127.0.0.1:15303/health` until `{"ready":true}`, runs `tests/java/mvnw -f tests/java/pom.xml test`,
and terminates the broker and removes its temporary directory in a `trap` on every exit path.
Tests create uniquely named entities and delete them in `finally` blocks.

To run against a broker you already started on those ports:

```bash
tests/java/mvnw -f tests/java/pom.xml test
```

Set `SERVICEBUSLITE_MVN` to use an already installed Maven 3.9.11 instead of the wrapper's verified
download, or `MAVEN_HOME` to an existing Maven 3.9.11 installation.

## Verified scenarios

Evidence is in [`MessagingLiveTest.java`](src/test/java/io/servicebuslite/sdk/MessagingLiveTest.java),
[`NetworkGuardTest.java`](src/test/java/io/servicebuslite/sdk/NetworkGuardTest.java) and
[`AdministrationClientCapabilityTest.java`](src/test/java/io/servicebuslite/sdk/AdministrationClientCapabilityTest.java).

| Scenario | Result |
| --- | --- |
| Public emulator connection string with `UseDevelopmentEmulator=true` over plain AMQP TCP | Verified: send, peek-lock receive, complete, empty receive timeout |
| Message properties | Verified: message id, correlation id, subject, content type and application properties round-trip |
| Abandon and redelivery | **Partial:** broker abandons and redelivers with an incremented delivery count, but Java 7.19.2 reports `ServiceBusException` (`Accepted{}`) because the broker replies with `Accepted` instead of `Released`; the test catches that response and verifies redelivery/complete |
| Dead-letter queue | **Partial:** message moves to DLQ, is received from `DEAD_LETTER_QUEUE`, and can be completed; the same disposition mismatch raises `Accepted{}` for `deadLetter()`. Custom dead-letter reason/description from Java is not preserved; the broker returns the default `DeadLettered` reason because Java encodes info keys as strings while the broker looks up symbol keys |
| Routed subscription | Verified: topic publish fans out to a default subscription and a SQL-filtered subscription; SQL action property appears only on the matching subscription; non-matching message is absent |
| Empty queue | Verified with a 2-second receive timeout (returns empty and waits) |
| Missing entity | Verified within 20-second timeouts. Send raises `ServiceBusException` with reason `GENERAL_ERROR` and a cause containing `status-code: NOT_FOUND` / `No processor was found`; receive raises a terminated-receiver `RuntimeException` wrapping the same AMQP not-found cause. Java 7.19.2 does not surface `MESSAGING_ENTITY_NOT_FOUND` for this broker link-detach text |
| WebSocket transport | Verified rejected: `AmqpTransportType.AMQP_WEB_SOCKETS` fails with `ServiceBusException` before the timeout |
| Peek | **Blocked:** `peekMessage()` fails with `ServiceBusException` (`RequestResponseChannel didn't receive the acknowledgment...`). The Java SDK sends an AMQP management request with an unsigned 64-bit message id; broker AMQPNetLite `Properties.MessageId` casting closes the connection with `Unable to cast object of type 'System.UInt64' to type 'System.String'`. The suite keeps this as a live regression test documenting the gap |
| Non-loopback network guard | Verified: direct socket and official SDK connection attempts to `192.0.2.1` are blocked and recorded; no external connections from other tests |

## Administration evaluation (separate from verified messaging)

`com.azure:azure-messaging-servicebus:7.19.2` **does** include the official
`ServiceBusAdministrationClient`, but it is not usable against the local HTTP emulator endpoint:

- Its generated HTTP request host is hardcoded as `https://{endpoint}`.
- `connectionString(...)` and `endpoint(...)` parse the URL and keep only `getHost()`, dropping the
  emulator administration port.

`AdministrationClientCapabilityTest` builds the official client with a capturing `HttpClient` and
verifies that a request uses `https://127.0.0.1/...` on the default port rather than
`http://127.0.0.1:15303`. **Administration through the official Java client is therefore recorded
as unsupported** and is not counted as a verified messaging scenario. The raw HTTP management
endpoint is used only for test setup/cleanup; the broker's HTTP administration itself is covered by
the .NET, Python and JavaScript suites in [`docs/compatibility.md`](../../docs/compatibility.md).

## Limitations recorded separately

These Java SDK 7.19.2 / broker AMQPNetLite 2.5.5 interoperability gaps are deliberately exercised
and documented rather than hidden:

1. `peekMessage()` management requests are rejected by the broker because of the unsigned
   message-id cast described above.
2. `abandon()` and `deadLetter()` operations apply on the broker, but the broker replies with
   `Accepted` for every disposition; Java 7.19.2 treats that as an error for `Released`/`Rejected`
   expectations.
3. Custom dead-letter reason and description sent by Java are not preserved; the broker stores the
   default `DeadLettered` reason.
4. Missing-entity failures do not map to `ServiceBusException` / `MESSAGING_ENTITY_NOT_FOUND` for
   receive and map to `GENERAL_ERROR` for send, although the underlying AMQP cause contains the
   not-found detail.
5. The official Java administration client cannot address plain HTTP on a non-default port.

See [`docs/compatibility.md`](../../docs/compatibility.md) for the compatibility matrix and other
SDK evidence.
