# Java SDK compatibility suite and quick-start

Live compatibility suite and quick-start for `com.azure:azure-messaging-servicebus` against a local `servicebus-lite` broker. See [SDK compatibility](../../docs/compatibility.md#sdks).

## Pinned versions

| Component | Version |
| --- | --- |
| Java runtime | Eclipse Temurin JDK `21.0.13.1+2` (LTS, `x64`, Linux verified) |
| Maven | Apache Maven `3.9.11` (SHA-512 verified by [`mvnw`](mvnw)) |
| Azure Service Bus SDK | `com.azure:azure-messaging-servicebus:7.19.2` |
| Test framework | JUnit Jupiter `5.11.4` |
| Compiler target | Java 21 (`maven.compiler.release=21`) |

Versions are pinned in [`pom.xml`](pom.xml) and [`.github/workflows/test.yml`](../../.github/workflows/test.yml).

## Transport and connection string

```text
Endpoint=sb://127.0.0.1:15673;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

- Uses **AMQP 1.0 over plain TCP** (`AmqpTransportType.AMQP`); `UseDevelopmentEmulator=true` disables TLS. `AMQP_WEB_SOCKETS` is unsupported.
- Default test ports are `15673` (AMQP) and `15303` (HTTP admin); override with `SERVICEBUSLITE_TEST_AMQP_PORT` and `SERVICEBUSLITE_TEST_ADMIN_PORT`.
- A JVM `SecurityManager` (`LoopbackGuard`) blocks and records any non-loopback socket connection so tests cannot reach external services.

## Quick-start

See [`Quickstart.java`](src/main/java/io/servicebuslite/sdk/Quickstart.java) for a standalone send/receive example using `com.azure:azure-messaging-servicebus:7.19.2`.

## Run the live suite

Start a fresh broker and run the suite with `run-live.sh` (waits for `/health` on `15303`, runs Maven tests, and cleans up on exit):

```bash
export JAVA_HOME=/path/to/jdk-21.0.13.1+2
export PATH="$JAVA_HOME/bin:$PATH"
tests/java/run-live.sh /path/to/servicebus-lite
```

Against an already running broker on those ports:

```bash
tests/java/mvnw -f tests/java/pom.xml test
```

- Set `SERVICEBUSLITE_MVN` or `MAVEN_HOME` to use a pre-installed Maven `3.9.11` instead of the SHA-512-verified wrapper download.
- Set `MAVEN_ARGS="-ntp -C -s tests/java/ci-settings.xml"` to reproduce CI's Maven Central mirror and strict checksum verification.

## Verified scenarios

Evidence lives in [`MessagingLiveTest.java`](src/test/java/io/servicebuslite/sdk/MessagingLiveTest.java), [`NetworkGuardTest.java`](src/test/java/io/servicebuslite/sdk/NetworkGuardTest.java) and [`AdministrationClientCapabilityTest.java`](src/test/java/io/servicebuslite/sdk/AdministrationClientCapabilityTest.java).

| Scenario | Verified behaviour |
| --- | --- |
| Send, receive and complete | Plain AMQP TCP with `UseDevelopmentEmulator=true`, peek-lock receive and completion. |
| Message properties | Message ID, correlation ID, subject, content type and application properties round-trip. |
| Abandon and redelivery | First delivery exposes the 0-based AMQP header delivery count; abandon redelivers with an incremented delivery count and completes cleanly. |
| Dead-letter queue | Moves message to `DEAD_LETTER_QUEUE` preserving custom reason/description, then completes. |
| Deferred retrieval | Defers a locked message, retrieves it by sequence number in `DEFERRED` state, completes it, and verifies the completed sequence surfaces a bounded failure. |
| Peek | Observes message and properties without locking/consuming; returns `null` after completion. |
| Routed subscription | Topic fans out to default and SQL-filtered subscriptions; SQL action applies only to matches. |
| Empty queue | Returns empty after a 2-second receive timeout. |
| Missing entity | Send maps to `MESSAGING_ENTITY_NOT_FOUND`; receive terminates the receiver with a `RuntimeException` wrapping `AmqpException` condition `NOT_FOUND`. |
| WebSocket transport | `AMQP_WEB_SOCKETS` send fails within timeout; queue remains empty. |
| Non-loopback guard | Direct socket and SDK connection attempts to `192.0.2.1` are blocked and recorded. |

## Limitations

- `ServiceBusAdministrationClient` in Java SDK `7.19.2` is unsupported against the local plain HTTP admin endpoint because it hardcodes `https://{host}` and drops custom ports (`AdministrationClientCapabilityTest` records this; tests use raw HTTP only for setup/cleanup).
- In `7.19.2`, missing-entity sends map to `MESSAGING_ENTITY_NOT_FOUND`, while receive still surfaces a terminated-receiver `RuntimeException` wrapping `NOT_FOUND`; a missing deferred sequence surfaces `GENERAL_ERROR` wrapping Reactor `NoSuchElementException`. See [SDK compatibility](../../docs/compatibility.md#sdks).
