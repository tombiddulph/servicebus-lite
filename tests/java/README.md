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
- `ServiceBusAdministrationClient` in `7.19.2` always dials `https://{host}` and drops custom ports, so administration is verified over opt-in HTTPS on port `443` (see [HTTPS administration on port 443](#https-administration-on-port-443)).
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

## HTTPS administration on port 443

`HttpsAdministrationLiveTest` is opt-in and connects the official
`ServiceBusAdministrationClient` to `https://127.0.0.1` on port `443` with
`Endpoint=sb://127.0.0.1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;`.
It exercises namespace properties, queue CRUD/list/runtime properties, topic
CRUD/list, subscription CRUD/list/runtime properties, and SQL and correlation
rule CRUD/list.

`run-https-admin.sh` generates an ephemeral loopback CA, server certificate
(`SAN=IP:127.0.0.1,DNS:localhost`) and PKCS#12 truststore in a temporary
directory, starts a fresh broker with `SERVICEBUSLITE_ADMIN_HTTPS_PEM` on port
`443`/AMQP `15693`, waits for HTTPS `/health`, and runs the probe:

```bash
export JAVA_HOME=/path/to/jdk-21.0.13.1+2
export PATH="$JAVA_HOME/bin:$PATH"
tests/java/run-https-admin.sh /path/to/servicebus-lite
```

- Requires `openssl`, `keytool`, `java` and `curl`. Use `SERVICEBUSLITE_BROKER`
  instead of the argument if preferred.
- Binding `127.0.0.1:443` requires root, `CAP_NET_BIND_SERVICE`, or the Linux
  `net.ipv4.ip_unprivileged_port_start` lowered to `443`; the script attempts
  `sudo -n sysctl -w net.ipv4.ip_unprivileged_port_start=443` when non-root and
  restores the previous value on exit. See
  [docs/https.md](../../docs/https.md#https-administration-on-port-443) for the
  Docker `-p 127.0.0.1:443:5300` recipe and manual trust setup.
- The truststore is passed to the forked test JVM through the `surefire.jvmArgs`
  Maven property (wired into `pom.xml`'s surefire `argLine`), keeping Maven's
  own truststore intact.

## Verified scenarios

Evidence lives in [`MessagingLiveTest.java`](src/test/java/io/servicebuslite/sdk/MessagingLiveTest.java), [`NetworkGuardTest.java`](src/test/java/io/servicebuslite/sdk/NetworkGuardTest.java), [`AdministrationClientCapabilityTest.java`](src/test/java/io/servicebuslite/sdk/AdministrationClientCapabilityTest.java) and [`HttpsAdministrationLiveTest.java`](src/test/java/io/servicebuslite/sdk/HttpsAdministrationLiveTest.java).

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
| HTTPS administration `:443` | Official `ServiceBusAdministrationClient` manages namespace properties, queues, topics, subscriptions, SQL/correlation rules, lists and runtime properties over trusted HTTPS on port `443` (`run-https-admin.sh`). |

## Limitations

- `ServiceBusAdministrationClient` in Java SDK `7.19.2` is unsupported against the local plain HTTP admin endpoint because it hardcodes `https://{host}` and drops custom ports (`AdministrationClientCapabilityTest` records this; the plain live suite uses raw HTTP only for setup/cleanup). Opt-in HTTPS administration is supported and tested on port `443` via `run-https-admin.sh`.
- In Java SDK `7.19.2`, the four-argument `createRule(topic, rule, subscription, options)` overload swaps subscription and rule relative to the three-argument overload, and correlation rule application properties are serialized as `xsd:string`; the HTTPS probe accounts for both SDK behaviours.
- In `7.19.2`, missing-entity sends map to `MESSAGING_ENTITY_NOT_FOUND`, while receive still surfaces a terminated-receiver `RuntimeException` wrapping `NOT_FOUND`; a missing deferred sequence surfaces `GENERAL_ERROR` wrapping Reactor `NoSuchElementException`. See [SDK compatibility](../../docs/compatibility.md#sdks).
