# NServiceBus prerequisites and test plan

**Untested.** NServiceBus is excluded from the automated framework checks.
[Issue #200](https://github.com/tombiddulph/servicebus-lite/issues/200) tracks
the sample and live transport tests.

## Before restoring packages

Both candidate packages require license acceptance:

| Package | Version-specific NuGet metadata | Observation |
| --- | --- | --- |
| NServiceBus 10.2.8 | [Catalog entry](https://api.nuget.org/v3/catalog0/data/2026.08.05.14.24.20/nservicebus.10.2.8.json) | `requireLicenseAcceptance: true`; targets .NET 10. |
| NServiceBus.Transport.AzureServiceBus 6.5.2 | [Catalog entry](https://api.nuget.org/v3/catalog0/data/2026.11.12.08.18.58/nservicebus.transport.azureservicebus.6.5.2.json) | `requireLicenseAcceptance: true`; targets .NET 10 and requires NServiceBus `>=10.2.8` and `<11`. |

* **Public examples and distribution:** The publisher's [license notice](https://github.com/Particular/NServiceBus/blob/master/LICENSE.md)
  describes an [RPL 1.5](https://opensource.org/license/RPL-1.5) option and
  a separate agreement. Under RPL, review whether any sample, scripts or other
  components qualify as deployed extensions and how to meet the source and
  notice requirements in section 6. Keep the test client separate from the
  Apache-2.0 broker and exclude vendor binaries from distribution.
* **Local development and tests:** Particular's [pricing FAQ](https://particular.net/pricing/faq)
  says non-production environments are free of charge; this does not resolve
  the applicable license terms. The [non-production agreement](https://particular.net/eula/non-production)
  treats installation or use as acceptance. It sets aside 14 days to evaluate
  a commercial arrangement, followed by a 90-day development period. Extensions
  require a written request and approval. On termination, use must stop and the
  software must be removed. Confirm which terms apply before restoring packages.
* **Unattended CI:** independently confirm that the intended automated use,
  operator, duration and any artifacts are covered by an appropriate license
  and project approval. The non-production agreement limits use to internal,
  non-commercial purposes and restricts distribution and disclosure. Ask
  Particular to confirm coverage of public samples, recurring CI and published
  results in writing before relying on that agreement for these activities.
  Do not commit or expose license material, credentials, or sensitive logs.

## Connectivity

Particular's [transport documentation](https://docs.particular.net/transports/azure-service-bus/)
specifies `UseDevelopmentEmulator=true` for the Microsoft emulator. Its
[configuration guide](https://docs.particular.net/transports/azure-service-bus/configuration)
describes `TopicTopology.Default` as topic-per-event, installer and entity
creation requirements, and an emulator `MaxDeliveryCount` of 10. These are
settings to check against a fresh `servicebus-lite` namespace. The transport
applies creation settings when it creates each entity.

The broker has separate loopback listeners: AMQP defaults to 5672 and HTTP
administration to 5300 ([safety limits](../../SECURITY.md#local-safety-limits)).
Start by checking whether the transport can target separate messaging and
administration ports. Record actual destinations and any manual provisioning. Use
only disposable loopback instances, synthetic data and dummy credentials; never
connect to a live namespace.

Particular documents [transaction modes](https://docs.particular.net/transports/azure-service-bus/transaction-support):
`SendsAtomicWithReceive` is the default, `ReceiveOnly` uses peek-lock and
`None` uses receive-and-delete. Verify each mode independently.

## Test matrix

Use the [shared broker runner](https://github.com/tombiddulph/servicebus-lite/issues/197) for each
isolated scenario. Set a timeout and record versions, settings, ports,
entity names and sanitized outcomes. Report failed and skipped checks separately.

| Scenario | Evidence required |
| --- | --- |
| Standard ports | When 5672/5300 are free, verify AMQP send/receive and HTTP administration independently. If occupied, skip the check. |
| Custom ports | On isolated 18671/18301, verify AMQP messaging and HTTP administration reach their respective listeners. |
| Provisioning and repeat startup | With the named topology and installer settings recorded, observe required queues, topic and subscriptions created; stop and restart endpoints against the same broker, then show they start and exchange messages again. |
| Order flow and pub/sub | Send a synthetic SubmitOrder; observe the matching OrderSubmitted independently at billing and shipping subscriptions, with both subscriptions identified. |
| Send/reply | Match a reply to the originating request and confirm the expected response payload. |
| Immediate retry | Induce a controlled transient failure, observe a subsequent attempt and successful handling; capture attempt IDs and timing. |
| Delayed retry | Induce a controlled transient failure, observe a subsequent attempt after the configured delay and successful handling; distinguish it from immediate retry. |
| Scheduled delivery | Observe no early delivery and eventual delivery after the configured due time, allowing a recorded timing tolerance. |
| Terminal error | Exhaust configured retries for a permanent failure and observe the message in the named configured error destination, not just an exception log. |
| `None` | With retries configured appropriately for the mode, demonstrate basic delivery; do not claim redelivery or atomicity. |
| `ReceiveOnly` | Fail processing and observe the same input redelivered; then succeed and independently verify it is settled. Do not claim outgoing sends were atomic. |
| `SendsAtomicWithReceive` | Stage an outgoing message and fail before commit; identify distinct attempts, verify no failed-attempt output, then show input redelivery, exactly one successful-attempt output and settled input. Disable application deduplication and outbox so they cannot mask leakage. |
| SQLite restart | Queue a pending synthetic order in a disposable SQLite broker, stop and restart with the same database, and observe the same order delivered and settled after restart. |
