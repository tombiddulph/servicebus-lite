# NServiceBus prerequisites and test plan

**Untested.** NServiceBus is excluded from automated framework runs pending licence review; [Issue #200](https://github.com/tombiddulph/servicebus-lite/issues/200) tracks the sample and live transport checks.

## Licensing prerequisites

Both candidate packages set `requireLicenseAcceptance: true` and target .NET 10:

- `NServiceBus` **10.2.8** ([NuGet catalogue](https://api.nuget.org/v3/catalog0/data/2026.08.05.14.24.20/nservicebus.10.2.8.json))
- `NServiceBus.Transport.AzureServiceBus` **6.5.2** ([NuGet catalogue](https://api.nuget.org/v3/catalog0/data/2026.11.12.08.18.58/nservicebus.transport.azureservicebus.6.5.2.json))

Before restoring packages or enabling CI:

- **Public samples:** Review Particular's [licence notice](https://github.com/Particular/NServiceBus/blob/master/LICENSE.md) ([RPL 1.5](https://opensource.org/license/RPL-1.5) and commercial terms). Keep any test client separate from the Apache-2.0 broker and exclude vendor binaries from distribution.
- **Local tests & CI:** Confirm in writing which terms cover local runs, public samples, recurring CI, and published artefacts — Particular's [non-production agreement](https://particular.net/eula/non-production) restricts distribution and disclosure and has time-limited evaluation/development periods. Never commit licence material or credentials.

## Connectivity to check

- Particular's [Azure Service Bus transport docs](https://docs.particular.net/transports/azure-service-bus/) specify `UseDevelopmentEmulator=true`, `TopicTopology.Default` (topic-per-event), installer provisioning, and an emulator `MaxDeliveryCount` of `10`.
- Verify whether the transport can target separate loopback AMQP (`5672`) and HTTP admin (`5300`) ports.
- Test all three [transaction modes](https://docs.particular.net/transports/azure-service-bus/transaction-support) independently: `SendsAtomicWithReceive` (default), `ReceiveOnly`, and `None`.

## Planned test matrix

Run each scenario against an isolated local broker (recording versions, settings, ports, and sanitised outcomes):

| Scenario | Evidence required |
| --- | --- |
| Standard & custom ports | Verify AMQP messaging and HTTP admin independently on `5672`/`5300` and isolated `18671`/`18301`. |
| Provisioning & repeat startup | Confirm queues, topic, and subscriptions are created and survive endpoint restart. |
| Order flow & pub/sub | Send `SubmitOrder` and observe `OrderSubmitted` at both `billing` and `shipping`. |
| Send/reply | Match correlated reply payload to the originating request. |
| Immediate & delayed retry | Induce a transient failure and confirm retry attempts and eventual success (distinguishing immediate vs delayed). |
| Scheduled delivery | Verify delivery occurs on or after due time (within timing tolerance). |
| Terminal error | Exhaust retries and confirm the message lands in the configured error destination. |
| Transaction modes | Verify `None`, `ReceiveOnly` (redelivery on failure), and `SendsAtomicWithReceive` (no leaked outgoing message on failed commit; redelivery + single output on retry). |
| SQLite restart | Enqueue a pending order, restart the SQLite broker, and verify delivery and settlement after restart. |
