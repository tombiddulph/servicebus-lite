# Differential lifecycle conformance

The differential suite runs the same tagged `Azure.Messaging.ServiceBus` **7.21.0** scenarios against local in-memory and SQLite brokers in normal CI. Separate opt-in targets cover an explicitly authorized, dedicated empty Azure Service Bus namespace or Microsoft Service Bus Emulator. Normal CI never reads cloud credentials or connects to an external target.

## Scenarios and tags

Every scenario carries `Category=DifferentialConformance`, a `Scenario` tag, and either `Target=Local` or `Target=Reference`.

| Scenario tag | Covered observable outcome |
|---|---|
| `LockExpiryRenewal` | Peek-lock delivery count and deadline tolerance, lock renewal extends the deadline, settlement after expiry reports `MessageLockLost`, and redelivery gets a new lock token. |
| `DeferredRetrieval` | Deferred messages disappear from the active queue, can be retrieved by requested sequence numbers, settle, and report `MessageNotFound` for an absent sequence. |
| `DlqSettlement` | Explicit dead-letter reason/description, DLQ abandon redelivery with incremented delivery count, and DLQ complete draining only that delivery. |
| `Ttl` | A short message TTL expires into the DLQ while a longer default entity TTL message remains receivable. |
| `ScheduleCancellation` | Cancelling one scheduled message prevents activation while another scheduled message becomes visible near its due time. |
| `Routing` | Topic fan-out to the default subscription and SQL filter/action isolation to the matching subscription. |
| `SubscriptionUpdates` | Updating delivery settings preserves a waiting message and applies the new lock duration; rule updates change live routing. |
| `ErrorTypes` | Typed `ServiceBusException` reasons for missing entities, missing deferred sequences, reused lock tokens, and non-transient flags where expected. |

Timing assertions use explicit tolerances rather than exact sleeps or wall-clock equality. Generated identifiers (sequence numbers, lock tokens, enqueue and lock timestamps) are compared only for invariants such as redelivery identity, preservation across deferral, and fresh lock tokens, not exact values.

## Local CI runs

The local tests are xUnit theories over durable=false (in-memory) and durable=true (temporary SQLite file). Each case starts an isolated in-process loopback AMQP host and HTTP administration listener on free ports, creates uniquely named test-owned entities, and disposes the host and temporary directory afterwards. No Azure account, emulator container, external connection or credential is required.

```sh
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=DifferentialConformance&Target=Local"
```

Use `Scenario=<tag>` to run one scenario, for example `--filter "Category=DifferentialConformance&Scenario=LockExpiryRenewal"`. A normal `dotnet test -c Release` runs these local cases; the opt-in reference cases are skipped.

## Opt-in reference runs

Reference runs require **both** an explicit target choice and that target's own opt-in variables. Azure and Microsoft emulator settings are separate, so credentials for one target cannot enable the other.

### Microsoft emulator

Use only a local, dedicated, empty emulator instance configured without shared application entities. Supply separate messaging and HTTP administration development connection strings.

```bash
export SERVICEBUS_DIFFERENTIAL_TARGET=MicrosoftEmulator
export SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING='Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
export SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING='Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
export SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET=YES
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=DifferentialConformance&Target=Reference"
```

The emulator option refuses non-loopback endpoints and connection strings without `UseDevelopmentEmulator=true`.

### Azure

Use only a dedicated empty Azure Service Bus namespace you are explicitly authorized to use for tests. Keep credentials in a secret store or local environment, not in shell history or committed files. The exact namespace host must be confirmed in its own variable.

```bash
export SERVICEBUS_DIFFERENTIAL_TARGET=Azure
export SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING='Endpoint=sb://your-dedicated-test-namespace.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...'
export SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE='your-dedicated-test-namespace.servicebus.windows.net'
export SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET=YES
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=DifferentialConformance&Target=Reference"
```

`SERVICEBUS_AZURE_REFERENCE_ADMIN_CONNECTION_STRING` can supply a separate administration connection string; it defaults to the messaging connection string. Both endpoints must match `SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE`. The Azure option refuses loopback endpoints and connection strings containing `UseDevelopmentEmulator=true`. The namespace must support HTTP administration for topics and subscriptions (for example Standard or Premium for topic scenarios).

### Safety and cleanup contract

- **Explicit consent and refusal:** Missing or invalid target selection/consent fails instead of running. Shared or production targets with existing entities are refused: before creating anything, each reference scenario lists queues and topics and requires both to be empty. A non-empty target, wrong namespace confirmation, wrong transport/endpoint class, missing consent, or invalid timeout fails without creating resources.
- **Separate targets:** Microsoft emulator and Azure each require their own target-specific connection strings and `ALLOW_DEDICATED_TARGET=YES`.
- **Test-owned resources only:** Each run creates uniquely tagged `sbl-diff-<12-char-run-id>-<scenario>` queues/topics through HTTP administration. Ownership is recorded only after the create response confirms success. Cleanup deletes only those confirmed names in reverse creation order with a separate 15-second timeout, treats already-missing entities as success, and fails the test if deletion cannot be verified. It never drains, purges, or deletes pre-existing entities, and never deletes names whose create was rejected, conflicted, cancelled, timed out, or failed.
- **Ambiguous create outcomes:** If a create request times out, is cancelled, loses its response, or fails after the request may have reached the server, the outcome is ambiguous. The scenario stops with a redacted failure and does not retry or delete that name automatically. Before rerunning, inspect the dedicated target for leftover `sbl-diff-<run-id>-*` test names and manually remove only the verified test-owned resource. Cleanup deletion failures are also bounded and fail the test; inspect the target manually when deletion cannot be verified.
- **Bounded time and cost:** Scenarios use fixed small message/entity counts, no retries (`MaxRetries = 0`), a 10-second SDK call timeout, and a 60-second total scenario timeout. Set `SERVICEBUS_DIFFERENTIAL_TIMEOUT_SECONDS` to an integer from 10 to 120 to adjust the bound. Cleanup is bounded separately.
- **Redacted failures:** Reference tests catch unexpected SDK exceptions and report only the scenario name and target kind; endpoints, connection strings, credentials, tokens, and raw exception details are withheld. Assertion messages use synthetic run-tag data only. Local CI tests fail with normal xUnit diagnostics because they only touch loopback test hosts.

The existing single-queue reference smoke in [compatibility.md](compatibility.md#opt-in-net-reference-queue-smoke-test) remains a separate, narrower opt-in that does not create or delete entities.

## SDK versions and expected deviations

The pinned SDK is `Azure.Messaging.ServiceBus` **7.21.0** (see [`ServiceBusLite.Conformance.csproj`](../tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj)). Record the SDK version, target kind/version/image digest, commit and date when sharing a reference result. Redact credentials and endpoints before opening or attaching diagnostics.

Known expected deviations and pending prerequisites:

| Area | Expected difference / condition | Tracking |
|---|---|---|
| TTL dead-letter reason | Azure documents `TTLExpiredException`; `servicebus-lite` emits `MessageTimeToLiveExpired`. The matcher requires the documented reason per target (and accepts either on the Microsoft emulator until recorded). | Azure contract and local deviation tracked under #188/#174 |
| Subscription updates on Microsoft emulator | Updating a populated subscription can stop further peeks/receives on that subscription. The reference `SubscriptionUpdates` scenario is skipped for `MicrosoftEmulator` with this linked issue; local and Azure still run it. | [Microsoft emulator issue #161](https://github.com/Azure/azure-service-bus-emulator-installer/issues/161) |
| DLQ settlement on Microsoft emulator | An intermittent emulator link drop can surface `MessageLockLost` while settling a DLQ delivery. Treat that observed failure as a known emulator deviation, not a new broker difference. | [Microsoft emulator issue #157](https://github.com/Azure/azure-service-bus-emulator-installer/issues/157) |
| Long-running session handler | Sessions are not yet supported by `servicebus-lite` (#15). Add a long-running session handler scenario when #15 lands; expect the emulator idle-link drop to differ from Azure for handlers with no broker I/O. | #15 and [Microsoft emulator issue #142](https://github.com/Azure/azure-service-bus-emulator-installer/issues/142) |

Any other failure is an unexpected difference. Capture the SDK version, target kind, scenario tag, redacted error/reason and whether `IsTransient` was set, then link a follow-up issue before widening an expected-deviation entry. No new external reference run is claimed by the local CI change itself; existing recorded Microsoft emulator smoke evidence remains in [compatibility.md](compatibility.md#recorded-microsoft-emulator-reference).
