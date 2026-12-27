# Differential lifecycle conformance

The differential suite runs the same tagged `Azure.Messaging.ServiceBus` **7.21.0** scenarios against local in-memory and SQLite brokers in normal CI, with opt-in reference targets for a dedicated empty Microsoft Service Bus Emulator or Azure Service Bus namespace. Normal CI never reads cloud credentials or makes external connections.

The companion [behavioural compatibility matrix](../compatibility-test-coverage.md)
documents six additional direct local-versus-reference observation comparisons,
their offline results, the skipped cloud status and cost guidance. Those tests
use `Category=BehavioralCompatibility` rather than `DifferentialConformance`;
the same consent and cleanup rules below apply.

## Scenarios and tags

Every scenario carries `Category=DifferentialConformance`, a `Scenario` tag, and `Target=Local` or `Target=Reference`.

| Scenario tag | Covered observable outcome |
|---|---|
| `LockExpiryRenewal` | Peek-lock delivery count and deadline tolerance, lock renewal extension, `MessageLockLost` after expiry, and fresh lock token on redelivery. |
| `SessionProcessor` | SDK renews a 2 s session lock through a 5 s handler and auto-completes one delivery. |
| `LongSessionProcessor` | Same check with a 30 s session lock and a real 305 s handler (requires separate long-run consent). |
| `DeferredRetrieval` | Deferred messages leave the active queue, retrieve by sequence number, settle, and report `MessageNotFound` for absent sequences. |
| `DlqSettlement` | Explicit dead-letter reason/description, DLQ abandon redelivery with incremented delivery count, and DLQ complete. |
| `Ttl` | Short message TTL expires into the DLQ while a longer entity-default TTL message stays receivable. |
| `ScheduleCancellation` | Cancelling one scheduled message prevents activation while another activates near its due time. |
| `Routing` | Topic fan-out to the default subscription and SQL filter/action isolation on matching subscriptions. |
| `SubscriptionUpdates` | Updating delivery settings preserves waiting messages and applies the new lock duration; rule updates alter live routing. |
| `ErrorTypes` | Typed `ServiceBusException` reasons (missing entity, missing deferred sequence, reused lock token) and `IsTransient` flags. |

Timing checks use explicit tolerances, and generated IDs/timestamps are checked for invariants (identity, preservation, uniqueness) rather than exact values.

## Local runs

Local cases run as xUnit theories over in-memory (`durable=false`) and temporary SQLite (`durable=true`) hosts on ephemeral loopback ports. Normal `dotnet test -c Release` runs them while skipping reference targets:

```sh
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=DifferentialConformance&Target=Local"
```

Filter a single scenario with `&Scenario=<tag>`. For the 305 s session renewal test on both local stores concurrently (335 s budget per store; cannot enable reference runs):

```sh
SERVICEBUS_DIFFERENTIAL_LONG_LOCAL=YES \
  dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=DifferentialConformance&Target=Local&Scenario=LongSessionProcessor"
```

## Opt-in reference runs

### Consent rules

- Set `SERVICEBUS_DIFFERENTIAL_TARGET` to `MicrosoftEmulator` or `Azure` **and** provide that target's dedicated connection strings plus `*_ALLOW_DEDICATED_TARGET=YES`.
- Target settings are strictly isolated: `MicrosoftEmulator` rejects non-loopback hosts or missing `UseDevelopmentEmulator=true`; `Azure` rejects loopback hosts, `UseDevelopmentEmulator=true`, or endpoints that do not match `SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE`.
- `LongSessionProcessor` additionally requires `SERVICEBUS_DIFFERENTIAL_LONG_REFERENCE=YES` (exact value); without it, the long reference case stays skipped even when reference runs are enabled.

### Microsoft emulator (dedicated empty loopback instance)

```bash
export SERVICEBUS_DIFFERENTIAL_TARGET=MicrosoftEmulator
export SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING='Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
export SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING='Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
export SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET=YES
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=DifferentialConformance&Target=Reference"
```

### Azure (dedicated empty Standard/Premium namespace)

Keep credentials in a secret store or local environment, never in committed files or shell history. `SERVICEBUS_AZURE_REFERENCE_ADMIN_CONNECTION_STRING` is optional and defaults to the messaging connection string.

```bash
export SERVICEBUS_DIFFERENTIAL_TARGET=Azure
export SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING='Endpoint=sb://your-dedicated-test-namespace.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=...'
export SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE='your-dedicated-test-namespace.servicebus.windows.net'
export SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET=YES
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=DifferentialConformance&Target=Reference"
```

Add `SERVICEBUS_DIFFERENTIAL_LONG_REFERENCE=YES` and `&Scenario=LongSessionProcessor` to run the 305 s session check against the configured target.

## Safety and cleanup contract

- **Empty-target gate:** Before creating anything, each reference scenario lists queues and topics and refuses any non-empty target. Invalid configuration or missing consent fails without creating resources.
- **Strict ownership:** Runs create `sbl-diff-<12-char-run-id>-<scenario>` entities via HTTP administration and record ownership only after confirmed creation. Cleanup deletes only confirmed names in reverse order (15 s budget; already-missing succeeds; unverified deletion fails the test) and never touches pre-existing entities.
- **Ambiguous creates:** If a create request times out or loses its reply, the test stops with a redacted failure without auto-deleting the name. Manually inspect and remove any leftover `sbl-diff-<run-id>-*` entity before rerunning.
- **Bounded execution:** Fixed small counts, `MaxRetries = 0`, 10 s SDK call timeout, 60 s scenario budget (`SERVICEBUS_DIFFERENTIAL_TIMEOUT_SECONDS` accepts `10`–`120`; `LongSessionProcessor` adds 305 s), plus a separate 10 s stop/close budget.
- **Redacted failures:** Unexpected reference exceptions report only scenario name and target kind—never endpoints, connection strings, credentials, or raw payloads.

The narrower single-queue smoke test in [compatibility.md](../compatibility.md) remains separate and creates no entities. See also [reference-traces.md](reference-traces.md).

## Expected deviations

Pinned SDK: `Azure.Messaging.ServiceBus` **7.21.0** ([`ServiceBusLite.Conformance.csproj`](../../tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj)). Record SDK version, target kind/version, and commit when sharing reference results (redact endpoints and credentials).

| Area | Expected difference / condition | Reference |
|---|---|---|
| TTL dead-letter reason | Azure emits `TTLExpiredException`; `servicebus-lite` emits `MessageTimeToLiveExpired`. Matchers check the target's expected reason (accepting either on Microsoft emulator until recorded). | Local deviation |
| Subscription updates (Microsoft emulator) | Updating a populated subscription can stall further reads; `SubscriptionUpdates` is skipped on `MicrosoftEmulator` (runs on local and Azure). | [Emulator issue #161](https://github.com/Azure/azure-service-bus-emulator-installer/issues/161) |
| DLQ settlement (Microsoft emulator) | Intermittent link drops can surface `MessageLockLost` while settling DLQ deliveries. | [Emulator issue #157](https://github.com/Azure/azure-service-bus-emulator-installer/issues/157) |
| Long session handler (Microsoft emulator) | Idle receiver links may drop past 5 minutes despite SDK renewal; check against this issue before attributing failures locally. | [Emulator issue #142](https://github.com/Azure/azure-service-bus-emulator-installer/issues/142) |

Treat any other mismatch as an unexpected regression and link an issue before extending this table.
