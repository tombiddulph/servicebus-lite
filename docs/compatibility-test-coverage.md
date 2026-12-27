# Behavioural compatibility matrix

The `BehavioralCompatibility` suite runs the same SDK operations against
Service Bus Lite and, separately and only with explicit opt-in, a reference
service. The pinned SDK is `Azure.Messaging.ServiceBus` **7.21.0**. The Azure
scenario configuration targets **Standard or Premium**; Basic is not a target
for this suite. Neither Azure tier has been verified by the offline run below.
This matrix describes specific scenarios, not complete Service Bus parity.

| Scenario | Observable comparison | Local memory and SQLite | Azure Standard / Premium |
| --- | --- | --- | --- |
| SQL types | Integer and long equality; different integer, string, Boolean and missing property; subscription destination and count | Passed | Skipped / not verified |
| Dead-letter forwarding | Explicit dead-letter settlement, destination message and count, empty source DLQ | Passed | Skipped / not verified |
| Settlement | Abandon and redelivery, same message/new lock relationships, delivery count, complete, repeated-settlement SDK error category, remaining count | Passed | Skipped / not verified |
| Session ownership | Concurrent ownership SDK error category, owner delivery and completion | Passed | Skipped / not verified |
| Duplicate detection | Repeated and distinct message IDs, destination messages and count | Passed | Skipped / not verified |
| Scheduled expiry | No pre-due active or DLQ delivery after the TTL interval, expiry after activation into DLQ rather than active queue, counts | Passed | Skipped / not verified |

Local status reflects the focused Release test run in this change; reference
results are explicitly skipped, not passes. For actual reference results,
record the commit, SDK version, tier, date and individual test results without
publishing namespace names, credentials or payloads. A failed comparison is a
finding to investigate, not an automatic declaration that either implementation
is correct.

Observations use fixed synthetic message labels, logical destination labels,
counts, settlement outcomes, and `ServiceBusFailureReason` values. They are
sorted as a multiset, preserving duplicates. Run-specific entity names,
service-generated IDs, lock tokens, sequence numbers, and absolute timestamps
are not compared literally. Sequence identity and lock changes are compared as
relationships; scheduling uses a bounded pre-due check and an expiry window.
Unexpected payloads are reported only as `unexpected`. No throughput or
latency comparisons are made. This initial matrix does not exhaust SQL types,
forwarding topologies, or every settlement and expiry condition.

## Run locally

```sh
DOTNET_PROCESSOR_COUNT=2 dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=BehavioralCompatibility&Target=Local"
```

Reference tests have separate xUnit test cases and report **skipped** when not
configured. For explicit opt-in, connection-string safeguards, dedicated empty
namespace requirements, timeouts and cleanup instructions, see
[differential conformance](maintainers/differential-conformance.md). Select
only these comparisons with:

```sh
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter "Category=BehavioralCompatibility&Target=Reference"
```

## Known deviations and costs

The separate lifecycle suite records a known TTL dead-letter reason difference:
local uses `MessageTimeToLiveExpired`, while the Azure expectation there is
`TTLExpiredException`. The scheduled-expiry scenario above compares
destination/count, not reason. Other known emulator-specific deviations are
listed in [differential conformance](maintainers/differential-conformance.md).
No new Azure result was collected for this matrix.

Cloud runs create queues, a topic and subscriptions and perform management and
messaging operations. A dedicated Standard or Premium namespace and its
operations can incur charges even if tests fail or no messages remain. Review
current provider pricing, quotas and budget alerts before opting in; stop and
delete the dedicated namespace when no longer needed. A failed or interrupted
create can leave an entity requiring manual cleanup; the linked safety
contract explains how to inspect leftovers. Never run against production.
