# Local broker metrics

Open **Metrics** in Explorer (`/$explorer/metrics`) to compare sends, fan-out, deliveries,
settlements and backlog for the namespace or a selected queue, topic or subscription.
Each chart has a latest/peak summary and a **Show samples** table. Bars use the time
of the observation, with the newest on the right. A short baseline mark means zero;
a blank interval has no known value. Select an entity to open its filtered messages.
`?instance=<guid>` selects a particular live entity. All assets are local.
[OTLP export](telemetry.md) stays independently opt-in.

## Reading a series

The in-process management reader implements `ServiceBusLite.Management.IMetricReader`.
For example, with a running `AmqpHost host`:

```csharp
var reader = (IMetricReader)host.CreateManagementReader();
var snapshot = reader.GetMetrics(windowMinutes: 5);
var latest = snapshot.Samples[^1];
Console.WriteLine($"{latest.SampledAt:O} main depth: {latest.Gauges.MainDepth}");
foreach (var (id, point) in latest.Entities!)
    Console.WriteLine($"{id.Name}: {point.PerSecond.Delivered} messages/s");
```

`GetMetrics` accepts **1, 5, 15 or 60** minutes (default 1). The first call takes a
baseline. Readers on the same host share one on-demand sample per five seconds across
all windows and scopes. Visible, connected Metrics tabs request a refresh about every
five seconds unless paused. Closing the page stops that tab's requests. Another reader
can continue sampling. The host creates no metrics timer, listener or exporter.

Samples run oldest to newest over `(latest − window, latest]`. The sampler retains at
most 720 points and caches only the four supported views. `SampledAt` is UTC;
`SampleAgeSeconds` measures time since the latest observation at refresh. Age, window
selection and rates use the monotonic clock. When paused, use the UTC time to assess
how old a displayed sample is now.

Rates divide each counter's increase by the actual elapsed seconds. **Zero** means a
known idle interval or empty gauge. **Null** means unavailable. A first reading, a
decrease (reset), or a missing endpoint of an interval leaves that rate unknown.
After ten seconds or more between observations, all rates restart from a baseline;
missing points are never filled. A restart starts an empty series. An entity recreated
with the same name gets a new identity and baseline.

## Inputs and units

| Field | Meaning |
| --- | --- |
| `Sent` | Logical messages accepted at ingress, including each batch item. Count a scheduled send once at acceptance. |
| `RoutedCopies` | Copies committed to subscriptions by routing, including fan-out. A batch of three matching two subscriptions can add three sends and six copies. |
| `Delivered` | Deliveries including retries, deferred retrieval and receive-and-delete. A deferred receive-and-delete counts once. |
| `Completed`, `Abandoned` | Messages successfully settled by the respective disposition. |
| `Expired`, `DeadLettered` | Committed expirations and moves to a DLQ. Expiration with dead-lettering increments both. |
| `MainDepth` | All committed main-store entries, including pending topic sends. |
| `Active`, `Locked`, `Deferred`, `Scheduled` | Available, held by a receiver, deferred for retrieval, and awaiting activation. Reading metrics never runs expiry or activation. |
| `DeadLetterDepth` | Current DLQ population across states, excluded from main-store counts. |
| `Connections`, `Links` | Open AMQP connections and attached data links, including DLQ links. Control links are excluded. Connections are namespace-wide. |
| `WorkingSetBytes`, `SqliteBytes` | Resident process memory and SQLite main file length in bytes. Excludes WAL and shared memory. Unavailable measurements (including SQLite in memory mode) are null. |

## Limits and gaps

The first five rows are rates from committed diagnostic events. Failed and rolled-back
changes contribute nothing. Copies count at their topic and destination subscription;
the namespace counts each copy once. Queue and subscription figures include their DLQ.
The sampler reads at most 40 pages of 256 events per interval. Disabled capture, a
cursor gap, an omitted path or exhausting the page budget makes the interval's rates
unknown. Independent depth and connection gauges can still be available.

The series tracks at most 64 entities (queues and subscriptions first, then topics).
When truncated, namespace depths are unknown; namespace rates still cover all events.
Main and DLQ totals use constant-time collection counts per entity. Unchanged state
breakdowns are reused. Recounts share a budget of 4,096 main entries per sample;
when a queue would exceed the remaining budget its breakdown and aggregate state
counts are unknown. No message body is read. A truncated AMQP snapshot suppresses
connection and link counts. Missing link paths suppress entity link counts.

For standalone sampler users only, `SuccessfulPublishOperations`, `SuccessfulReceiveOperations` and
`SuccessfulSettlementOperations` are process-wide **operations per second** from
`servicebuslite.operations`. A single publish can contain a batch and a settlement
can represent several different dispositions. These rates never populate message
fields. Dispose a standalone sampler to detach its listener. The host disables this
listener and leaves all three operation fields null to avoid mixing brokers.
Entity identity stays in the local snapshot and out of exported tags. Snapshots
contain no message bodies, properties, IDs, connection endpoints or database paths.
