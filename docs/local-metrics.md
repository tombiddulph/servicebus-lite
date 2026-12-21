# Local broker metrics

`ServiceBusLite.Diagnostics.LocalMetricSampler` is an in-process dashboard reader.
Host registration, broker counters and a UI endpoint are still pending. No environment
variable enables a dashboard. [OTLP export](telemetry.md) stays independently opt-in.

## Reading a series

Share one sampler across local observers. Supply a fast `Func<LocalMetricInput>` that
reads committed cumulative counters and current gauges. Return `default` for a completely
unavailable source. Do not enumerate messages or fetch explorer pages to fill the input.

`Snapshot(windowMinutes)` accepts **1, 5, 15 or 60** (default 1). The first call takes a
baseline and attaches a listener to the existing `Telemetry.Meter`. Requests within five
seconds share the reading, even across different windows. There is no timer. For continuous
history, have the host request a snapshot every five seconds. Dispose the sampler with
its owner to detach the listener and release history.

Samples run oldest to newest over `(latest − window, latest]`. The sampler retains at
most 720 points and caches only the four supported views. `SampledAt` is UTC;
`SampleAgeSeconds` measures time since the latest observation at read time. Age, window
selection and rates use the monotonic clock. Add time since receipt when displaying
a cached result.

Rates divide each counter's increase by the actual elapsed seconds. **Zero** means a
known idle interval or empty gauge. **Null** means unavailable. A first reading, a
decrease (reset), or a missing endpoint of an interval leaves that rate unknown.
After ten seconds or more between observations, all rates restart from a baseline;
missing points are never filled. Plot gaps as gaps. Recreate the sampler when replacing
the source with another broker instance.

## Inputs and units

| Field | Meaning |
| --- | --- |
| `Sent` | Logical messages accepted at ingress, including each batch item. Count a scheduled send once at acceptance. |
| `RoutedCopies` | Copies committed to subscriptions by routing, including fan-out. A batch of three matching two subscriptions can add three sends and six copies. |
| `Delivered` | Actual message deliveries, including redeliveries. |
| `Completed`, `Abandoned` | Messages successfully settled by the respective disposition. |
| `Expired`, `DeadLettered` | Committed expirations and moves to a DLQ. Expiration with dead-lettering increments both. |
| `Active`, `Locked`, `Deferred`, `Scheduled` | Current main-store counts by state. Count pending topic sends once. |
| `DeadLetterDepth` | Current DLQ population across states, excluded from main-store counts. |
| `Connections`, `Links` | Currently open AMQP connections and attached links. |

The first five rows are cumulative message totals in `MessageTotals`; pass the last
three as instantaneous `MetricGauges`. Supply nonnegative values only. Failed and
rolled-back changes contribute nothing. Unwired values must stay null.

`SuccessfulPublishOperations`, `SuccessfulReceiveOperations` and
`SuccessfulSettlementOperations` are process-wide **operations per second** from
`servicebuslite.operations`. A single publish can contain a batch and a settlement
can represent several different dispositions. These rates never populate message
fields. The listener retains no tag values and creates no instruments, providers or
exporters. Keep local entity identity outside this series and out of exported tags.

Example first snapshot with only connection and link gauges available (camel-case JSON):

```json
{
  "windowMinutes": 1,
  "sampleAgeSeconds": 2,
  "samples": [{
    "sampledAt": "2026-01-01T12:00:00+00:00",
    "perSecond": {
      "sent": null, "routedCopies": null, "delivered": null, "completed": null,
      "abandoned": null, "expired": null, "deadLettered": null,
      "successfulPublishOperations": null, "successfulReceiveOperations": null,
      "successfulSettlementOperations": null
    },
    "gauges": {
      "active": null, "locked": null, "deferred": null, "scheduled": null,
      "deadLetterDepth": null, "connections": 1, "links": 0
    }
  }]
}
```
