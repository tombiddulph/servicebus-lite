# Diagnose a retry and reproduce a delivery

Use an isolated, in-memory broker with [samples/Config.json](../samples/Config.json)
and no competing clients. From the repository root after restoring .NET dependencies,
run in Bash with the default loopback ports free:

```bash
env -u SERVICEBUSLITE_METADATA_PATH SERVICEBUSLITE_OTEL_ENABLED=false \
  SERVICEBUSLITE_CONFIG_PATH="$PWD/samples/Config.json" \
  dotnet run --no-restore --project src/ServiceBusLite
```

Open `http://127.0.0.1:5300/$explorer/`. The tools work without Azure, a CDN or a
collector. Explorer sends drafts and uploaded files to the local broker process
over the browser connection. Use synthetic data on a [trusted machine](browser-safety.md).
For a baseline, keep **Metrics** visible in a second window with **Refresh every 5 seconds**
checked. See [retention and export settings](telemetry.md).

## Preview one rule

1. Open **Entities → events → west**. Under **Subscription rules**, select
   **Simulate rule** for `western`. The sample configuration owns this rule.
2. Enter `{"sys.Subject":"order","region":"west","priority":1}` in **Sample properties
   (JSON)** and select **Run simulation**. Expect **Matched** and `routed → yes (string)`.
   Change `west` to `east` and run again. Expect **No match**.
3. Optional: use **Create rule** on a subscription you created under your own topic.
   Name it `priority-west`, choose SQL, enter `region = 'west' AND priority = 1` as the filter and
   `SET routed = 'priority'` as the action. Expand **Simulate this rule** and run the
   first sample. Expect `routed → priority (string)`. **Cancel** discards the draft.
   **Save rule** changes live routing.

Simulation evaluates just that rule without saving or publishing. Use bare names for
application properties and `sys.Subject` for the subject. Sample values are JSON
scalars. Editing invalidates the result. See [supported filters and actions](filters.md).

## Compare a topic prediction with a real publish

1. **Peek** at both `events` subscriptions (`all` and `west`). Both should be empty.
2. Open **events → Send message**. Leave **Repeat count** at `1`. Enter `sample-order`
   as text, set **Correlation ID** to `routing-demo`, and **Add property** with name
   `region`, type `string` and value `east`. Select **Preview routing**.
3. Expect one copy for `all` and zero for `west`. Select **Edit draft**, change `east`
   to `west` and preview again. Expect one copy each. Expand `west` to see
   `routed: absent → string yes`. In a second tab, peek again: both subscriptions
   should still be empty.
4. **Send** once. After **Sent 1 of 1**, close the composer and peek again. Inspect
   each sequence under **Application properties**. Both have `region = west`;
   only `west` has `routed = yes`.
5. In **Activity**, search **Message or correlation ID** for `routing-demo`.
   Select **Lifecycle** on a copy. Expect one `Published` event and two `Copied`
   events with distinct instance IDs and the same parent. In **Metrics**, choose
   **Scope → Namespace** and **Show samples** under **Throughput**. With no other
   traffic, the routed copy rate should be twice the send rate for that interval.

Preview evaluates one draft against the topic rules at the displayed UTC time.
**Send** reuses the first prepared message. **Edit draft** discards the preview.
Rules can change before publication, especially for schedules that route at activation.
Within a subscription, matches without actions share one copy; Activity
attributes it to the first match. Each matching action creates a separate copy.
Preview allows up to 500 rules, counting at least one per subscription.
For automation, `POST /$explorer/api/v1/preview-routing` accepts a topic send request
under the [command safeguards](management-api.md#commands). Publishing
requires a separate `/send` request.

## Explain a retry

1. Under **Entities → orders → Send message**, enter `retry sample` and set
   **Correlation ID** to `retry-demo`. **Send** once and close the composer.
2. **Peek** and inspect the sequence. The inspector's **Lifecycle** tab shows current
   state, delivery count, deadlines and any dead-letter details. Peek takes no lock.
3. Open **Receive messages**. Choose **Main**, **Peek-lock**, maximum `1`. Select
   **Receive**, check the delivery and **Abandon** it. Receive again, select the
   redelivery and **Complete** it. Complete removes the message.
4. In **Activity**, filter by entity `orders`, result `Abandoned` and ID `retry-demo`.
   Filters use case-insensitive substrings. Select **Lifecycle** to see related events
   beyond the filters. Read from oldest to newest, **bottom to top**:
   `Published → Delivered (1) → Abandoned (1) → Delivered (2) → Completed (2)`.
   The instance stays the same across attempts. `LockExpired` would instead indicate
   that a lock elapsed. History rows have no settlement controls.

**Activity → Connections** shows current AMQP links, client roles, entity paths and
last activity. Explorer's in-process receiver opens no AMQP link. With an SDK client,
delivery counts reflect observed receives or send attempts; they cannot establish
settlement or identify which link handled a historical event. Credit and unsettled
counts are unavailable. A partial view shows up to 100 connections and 100 links.

## Follow a retry in operation logs

[Operation logs](telemetry.md#operation-logs) are optional, independent of OTLP and
off by default. They write compact JSON lines to stdout without payloads or
credentials. Use synthetic data only. Repeat the [retry steps](#explain-a-retry),
and look for a `publish`, two `receive` events and two `settlement` events for
`target: "queue:1c168adb"`. The second delivery has a fresh `span_id` and its own
latency; producer trace IDs stay consistent when supplied (the first three lines
are shown; the same entity always produces the same short target hash):

```json
{"timestamp":"2026-01-01T00:00:00.0000000+00:00","event":"operation","operation":"publish","target":"queue:1c168adb","outcome":"success","duration_ms":1.2,"trace_id":"33333333333333333333333333333333","span_id":"4444444444444444"}
{"timestamp":"2026-01-01T00:00:00.1000000+00:00","event":"operation","operation":"receive","target":"queue:1c168adb","outcome":"success","duration_ms":0.4,"trace_id":"33333333333333333333333333333333","span_id":"5555555555555555"}
{"timestamp":"2026-01-01T00:00:00.2000000+00:00","event":"operation","operation":"settlement","target":"queue:1c168adb","outcome":"success","duration_ms":0.7,"trace_id":"33333333333333333333333333333333","span_id":"6666666666666666"}
```

- **Native:** launch the broker with `SERVICEBUSLITE_OPERATION_LOGS=true` and
  `SERVICEBUSLITE_OTEL_ENABLED=false`, then run the retry in Explorer. Logs appear
  in the same terminal as the startup lines. Filter them with
  `| grep '"event":"operation"'` on Unix or `Select-String '"event":"operation"'`
  in PowerShell.
- **Docker:** add `-e SERVICEBUSLITE_OPERATION_LOGS=true` to the
  [container run command](docker.md), run the same retry and use
  `docker logs -f servicebus-lite`. No shell inside the container or collector is
  needed.
- **Aspire:** opt the resource in without adding a collector:
  `builder.AddServiceBusLite("messaging").WithEnvironment("SERVICEBUSLITE_OPERATION_LOGS", "true")`.
  Open the broker's **Console logs** in the Aspire dashboard and filter for
  `"event":"operation"`. `WithDiagnostics()` remains optional and separate.

## Import a template and cancel a batch

Save this UTF-8 JSON as `orders-demo.json`. Under **orders → Send message**, choose
**Import template** and select the file. This replaces the draft without sending.
Import resets the count to 1 and the rate to 10 messages per second.

```json
{
  "Version": 1,
  "DestinationKind": "Queue",
  "DestinationName": "orders",
  "Format": "Text",
  "Body": "item-{{counter}} at {{utc}}",
  "Subject": "demo-{{guid}}",
  "CorrelationId": "batch-demo",
  "ApplicationProperties": {
    "ordinal": { "Type": "long", "Value": "{{counter}}" },
    "region": { "Type": "string", "Value": "west" }
  },
  "Substitute": true
}
```

1. Check **Expand placeholders** and set **ID policy** to **Generate a new ID per send**.
   Set **Repeat count** to `10` and **Messages per second** to `1`. Both accept 1–100.
2. **Preview batch** shows the first message (`item-1`, UTC timestamp, generated
   subject and typed ordinal). Peek in another tab to verify `orders` is empty.
3. **Send** reuses that first message and prepares later ones individually. After
   **Confirmed 1 of 10**, select **Cancel batch**. The generator waits for any
   outstanding acknowledgement and stops starting sends. More than one may have
   finished. Compare the confirmed count with Peek and check the first body.
4. Check **Failed** and **Unknown** separately. Generation stops on the first error.
   For an uncertain outcome, look up the reported ID before retrying. Cancellation
   leaves confirmed messages and schedules intact. To cancel a pending schedule,
   inspect its exact sequence and choose **Cancel schedule → Confirm cancellation**.

Only `{{counter}}` (from 1), `{{utc}}` and `{{guid}}` expand, in text/JSON/XML bodies,
subject, correlation ID, reply-to and property values. Expressions stay literal.
The ID policy controls message IDs. Use `Base64` for binary bodies. Typed property
values use strings, including large integers; an explicit null uses `{"Type":"null","Value":null}`.
Version 1 requires the selected queue or topic to match. Use at most 128 properties
and a future UTC time for any `ScheduledFor` value. The template limit is 512 KiB;
the encoded AMQP message must fit 256 KiB including headers and properties.

To reproduce a failure later, keep only a reviewed synthetic template. **Export template**
saves the draft body, typed properties, destination, substitution choice and supplied
send fields, including any explicit ID or schedule. **Send a copy** from a current
message opens an editable draft and preserves the original; sending from a subscription
republishes to its topic. **Confirm move** on a dead letter removes the original on a
successful move.

## Replay a captured body

1. Use only synthetic data. In **Activity → Capture and retention**, choose **Capture
   message bodies → Confirm enable body capture**. This affects all users and entities.
2. Send `test replay` to `orders`. In **Activity**, select **Lifecycle** on the new
   `Published` event. **Show captured body** reveals the text. **Export selected
   metadata** still omits the body.
3. Choose **Replay in composer**, edit the text and check the destination. This
   creates a new draft. Review the ID and add any properties needed for routing;
   history does not retain the original envelope. For a topic use the publication
   event. Only **Send** publishes the draft. Peek to verify the new sequence.
4. **Stop capturing bodies** and confirm. The original events remain visible.
   See [retention and privacy](telemetry.md#optional-body-capture).

Deliveries and settlements do not capture the body again, so each payload is retained
once per publication or routed copy. A body that expired, was evicted or belonged to an
earlier broker run cannot replay, and the event's entity path must name one queue or topic.

## Clean up

1. With a generated message still visible, open **Activity → Capture and retention**.
   Select **Clear history → Confirm clear history**. Expect a gap and no retained events.
   Peek at `orders` again: the message remains. **Disable capture** also clears history
   broker-wide. Re-enable it to collect future events.
2. Review or delete files separately. **Export selected metadata** contains one
   event. **Export selected with body**, templates, the inspector's **Download original** and message search's
   **Download selected** contain payloads. Clearing history leaves files, saved grid
   views and recent entity names in place.
3. Stop this disposable broker to discard remaining in-memory messages. With SQLite,
   messages can survive restart.

[Scenario execution](test-scenarios.md), fault injection, clock manipulation and
namespace-wide reset are deferred.

The [browser tests](../tests/ServiceBusLite.UI.Tests/README.md) cover
[preview versus actual routing](../tests/ServiceBusLite.UI.Tests/MessageWorkflowTests.cs),
[template import and cancellation](../tests/ServiceBusLite.UI.Tests/TemplateTests.cs)
and [retry history and cleanup](../tests/ServiceBusLite.UI.Tests/ActivityTests.cs).
