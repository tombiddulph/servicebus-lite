# Diagnostic workflows in Explorer

Start an isolated in-memory broker with [samples/Config.json](../samples/Config.json) and the [Explorer host](management-ui.md):

**Bash**

```bash
# Terminal 1: broker
env -u SERVICEBUSLITE_METADATA_PATH \
  SERVICEBUSLITE_OTEL_ENABLED=false \
  SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
  SERVICEBUSLITE_CONFIG_PATH="$PWD/samples/Config.json" \
  dotnet run --no-restore --project src/ServiceBusLite.Native

# Terminal 2: Explorer
dotnet run --project src/ServiceBusLite.Explorer.Host
```

**PowerShell**

```pwsh
# Terminal 1: broker
Remove-Item Env:SERVICEBUSLITE_METADATA_PATH -ErrorAction SilentlyContinue
$env:SERVICEBUSLITE_OTEL_ENABLED = 'false'
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
$env:SERVICEBUSLITE_CONFIG_PATH = (Resolve-Path 'samples\Config.json').Path
dotnet run --no-restore --project src/ServiceBusLite.Native

# Terminal 2: Explorer
dotnet run --project src/ServiceBusLite.Explorer.Host
```

Open `http://127.0.0.1:5301/$explorer/`. Optionally keep **Metrics** open in another tab with **Refresh every 5 seconds** enabled.

## Preview one rule

1. Open **Entities → events → west** and select **Simulate rule** on `western`.
2. Enter `{"sys.Subject":"order","region":"west","priority":1}` in **Sample properties (JSON)** and select **Run simulation**. Expect **Matched** (`routed → yes (string)`). Change `west` to `east` for **No match**.
3. On your own topic and subscription, choose **Create rule** (`priority-west`, SQL filter `region = 'west' AND priority = 1`, action `SET routed = 'priority'`) and expand **Simulate this rule**. **Cancel** discards the draft; **Save rule** updates live routing.

Simulation evaluates that rule without saving or publishing. Use bare names for application properties, `sys.Subject` for subject, and JSON scalars for values (see [Filters](filters.md)).

## Compare topic routing preview with a real publish

1. **Peek** both `events` subscriptions (`all` and `west`) to confirm they are empty.
2. Open **events → Send message** (`body`: `sample-order`, **Correlation ID**: `routing-demo`, string property `region = east`) and choose **Preview routing**.
3. Expect one copy for `all` and zero for `west`. Choose **Edit draft**, set `region = west`, and preview again: expect one copy each, with `west` showing `routed: absent → string yes`. Both subscriptions remain empty.
4. Select **Send**, close the composer, and peek both subscriptions: both have `region = west`, and only `west` has `routed = yes`.
5. In **Activity**, search **Message or correlation ID** for `routing-demo` and open **Lifecycle** on a copy: one `Published` and two `Copied` events share a parent with distinct instance IDs.

- Within a subscription, matches without actions share one copy; each matching action adds a copy.
- Select **Explain SQL rules** to inspect each evaluated predicate, three-valued result, and property presence (without exposing operand values). Select **Follow forwarding** to trace downstream topic hops and upstream action changes.
- For scripted previews, call `POST /$explorer/api/v1/preview-routing` ([Local JSON API](management-api.md#commands)).

## Trace a retry

1. In **Entities → orders → Send message**, send `retry sample` with **Correlation ID** `retry-demo`.
2. **Peek** and open **Lifecycle** in the inspector to view state, delivery count, deadlines, and DLQ details without locking.
3. Open **Receive messages** (**Main**, **Peek-lock**, max `1`), receive, and **Abandon**. Receive again and **Complete**.
4. In **Activity**, filter by entity `orders`, result `Abandoned`, and ID `retry-demo`, then open **Lifecycle**. Oldest to newest (bottom to top): `Published → Delivered (1) → Abandoned (1) → Delivered (2) → Completed (2)`.

**Activity → Connections** displays live AMQP links, client roles, entity paths, and last activity. Explorer's receive panel uses the local management channel rather than opening an AMQP link.

## Follow a retry in operation logs

[Operation logs](telemetry.md#operation-logs) write one JSON line per completed operation to stdout. Repeat [Trace a retry](#trace-a-retry) to see one `publish`, two `receive`, and two `settlement` lines for the hashed target (`queue:1c168adb`); redelivery gets a new `span_id` while preserving any producer `trace_id`.

**Bash**

```bash
SERVICEBUSLITE_OPERATION_LOGS=true SERVICEBUSLITE_OTEL_ENABLED=false \
  dotnet run --project src/ServiceBusLite.Native | grep '"event":"operation"'
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_OPERATION_LOGS = 'true'
$env:SERVICEBUSLITE_OTEL_ENABLED = 'false'
dotnet run --project src/ServiceBusLite.Native | Select-String '"event":"operation"'
```

- **Docker:** Pass `-e SERVICEBUSLITE_OPERATION_LOGS=true` and run `docker logs -f servicebus-lite`.
- **Aspire:** Add `.WithOperationLogs()` and filter **Console logs** for `"event":"operation"`.

## Import a template and cancel a batch

Save this UTF-8 JSON as `orders-demo.json`, then open **orders → Send message → Import template**:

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

1. Enable **Expand placeholders**, set **ID policy** to **Generate a new ID per send**, **Repeat count** to `10`, and **Messages per second** to `1`.
2. Select **Preview batch** to inspect item 1 while `orders` stays empty.
3. Select **Send**, then press **Cancel batch** after **Confirmed 1 of 10** and compare confirmed counts with Peek.
4. Check **Failed** and **Unknown** counts separately; for `Unknown`, search the reported message ID before retrying.

Supported placeholders are `{{counter}}` (from 1), `{{utc}}`, and `{{guid}}` (expanded in text/JSON/XML bodies, subject, correlation ID, reply-to, session ID, reply-to session ID, and property values). Use `Base64` for binary bodies and `{"Type":"null","Value":null}` for explicit nulls.

## Replay a captured body

1. In **Activity → Capture and retention**, choose **Capture message bodies → Confirm enable body capture** (broker-wide).
2. Send `test replay` to `orders`, open **Lifecycle** on `Published`, and select **Show captured body**.
3. Choose **Replay in composer**, review destination, ID, and routing properties, and **Send** (for topics, replay from `Published`).
4. Choose **Stop capturing bodies** when done ([Telemetry](telemetry.md#activity-and-body-capture)).

Bodies are captured once per publication or routed copy and cannot be replayed if evicted, expired, or from a previous broker run.

## Lifecycle observations in message traces

Explorer's message trace and MCP's `trace_message` include a lifecycle observation derived from retained activity metadata:

- Each observation refers to one broker-observed copy, not every routed copy or downstream system state.
- History is bounded and cleared on restart; missing matches report unknown, reused message IDs can be ambiguous (select a `publicationId` to disambiguate), and `Delivered` means delivery was observed rather than that its lock is still active.
- Duplicate-suppressed sends and unmatched topic publications are recorded as distinct events.
- In MCP, summary responses and truncated pages mark the observation as incomplete until you page to the final event within the fixed trace snapshot.

## Clean up

1. In **Activity → Capture and retention**, choose **Clear history** (or **Disable capture**). Queued messages remain.
2. Delete any exported files separately (`Export selected with body`, templates, and downloads contain payloads).
3. Stop the in-memory broker to discard remaining messages.

## Limits

| Feature | Limit |
| --- | --- |
| Routing preview rules | 500 rules (empty subscriptions count as 1) |
| Connections snapshot | 100 connections and 100 links |
| Batch repeat count / rate | 1–100 messages; 1–100 messages/s |
| Template file size | 512 KiB JSON (Version 1 requires matching entity) |
| Application properties | 128 per message |
| Encoded AMQP message | 256 KiB including headers and properties |
