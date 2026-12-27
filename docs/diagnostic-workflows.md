# Diagnostic workflows in Explorer

Start an isolated, in-memory broker with [samples/Config.json](../samples/Config.json), the local management channel enabled, and no competing clients. Then start the separate Explorer host in a second terminal:

```bash
# Terminal 1: headless broker
env -u SERVICEBUSLITE_METADATA_PATH SERVICEBUSLITE_OTEL_ENABLED=false \
  SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
  SERVICEBUSLITE_CONFIG_PATH="$PWD/samples/Config.json" \
  dotnet run --no-restore --project src/ServiceBusLite.Native

# Terminal 2: separate managed Explorer host
dotnet run --project src/ServiceBusLite.Explorer.Host
```

Open `http://127.0.0.1:5301/$explorer/`. Use synthetic data on a trusted machine ([SECURITY.md](../SECURITY.md), [browser-safety.md](browser-safety.md)). Explorer and broker must run as the same OS user in the same OS namespace; the local management channel does not cross container boundaries. Optionally keep **Metrics** open in another window with **Refresh every 5 seconds** enabled ([telemetry.md](telemetry.md)).

## Preview one rule

1. Open **Entities → events → west** and select **Simulate rule** on `western` (owned by `Config.json`).
2. Enter `{"sys.Subject":"order","region":"west","priority":1}` in **Sample properties (JSON)** and select **Run simulation**. Expect **Matched** (`routed → yes (string)`). Change `west` to `east` and rerun for **No match**.
3. Optional: on your own topic and subscription, choose **Create rule** (`priority-west`, SQL filter `region = 'west' AND priority = 1`, action `SET routed = 'priority'`) and expand **Simulate this rule**. **Cancel** discards the draft; **Save rule** updates live routing.

Simulation evaluates only that rule without saving or publishing. Use bare names for application properties, `sys.Subject` for the subject, and JSON scalars for values; edits invalidate the result (see [filters.md](filters.md)).

## Compare topic routing preview with a real publish

1. **Peek** both `events` subscriptions (`all` and `west`) to confirm they are empty.
2. Open **events → Send message** (**Repeat count** `1`, body `sample-order`, **Correlation ID** `routing-demo`, string property `region = east`) and choose **Preview routing**.
3. Expect one copy for `all` and zero for `west`. Choose **Edit draft**, set `region = west`, and preview again: expect one copy each, with `west` showing `routed: absent → string yes`. Confirm in another tab that both subscriptions stay empty.
4. Select **Send**, close the composer, and peek both subscriptions: both have `region = west`; only `west` has `routed = yes`.
5. In **Activity**, search **Message or correlation ID** for `routing-demo` and open **Lifecycle** on a copy: one `Published` and two `Copied` events share a parent with distinct instance IDs. In **Metrics → Scope → Namespace → Throughput**, routed copy rate is double the send rate.

Within a subscription, matches without actions share one copy (attributed to the first match); each matching action adds a copy. Rules may change before publish—especially for scheduled messages, which route at activation. For scripted previews, call `POST /$explorer/api/v1/preview-routing` ([management-api.md](management-api.md#commands)).

Select **Explain SQL rules** before previewing to see each evaluated predicate,
three-valued result and property presence. Comparisons identify null, missing,
and incompatible operands without displaying their values. Select **Follow
forwarding** as well to see downstream evaluations and the upstream actions
that supplied their inputs. Explanations are bounded; a truncation notice means
some details are omitted. AND and OR evaluate both operands.

## Trace a retry

1. In **Entities → orders → Send message**, send `retry sample` with **Correlation ID** `retry-demo`.
2. **Peek** and open **Lifecycle** in the inspector to view state, delivery count, deadlines, and DLQ details without locking.
3. Open **Receive messages** (**Main**, **Peek-lock**, max `1`), receive, and **Abandon**. Receive again and **Complete**.
4. In **Activity**, filter by entity `orders`, result `Abandoned`, and ID `retry-demo` (case-insensitive substrings), then open **Lifecycle**. Oldest to newest (**bottom to top**): `Published → Delivered (1) → Abandoned (1) → Delivered (2) → Completed (2)` on one instance ID (`LockExpired` appears on lock timeout).

**Activity → Connections** displays a live snapshot of AMQP links, client roles, entity paths, and last activity. Explorer's receive panel uses the broker's local management receiver and opens no AMQP link; SDK counters reflect observed attempts rather than settlement.

## Follow a retry in operation logs

[Operation logs](telemetry.md#operation-logs) write one JSON line per completed operation to stdout (off by default, independent of OTLP). Repeat [Trace a retry](#trace-a-retry) to see one `publish`, two `receive`, and two `settlement` lines for the hashed target (`queue:1c168adb`); the redelivery gets a new `span_id` while keeping any producer `trace_id`.

- **Native / managed debug:** launch with `SERVICEBUSLITE_OPERATION_LOGS=true SERVICEBUSLITE_OTEL_ENABLED=false dotnet run --project src/ServiceBusLite.Native` and filter stdout with `grep '"event":"operation"'` (Bash) or `Select-String '"event":"operation"'` (PowerShell).
- **Docker:** pass `-e SERVICEBUSLITE_OPERATION_LOGS=true` ([docker.md](docker.md)) and run `docker logs -f servicebus-lite`.
- **Aspire:** add `.WithOperationLogs()` to `AddServiceBusLite("messaging")` (or `AddServiceBusLiteTool("messaging")`) and filter **Console logs** for `"event":"operation"`.

## Import a template and cancel a batch

Save this UTF-8 JSON as `orders-demo.json`, then open **orders → Send message → Import template** (replaces the draft without sending; resets repeat count to `1` and rate to `10` msg/s):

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
2. Select **Preview batch** to inspect item 1 (`item-1`, UTC timestamp, generated subject, typed `ordinal`) while `orders` stays empty.
3. Select **Send**, then press **Cancel batch** after **Confirmed 1 of 10**. Sending halts once any in-flight acknowledgement completes; compare confirmed counts with Peek.
4. Check **Failed** and **Unknown** counts separately; generation stops on the first error. For `Unknown`, search the reported message ID before retrying. To cancel a pending schedule, inspect its sequence and choose **Cancel schedule → Confirm cancellation**.

Only `{{counter}}` (from 1), `{{utc}}`, and `{{guid}}` expand (in text/JSON/XML bodies, subject, correlation ID, reply-to, and property values). Use `Base64` for binary bodies, strings for typed values (including 64-bit integers), and `{"Type":"null","Value":null}` for explicit nulls. **Export template** saves the draft; **Send a copy** creates an editable draft preserving the original; **Confirm move** removes a DLQ original atomically.

## Replay a captured body

1. In **Activity → Capture and retention**, choose **Capture message bodies → Confirm enable body capture** (broker-wide).
2. Send `test replay` to `orders`, open **Lifecycle** on `Published`, and select **Show captured body** (**Export selected metadata** omits bodies).
3. Choose **Replay in composer**, review destination, ID, and routing properties (history omits the full envelope), and **Send**. For topics, replay from `Published`.
4. Choose **Stop capturing bodies** and confirm ([telemetry.md](telemetry.md#optional-body-capture)).

Bodies are captured once per publication or routed copy and cannot be replayed if evicted, expired, or from a previous broker run.

## Clean up

1. In **Activity → Capture and retention**, choose **Clear history → Confirm clear history** (or **Disable capture** to stop future collection). Queued messages remain.
2. Delete exported files separately (`Export selected with body`, templates, **Download original**, and **Download selected** contain payloads).
3. Stop the in-memory broker to discard remaining messages (SQLite persists messages across restarts).

## Limits

| Feature | Limit |
| --- | --- |
| Routing preview rules | 500 rules (empty subscriptions count as 1) |
| Connections snapshot | 100 connections and 100 links (no credit/unsettled counts) |
| Batch repeat count / rate | 1–100 messages; 1–100 messages per second |
| Template file size | 512 KiB JSON (Version 1 requires matching entity) |
| Application properties | 128 per message |
| Encoded AMQP message | 256 KiB including headers and properties |
# Lifecycle observations in message traces

Explorer's message trace and MCP's `trace_message` include a lifecycle observation
derived from retained activity metadata. The observation identifies its supporting
event and refers to one broker-observed copy, not the state of every routed copy.
It is not a live queue inspection, and settlement does not prove delivery to an
external system. Missing matches are unknown, reused IDs can be ambiguous, and
truncated event lists are incomplete; an empty queue never implies completion.
History can be evicted, disabled or lost on restart. Delivered means a delivery was
observed, not that its lock is still valid.

Duplicate-suppressed sends and unmatched topic publications have distinct retained
events. Reused message IDs can match both the accepted publication and a suppressed
send; select a publication ID to distinguish them. Unmatched means no subscription
route matched at publication or scheduled activation, not an external delivery result.
Capture gaps, including periods before capture was enabled, can hide later events.

For a resolved MCP trace, a summary or a page that omits later events reports an
incomplete lifecycle observation without evidence. A final event page can identify the last
retained observation within its fixed snapshot, but remains incomplete when earlier
events are on preceding pages. Later broker activity is not included; request a
new trace to observe it.
