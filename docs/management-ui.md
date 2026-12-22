# Local management UI and Service Bus Explorer

**Product specification v0.1 · in development.** [Delivery tracker #73](https://github.com/tombiddulph/servicebus-lite/issues/73) lists dependencies and parallel workstreams.

## Available now

Run `dotnet run --project src/ServiceBusLite` at the repository root. Open `http://127.0.0.1:5300/$explorer/` in a browser with WebSockets enabled. This is a single local namespace. Credentials are unchecked; use synthetic data.

1. Open **Entities → orders → Send message**. Send `{"id":102,"quantity":0}`, close the composer and select the sequence number. **Peek** leaves the message available. Inspect typed properties and body bytes, save a grid view, or open **Search and export messages**. Downloads can contain payloads.
2. Choose **Receive messages** and receive one message in peek-lock mode. Select the delivery and dead-letter it with reason `InvalidQuantity`. A peek row cannot be settled. Receive-and-delete removes a message immediately after confirmation. Leaving the page stops renewal; outstanding locks expire normally.
3. Open **Dead letters**, follow the failed delivery and choose **Send a copy**. Change the quantity to `2` and send it with a fresh ID. The original remains in the DLQ. A subscription copy publishes to its parent topic, so every matching subscription can get a copy.
4. For a failure you have **not** already copied, **Resubmit or move** lets you edit the message, review its destination and confirm the source name. The replacement and source removal commit together. For a subscription, the default destination is its parent topic. Check the predicted fan-out before confirming.
5. To remove the original you copied earlier, select **Dead-letter (DLQ)** in the grid, inspect the exact sequence and open **Delete messages**. Review that single deletion or the displayed page of up to 100 rows. For a subset, open **Search and export messages**, set **Search subqueue**, run the search and check the rows to remove. Open **Delete messages** within those results. Verify the name, scope and eligible sequences before typing the entity name. Each batch commits separately. New arrivals, active locks, deferred and scheduled messages survive. Refresh after an interrupted operation before deciding whether to try again.
6. Open **Activity** for recent transitions and AMQP connections, or **Metrics** for local rates and depths. Diagnostic history is bounded, metadata-only by default and lost on restart. **Configuration** exports definitions and compares an uploaded file without changing the broker.

### Navigate the workspace

Choose a queue or topic in the sidebar. Selecting a topic also lists its subscriptions. **Manage entities** opens the entity table, settings and creation actions. On small screens use **Toggle sidebar** to switch between the directory and the current page. Drag the sidebar edge or focus it and use Left/Right. Double-click to reset its width.

Up to nine entity tabs stay open in this browser session. Opening another replaces the oldest tab. Switching back repeats a non-consuming peek using that tab's subqueue, state, starting sequence and selection. Tabs remember the broker's entity instance, so a deleted and recreated queue needs a fresh selection. Reloading drops the other tabs. Leaving an entity stops receiver renewal; settle any locks first.

Select a sequence to inspect its body and properties. Drag the divider above the inspector or use Up/Down to resize the split. Open **Columns and saved views** to adjust the width of a built-in column. The browser remembers dimensions. Hover over a relative timestamp for its exact UTC value, or open **Lifecycle**.

Right-click an entity or message, or press **Shift+F10** on its link or sequence button, for actions such as **Peek dead letters** and **Copy message ID**. **Copy view** copies the current inspector tab. **Connection** has separate copy buttons for HTTP administration and AMQP messaging.

| Shortcut | Action |
| --- | --- |
| Ctrl+K | Find commands, entities, preferences and keyboard shortcuts |
| Ctrl+B or / | Toggle the sidebar or focus its entity filter |
| Alt+1 through Alt+9 / Alt+W | Switch to a numbered tab / close the active tab |
| Alt+R | Refresh the current peek |
| Ctrl+Enter | Open the composer; in a normal draft, send it |
| Alt+Shift+F | Format the JSON or XML body in the composer |

In the composer, use Left/Right on the tab strip. **Body** holds the editor, **Properties** contains headers and typed application properties, and **Advanced** contains scheduling, TTL, ID policy and batch settings. **Templates** imports and exports drafts. **Preview** checks the first generated message or simulates routing without publishing. Review the destination and count before sending.

### Edit and inspect JSON

In **Send message**, choose **Body format → JSON**. The offline editor highlights JSON, indents new lines and marks syntax errors. Use the gutter to fold objects and arrays. **Ctrl+F** (**⌘F** on macOS) opens find and replace; **Esc** closes search and **Tab** moves out of the editor. **Plain editor** switches to a standard text area without changing the draft. The broker validates the final message after any batch substitutions.

**Format JSON** and **Minify JSON** rewrite the draft explicitly. Both accept up to 16 KiB and 32 levels of nesting. Formatting can change string escapes and line endings. An unedited imported body or message copy retains the original bytes.

The inspector opens valid JSON objects and arrays up to 16 KiB in a read-only viewer, even without a content type. Use **Inspector view → Compact JSON** or **Text**, **Expand body**, and **Copy view** to work with the displayed representation. **Download original** always returns the original bytes. Find works here too.

The [CodeMirror bundle](../tools/json-editor/README.md) loads from the broker only when a JSON editor or viewer opens. It includes third-party notices.

### Recover several dead letters

Use this when the consumer has been fixed and the original bodies are ready to process unchanged. For a bad quantity, edit the individual message first. Replaying invalid data can put it straight back into the DLQ.

1. On a private `orders` queue, send two valid synthetic orders. Receive and dead-letter both with reason `WorkerOffline`. Stop any competing worker for this walkthrough.
2. Open **Search and export messages**, set **Search subqueue** to **Dead-letter (DLQ)**, enter `WorkerOffline` under **DLQ reason**, then choose **Search entity**. Check the two rows. Only checked rows on this results page qualify, even if the filter matches more messages.
3. Choose **Review DLQ recovery**. Verify the exact sequences, exclusions and copy counts. The destination is the original queue or the subscription's parent topic. Topic rules run again, including actions; one message may reach several subscriptions. The original ID, body and application properties are reused. The TTL starts again and the original schedule is cleared.
4. Type `orders` and choose **Move eligible messages** within two minutes. Check **Main** for the replacements and rerun the DLQ search. The review excludes later arrivals, locks, changed deliveries and changes to topic routing.

Each `Committed` move delivered all its copies and removed its source atomically. **Cancel** stops between moves; earlier commits stand. `Skipped` means excluded or changed, `Failed` means the move did not commit, and `Cancelled` means it was not attempted. `Unknown` stops further moves. After a disconnect or unknown result, inspect both sides and the worker logs, then select only messages that still require recovery and make a fresh review. See the [API example](management-api.md#review-and-recover-dead-letters).

### Try topic routing

For topic routing, stop the first process and run this from Bash:

```bash
SERVICEBUSLITE_CONFIG_PATH=samples/Config.json dotnet run --project src/ServiceBusLite
```

Open **Entities → events → Send message → Properties**. Add a string application property named `region` with value `west`. **Preview → Preview routing** predicts one copy for `all` and one for `west`; expand `west` to see `routed` become `yes`. Send, then inspect both subscriptions. Only `west` has that property. Scheduling defers routing until activation, when the rules may have changed.

The [sample configuration](../samples/Config.json) owns `events` and its children. To edit rules, create your own topic and subscription. Settings changes apply to future deliveries; existing deadlines stay in force. Set `SERVICEBUSLITE_METADATA_PATH` to a writable SQLite file to persist data. Restart invalidates links containing instance IDs, edit versions, reviews and delivery handles. Without SQLite, restart also discards messages and runtime definitions.

The [local API](management-api.md) and Explorer use privileged broker operations, including exact inspection and scoped removal. See the [SDK support matrix](compatibility.md) for portable client workflows. Standalone [tool](dotnet-tool.md) and [Docker](docker.md) instructions cover ports and disabling Explorer.

The [Aspire resource](../src/ServiceBusLite.Aspire.Hosting/README.md) runs a local image. The [orders sample](../samples/Aspire/README.md) uses a locally packed library, API and worker. See also the [Azure substitution investigation](aspire-azure.md).

For verification, see the [diagnostic walkthroughs](diagnostic-workflows.md), [accessibility checks](explorer-accessibility.md), [performance measurements](management-performance.md) and [release checklist](release.md).

## Planned experience

A developer should be able to create a queue, send a test message, inspect what an SDK client sent, and diagnose a failed delivery without writing a client or connecting to Azure.

Use the [Azure portal Service Bus Explorer](https://learn.microsoft.com/en-us/azure/service-bus-messaging/explorer) as the reference for message workflows. Pair it with entity settings and rule editing, which Azure exposes separately. Follow the project's [clean-room policy](architecture.md#clean-room-policy) and use original markup and styling.

This work is [post-MVP](scope.md). Azure account management, remote namespaces, RBAC and ARM integration stay out of scope.

## What the developer sees

```text
servicebus-lite    Local development    Ready    SQLite      Refresh
────────────────────────────────────────────────────────────────────
Find an entity       events / Subscriptions / west
Queues          +    Overview   Explorer   Settings   Rules
  orders
Topics          +    Subscription (12 active)   Dead-letter (2)
  events             Peek ▾   From sequence [   ]   Max [100]   Peek
    all
    west             Sequence    Message ID    Subject    Deliveries
                     42          order-97      created    1
                     43          order-98      created    1
                     ──────────────────────────────────────────────
                     Body   Properties
                     { "orderId": 97 }
```

- **Navigation:** Search queues and topics by name. Expand a topic to select a subscription. Page large lists and load children on demand. Show readiness from `/health`, storage mode, and a persistent warning that this development instance accepts unverified credentials.
- **Overview:** Show the selected entity's settings, available operations, message counts and last refresh time. For a topic, show subscriptions and pending publishes. Send to the topic; select a subscription to browse deliveries. Avoid summing subscription copies into a topic backlog.
- **Explorer:** Default to **Peek**. Switch between the main queue or subscription and its dead-letter queue (DLQ). Peek from the start or a sequence number, up to 100 rows at a time. Next uses the server's continuation sequence. Refresh explicitly; switching targets clears selection and ignores late responses.
- **Inspector:** Select a row to load its body and properties. Show raw text, optional formatted JSON, or base64 for binary data. Separate broker and typed application properties. Include enqueue/expiry times, delivery count, and DLQ reason and description. If a consumer removed the message, show “Message no longer available” and offer refresh.
- **Send:** Open a side panel for text, JSON or XML, content type, message ID, correlation ID, subject, TTL and typed application properties. Allow scheduled enqueue in UTC. Show the destination before sending. **Resend** opens an editable copy without lock, delivery or DLQ annotations. Keep the original. Warn that resending from a subscription republishes to the parent topic and can reach every matching subscription.
- **Settings and rules:** Create, edit and delete queues, topics, subscriptions and rules. Expose only supported settings: default TTL, and where applicable lock duration, maximum deliveries and dead-letter on expiration. Use the existing [correlation and SQL filter/action subset](filters.md). Show the effective default rule and warn when removing the last rule would stop delivery.

Topics loaded from `Config.json`, their subscriptions and their rules are read-only for administration. Messaging still works. Seeded queues remain editable; warn that deleting a queue still declared at startup can recreate it empty. Confirm deletion by entity name and list affected children and message stores. Never edit the configuration file.

## Integration

Explorer uses [.NET 11 Blazor Interactive Server and native HTML controls](blazor-hosting.md) on the existing Kestrel application. Scripts and styles ship in the executable's publish output, tool package and container. The browser needs no CDN.

Explorer is enabled on loopback. Set `SERVICEBUSLITE_UI_ENABLED=false` to disable the entire branch. Wildcard binds, including [Docker](docker.md), require `SERVICEBUSLITE_UI_ENABLED=true`. Publish host ports on loopback. The reserved `/$explorer` prefix keeps assets, UI routes and the Blazor hub separate from `/health`, SDK Atom XML routes and a queue named `explorer`.

### Read contract (MGT-01)

Both Blazor and the JSON adapter call `IManagementReader` directly. The host resolves names case-insensitively and returns canonical `EntityId` values. A subscription includes its topic. Each registration has an opaque instance ID, renewed on recreation or broker restart. Validate target kinds, parent relationships, permitted actions and page sizes on the server. A display name or a message ID is insufficient to select a delivery.

- **Identity:** `MessageKey` includes the entity instance, main or dead-letter subqueue and sequence. On `StaleTarget`, refresh the entity list. On `NotFound`, clear the selected message. Never fall forward to the next delivery.
- **Pages:** entity continuations are opaque and specific to a query. Message pages use an inclusive `FromSequence` and return `NextSequence` for the first unreturned match. A null continuation ends the listing. Restart after a filter change. Pages are live observations; consumers can remove rows between requests.
- **Values:** write sequences as decimal strings to preserve all 64 bits in browsers. Use UTC timestamps with an explicit offset. `PropertyValue` records the AMQP type and invariant text; binary values use base64. An explicit null has type `null` and null value; a missing property has no key. JSON encodes body bytes as base64. Summaries contain neither bodies nor settlement tokens.
- **Failures:** `InvalidRequest` identifies a bad query. `Busy` is transient; `Unavailable` means the operation cannot currently run. Keep cancelled requests distinct from empty results. Give the browser safe errors without database or credential details.
- **Extensions:** add separate command interfaces for topology changes, publishing and owned deliveries as their workflows land. Keep the reader free of mutation and renewal methods. Enforce configuration ownership and delivery identity at execution time.

Use an isolated `ManagementExamples` instance for each test. Clear `Messages` for an empty page, remove one to simulate a competing receiver, set `Ready` to false for startup, or set `Failure` to `Busy` or `Unavailable`. The example includes an expired dead letter and the configured `events` subscriptions.

### JSON API

Use `/$explorer/api/v1` on the same origin. See the [operation reference and script](management-api.md) for request fields and proof requirements.

| Operation | Contract |
|---|---|
| `GET /namespace`, `GET /entities` | Storage mode, paged names by kind/parent and search text, configuration ownership and allowed actions. |
| `GET /entity`, `GET /counts` | Settings and counts for one target. Distinguish active, locked, deferred, scheduled and DLQ messages. |
| `GET /messages`, `GET /message` | Page summaries by target, subqueue, state, inclusive starting sequence and limit. Fetch one exact sequence for details. Never return lock tokens from browsing. |
| `POST /send`, `POST /cancel-scheduled` | Send immediately or schedule on a queue or topic. Cancel a pending schedule by target and sequence. |
| `POST /entities`, `PUT /entity`, `DELETE /entity` | Create, update or delete a queue, topic or subscription. |
| `POST /rules`, `PUT /rule`, `DELETE /rule`, `POST /preview-routing` | Change rules with version checks or simulate a topic publish. |
| `POST /receive`, `POST /receive-deferred`, `POST /settle` | Receive, retrieve deferred sequences, settle or renew owned deliveries. |
| `POST /preview-removal`, `POST /remove` | Review exact sequences, then confirm deletion of eligible messages. |
| `POST /redrive`, `POST /preview-redrive`, `POST /redrive-batch` | Move one edited draft or review and recover checked DLQ messages unchanged. |

Pass explicit entity kind, names and subqueue as query fields for reads or JSON fields for writes. Validate combinations server-side. Represent 64-bit sequence numbers as decimal strings for JavaScript. Return stable error codes for invalid input, missing targets, conflicts, lost locks, oversized requests and busy storage. Keep failed drafts; never auto-retry a send or destructive action after an uncertain response.

### Reuse the running broker

1. **Entities:** Reuse `QueueMetadataStore`, the existing metadata mappers, rule validation and live update callbacks. Preserve settings omitted from edits. Share validation with the Atom handlers where it currently lives inside them. The browser needs neither XML nor an Azure SDK.
2. **Runtime:** Add narrowly scoped operations to `AmqpHost`, which owns the live queues, subscription queues and topic publishers. Resolve targets under the existing synchronization, respecting deletion and case-insensitive names. Return snapshots; release locks before encoding HTTP responses. Never open a second SQLite connection from the UI or maintain a second registry.
3. **Browsing:** `MessageQueue.Inspect` supplies exact lookup, state filters and counts without changing SDK peek behavior. Summary pages omit payloads. Counting scans the selected store under the broker lock. Browsing processes normal expiry without acquiring a delivery lock or incrementing delivery count. `TopicEndpoint.PublishDue` owns scheduled topic fan-out.
4. **Message format:** Queue payloads contain encoded AMQP envelopes. Use AMQPNetLite and the existing delivery decoding logic to extract properties and body. Share send preparation with `AmqpHost.QueueEndpoint` and `TopicEndpoint`, including validation, scheduling, routing and atomic commits. Keep both the 256 KiB HTTP request limit and the encoded AMQP limit; explain when JSON overhead reduces the available body size.

### Safety

Follow the [browser trust boundary](browser-safety.md) and [Docker host publishing guidance](docker.md). Restrict UI/API hosts to loopback names and addresses, reject cross-origin writes, require JSON and antiforgery proof for JSON commands, and keep CORS disabled. These checks do not authenticate local clients. Render message content as inert text, disable framing and caching of sensitive responses, and keep bodies and lock tokens out of URLs, logs, telemetry and browser storage.

## Delivery plan

Each workflow has an independent acceptance check. The epics below break them into implementation issues.

| Step | Deliverable | Acceptance check |
|---|---|---|
| EXP-01 Browse safely | Local host, navigation, active/DLQ counts, peek and inspector. | Send with the .NET SDK to `orders`. Browse twice, then receive with the SDK: the first delivery is still available. Verify binary and HTML-like bodies, pagination, missing rows, disabled routes and an entity named `explorer`. |
| MSG-01 Send and diagnose routing | Composer, scheduled send, resend and typed properties. | With [sample config](../samples/Config.json), send `region = 'west'` to `events`. Both `all` and `west` receive it; only `west` has `routed = 'yes'`. Resend from a DLQ leaves the original intact. |
| ADM-01 Manage entities | Settings, CRUD, rules, ownership checks and deletion confirmations. | Create a topic and subscription in the UI, change its rule and verify immediate SDK routing. Confirm configured topology rejects edits through direct JSON calls. Verify SQLite restart and unchanged SDK administration. |
| EXP-02 Inspect lifecycle | State counts, scheduled and deferred views, schedule cancellation. | Exercise queue and topic deadlines with a controlled clock. Cancellation racing activation has one winner. Browsing a locked message reveals no settlement token. |
| MSG-02 Receive and settle | Explicit **Receive** mode, lock countdown, renew, complete, abandon, defer, retrieve deferred and dead-letter with reason. | A competing SDK receiver cannot take the locked delivery. Expired and reused tokens fail safely. Closing the page lets the lock expire. No recursive dead-lettering. |
| DLQ-01 Destructive tools | Separate, confirmed receive-and-delete, scoped purge and DLQ recovery. | Show target and scope and require the exact entity name for purge and recovery. Delete only available messages from the selected main queue or DLQ. Preserve locks, schedules, deferred messages, sibling queues and sequence allocation, including after SQLite restart. |

`MessageQueue.Purge()` clears the parent and DLQ and resets sequence numbers. Explorer uses separate transactional operations for scoped deletion and recovery.

### Diagnostics and Aspire

**DIAG-01:** follow a retry or fan-out using bounded in-memory metadata history. Preserve identity across copies and mark gaps caused by eviction or restart. Payload capture requires explicit consent and a byte limit. Clearing history must leave current messages intact. External [telemetry](telemetry.md) remains separately opt-in and excludes payloads.

**ASP-01:** orchestrate a local broker with Aspire 17 on .NET 11. Supply deferred AMQP and admin connections for each consumer, wait for `/health`, and link to the browser via its allocated address. Verify two isolated AppHosts, optional SQLite storage, and a publish model free of development credentials. The container resource can ship separately from the UI. Tool-based launch and Azure resource substitution require independent validation.

### Implementation epics

- [Contracts #74](https://github.com/tombiddulph/servicebus-lite/issues/74), [broker access #75](https://github.com/tombiddulph/servicebus-lite/issues/75), [workspace #76](https://github.com/tombiddulph/servicebus-lite/issues/76).
- [Administration #77](https://github.com/tombiddulph/servicebus-lite/issues/77), [Explorer #78](https://github.com/tombiddulph/servicebus-lite/issues/78), [messaging #79](https://github.com/tombiddulph/servicebus-lite/issues/79), [dead letters #80](https://github.com/tombiddulph/servicebus-lite/issues/80).
- [History #81](https://github.com/tombiddulph/servicebus-lite/issues/81), [metrics #82](https://github.com/tombiddulph/servicebus-lite/issues/82), [developer tools #83](https://github.com/tombiddulph/servicebus-lite/issues/83).
- [Aspire #84](https://github.com/tombiddulph/servicebus-lite/issues/84), [packaging #85](https://github.com/tombiddulph/servicebus-lite/issues/85), [sample #86](https://github.com/tombiddulph/servicebus-lite/issues/86), [quality #87](https://github.com/tombiddulph/servicebus-lite/issues/87), [release #88](https://github.com/tombiddulph/servicebus-lite/issues/88).

### Deferred work

[Test scenario execution](test-scenarios.md), failure injection, clock manipulation and namespace-wide reset require separate safety reviews. Sessions, forwarding, transactions and production authentication retain their [existing scope](scope.md).

Run broker tests in `ServiceBusLite.Tests` against memory and SQLite, and JSON/SDK interoperability tests in `ServiceBusLite.Conformance` with `dotnet test -c Release`. Run the [browser harness](../tests/ServiceBusLite.UI.Tests/README.md) separately. Include storage failures, invalid inputs and cross-origin requests. Before each release, smoke-test the published executable and Docker image in a browser, including keyboard-only use and the mapped host port. Defer repeat send, bulk settlement, export and live polling until the core workflows are proven.
