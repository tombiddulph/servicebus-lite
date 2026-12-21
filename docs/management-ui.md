# Local management UI and Service Bus Explorer

**Product specification v0.1 · in development.** [Delivery tracker #73](https://github.com/tombiddulph/servicebus-lite/issues/73) lists dependencies and parallel workstreams.

## Available now

Run `dotnet run --project src/ServiceBusLite` at the repository root. Open `http://127.0.0.1:5300/$explorer/` in a browser with WebSockets enabled. This is a single local namespace. Credentials are unchecked; use synthetic data.

1. Open **Entities → orders**. Send a message using your SDK, then select **Peek**. Choose the sequence number to inspect the body, typed properties, annotations and lifecycle. Peeking leaves the delivery available to your receiver.
2. Use **Subqueue** to inspect dead letters. Filter by state or page from an inclusive sequence. Counts and message lists refresh independently. Refresh the inspector to check whether a selection still exists.
3. With [Config.json](../samples/Config.json), publish to `events` with `region = 'west'`. Open the topic to see pending schedules, then select `west` to see its copy and the `routed` application property. The `all` subscription receives a separate copy.

The browser is read-only. Use the [SDK](compatibility.md) for changes and settlement. The automation API, saved views, writable workflows and diagnostic dashboards below are planned. Contributors can use the [read contracts](../src/ServiceBusLite.Management/IManagementReader.cs) and [fixtures](../tests/Fixtures/ManagementExamples.cs).

The [Aspire resource](../src/ServiceBusLite.Aspire.Hosting/README.md) runs a local image. The [orders sample](../samples/Aspire/README.md) uses a locally packed library, API and worker. See also the [Azure substitution investigation](aspire-azure.md).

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

### Proposed JSON API

Use `/$explorer/api/v1` on the same origin. Each row describes a family of operations; add endpoints as their screen ships.

| Operation | Contract |
|---|---|
| `GET /namespace`, `GET /entities` | Storage mode, paged names by kind/parent and search text, configuration ownership and allowed actions. |
| `GET /entity`, `GET /counts` | Settings and counts for one target. Distinguish active, locked, deferred, scheduled and DLQ messages. |
| `GET /messages`, `GET /message` | Page summaries by target, subqueue, state, inclusive starting sequence and limit. Fetch one exact sequence for details. Never return lock tokens from browsing. |
| `POST /send`, `POST /cancel-scheduled` | Send immediately or schedule on a queue or topic. Cancel a pending schedule by target and sequence. |
| `POST /entities`, `PUT /entity`, `DELETE /entity` | Create, update or delete a queue, topic, subscription or rule. Check ownership server-side. |
| `POST /receive`, `POST /settle`, `POST /renew` | Receive the next available delivery or retrieve a deferred sequence. Settle or renew only with the token returned by receive. |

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
| DLQ-01 Destructive tools | Separate, confirmed receive-and-delete and scoped purge. | Require typed `purge` and show target and scope. Delete only available messages from the selected main queue or DLQ. Preserve locks, schedules, deferred messages, sibling queues and sequence allocation, including after SQLite restart. |

`MessageQueue.Purge()` currently clears the parent and DLQ and resets sequence numbers. DLQ-01 needs a separate transactional broker operation. Do not wire the existing method to a toolbar button.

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
