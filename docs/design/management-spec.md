# Management UI and API specification

Contributor design reference for the local Explorer UI ([management-ui.md](../management-ui.md)) and `/$explorer/api/v1` API ([management-api.md](../management-api.md)).

## Architecture and hosting

- **Clean-room UI:** Uses the Azure portal Service Bus Explorer as a functional reference for message workflows alongside entity/rule administration, implemented with original markup and styling under the [clean-room policy](architecture.md#clean-room-policy).
- **Blazor hosting:** Runs as [.NET 11 Blazor Interactive Server with native HTML controls](adr-blazor-hosting.md) inside the existing Kestrel administration host. All scripts and styles ship offline in the publish output, .NET tool package, and container image (no CDN).
- **Route isolation and opt-in:** Mounted under the reserved `/$explorer` prefix so assets, UI routes, the Blazor hub, and `/api/v1` stay separate from `/health`, SDK Atom XML routes, and any queue named `explorer`. Enabled by default on loopback (`SERVICEBUSLITE_UI_ENABLED=false` disables the branch); disabled by default on wildcard binds including [Docker](../docker.md) (`SERVICEBUSLITE_UI_ENABLED=true` opts in).
- **Trust boundary:** Follow [browser-safety.md](../browser-safety.md) for loopback host validation, exact origin checks, JSON antiforgery proof, disabled CORS, CSP/no-store headers, inert content rendering, and redaction of bodies and lock tokens from URLs, logs, telemetry, and browser storage.
- **Configuration ownership:** Topics, subscriptions, and rules declared in `Config.json` are read-only for administration while still allowing messaging. Seeded queues remain editable; deleting a startup-configured queue can recreate it empty on restart. The broker never writes back to `Config.json`.

## Read contract (`IManagementReader`)

Both Blazor components and the JSON adapter call `IManagementReader` directly. Names resolve case-insensitively to canonical `EntityId` values (subscriptions include their parent topic). Every entity registration carries an opaque instance ID renewed on recreation or broker restart. Target kinds, parent links, permitted actions, and page sizes are validated server-side; display names and message IDs alone never identify a delivery.

- **Identity:** `MessageKey` pairs entity instance ID, subqueue (`Main` or `DeadLetter`), and sequence number. `StaleTarget` triggers an entity list refresh; `NotFound` clears the selection without falling forward to a later row.
- **Pagination:** Entity continuations are opaque and query-scoped. Message pages accept an inclusive `FromSequence` and return `NextSequence` for the next unreturned match (`null` ends paging). Changing filters restarts paging. Pages are live observations; consumers may remove rows between requests.
- **Serialisation:** 64-bit sequences serialise as decimal strings for JavaScript precision. Timestamps use UTC with an explicit offset. `PropertyValue` carries the AMQP type and invariant text (base64 for binary); explicit nulls use type `null` with a null value, while absent keys are omitted. JSON detail responses base64-encode bodies; summary rows omit bodies and settlement tokens.
- **Error semantics:** `InvalidRequest` flags bad input; `Busy` is transient; `Unavailable` indicates the operation cannot run. Cancelled requests stay distinct from empty results. Errors never expose database or credential details.
- **Command separation:** Mutations, publishing, and owned-delivery settlement live on separate command interfaces. `IManagementReader` stays strictly read-only. Configuration ownership and delivery identity are enforced at execution time.
- **Test double:** Tests use isolated `ManagementExamples` fixtures (clearing `Messages` for empty pages, removing rows for competing receivers, toggling `Ready` for startup, or setting `Failure` to `Busy`/`Unavailable`).

## JSON API surface

All routes live under `/$explorer/api/v1` on the same origin. See [management-api.md](../management-api.md) for full schemas and limits.

| Operations | Responsibility |
| --- | --- |
| `GET /namespace`, `GET /entities`, `GET /entity`, `GET /counts`, `GET /rules` | Readiness, storage mode, paged entity metadata, ownership, allowed actions, state counts, and rules. |
| `GET /messages`, `GET /message`, `GET /body`, `POST /search` | Non-consuming paged summaries, exact sequence inspection, raw body download, and filtered search (never exposes lock tokens). |
| `POST /send`, `POST /cancel-scheduled` | Immediate/scheduled publishing on queues or topics and schedule cancellation. |
| `POST /entities`, `PUT /entity`, `DELETE /entity` | Entity CRUD with optimistic version checks and name confirmation on delete. |
| `POST /rules`, `PUT /rule`, `DELETE /rule`, `POST /preview-routing` | Subscription rule CRUD (using the [supported filter/action subset](../filters.md)) and read-only routing simulation. |
| `POST /receive`, `POST /receive-deferred`, `POST /settle` | Owned delivery acquisition (peek-lock or confirmed receive-and-delete), deferred retrieval, and settlement/renewal. |
| `POST /preview-removal`, `POST /remove` | Two-step reviewed deletion of available messages. |
| `POST /redrive`, `POST /preview-redrive`, `POST /redrive-batch` | Atomic single-message move/edit or two-step bulk DLQ recovery. |

## Broker reuse rules

1. **Metadata and rules:** Reuse `QueueMetadataStore`, metadata mappers, rule validation, and live update callbacks. Preserve omitted fields on partial updates and share validation with the Atom handlers rather than duplicating it.
2. **Runtime host:** Expose narrowly scoped operations on `AmqpHost` under its existing synchronisation, honouring deletion and case-insensitive names. Return snapshots and release locks before serialising HTTP responses. Never open a second SQLite connection or maintain a duplicate entity registry.
3. **Inspection and purging:** `MessageQueue.Inspect` provides exact lookup, state filtering, and counts without altering SDK peek behaviour. Counting scans the selected store under the broker lock; inspection processes normal expiry without locking or incrementing delivery count. `TopicEndpoint.PublishDue` owns scheduled topic fan-out. `MessageQueue.Purge()` clears main + DLQ and resets sequences, so Explorer uses separate transactional operations for scoped deletion and recovery that preserve locks, deferred/scheduled items, sibling stores, and sequence allocation.
4. **AMQP envelopes and size caps:** Decode stored AMQP envelopes with AMQPNetLite and reuse `AmqpHost.QueueEndpoint` / `TopicEndpoint` send preparation (validation, scheduling, routing, atomic commits). Enforce both the 256 KiB HTTP request cap (which includes JSON/base64 overhead) and the 256 KiB encoded AMQP limit.

## Implemented workflow matrix

| ID | Capability | Acceptance criteria |
| --- | --- | --- |
| EXP-01 | Safe browsing | Local host, navigation, active/DLQ counts, non-consuming peek, and inspector (binary/HTML-like bodies, pagination, missing rows, disabled routes, queue named `explorer`). |
| MSG-01 | Send and routing | Composer, scheduled send, resend, typed properties, and routing preview verified against [samples/Config.json](../../samples/Config.json) (`region = 'west'` routes to `all` and `west`; only `west` gets `routed = 'yes'`). |
| ADM-01 | Entity and rule admin | Entity/rule CRUD, version and ownership checks (configured topologies reject edits), deletion confirmations, and SQLite restart persistence without altering SDK Atom behaviour. |
| EXP-02 | Lifecycle inspection | Active/locked/deferred/scheduled counts, scheduled and deferred views, atomic schedule cancellation racing activation, and no lock tokens exposed on peek. |
| MSG-02 | Receive and settle | Peek-lock receive, countdown, renew, complete, abandon, defer, deferred retrieval, and dead-letter with reason; competing SDK receivers respect locks; expired/reused tokens fail safely; closing page lets locks expire; no recursive dead-lettering. |
| DLQ-01 | Destructive tools | Confirmed receive-and-delete, two-step scoped removal, and single/bulk DLQ recovery; preserves locks, schedules, deferred rows, sibling queues, and sequence allocation across SQLite restarts. |
| DIAG-01 | Diagnostics | Bounded in-memory metadata history preserving lineage across retries/fan-out, gap markers on eviction/restart, opt-in body capture with byte cap, and separate opt-in [telemetry](../telemetry.md). |
| ASP-01 | Aspire hosting | Local broker orchestration on Aspire / .NET 11 with AMQP and admin connections, `/health` readiness, dashboard link, isolated AppHosts, optional SQLite storage, and credential-free publish model. |

## Deferred work and verification

- **Deferred:** [Test scenario execution](proposals/test-scenarios.md), fault injection, clock manipulation, and namespace-wide reset require separate safety reviews. Sessions, forwarding, transactions, and production authentication remain governed by [scope.md](../scope.md).
- **Test suites:** Run broker and conformance tests (`ServiceBusLite.Tests` against memory and SQLite; `ServiceBusLite.Conformance`) with `dotnet test -c Release`. Run the Playwright suite separately (see [tests/ServiceBusLite.UI.Tests/README.md](../../tests/ServiceBusLite.UI.Tests/README.md)), covering storage failures, invalid inputs, and cross-origin rejections. Smoke-test published executables and Docker images (including keyboard-only navigation and mapped host ports) before releases.
