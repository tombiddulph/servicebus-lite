# Native AOT Explorer inventory

Evidence for [#52](https://github.com/tombiddulph/servicebus-lite/issues/52) (inventory of direct Explorer and host dependencies). Baseline: `93383f0` on `native/52-explorer`, branched from `fee79f6`. This is an inventory, not a design. The private channel and management contracts belong to [#61](https://github.com/tombiddulph/servicebus-lite/issues/61) (broker side) and [#63](https://github.com/tombiddulph/servicebus-lite/issues/63) (Explorer side).

Explorer is in-process today: `QueueAdministrationServer.StartAsync` calls `AddExplorer(reader)` (`Administration/ExplorerHosting.cs`) and registers the `AmqpHost.ManagementReader` object as singleton DI services. Razor components reach it through `@inject IManagementReader` or `IServiceProvider.GetService(typeof(...))`. Shared object identity, synchronous calls and in-memory `IReceiveSession`/`IRemovalSession` objects therefore carry over no wire contract. Each row below must become an explicit, bounded contract.

Transport key: **HTTP** = existing `/$explorer/api/v1` route (`Administration/ManagementApi.cs`, `ManagementCommands.cs`); **none** = in-process only.

## Reads

| Call (Explorer symbol) | Transport today | Contract need |
| --- | --- | --- |
| `GetBrokerAsync` (`Overview.razor`, `Connection.razor`) | HTTP `GET /namespace` | Covered. |
| `ListEntitiesAsync` (`EntityList`, `EntityTable`, `BacklogPage.cs`, `EntitySettingsPanel.razor.cs`) | HTTP `GET /entities` | Covered except exact-name lookup. |
| `ListEntitiesAsync` with `ExactName` (`Activity.razor` `ResolveDestinationAsync`, `Entities.razor` `FindAsync`) | Partial: HTTP has no `exactName` parameter | **#61** add exact-name query. |
| `GetCountsAsync` (`EntityTable`, `BacklogPage.cs`, `CommandPalette.razor`, `RuleEditor.razor`) | HTTP `GET /counts` | Covered. |
| `ListMessagesAsync` (`MessageGrid.razor`, `DeadLetters.razor`) | HTTP `GET /messages` | Covered. |
| `GetMessageAsync` (`MessageGrid.razor.cs`, `MessageInspector.razor`, `DeadLetters.razor`, `Entities.razor`) | HTTP `GET /message`, `/body` (256 KiB cap) | Covered. |
| `SearchMessagesAsync` (`MessageSearch.razor` `RunSearchAsync`) | HTTP `POST /search` | Covered. Needs an async wrapper in the client (`Task.Run` today). |
| `IEntityManager.GetAsync` / `IRuleManager.GetAsync` | HTTP `GET /entity`, `/rules` (only when registered) | Covered when the caller provides a store and the reader implements `IMessageSender` (`QueueAdministrationServer.cs`). |
| `IMetricReader.GetMetrics` (`Metrics.razor`) | **none** | **#61** read contract (window, entity samples, truncation flag); **#63** consume. |
| `IActivityReader.GetActivityStatus` / `ReadActivity` (`Activity.razor`, `MessageInspector.razor`) | **none** | **#61** read contract; **#63** consume. `GetActivityStatus` advances `_lastPosition` (`AmqpHost.Activity.cs`), so polling is a side-effecting read. |
| `IActivityReader.GetConnections` (`Activity.razor`) | **none** | **#61** read contract. No existing test. |
| `IActivityReader.ReadCapturedBody` (`Activity.razor` `ReadBody`) | **none** | **#61** bounded body read. Consent-gated, 1 MiB budget (`DiagnosticHistory.MaxBodyByteBudget`). Must not put bodies in URLs or logs. |
| `IConfigurationPreview.ListDefinitions` / `Export` / `Compare` (`Configuration.razor`) | **none** | **#61** contract. `Compare` takes up to 1 MiB upload (`IConfigurationPreview.MaxBytes`). |
| `IRuleManager.Simulate` (`RuleEditor.razor`) | **none** (synchronous pure function) | **#61** `POST` or explicit local rule (decide in #63). |

## Commands

| Call | Transport today | Contract need |
| --- | --- | --- |
| `IMessageSender.SendAsync` (`MessageBatch.cs`, `MessageComposer.razor`) | HTTP `POST /send` (one message) | Explorer loops `Count` (1–100) at `Rate` (1–100/s). **#61** decide batch semantics, or keep the client loop with Uncertain-stop rules (`MessageBatch.cs` `catch ManagementException when != Uncertain`). |
| `IMessageSender.CancelAsync` (`CancelSchedule.razor`) | HTTP `POST /cancel-scheduled` | Covered. |
| `IRoutingPreview.Preview` (`MessageComposer.razor`) | HTTP `POST /preview-routing` | Covered. Sync in host, wrapped in `Task.FromResult`. |
| `IRedrive.RedriveAsync` (`MessageComposer.razor`, `Entities.razor`) | HTTP `POST /redrive` | Covered. |
| `IEntityManager` Create/Update/Delete (`EntitySettingsPanel.razor.cs`) | HTTP `POST /entities`, `PUT`/`DELETE /entity` | Covered. |
| `IRuleManager` Create/Update/Delete (`RuleEditor.razor`) | HTTP `POST /rules`, `PUT`/`DELETE /rule` | Covered. |
| `IActivityCapture.SetCapture` / `ClearHistory` / `SetBodyCapture` (`Activity.razor`) | **none** | **#61** commands with explicit consent and confirmation. Body consent must be separate from capture. |
| `IMessageRemoval` preview/remove (`RemovalPanel.razor`, `MessageSearch.razor`) | HTTP `POST /preview-removal`, `/remove` | Covered. Owner scope = `RequestVerificationToken`. |
| DLQ review/redrive (`MessageSearch.razor` `ReviewAsync`, `RecoverAsync`) | HTTP `POST /preview-redrive`, `/redrive-batch` | Progress callback (`Action<RedriveResult>`) is lost over HTTP. **#61** add a progress or status channel, or accept final-only results. |

## Diagnostics, activity, metrics

- Browser-side cadence (not server timers): `Overview.razor` 30 s `PeriodicTimer`; `Activity.razor` 1 s `PeriodicTimer` polling `GetActivityStatus` and `ReadActivity`; `wwwroot/metrics.js` 5.1 s click; `wwwroot/receive.js` `setInterval` clicking `ReceivePanel` `[data-tick]`.
- Metrics sampling is lazy on `GetMetrics` (`AmqpHost.Metrics.cs`, `LocalMetricSampler(listenForOperations: false)`). The channel must not add a timer in the broker.
- Activity events redact container IDs (`ContainerIdHash`). Lock tokens are excluded from export (`MessageExport.IsLockToken`). The channel must preserve both.
- Prometheus `/metrics` is a separate surface (`PrometheusMetrics`) and is not a substitute for the structured sample API.

## Long-lived receives and ownership

| Owner | In-process today | HTTP today | Gap |
| --- | --- | --- | --- |
| Receive panel | `IReceiveSession` created in `ReceivePanel.razor.cs` `OnInitialized`, disposed in `Dispose` (clears `_locks`; broker locks expire). | `ReceiveSessions` (`ReceiveSessions.cs`) keyed by `RequestVerificationToken`, max 64, 10-min idle, swept only on next `For()` call. | **#63** map circuit lifetime to channel lease. **#61** lease keyed by channel owner, not antiforgery token. Dispose on disconnect. |
| Receive wait | `ReceiveAsync` waits up to 30 s; Explorer cancels after 3 s (`ReceivePanel.razor.cs` `CancelAfter`). | `POST /receive` ties wait to `RequestAborted`. | Cancel frame or lease-scoped cancellation in channel. |
| Auto-renew | Browser tick triggers `Renew` for up to 5 min (`renewLimit`). | `POST /settle` supports individual renewals. | **#63** retain the renewal schedule in Explorer with an explicit deadline and owner-bound handles. |
| Settlement | `SettleAsync` per handle. Handles are local `Guid`s (`AmqpHost.Receiver.cs` `_locks`, 1,000 cap). | `POST /settle`. | Handles scoped to owner. Never reuse across owners. |
| Removal session | `IRemovalSession` per `RemovalPanel`/`MessageSearch`; one pending review. Not disposed. | `POST /preview-removal`, `/remove` via `ReceiveSessions.Removal`. | Review TTL (2 min) and single-use must survive the wire. |

## Session, streaming and export

- **Session identity:** In-process sessions are circuit-scoped objects. HTTP uses `RequestVerificationToken`. Channel needs an owner token from negotiation, with no reuse across reconnects.
- **Export:** `MessageSearch.razor` `DownloadAsync` calls `ExportSelectedAsync` into `MemoryStream` (50 rows, 8 MiB). The 8 MiB check runs after each item (`MessageExport.cs`), so one item can exceed it. Each row triggers a `GetMessageAsync` through `ReadCurrentAsync`. **No HTTP export route.** **#61** bounded export or streamed JSON; **#63** consume. Also decide stale-sequence reporting.
- **Local-only exports (keep):** `MessageComposer` `MessageTemplate.Export`; `Activity.razor` `bodyExport` data URL. Both are browser-side, but the Activity export contains a captured body and must keep consent gating.
- **Body download:** `/body` already returns raw bytes with a 256 KiB cap.

## Cancellation

- In-process: `CancellationTokenSource` per component (`Overview`, `MessageGrid`, `DeadLetters`, `MessageComposer`, `MessageSearch.RunAsync`, `ReceivePanel`). `MessageBatch.SendAsync` takes separate stop and lifetime tokens.
- HTTP: `RequestAborted` via `RunAsync` (`ManagementCommands.cs`). Disconnect cancels the in-flight call.
- No `CancellationToken` on: `GetMetrics`, `ReadActivity`, `GetActivityStatus`, `GetConnections`, `ReadCapturedBody`, `IConfigurationPreview.*`, `IRuleManager.Simulate`. The channel must bound these by timeout.
- `WithBroker` checks cancellation on entry (`AmqpHost.Management.cs`). `WaitForChangeAsync` observes it mid-wait (`AmqpHost.Receiver.cs`).

## Safety

- **Server-side validation** (already in the host, must remain in the channel): `ReceiveRequest` bounds; `SettlementRequest` dead-letter reason ≤128, description ≤4096 (`AmqpHost.Receiver.cs`); `ReadActivity` length limits (Entity ≤512, Result ≤32, Id ≤128); `Resolve` with `InstanceId` checks (`AmqpHost.Management.cs`). Explorer-side checks are UI aids only.
- **Owner-bound confirmations:** `ConfirmRemoval.ReviewId`, `DeleteEntity.Confirmation`, `DeleteRule.Confirmation`, `RedriveRequest.Confirmation`, `CancelRequest.Confirm`. Activity clear/capture actions are UI-confirmed only (no server confirmation yet).
- **Uncertain:** `ManagementError.Uncertain` (from `Commit` and `Decode`) must not be retried automatically (`management-api.md`, `MessageBatch.cs`).
- **Synchronous throws:** `ReceiveDeferredAsync`, `SettleAsync` and `ReceiveSession.Target` throw `Invalid()`/`ObjectDisposedException` synchronously rather than as faulted tasks (`AmqpHost.Receiver.cs`). The channel must map these to errors.

## Browser policy (keep)

From `docs/browser-safety.md` and `ExplorerHosting.UseAdministrationBoundary`:

- Authority validated first (`ValidAuthority`), Origin checked on writes and `/_blazor` (`SameOrigin`), `Sec-Fetch-*` rejected on Atom writes.
- `/$explorer` disabled returns 404 and the API is never mapped (`MapExplorer`, `QueueAdministrationServer.cs`).
- JSON commands require antiforgery proof (`RunAsync`) and matching `Content-Type`.
- Headers: `Cache-Control: no-store`, CSP, `X-Frame-Options: DENY`, `nosniff`.

**Private channel constraints:** must not live under `/$explorer` (the UI switch disables it). No browser-origin trust. Authenticated peer, fixed broker destination, explicit enable flag, version negotiation, no general proxy. Redact credentials. Disabled when UI is off, while `/health` and SDK Atom stay available.

## Transport gaps (summary)

1. Synchronous APIs (`GetMetrics`, `ReadActivity`, `GetActivityStatus`, `GetConnections`, `ReadCapturedBody`, `IConfigurationPreview.*`, `Simulate`) need async, bounded contracts.
2. Capability detection (`is IMessageRemoval`, `GetService(typeof(...))`, `Sender is IRoutingPreview`) becomes explicit capability negotiation.
3. No HTTP routes for activity, metrics, configuration, body capture, simulate, or export.
4. Owner lifecycle: circuit disposal, lease heartbeat, idle sweep (`ReceiveSessions` has no timer), lock expiry.
5. Missing exact-name entity query.
6. Export and progress streaming; N+1 body reads on export.
7. Client-side batch send loop and error mapping.
8. Error taxonomy: `ManagementError` → HTTP codes exists; channel must preserve `Uncertain` and `StaleTarget`.

## Required tests

| Area | Test (new unless noted) |
| --- | --- |
| Channel boundary | Disabled, foreign and unauthenticated peers rejected; fixed destination; version mismatch; no proxy. |
| Browser | Existing `ExplorerHostingTests` cover UI-disabled 404s. Add: channel unreachable under `/$explorer`, and `/health`/Atom unchanged with UI off. |
| Activity | Pagination `Through`/`Publication`, stale `BrokerInstanceId` → StaleTarget, `GetConnections` (none exist), consent and withdrawal, body budget. Partial coverage: `ActivityReaderTests.cs`. |
| Metrics | Window bounds, entity truncation flag. Partial: `HostMetricsTests`, `LocalMetricSamplerTests`. |
| Configuration | `Compare` at 1 MiB, invalid file error mapping. Partial: `ConfigurationPreviewTests`. |
| Simulate | Contract-level test. Partial: `RuleManagerTests` (`Simulate(`). |
| Receive owner | Owner lease scoped to circuit or channel; dispose releases handle map; cancel during 30 s wait; 1,000 handle cap; 64 interaction cap; idle sweep. Partial: `ManagementWorkflowTests.A_handle_is_bound...`. `ReceiveSessions` has no direct test. |
| Receive error path | `Decode` failure after `Track` (see risks). |
| Export | 50-row cap, 8 MiB boundary, stale sequence skipped, no lock tokens. Partial: `MessageSearchTests` (`ExportSelected`). |
| Redrive progress | Callback order and final result over channel. Partial: `ManagementRedriveTests`. |
| Batch send | Count 100 × rate 100; Uncertain stops the loop; no automatic retry. |
| Reconnect | Circuit disconnect disposes lease; reconnect negotiates new owner; stale actions rejected. Browser UI tests in `tests/ServiceBusLite.UI.Tests` (`ReceiveTests`, `ActivityTests`, `AccessibilityTests`). |
| AOT | Source-generated JSON contexts for every new contract (`ManagementCommandJsonContext` pattern). Strict publish gate per #52. |

## Risks

- **Unreturned lock handle on decode failure** (`AmqpHost.Receiver.cs`): `Track` adds the handle before `Decode`. If decoding throws, the caller cannot use that handle. Test the retry and lock-expiry behaviour for both the first item and a later item in a partial batch.
- **Explorer export buffer:** 8 MiB check runs after each write, so one item can exceed the cap. The whole export is held in memory.
- **Activity status side effect:** `GetActivityStatus` advances a cursor. Remote polling must tolerate duplicate or missing catch-up.
- **Management registration coupling:** `QueueAdministrationServer` registers `IConfigurationPreview` for a supplied store and reader. `IEntityManager` and `IRuleManager` also require a reader implementing `IMessageSender`. Exercise both full and reduced capability sets.
- **Idle HTTP owners:** `ReceiveSessions` sweeps idle owners only on the next request. Locks persist until expiry in between.
- **Test coverage:** No tests for `GetConnections`, `ReceiveSessions`, or channel-level owner disposal.
