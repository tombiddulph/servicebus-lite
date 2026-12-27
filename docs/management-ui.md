# Local management UI and Service Bus Explorer

Explorer is a separate managed offline Blazor application. The native broker
does not host Razor, SignalR, or Explorer assets, and its administration listener
on `5300` never serves `/$explorer` or the JSON API. Start the headless broker
with the private local management channel enabled, then start the Explorer host
in another terminal as the same OS user.

## Install or upgrade

Version `0.2.0` ships Explorer separately as a portable ZIP and in the optional
bundled `ghcr.io/tombiddulph/servicebus-lite-explorer` image. Before upgrading,
stop clients and the broker, back up SQLite with its WAL sidecars, and upgrade
the broker, Explorer, MCP and libraries together. If upgrading from preview.2,
also remove `SERVICEBUSLITE_UI_ENABLED=true` and move UI bookmarks
and JSON API clients from the administration port to Explorer (default `5301`).

1. Download the [native broker for Windows, Linux or Apple Silicon macOS](native-binaries.md) and
   [Explorer ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-explorer.zip) from the
   [0.2.0 release](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0).
   Compare both SHA-256 digests with `SHA256SUMS` and extract the archives
   into separate fresh directories. Keep the SQLite library beside the broker.
2. From the broker directory, run `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true ./ServiceBusLite.Native`
   on Linux or Apple Silicon macOS. In Windows PowerShell, set `$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'`
   and run `.\ServiceBusLite.Native.exe`.
   Alternatively, on any supported platform with the .NET 11 SDK, use the
   [.NET tool](dotnet-tool.md):
   `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true dnx ServiceBusLite@0.2.0`.
3. Install the **ASP.NET Core 11 runtime** for the portable Explorer host.
   From its extracted directory, run `dotnet ServiceBusLite.Explorer.Host.dll`.
   Open `http://127.0.0.1:5301/$explorer/` with WebSockets enabled.

## Run from source

From the repository root with the .NET 11 SDK:

```bash
# Terminal 1: headless broker (managed debug build of the native host)
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true dotnet run --project src/ServiceBusLite.Native

# Terminal 2: separate managed Explorer host
dotnet run --project src/ServiceBusLite.Explorer.Host
```

Open `http://127.0.0.1:5301/$explorer/` in a browser with WebSockets enabled.
The .NET tool can also run the broker side:
`SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true dnx ServiceBusLite@0.2.0`.

## Local management channel

Explorer reads and sends through explicit bounded management contracts over
local IPC rather than sharing broker objects. The broker must opt in with
`SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` (off by default).

- **Same OS user and namespace, with optional instance scoping:** by default, the
  transport is the .NET named pipe `ServiceBusLite.Broker.Management.v1` with
  `PipeOptions.CurrentUserOnly`, and discovery uses a per-user descriptor
  `ServiceBusLite/local/management-v1.json` under the OS local application data
  directory (falling back to a user-specific temporary directory). To run
  multiple concurrent host-process brokers and Explorer instances under the same
  OS user, set matching `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` (1 to 24 ASCII
  letters, digits, or internal hyphens) on both processes (alongside distinct
  `SERVICEBUSLITE_AMQP_PORT`, `SERVICEBUSLITE_ADMIN_PORT`, and
  `SERVICEBUSLITE_EXPLORER_PORT` ports), which scopes the pipe to
  `sbl.mgmt.v1.<instance>` and the descriptor to
  `ServiceBusLite/local/management-v1.<instance>.json`. Each channel instance
  (including the default) holds an exclusive descriptor lock so a second broker
  using the same instance fails startup.
- **No shared IPC across containers:** a broker container has its own user home,
  descriptor filesystem, and pipe namespace. Explorer on the host, in another
  container, or in a sidecar cannot connect to a containerised broker; published
  loopback ports do not bridge the channel. Use a host-process broker and the
  Explorer host on the same machine for local Explorer work. A custom image that
  runs both broker and Explorer as the same user in one container can use the
  channel. The default Docker image is broker-only; the optional bundled
  Explorer image described below runs both processes in one container.
- **Fail-closed and bounded:** protocol version 1 is negotiated in the handshake,
  the client receives only the broker's advertised capabilities, and requests
  and responses are validated and time-limited by the broker. Missing or
  incompatible channels make the Explorer host fail startup or return
  `503 Unavailable`. The capability handshake restricts access to the same OS
  user; it is not a security boundary between processes running as that user.
- **Browser-facing security remains on the Explorer listener:** Explorer serves
  its shell, static assets, SignalR hub, [JSON API](management-api.md), and
  `/health` on `127.0.0.1:5301` by default (`SERVICEBUSLITE_EXPLORER_PORT`
  changes the port). It is loopback-only and unauthenticated with unchecked
  development credentials; use synthetic data on a trusted machine (see
  [SECURITY.md](../SECURITY.md) and [browser-safety.md](browser-safety.md)).
  Stopping the Explorer host stops its UI and JSON API; the broker keeps
  serving AMQP, `/health`, and SDK Atom administration.

## Bundled Docker image

The opt-in `ghcr.io/tombiddulph/servicebus-lite-explorer` image uses the same
version tags as the broker image. It starts the native broker and managed
Explorer as the same unprivileged user, with private IPC enabled automatically.
The default broker image remains headless.

```sh
docker run --rm --name servicebus-lite \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  -p 127.0.0.1:5301:5301 \
  ghcr.io/tombiddulph/servicebus-lite-explorer:0.2.0
```

Open `http://127.0.0.1:5301/$explorer/`. Publish **all** ports on host
loopback only, and use synthetic data. Explorer listens on container interfaces
to allow Docker port forwarding; other containers on the same network can
reach it and can forge Host and Origin headers. Those checks protect browsers,
not untrusted network peers. Do not use an untrusted shared container network.
The supervisor stops both services when either fails or the container stops.
See [the design note](container-explorer-design.md).

For read-only MCP over stdio, configure the client to run `docker exec -i
servicebus-lite dotnet /app/mcp/ServiceBusLite.Mcp.dll`. Do not allocate a TTY:
stdout is the protocol. Docker daemon access is privileged; only trusted
clients should be allowed to execute commands in the container.

## Core workflows

1. **Send and peek:** Open **Entities → orders → Send message**, send `{"id":102,"quantity":0}`, close the composer, and select the sequence number. **Peek** reads without locking or consuming the message. Inspect typed properties and raw bytes, save a grid view, or open **Search and export messages** (downloads contain payloads).
2. **Receive and settle:** Open **Receive messages** and receive one message in **Peek-lock** mode. Select the delivery and dead-letter it with reason `InvalidQuantity`. Peek rows cannot be settled. **Receive-and-delete** removes messages immediately after confirmation. Leaving the page stops lock renewal; remaining locks expire normally.
3. **Copy a dead letter:** Open **Dead letters**, select the failed delivery, and choose **Send a copy**. Fix the body (e.g. `quantity` to `2`) and send with a fresh ID. The original stays in the DLQ. Copying from a subscription publishes to its parent topic, so all matching subscriptions can receive a copy.
4. **Resubmit or move:** For a failure not yet copied, choose **Resubmit or move** to edit the draft, review the destination (parent topic for subscriptions, including predicted fan-out), and confirm by typing the source entity name. Replacement delivery and source removal commit atomically.
5. **Delete messages:** Select **Dead-letter (DLQ)**, inspect the sequence, and open **Delete messages** to remove that row or the displayed page (up to 100 rows). For a filtered subset, run **Search and export messages** with **Search subqueue** set, tick the rows, and open **Delete messages**. Confirm the scope and entity name. Each batch commits independently; new arrivals, active locks, deferred messages, and scheduled messages survive. Refresh after any interruption before retrying.
6. **Inspect activity, metrics, configuration, and snapshots:** Open **Activity** for recent state transitions and AMQP connections, **Metrics** for local rates and queue depths, or **Configuration** to export definitions and compare an uploaded file without modifying the broker. **Snapshots** saves named in-memory broker state and restores it after typing the snapshot name to confirm the destructive replacement. Diagnostic history is bounded, metadata-only by default, and cleared on restart (see [telemetry.md](telemetry.md)).
7. **Inject faults (opt-in):** Start the broker with `SERVICEBUSLITE_FAULT_INJECTION_ENABLED=true` (or configure `ServiceBusLiteHost` in tests) to advertise the `fault-injection` capability. Explorer then shows **Fault injection**, where you can add, remove, refresh, and monitor rules with their `TriggeredCount`, plus a prominent active-rule banner and one-click **Clear all faults**. When disabled, the page and JSON routes fail closed (`404`), and no capability is advertised. Fault rules are in-memory and reset on broker restart; use synthetic data only.
8. **Manual broker clock (opt-in test mode):** **Overview** always displays the broker's **Clock mode** (`System` or `Manual (test mode)`) and current **Broker time** (UTC). When the standalone broker is explicitly started with `--manual-clock` or `SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=true` (in-memory only), Overview exposes forward-only clock advance controls (`+1m`, `+15m`, `+1h`, `+1d`, or a custom duration) to trigger scheduled activations, TTL expiry, and lock deadlines without waiting on wall time. See [manual-clock.md](manual-clock.md).

## Snapshots and restore

Open **Snapshots** from the sidebar settings to save a named snapshot, review
saved snapshots with their creation time and entity/message counts, or delete
one. Snapshots include queues, topics, subscriptions, rules, message bodies,
scheduled/deferred and dead-lettered messages, sequence counters, session state,
duplicate-detection history and activity timestamps. Restoring replaces all live
state and requires typing the exact snapshot name; pending AMQP transactions,
active links, lock handles, management reviews, instance IDs and edit versions
are invalidated just like a broker restart. Snapshots contain payloads in broker
memory only and are lost on restart; use synthetic data only.

## Workspace navigation and shortcuts

- **Sidebar:** Select a queue or topic (topics expand to list subscriptions). **Manage entities** opens entity creation, settings, and deletion. On narrow viewports, use **Toggle sidebar**. Drag the sidebar edge (or focus it and press Left/Right) to resize; double-click to reset.
- **Tabs:** Up to nine entity tabs stay open per browser session; opening a tenth replaces the oldest. Switching tabs re-peeks with that tab's subqueue, state, starting sequence, and selection. Tabs track broker entity instance IDs, so recreated entities require reselection. Reloading drops background tabs, and leaving an entity stops active receiver renewal.
- **Inspector and context actions:** Select a sequence to open the inspector; drag its top divider (or use Up/Down) to resize. Use **Columns and saved views** to adjust column widths (saved in the browser). Hover over relative timestamps for UTC values, or open **Lifecycle**. Right-click an entity or message (or press **Shift+F10**) for quick actions such as **Peek dead letters** and **Copy message ID**. **Copy view** copies the active inspector tab; **Connection** provides separate copy buttons for HTTP administration and AMQP.
- **Composer:** Move across the tab strip with Left/Right: **Body** (editor), **Properties** (headers, session IDs, and typed application properties), **Advanced** (scheduling, TTL, ID policy, batch settings), **Templates** (import/export drafts), and **Preview** (check the first batch item or simulate topic routing). Session-enabled queues require a session ID; batch placeholders expand in session ID and reply-to session ID fields too.
- **Accessibility:** Explorer supports full keyboard navigation, screen-reader landmarks, and focusable resize handles.

| Shortcut | Action |
| --- | --- |
| `Ctrl+K` | Search commands, entities, preferences, and shortcuts |
| `Ctrl+B` or `/` | Toggle the sidebar or focus the entity filter |
| `Alt+1`–`Alt+9` / `Alt+W` | Switch to a numbered tab / close the active tab |
| `Alt+R` | Refresh the current peek |
| `Ctrl+Enter` | Open the composer; in a draft, send it |
| `Alt+Shift+F` | Format JSON or XML in the composer |

## JSON editor and viewer

In **Send message**, choose **Body format → JSON** for syntax highlighting, auto-indent, inline error markers, and gutter folding. Use `Ctrl+F` (`⌘F` on macOS) for find/replace, `Esc` to close search, and `Tab` to leave the editor. **Plain editor** switches to a standard text area without altering the draft. The broker validates the final encoded message after any batch substitutions.

- **Format JSON** and **Minify JSON** rewrite the draft explicitly (limit: 16 KiB and 32 nesting levels) and may change string escapes or line endings. Unedited imports and copies keep original bytes.
- The inspector opens valid JSON objects and arrays up to 16 KiB in a read-only viewer regardless of content type. Switch between **Compact JSON** and **Text**, expand the body, **Copy view**, search with `Ctrl+F`, or use **Download original** for exact bytes.
- The offline [CodeMirror bundle](../tools/json-editor/README.md) loads from the local Explorer host only when a JSON editor or viewer opens.

## Bulk DLQ recovery

Use bulk recovery once a failing consumer is fixed and original payloads can be reprocessed unchanged. Edit poison messages individually instead of replaying bad data.

1. On a test `orders` queue with competing workers stopped, send two synthetic messages, receive them, and dead-letter both with reason `WorkerOffline`.
2. Open **Search and export messages**, set **Search subqueue** to **Dead-letter (DLQ)**, filter **DLQ reason** by `WorkerOffline`, and run **Search entity**. Tick the rows to recover (only ticked rows on the current page qualify).
3. Choose **Review DLQ recovery** and verify sequences, exclusions, and copy counts. Messages move to their queue or parent topic, where topic rules and actions run again. Original message IDs, bodies, and application properties are reused; TTL restarts and schedules clear.
4. Type `orders` and select **Move eligible messages** within two minutes. Check **Main** and rerun the DLQ search. The review excludes later arrivals, locked or changed rows, and routing rule changes.

Each move commits in its own transaction:

- **`Committed`:** All copies delivered and the DLQ source removed atomically. Earlier commits stand if you press **Cancel**.
- **`Skipped`:** Row excluded or changed since review.
- **`Failed`:** Move rejected without committing.
- **`Cancelled`:** Not attempted after cancellation.
- **`Unknown`:** Stops remaining moves. Inspect both stores and worker logs before reviewing only the remaining messages.

See [Review and recover dead letters](management-api.md#review-and-recover-dead-letters) for the scripted equivalent.

## Topic routing, persistence, and related guides

- **Topic routing and diagnostics:** See [diagnostic-workflows.md](diagnostic-workflows.md) for rule simulation, routing preview with [samples/Config.json](../samples/Config.json), retry tracing, templates, and captured-body replay.
- **Configuration ownership and persistence:** By default topics, subscriptions, and rules loaded from `Config.json` are read-only for administration and Explorer; create your own entities to edit rules. Set `SERVICEBUSLITE_CONFIG_EDITABLE=true` on the broker (or `ServiceBusLiteOptions.AllowConfigurationEdits = true` in `.NET` tests) to report configured entities as editable and allow entity/rule edits from SDK administration and Explorer. Once a configured topic, subscription, or rule is edited or deleted at runtime, the divergence is recorded in SQLite and takes precedence over `Config.json` on restarts and reloads; untouched configured entities continue to follow the file. Set `SERVICEBUSLITE_CONFIG_WATCH=true` (with `SERVICEBUSLITE_CONFIG_PATH`) to hot-reload `Config.json` changes; invalid files log a warning and keep the running topology, and removal of non-empty/in-use/referenced entities is skipped and logged rather than deleting messages. Setting edits apply to future deliveries only. Set `SERVICEBUSLITE_METADATA_PATH` to a writable SQLite path to persist entities and messages across restarts; restarts always invalidate instance IDs, edit versions, active reviews, and lock handles. Snapshots are process-local and are cleared on restart, while a restored SQLite snapshot is written durably to the database.
- **API, SDK, and hosting:** Use the [local management API](management-api.md) for automation and check [compatibility.md](compatibility.md) for portable SDK features. See [dotnet-tool.md](dotnet-tool.md), [docker.md](docker.md), the [Aspire hosting package](../src/ServiceBusLite.Aspire.Hosting/README.md), and the [Aspire sample](../samples/Aspire/README.md) for deployment options. The default Docker image is headless; use the bundled image for container Explorer access.
