# Explorer guide

Explorer is a separate offline Blazor application for inspecting queues, topics, subscriptions, and messages. The broker itself is headless — enable its [local management channel](configuration.md#local-management-channel), then start Explorer in another terminal as the same OS user.

## Start Explorer

### From release downloads

1. Download and verify the [native broker](native-binaries.md) and the [Explorer 0.3.0 ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.3.0/servicebus-lite-0.3.0-explorer.zip) (requires the ASP.NET Core 11 runtime), extracting them into separate folders.
2. Start the broker with local management enabled, then launch Explorer:

**Bash**

```bash
# Terminal 1: broker (or `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true dnx ServiceBusLite@0.3.0`)
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true ./ServiceBusLite.Native

# Terminal 2: Explorer (from the extracted Explorer folder)
dotnet ServiceBusLite.Explorer.Host.dll
```

**PowerShell**

```pwsh
# Terminal 1: broker (or set the env var and run `dnx ServiceBusLite@0.3.0`)
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
.\ServiceBusLite.Native.exe

# Terminal 2: Explorer (from the extracted Explorer folder)
dotnet ServiceBusLite.Explorer.Host.dll
```

### From source

**Bash**

```bash
# Terminal 1: broker
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true dotnet run --project src/ServiceBusLite.Native

# Terminal 2: Explorer
dotnet run --project src/ServiceBusLite.Explorer.Host
```

**PowerShell**

```pwsh
# Terminal 1: broker
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
dotnet run --project src/ServiceBusLite.Native

# Terminal 2: Explorer
dotnet run --project src/ServiceBusLite.Explorer.Host
```

Open `http://127.0.0.1:5301/$explorer/` in a browser with WebSockets enabled. Explorer serves its UI, SignalR hub, [local JSON API](management-api.md), and `/health` on port `5301` (`SERVICEBUSLITE_EXPLORER_PORT`). Stopping Explorer stops the UI and API while the broker continues serving AMQP and Atom administration.

For multiple concurrent brokers and Explorers, set a matching `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` and distinct ports on each pair (see [Configuration](configuration.md#local-management-channel)).

## Bundled Docker image

The optional `ghcr.io/tombiddulph/servicebus-lite-explorer:0.3.0` image runs the native broker and Explorer together as the same unprivileged user with local IPC enabled automatically:

**Bash**

```bash
docker run --rm --name servicebus-lite \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 -p 127.0.0.1:5301:5301 \
  ghcr.io/tombiddulph/servicebus-lite-explorer:0.3.0
```

**PowerShell**

```pwsh
docker run --rm --name servicebus-lite `
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 -p 127.0.0.1:5301:5301 `
  ghcr.io/tombiddulph/servicebus-lite-explorer:0.3.0
```

Open `http://127.0.0.1:5301/$explorer/`. Publish all ports on host loopback only and use a trusted Docker network — see [Browser safety](browser-safety.md) and the [container Explorer design note](design/container-explorer-design.md).

For read-only [MCP](mcp.md) against the container, configure your client to run `docker exec -i servicebus-lite dotnet /app/mcp/ServiceBusLite.Mcp.dll` (without a TTY).

## Core workflows

1. **Send and peek:** Open **Entities → orders → Send message**, send a message, and select its sequence number. **Peek** reads without locking or consuming. Inspect typed properties and raw bytes, save a grid view, or open **Search and export messages**.
2. **Receive and settle:** Open **Receive messages** in **Peek-lock** mode to receive and complete, abandon, defer, or dead-letter deliveries. **Receive-and-delete** removes messages immediately after confirmation. Leaving the page stops lock renewal; remaining locks expire normally.
3. **Copy a dead letter:** Open **Dead letters**, select a delivery, and choose **Send a copy** to edit and resend with a fresh ID while keeping the original in the DLQ. Copying from a subscription publishes to its parent topic.
4. **Resubmit or move:** Choose **Resubmit or move** to edit a draft, inspect predicted fan-out, and atomically deliver the replacement while removing the source (confirmed by typing the source entity name).
5. **Delete messages:** In **Dead-letter (DLQ)** or **Search and export messages**, select rows or the displayed page (up to 100 rows) and open **Delete messages**. New arrivals, active locks, deferred messages, and scheduled messages survive.
6. **Activity, metrics, dependencies, and config:** Open **Activity** for transitions and connections, **Metrics** for rates and queue depths, **[Dependencies](dependencies.md)** for configured routes and live links, or **Configuration** to export and diff `Config.json` files without mutating the broker.
7. **Snapshots:** Open **Snapshots** to save named in-memory broker snapshots (entities, rules, messages, schedules, sessions, duplicate history, and activity) and restore them destructively by typing the snapshot name. Snapshots are lost on restart (restoring while using SQLite persists the restored state to disk).
8. **Fault injection (opt-in):** Start the broker with `SERVICEBUSLITE_FAULT_INJECTION_ENABLED=true` to enable the **Fault injection** page for adding, monitoring, and clearing in-memory fault rules.
9. **Manual broker clock (opt-in):** **Overview** shows the broker's clock mode and UTC time. When started with `--manual-clock` or `SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=true`, Overview adds forward-only advance controls (`+1m`, `+15m`, `+1h`, `+1d`, custom duration, or jump to next deadline). See [Manual broker clock](manual-clock.md).

## Workspace navigation and shortcuts

- **Sidebar & tabs:** Select a queue or topic (topics expand to show subscriptions). Up to 9 entity tabs stay open per browser session; switching tabs re-peeks with that tab's state. Resize the sidebar or inspector by dragging the divider or using arrow keys when focused (double-click to reset).
- **Property columns:** In **Columns and saved views**, enter up to three comma-separated application property names. Peek returns just those cells with the summaries. `—` means absent and `null` means an explicit null. Inspect a row for the full value when the grid truncates it after 256 characters. Older brokers show `Unavailable` for these columns. Saved views store the names, never the cell values.
- **Inspector & context menu:** Right-click an entity or message (or press `Shift+F10`) for quick actions. Hover relative timestamps for UTC values, or open **Lifecycle**. **Connection** gives separate copy buttons for AMQP and HTTP administration.
- **Composer:** Navigate tabs with Left/Right: **Body**, **Properties**, **Advanced** (schedule, TTL, ID policy, batching), **Templates**, and **Preview** (batch preview or topic routing simulation).

| Shortcut | Action |
| --- | --- |
| `Ctrl+K` | Search commands, entities, preferences, and shortcuts |
| `Ctrl+B` or `/` | Toggle the sidebar or focus the entity filter |
| `Alt+1`–`Alt+9` / `Alt+W` | Switch to a numbered tab / close the active tab |
| `Alt+R` | Refresh the current peek |
| `Ctrl+Enter` | Open the composer; in a draft, send it |
| `Alt+Shift+F` | Format JSON or XML in the composer |

## JSON editor and viewer

In **Send message**, choose **Body format → JSON** for syntax highlighting, auto-indent, inline errors, and folding (`Ctrl+F` / `⌘F` for find/replace, `Esc` to close search, `Tab` to leave). **Plain editor** switches back without altering the draft.

- **Format JSON** and **Minify JSON** rewrite the draft (up to 16 KiB and 32 nesting levels). Unedited imports and copies keep exact bytes.
- The inspector opens valid JSON objects and arrays up to 16 KiB in a read-only viewer with **Compact JSON**, **Text**, **Copy view**, and **Download original**.
- The offline [CodeMirror bundle](../tools/json-editor/README.md) loads locally only when a JSON editor or viewer opens.

## Bulk DLQ recovery

Use bulk recovery once a failing consumer is fixed and original payloads can be reprocessed unchanged:

1. Open **Search and export messages**, set **Search subqueue** to **Dead-letter (DLQ)**, filter by **DLQ reason**, and run **Search entity**.
2. Tick the rows to recover (only ticked rows on the current page qualify) and choose **Review DLQ recovery** to verify sequences, exclusions, and predicted copy counts.
3. Type the entity name and select **Move eligible messages** within two minutes. Messages move to their queue or parent topic, re-running topic rules and actions with restarted TTLs and cleared schedules.

Each move commits independently:

- **`Committed`:** Replacement delivered and DLQ source removed atomically (earlier commits stand if you cancel).
- **`Skipped`:** Excluded or changed since review.
- **`Failed`:** Rejected without committing.
- **`Cancelled`:** Not attempted after cancellation.
- **`Unknown`:** Stops remaining moves; inspect both stores before retrying only the remaining rows.

See [Review and recover dead letters](management-api.md#review-and-recover-dead-letters) for the scripted equivalent.

## Configuration ownership and persistence

Topics, subscriptions, and rules loaded from `Config.json` are read-only by default. To allow runtime edits via Explorer or SDK administration, set `SERVICEBUSLITE_CONFIG_EDITABLE=true` (or `AllowConfigurationEdits = true` in `ServiceBusLite.Testing`). Runtime edits are recorded in SQLite and override `Config.json` on reload or restart; untouched configured entities continue following the file. Set `SERVICEBUSLITE_CONFIG_WATCH=true` to hot-reload `Config.json` changes without deleting non-empty or referenced entities.

See [Diagnostic workflows](diagnostic-workflows.md) for rule simulation, routing previews, templates, and body replay, and [Local JSON API](management-api.md) for scripting.
