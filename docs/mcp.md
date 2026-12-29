# MCP server

`ServiceBusLite.Mcp` is a read-only .NET 11 MCP server over stdio. It connects directly to a local broker over the [local management channel](configuration.md#local-management-channel) alongside [Explorer](management-ui.md) or on its own, without opening an HTTP listener.

```text
Coding agent ── stdio ──► ServiceBusLite.Mcp ──┐
                                               ├─ per-user named pipe ─► local broker
Browser ── loopback ──► Explorer (optional) ────┘
```

> [!WARNING]
> Your MCP client may send tool results to a remote model or log them. Tools omit message bodies, arbitrary application properties, and exception descriptions, and cannot send, receive, settle, or modify anything — still, use synthetic data only ([SECURITY.md](../SECURITY.md)).

## Install

Install from NuGet.org pinned to your broker version:

**Bash**

```bash
dotnet tool install --global ServiceBusLite.Mcp --version 0.2.0
```

**PowerShell**

```pwsh
dotnet tool install --global ServiceBusLite.Mcp --version 0.2.0
```

Configure your client to run `servicebus-lite-mcp` (or its absolute path). Against the [bundled Explorer container](management-ui.md#bundled-docker-image), launch `docker exec -i servicebus-lite dotnet /app/mcp/ServiceBusLite.Mcp.dll` (no TTY).

### Install from a local build

From the repository root, install into a persistent private folder (uninstall first before rebuilding the same version):

**Bash**

```bash
work="$HOME/.local/share/servicebus-lite/mcp-local"
mkdir -p "$work/feed"
dotnet pack src/ServiceBusLite.Mcp -c Release -o "$work/feed" -p:Version=0.2.0-local.1
dotnet tool install ServiceBusLite.Mcp --version 0.2.0-local.1 \
  --tool-path "$work/bin" --source "$work/feed"
echo "$work/bin/servicebus-lite-mcp"
```

**PowerShell**

```pwsh
$work = Join-Path $env:LOCALAPPDATA 'ServiceBusLite\mcp-local'
New-Item -ItemType Directory -Force -Path "$work\feed" | Out-Null
dotnet pack src/ServiceBusLite.Mcp -c Release -o "$work\feed" -p:Version=0.2.0-local.1
dotnet tool install ServiceBusLite.Mcp --version 0.2.0-local.1 `
  --tool-path "$work\bin" --source "$work\feed"
Join-Path $work 'bin\servicebus-lite-mcp.exe'
```

## Start a sample broker

Start a broker with [samples/Config.json](../samples/Config.json) and a named management instance:

**Bash**

```bash
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE=billing-dev \
SERVICEBUSLITE_CONFIG_PATH="$PWD/samples/Config.json" \
  dotnet run --project src/ServiceBusLite.Native -c Release
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE = 'billing-dev'
$env:SERVICEBUSLITE_CONFIG_PATH = (Resolve-Path 'samples\Config.json').Path
dotnet run --project src/ServiceBusLite.Native -c Release
```

Alternatively, pass `--instance billing-dev` in the MCP client `args` instead of setting the environment variable (if both are supplied, they must match). Omit the instance on both sides to use the default broker.

## Discover an Aspire host-process broker

For an Aspire AppHost using `AddServiceBusLiteTool(...).WithManagementUi()`, pass `--apphost` (the AppHost **directory**, matching its exact path/casing) and `--resource`:

```json
{
  "command": "/absolute/path/to/servicebus-lite-mcp",
  "args": ["--apphost", "/absolute/path/to/My AppHost", "--resource", "bus"]
}
```

- Works with host-process `AddServiceBusLiteTool` brokers (for container brokers, use `docker exec -i`).
- Do not set `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` when using `--apphost`.
- If two runs of the same AppHost expose the same resource, add `"--instance", "<management-instance>"` (shown in the broker's Aspire environment) to select one. On broker restart, `--apphost` re-discovers automatically while an explicit `--instance` stays pinned.

## Configure your client

Replace `/absolute/path/to/servicebus-lite-mcp` with the installed executable path (use forward slashes in Windows JSON, e.g. `C:/Users/Pat/.../servicebus-lite-mcp.exe`). Keep machine-specific paths out of shared commits.

### Claude Code and Cursor

Save in `.mcp.json` ([Claude Code](https://code.claude.com/docs/en/mcp)) or `.cursor/mcp.json` ([Cursor](https://cursor.com/docs/context/mcp)):

```json
{
  "mcpServers": {
    "servicebus-lite": {
      "command": "/absolute/path/to/servicebus-lite-mcp",
      "args": [],
      "env": { "SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE": "billing-dev" }
    }
  }
}
```

### VS Code

Save in [`.vscode/mcp.json`](https://code.visualstudio.com/docs/copilot/reference/mcp-configuration) and start via **MCP: List Servers**:

```json
{
  "servers": {
    "servicebus-lite": {
      "type": "stdio",
      "command": "/absolute/path/to/servicebus-lite-mcp",
      "env": { "SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE": "billing-dev" }
    }
  }
}
```

### OpenCode V2

Add to [`opencode.json`](https://opencode.ai/docs/mcp-servers) and verify with `opencode mcp list`:

```json
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "servers": {
      "servicebus-lite": {
        "type": "local",
        "command": ["/absolute/path/to/servicebus-lite-mcp"],
        "environment": { "SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE": "billing-dev" }
      }
    }
  }
}
```

## Try it

With the sample broker running, ask your agent:

> Use only the Service Bus Lite MCP tools. Check readiness, list subscriptions on `events`, and read the `west` rules. Compare routing for `region=west` and `region=east`. Check `west` message counts before and after both previews.

Expected preview results (with both subscriptions remaining empty):

| `preview_routing` arguments | Copies for `all` | Copies for `west` |
| --- | ---: | ---: |
| `{"topic":"events","properties":{"region":"west"}}` | 1 | 1 |
| `{"topic":"events","properties":{"region":"east"}}` | 1 | 0 |

## Tool reference

| Tool | Arguments | Example result excerpt |
| --- | --- | --- |
| `get_namespace` | `{}` | `{"ready":true,"storageMode":"in-memory","version":"0.2.0","clockMode":"system","brokerUtcNow":"..."}` |
| `list_entities` | `kind`, `topic` (subscriptions), optional `search`, `limit`, `cursor` | `{"items":[{"id":{"name":"west","topic":"events"}}]}` |
| `get_entity` | Entity target | `{"ruleCount":1,"rules":[{"name":"western","sqlFilter":"region = 'west'"}]}` |
| `get_message_counts` | Entity target | `{"active":0,"locked":0,"deferred":0,"scheduled":0,"deadLetter":0}` |
| `peek_messages` | Entity target, optional `subqueue`, `limit`, `cursor` | `{"items":[{"sequenceNumber":"42","state":"Active"}],"nextCursor":null}` |
| `search_messages` | Same as `peek_messages`, plus exact filters below | `{"items":[{"messageId":"order-97","sequenceNumber":"42"}]}` |
| `inspect_dead_letters` | Queue or subscription target, optional `limit`, `cursor` | `{"sampledCount":2,"reasons":[{"reason":"MaxDeliveryCountExceeded","count":2}]}` |
| `preview_routing` | `topic`, optional `properties` (string map), `explain`, `recursive`, `maxDepth` | `{"subscriptions":[{"name":"west","copies":1}]}` |
| `get_metrics` | `{}` | `{"windowMinutes":1,"samples":[{"gauges":{"active":0}}]}` |
| `get_activity` | Optional `limit`, `cursor` (newest first) | `{"enabled":true,"captureBodies":false,"items":[],"nextCursor":null}` |
| `get_missing_entities` | Optional `includeResolved` (default `true`), `limit` (default `50`), `cursor` | `{"totalCount":0,"unresolvedCount":0,"capacity":128,"historyTruncated":false,"isTruncated":false,"items":[],"nextCursor":null}` |
| `trace_message` | Selector (`publicationId`, `messageId`, `correlationId`, `traceId`, or entity + sequence), optional `summaryOnly`, `eventCursor`, `relatedCursor`, `limit`, `relatedLimit` | Retained lifecycle summary or paged events |

- **Entity target:** `kind` (`Queue`, `Topic`, or `Subscription`) and exact `name` (plus `topic` for subscriptions). `subqueue` defaults to `Main`; topics expose scheduled messages on `Main` only.
- **Search filters:** Combine exact, case-sensitive `messageId`, `correlationId`, `subject`, `contentType`, and `deadLetterReason` with decimal string `sequence`, integer `deliveryCount`, or UTC ISO 8601 `enqueuedFrom` (inclusive) / `enqueuedBefore` (exclusive).
- **Routing explanations:** Set `explain: true` on `preview_routing` for per-predicate SQL diagnostics (without exposing operand values); set `recursive: true` to follow forwarding hops.
- **Paging & limits:** Paged tools default to 10 items unless specified (`limit` `1–50`), cap responses at 32 KiB, and enforce a 5-second deadline (4 concurrent reads max). Pass `nextCursor` as `cursor`. Keep the other arguments unchanged unless the tool explicitly allows a change. Check `headersOmitted`, `reasonOmitted`, `rulesTruncated`, and `subscriptionsTruncated` for partial results.

### Paging through missing entities

`get_missing_entities` groups failed lookups and attachments by operation, entity type and sanitised target. It excludes authorisation failures and never creates entities. The broker lists unresolved groups first, then resolved groups, most recently seen first within each group of results. Ties follow broker order (target, then operation).

For three unresolved targets, request two, then pass the returned `nextCursor` to read the last one:

```json
{"includeResolved":false,"limit":2}
```

```json
{"includeResolved":false,"limit":2,"cursor":"<nextCursor from page one>"}
```

- `totalCount` counts retained groups matching the filter across all pages. `unresolvedCount` counts all retained unresolved groups. Each item's `count` counts observed failures.
- `capacity` is the broker's retention limit. `historyTruncated` means the broker evicted older entries. `isTruncated` is true if history was evicted or more matches remain. Follow `nextCursor` until `null`, even when the byte cap shortens a page.
- Keep `includeResolved` unchanged. You can change `limit`. Any change to the retained snapshot, including a repeated failure, resolution or eviction, invalidates the cursor. On `stale_cursor` after a change, reconnect or cursor cache eviction, restart without `cursor`.

### Following a message trace

Start with a summary, then page through `brokerObservedEvents` using the same selector and `eventCursor` until it is `null`:

```json
{"messageId":"parcel-100","summaryOnly":true}
```

```json
{"messageId":"parcel-100","eventCursor":"<eventCursor>","limit":50}
```

- If a selector matches multiple publications, pass a candidate's `publicationId`.
- Use `relatedCursor` (one cursor per call, `relatedLimit` `1–25`) to inspect related sends, then trace each related `publicationId` separately.
- Cursors pin a snapshot; if the broker restarts or history expires, `trace_snapshot_expired` is returned — restart from a summary. Cursors contain selector data and are not authorisation tokens.

## Troubleshooting and uninstall

- **Broker offline / not found:** Verify `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`, matching instance ID, same OS user, and same pipe namespace.
- **Protocol errors:** Launch the installed executable directly; build banners or shell output on stdout break stdio framing.
- **`deadline` or `busy`:** Check broker readiness and reduce concurrent requests (max 4).

To uninstall:

**Bash**

```bash
# Global install
dotnet tool uninstall --global ServiceBusLite.Mcp

# Local install
dotnet tool uninstall ServiceBusLite.Mcp --tool-path "$work/bin"
```

**PowerShell**

```pwsh
# Global install
dotnet tool uninstall --global ServiceBusLite.Mcp

# Local install
dotnet tool uninstall ServiceBusLite.Mcp --tool-path "$work\bin"
```
