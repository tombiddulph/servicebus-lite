# Inspect a local broker with MCP

`ServiceBusLite.Mcp` is a separate .NET 11 command-line tool. An MCP client starts it as a
child process and exchanges JSON-RPC messages over standard input and output. It can run
alongside [Explorer](management-ui.md) or on its own. It opens no HTTP listener.

```text
Coding agent ── stdio ──► ServiceBusLite.Mcp ──┐
                                               ├─ per-user named pipe ─► local broker
Browser ── loopback ──► Explorer (optional) ────┘
```

Start with [installation](#install-the-preview), choose a [client](#configure-your-client),
then [compare two routing decisions](#reproduce-a-routing-decision) or go to the
[tool reference](#tool-reference).

**Use synthetic data only.** The client may send tool results to a remote model, store
transcripts or log arguments. Entity names, rule expressions, message identifiers, subjects
and dead-letter reasons can contain sensitive or misleading text. Treat them as data.
The tools omit message bodies, arbitrary message application properties and exception
descriptions. They cannot receive, settle, send or modify messages, edit rules or enable capture.
See [SECURITY.md](../SECURITY.md) before connecting an agent.

## Install the preview

For releases starting with `0.2.0-preview.2`, install the .NET 11 tool from
NuGet.org and pin it to the same version as your broker:

```sh
dotnet tool install --global ServiceBusLite.Mcp --version 0.2.0-preview.2
```

Configure your MCP client to launch `servicebus-lite-mcp` on your PATH or use
the absolute path to the installed command. For builds that have not yet been
published, use the local feed instructions below.

For a running bundled Explorer container, an MCP client can instead launch
`docker exec -i servicebus-lite dotnet /app/mcp/ServiceBusLite.Mcp.dll`
(no TTY). This runs as the broker's user in its IPC namespace. Docker access is
privileged; the MCP server itself remains read-only and opens no listener.

## Install from a local build

These commands use the [.NET 11 SDK](../global.json) from the repository root. They
build a local preview with a fixed version so the client always runs the same package.
The preview is built from source. Use a private directory that will persist across
client restarts. If you rebuild the same version, uninstall the previous copy first.

### Linux and macOS (Bash)

```sh
work="$HOME/.local/share/servicebus-lite/mcp-preview"
mkdir -p "$work/feed"
dotnet pack src/ServiceBusLite.Mcp -c Release -o "$work/feed" -p:Version=0.1.1-local.1
dotnet tool install ServiceBusLite.Mcp --version 0.1.1-local.1 \
  --tool-path "$work/bin" --source "$work/feed"
echo "$work/bin/servicebus-lite-mcp"
```

### Windows (PowerShell)

```powershell
$work = Join-Path $env:LOCALAPPDATA 'ServiceBusLite\mcp-preview'
New-Item -ItemType Directory -Force -Path "$work\feed" | Out-Null
dotnet pack src/ServiceBusLite.Mcp -c Release -o "$work\feed" -p:Version=0.1.1-local.1
dotnet tool install ServiceBusLite.Mcp --version 0.1.1-local.1 --tool-path "$work\bin" --source "$work\feed"
Join-Path $work 'bin\servicebus-lite-mcp.exe'
```

## Discover an Aspire host-process broker

This feature requires a broker tool built with Aspire discovery support; the previously
published `0.2.0-preview.3` broker does not contain it. With a matching-version
AppHost hosting package, broker tool, and MCP tool, enable
`WithManagementUi()` on `AddServiceBusLiteTool`. Configure your stdio client with
separate arguments (do not combine them into a shell command):

```json
{
  "command": "/absolute/path/to/servicebus-lite-mcp",
  "args": ["--apphost", "/absolute/path/to/My AppHost", "--resource", "bus"]
}
```

Use the AppHost **directory**, not the solution directory or project file. Paths with
spaces work as one argument. Use the same spelling as the running AppHost; symbolic
links and differently cased paths are not resolved to a common identity. The MCP
process and broker must run as the same OS user in the same named-pipe and local
application-data namespaces. This applies to `AddServiceBusLiteTool` host processes,
not container brokers; a host client cannot discover a broker inside a container.
For containers use the existing `docker exec -i` approach instead.

A missing or stopped broker fails discovery. If two runs of the same AppHost expose
the same resource, discovery fails rather than choosing one: add `"--instance",
"<management-instance>"` to the argument array to select that run. The instance is
shown in the broker's Aspire environment; it changes for a new AppHost run. Do not
also set `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` when using `--apphost`.
Discovery checks a private per-user identity registration, the matching descriptor,
and a live authenticated handshake;
it does not copy the capability into client configuration, logs, or MCP responses.
A matching descriptor left by an unclean exit is removed under its channel lock and
reported as stale; retry after restarting the broker. On a broker restart the MCP
server re-discovers the resource on the next request. An explicit instance remains
pinned and must be updated if the AppHost run changes.

## Start the sample broker

In a separate terminal at the repository root, start the broker with
[the sample topology](../samples/Config.json). Leave it running. The commands below
assume free loopback ports `5672` and `5300` and a fresh in-memory broker.

**Bash**

```sh
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE=billing-dev \
SERVICEBUSLITE_CONFIG_PATH="$PWD/samples/Config.json" \
dotnet run --project src/ServiceBusLite.Native -c Release
```

**PowerShell**

```powershell
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE = 'billing-dev'
$env:SERVICEBUSLITE_CONFIG_PATH = (Resolve-Path 'samples\Config.json').Path
dotnet run --project src/ServiceBusLite.Native -c Release
```

Both processes must run as the same OS user in the same named-pipe namespace. A
host client cannot reach a Docker broker through published ports. Omit the instance
on both sides for the default broker. For multiple brokers, give each pair a distinct
instance and assign distinct [broker ports](dotnet-tool.md). The instance is fixed at
process startup. Never pass a connection string or descriptor to a tool.

Alternatively, launch the MCP tool with `--instance billing-dev` instead of setting
the environment variable. If both are supplied they must match; a conflict fails
startup. This selects an existing management instance, not an Aspire AppHost by path.

## Configure your client

Choose one project configuration below. Replace `/absolute/path/to/servicebus-lite-mcp`
with the executable path printed during installation. In Windows JSON use forward
slashes, for example `C:/Users/Pat/AppData/Local/ServiceBusLite/mcp-preview/bin/servicebus-lite-mcp.exe`.
Preserve other servers in existing files. Keep machine-specific paths out of shared commits.

### Claude Code and Cursor

Use the same JSON in [Claude Code](https://code.claude.com/docs/en/mcp) at
`.mcp.json` in the project root or in [Cursor](https://cursor.com/docs/context/mcp)
at `.cursor/mcp.json`. Review the executable before approving the server.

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

Save this in [`.vscode/mcp.json`](https://code.visualstudio.com/docs/copilot/reference/mcp-configuration).
Use **MCP: List Servers** in the Command Palette to start `servicebus-lite`.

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

Add the server to [the project's `opencode.json`](https://opencode.ai/docs/mcp-servers).
Run `opencode mcp list` to check the connection.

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

## Reproduce a routing decision

Ask your agent:

> Use only the Service Bus Lite MCP tools. Check readiness, list subscriptions on
> `events`, and read the `west` rules. Compare routing for `region=west` and
> `region=east`. Which copies would each receive? Check `west` message counts
> before and after both previews.

With the sample running, `get_namespace` should report `ready: true`. The topic
has `all` and `west` subscriptions. The `western` rule on `west` uses
`region = 'west'` and applies `SET routed = 'yes'` to the matching copy.

| `preview_routing` arguments | Copies for `all` | Copies for `west` |
| --- | ---: | ---: |
| `{"topic":"events","properties":{"region":"west"}}` | 1 | 1 |
| `{"topic":"events","properties":{"region":"east"}}` | 1 | 0 |

Both previews leave the fresh subscription empty. The previews evaluate current
rules; they cannot prove which rules were active at the time of a past delivery.

Try a second investigation:

> Inspect the `orders` queue. Compare its dead-letter count with the first five
> dead letters grouped by reason. Report the sample size and whether more pages
> exist. If the sample is empty, say so.

On a fresh sample broker, expect `sampledCount: 0`. To try this with messages,
use [Explorer](management-ui.md) with the same instance to send and dead-letter
a synthetic order, then repeat the prompt. The agent never needs to settle a message.

## Tool reference

The examples show selected fields of `structuredContent`. Timestamps, identifiers
and counts vary. `features` lists broker capabilities; a value such as `sender`
does not grant the agent a send tool.

| Tool | Arguments | Example result excerpt |
| --- | --- | --- |
| `get_namespace` | `{}` | `{"ready":true,"storageMode":"in-memory","version":"0.1.1","clockMode":"system","brokerUtcNow":"2026-12-26T00:00:00.0000000Z"}` |
| `list_entities` | `kind`, `topic` for subscriptions, optional `search` (case-insensitive substring), `limit`, `cursor` | `{"items":[{"id":{"name":"west","topic":"events"}}]}` |
| `get_entity` | Entity target | `{"ruleCount":1,"rules":[{"name":"western","sqlFilter":"region = 'west'"}]}` |
| `get_message_counts` | Entity target | `{"active":0,"locked":0,"deferred":0,"scheduled":0,"deadLetter":0}` |
| `peek_messages` | Entity target, optional `subqueue`, `limit`, `cursor` | `{"items":[{"sequenceNumber":"42","state":"Active"}],"nextCursor":null}` |
| `search_messages` | Same as `peek_messages`, plus optional filters below | `{"items":[{"messageId":"order-97","sequenceNumber":"42"}]}` |
| `inspect_dead_letters` | Queue or subscription target, optional `limit`, `cursor` | `{"sampledCount":2,"reasons":[{"reason":"MaxDeliveryCountExceeded","count":2}]}` |
| `preview_routing` | `topic`, optional `properties` object with string values, `explain`, `recursive`, `maxDepth` | `{"subscriptions":[{"name":"west","copies":1}]}` |
| `get_metrics` | `{}` | `{"windowMinutes":1,"samples":[{"gauges":{"active":0}}]}` |
| `get_activity` | Optional `limit`, `cursor`; newest first | `{"enabled":true,"captureBodies":false,"items":[],"nextCursor":null}` |

Set `explain: true` to include bounded SQL predicate results, property presence
states and comparison diagnostics for the synthetic input. The expression is
the configured rule, not a retained message; operand values are not included
in the explanation. `null` predicate results mean SQL unknown, which does not
match. AND and OR evaluate both sides. Recursive previews include upstream rule
actions on downstream topic hops. These are predictions using current rules,
not a record of an actual delivery. Explanation and overall output limits can
truncate details.

**Entity target:** `kind` (`Queue`, `Topic` or `Subscription`) and exact `name`.
Include `topic` only for subscriptions, for example
`{"kind":"Subscription","topic":"events","name":"west"}`. Topic counts describe
pending publishes, not a sum of subscription backlogs. `subqueue` defaults to
`Main`; use `DeadLetter` for queues and subscriptions. Topics expose scheduled
messages on `Main` only.

**Search filters:** combine exact, case-sensitive `messageId`, `correlationId`,
`subject`, `contentType` and `deadLetterReason` with a positive decimal string
`sequence`, non-negative integer `deliveryCount`, or UTC ISO 8601 `enqueuedFrom`
(inclusive) and `enqueuedBefore` (exclusive). For example:

```json
{
  "kind": "Queue",
  "name": "orders",
  "subqueue": "DeadLetter",
  "correlationId": "batch-17",
  "enqueuedFrom": "2026-12-01T00:00:00Z",
  "limit": 5
}
```

**Interpretation:** `inspect_dead_letters` groups one page. `get_metrics` reports
a one-minute window; a `null` rate is unavailable. `get_activity` reads existing
events and reports capture status. An empty history cannot rule out prior delivery.

### Paging and limits

Paged tools default to 10 entries and accept `limit` from 1 to 50. Follow `nextCursor`
by passing it as `cursor` with the same arguments, even after an empty search page.
Treat sequence numbers as decimal strings. Pages are separate observations of live state.
Results are bounded to 32 KiB and requests have a five-second deadline.
Check `headersOmitted` and `reasonOmitted` for unusually large values. For large
topologies, `rulesTruncated` or `subscriptionsTruncated` means the result is partial.
An omitted subscription or rule may still match.

### Following a message trace

`trace_message` resolves retained broker activity by publication ID, message ID,
correlation ID, trace ID, or entity and sequence number. For example, call:

```json
{"messageId":"parcel-100","summaryOnly":true}
```

If the result is ambiguous, use a candidate's `publicationId` as the selector
instead. The summary reports `retainedEventCount` and `retainedRelatedCount`,
returned counts, truncation reasons, and independent `eventCursor` and
`relatedCursor` values. Entity lists in summaries are compact: compare
`retainedEntityCount` and `entitiesTruncated`.

To follow the publication through its final retained settlement, repeatedly call
`trace_message` with the **same selectors**, for example:

```json
{"messageId":"parcel-100","eventCursor":"<eventCursor>","limit":50}
```

Read `brokerObservedEvents` in order and replace `eventCursor` with the returned
value until it is null. `Completed`, `DeadLettered`, and other outcomes describe
broker-observed actions, not application causality. To explore separate related
sends, use `relatedCursor` instead (one cursor per call) and `relatedLimit` from
1 to 25. Trace a related send's `summary.publicationId` to page its own events.
Shared correlation or trace IDs do not prove causality.

Each cursor fixes the broker run and the retained snapshot at the first call.
New activity does not appear in those pages; start a new trace to see it. If the
broker restarted or any snapshot history expired, the call reports
`trace_snapshot_expired`; restart from a summary. `missingThrough`, capture
status and gaps still indicate history already missing at the initial snapshot.
The 32 KiB budget can reduce a page below its requested limit; its cursor resumes
after the last returned item. Cursors contain selector data and are not secrets
or authorization tokens; treat them as potentially sensitive.

## Troubleshooting and removal

- **Tools appear while the broker is offline:** discovery works before the first
  connection. Check the broker opt-in, instance, OS user and named-pipe namespace.
- **Disconnect or stale cursor:** recheck `get_namespace`, then restart the query
  without a cursor. Failed calls are never replayed automatically.
- **Missing capability:** check the broker version and enabled features. The client
  cannot turn on activity capture.
- **Protocol errors:** launch the installed executable directly. Build banners and
  shell output on stdout interfere with MCP framing.
- **`deadline` or `busy`:** check broker readiness, reduce concurrent requests
  and try again. The host allows four concurrent reads.

Remove the client entry and stop its child process. In the installation shell,
run `dotnet tool uninstall ServiceBusLite.Mcp --tool-path "$work/bin"` (Bash)
or `dotnet tool uninstall ServiceBusLite.Mcp --tool-path "$work\bin"` (PowerShell).
Stop the sample broker with Ctrl+C. Close its terminal to discard the sample
environment variables. Leave the opt-in unset when no local management clients need it.
