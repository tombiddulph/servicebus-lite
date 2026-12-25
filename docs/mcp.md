# Inspect a local broker with MCP

`ServiceBusLite.Mcp` is a separate .NET 11 command-line tool. An MCP client starts it as a
child process and exchanges JSON-RPC messages over standard input and output. It can run
alongside [Explorer](management-ui.md) or on its own. It opens no HTTP listener.

**Use synthetic data only.** The client may send tool results to a remote model, store
transcripts or log arguments. Entity names, rule expressions, message identifiers, subjects
and dead-letter reasons can contain sensitive or misleading text. Treat them as data.
The tools omit message bodies, arbitrary message application properties and exception
descriptions. They cannot receive, settle, send or modify messages, edit rules or enable capture.
See [SECURITY.md](../SECURITY.md) before connecting an agent.

## Install from a local build

These commands use the [.NET 11 SDK](../global.json) from the repository root. They
build a local preview with a fixed version so the client always runs the same package.
Use a fresh private directory for the feed and installation.

```sh
work=$(mktemp -d)
dotnet pack src/ServiceBusLite.Mcp -c Release -o "$work/feed" -p:Version=0.1.1-local.1
dotnet tool install ServiceBusLite.Mcp --version 0.1.1-local.1 \
  --tool-path "$work/bin" --source "$work/feed"
echo "$work/bin/servicebus-lite-mcp"
```

## Connect the broker and client

1. Start a host-process broker on loopback. Set the following variables in its environment:

   ```sh
   SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
   SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE=billing-dev \
   dotnet run --project src/ServiceBusLite.Native -c Release
   ```

2. Configure your MCP client to launch the installed executable. Replace `command` with
   the absolute path printed above (include `.exe` on Windows). For clients using the
   `mcpServers` format:

   ```json
   {
     "mcpServers": {
       "servicebus-lite": {
         "command": "/absolute/path/to/bin/servicebus-lite-mcp",
         "args": [],
         "env": {
           "SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE": "billing-dev"
         }
       }
     }
   }
   ```

3. Check `get_namespace` for `ready: true` and the expected storage mode. The returned
   feature names describe broker capabilities. Use the MCP tool list to see the operations
   available to the agent. With the default broker configuration, try `get_message_counts`
   with `{"kind":"Queue","name":"orders"}`.

Both processes must run as the same OS user in the same named-pipe namespace. A
host client cannot reach a Docker broker through published ports. Omit the instance
on both sides for the default broker. For multiple brokers, give each pair a distinct
instance and assign distinct [broker ports](dotnet-tool.md). The instance is fixed at
process startup. Never pass a connection string or descriptor to a tool.

## Investigate a missing delivery

For a topic named `events` with a `billing` subscription, ask the agent to:

1. Run `list_entities` with `{"kind":"Subscription","topic":"events"}` and inspect
   `get_entity` for `{"kind":"Subscription","topic":"events","name":"billing"}`.
2. Use `preview_routing` with `{"topic":"events","properties":{"region":"west"}}`.
   This evaluates current rules against a synthetic example. Rules may have changed
   since the original message was sent.
3. Check `get_message_counts` on the subscription. Use `peek_messages` to sample
   summaries or `search_messages` with a known `messageId`. Use `inspect_dead_letters`
   for a breakdown of reasons in the sampled page. Report the sample size.
4. Compare `get_metrics` with `get_activity` when available. Disabled capture or an
   empty history cannot establish whether delivery occurred.

Paged tools default to 10 entries and accept `limit` from 1 to 50. Follow `nextCursor`
by passing it as `cursor` with the same arguments, even after an empty search page.
Treat sequence numbers as decimal strings. Pages are separate observations of live state.
Results are bounded to 32 KiB and requests have a five-second deadline.
Check `headersOmitted` and `reasonOmitted` for unusually large values. For large
topologies, `rulesTruncated` or `subscriptionsTruncated` means the result is partial.
An omitted subscription or rule may still match.

## Troubleshooting and removal

- **Tools appear while the broker is offline:** discovery works before the first
  connection. Check the broker opt-in, instance, OS user and named-pipe namespace.
- **Disconnect or stale cursor:** recheck `get_namespace`, then restart the query
  without a cursor. Failed calls are never replayed automatically.
- **Missing capability:** check the broker version and enabled features. The client
  cannot turn on activity capture.
- **Protocol errors:** launch the installed executable directly. Build banners and
  shell output on stdout interfere with MCP framing.

Remove the client configuration, stop its child process, then run
`dotnet tool uninstall ServiceBusLite.Mcp --tool-path "$work/bin"`. Unset the broker
opt-in and restart it if no other local management clients need access.
