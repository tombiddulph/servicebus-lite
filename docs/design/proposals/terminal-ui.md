# A read-only terminal dashboard for the .NET tool

> **Implemented in source.** See the [terminal dashboard guide](../../dotnet-tool.md#terminal-dashboard) for commands and keyboard controls. The original plan and release checks follow.

Run `servicebus-lite --tui` to start the broker and see why messages are piling up. Running `servicebus-lite` without arguments stays headless.

Keep the first release to one dashboard and a message inspector. Leave sending, settlement, redrive, topology editing and other writes in [Explorer](../../management-ui.md).

## 1. Start and stop one broker

- Pin [XenoAtom.Terminal.UI 3.13.0](https://www.nuget.org/packages/XenoAtom.Terminal.UI/3.13.0) centrally and reference it only from [ServiceBusLite.Tool](../../../src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj). Use its [built-in controls and test driver](https://github.com/XenoAtom/XenoAtom.Terminal.UI).
- Handle a leading `--tui` in the [tool entry point](../../../src/ServiceBusLite.Tool/Program.cs). Continue passing ordinary invocations, `validate` and smoke commands straight through. Reuse the existing broker option parser for manual clock arguments. For redirected input or output, fail before binding ports with a short explanation and exit code 2.
- Add an optional callback to the [existing broker startup path](../../../src/ServiceBusLite.Native/Program.cs). After readiness, pass the reader from `AmqpHost.CreateManagementReader` as [`IManagementReader`](../../../src/ServiceBusLite.Management/IManagementReader.cs) and `IActivityReader`, along with a shutdown token. Keep local management opt-in. The dashboard needs no extra listener or process.
- Start with a ready indicator and a quit key. Verify that `q`, Ctrl+C, SIGTERM and UI failure stop refreshes, restore the terminal and release both ports and SQLite.
- Preserve startup warnings and check that configuration reload warnings survive a redraw. JSON operation logs also write to stdout, so explain the conflict and reject that combination before startup.

## 2. Show where messages are waiting

- Use a read-only `DataGridControl` with broker readiness, ports and storage mode above it. Show active, locked, deferred, scheduled, dead-letter and attached receiver counts. Show unavailable values as a dash. Flag active messages with zero attached receivers as an observation, since polling workers can disconnect normally.
- Start with queues. Switch to topics with Tab and press Enter on a topic to browse its subscriptions. Show only scheduled counts on topic rows. Keep the entity name, active count and dead-letter count visible on narrow screens.
- Refresh the visible page about once a second with [`EntityQuery.IncludeCounts`](../../../src/ServiceBusLite.Management/Entities.cs) enabled. Follow continuations on demand. Run one refresh at a time off the UI thread and apply results via `TerminalApp.Post`. Keep selection by full `EntityId`, discard late results after navigation and mark stale data on read failures.
- Show a few recent events from [`IActivityReader`](../../../src/ServiceBusLite.Management/IActivityReader.cs) when space allows. Read the latest page only when the activity position changes. Respect disabled capture.

## 3. Inspect a message

Enter opens the selected queue or subscription. Use `d` to switch between main and dead-letter messages and Esc to go back. Page through [message summaries](../../../src/ServiceBusLite.Management/Messages.cs) using `NextSequence`. Show the message ID, state, delivery count and dead-letter reason.

Fetch a body only when the user opens that exact `MessageKey`. Limit the text preview to 4 KiB and show the size for binary bodies. Render broker-supplied strings as plain text with terminal control characters escaped. If the message disappears or the entity is recreated, clear the detail and explain what changed.

## Checks before release

- Use `TerminalAppDriver` to test keyboard navigation, resizing, empty pages, stale selections and control characters.
- Send a message to `orders` with no worker running. Watch the active count rise, then use an SDK receiver to lock and dead-letter it. Verify the dashboard shows each state and the reason. Repeated inspection must leave delivery counts, locks and dead letters unchanged.
- Extend [packaged tool tests](../../../tests/ServiceBusLite.Conformance/PackagedToolTests.cs) for redirected input and unchanged headless behaviour. Smoke-test interactive shutdown and immediate restart on Windows, Linux and macOS.
- Update the [notice generator](../../../tools/release/generate_notices.py), third-party notices and [tool guide](../../dotnet-tool.md). Compare release package size and headless startup before and after. The dependency-only trial added 1.43 MiB compressed across four packages. Verify the native publish remains free of XenoAtom.

**Possible follow-up.** `servicebus-lite tui` could attach to an existing management-enabled broker through [`LocalManagementClient`](../../../src/ServiceBusLite.Management/Local/LocalManagementClient.cs). Quitting that session would disconnect only the viewer.
