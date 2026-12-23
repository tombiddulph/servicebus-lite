using Microsoft.Azure.Amqp;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.QueueDelivery;
using ServiceBusLite.Native.Transport;
using Xunit;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Native.Tests;

[Collection("native-telemetry")]
public sealed class MetricsActivityTests
{
    [Fact]
    public void Activity_pages_cover_retained_history_without_reusing_foreign_cursors()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);
        var message = new DiagnosticMessage("order", "checkout");
        for (int i = 1; i <= 10_050; i++)
        {
            history.Record(Published, message, "orders", i);
        }

        ActivityStatus status = diagnostics.GetActivityStatus();
        Assert.Equal(50, status.MissingThrough);
        var query = new ActivityQuery(status.BrokerInstanceId, status.Latest);
        history.Record(Completed, message, "orders", 1);
        ActivityPage first = diagnostics.ReadActivity(query);
        Assert.Equal(100, first.Events.Count);
        Assert.Equal(10_050, first.Events[0].Position);
        ActivityPage second = diagnostics.ReadActivity(query with { Through = first.NextThrough!.Value });
        Assert.Equal(first.Events[^1].Position - 1, second.Events[0].Position);
        Assert.Empty(diagnostics.ReadActivity(query with { Through = 51 }).Events);
        Assert.Equal(10_051, diagnostics.GetActivityStatus().Latest);
        Assert.Equal(ManagementError.StaleTarget, Assert.Throws<ManagementException>(() =>
            diagnostics.ReadActivity(query with { BrokerInstanceId = Guid.NewGuid() })).Error);
        Assert.Equal(ManagementError.InvalidRequest, Assert.Throws<ManagementException>(() =>
            diagnostics.ReadActivity(query with { Id = new string('x', 129) })).Error);
        Assert.Equal(ManagementError.InvalidRequest, Assert.Throws<ManagementException>(() =>
            diagnostics.ReadActivity(query with { Through = 10_052 })).Error);
    }

    [Fact]
    public void Activity_filters_scan_older_batches_and_follow_routed_copies()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);
        var root = new DiagnosticMessage("repeat", "checkout-1");
        var copy = root.CreateCopy();
        const string path = "events/Subscriptions/west";
        history.Record(Published, root, "events");
        history.Record(Copied, copy, path, 1, ruleName: "western");
        history.Record(Delivered, copy, path, 1, 1);
        history.Record(Abandoned, copy, path, 1, 1);
        history.Record(Delivered, copy, path, 1, 2);
        history.Record(Completed, copy, path, long.MaxValue, 2);
        for (int i = 0; i < 300; i++)
        {
            history.Record(Published, new DiagnosticMessage("repeat", "checkout-1"), "events");
        }

        var query = new ActivityQuery(history.BrokerInstanceId, diagnostics.GetActivityStatus().Latest);
        ActivityPage filtered = diagnostics.ReadActivity(query with { Entity = "WEST", Id = "checkout", Result = "copied" });
        ActivityEvent row = Assert.Single(filtered.Events);
        Assert.Equal("western", row.RuleName);
        ActivityPage family = diagnostics.ReadActivity(query with { Publication = row.ParentInstanceId });
        Assert.Equal(6, family.Events.Count);
        Assert.Equal(root.InstanceId, family.Events[^1].InstanceId);
        Assert.Equal([2, 2, 1, 1, null, null], family.Events.Select(e => e.DeliveryAttempt));
    }

    [Fact]
    public void Body_capture_requires_consent_and_withdrawal_drops_only_bodies()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);
        history.Record(Published, new DiagnosticMessage("order"), "orders", body: [1, 2]);

        Assert.False(diagnostics.GetActivityStatus().CaptureBodies);
        Assert.Equal(DiagnosticHistory.MaxBodyByteBudget, diagnostics.GetActivityStatus().BodyByteBudget);
        Assert.Null(diagnostics.ReadCapturedBody(history.BrokerInstanceId, 1));

        diagnostics.SetBodyCapture(true);
        Assert.True(diagnostics.GetActivityStatus().CaptureBodies);
        Assert.Equal(DiagnosticHistory.MaxBodyByteBudget, diagnostics.GetActivityStatus().BodyByteBudget);
        history.Record(Published, new DiagnosticMessage("order"), "orders", body: [1, 2]);
        Assert.Equal(new byte[] { 1, 2 }, diagnostics.ReadCapturedBody(history.BrokerInstanceId, 2));

        diagnostics.SetBodyCapture(false);
        Assert.Null(diagnostics.ReadCapturedBody(history.BrokerInstanceId, 2));
        Assert.Equal(2, diagnostics.ReadActivity(new(history.BrokerInstanceId, diagnostics.GetActivityStatus().Latest)).Events.Count);
        Assert.Null(diagnostics.ReadCapturedBody(Guid.NewGuid(), 2));

        long beforeClear = diagnostics.GetActivityStatus().Latest;
        diagnostics.ClearHistory();
        history.Record(Published, new DiagnosticMessage("order"), "orders");
        Assert.Empty(diagnostics.ReadActivity(new(history.BrokerInstanceId, beforeClear)).Events);
        diagnostics.SetCapture(false);
        history.Record(Abandoned, new DiagnosticMessage("order"), "orders");
        ActivityStatus status = diagnostics.GetActivityStatus();
        Assert.False(status.Enabled);
        Assert.False(status.CaptureBodies);
        Assert.Equal(DiagnosticHistory.MaxBodyByteBudget, status.BodyByteBudget);
    }

    [Fact]
    public async Task Connections_follow_live_listener_snapshot_and_clear_after_close()
    {
        const string entity = "orders-private-4817";
        int port = QueueDeliveryFixture.FreePort();
        using var queue = new MessageQueue(entity);
        var registry = new NativeEntityRegistry();
        registry.Register(entity, queue);
        using var hook = new QueueDeliveryHook();
        NativeListener? listener = null;
        NativeDiagnostics? diagnostics = null;
        AmqpConnection? connection = null;
        try
        {
            diagnostics = new NativeDiagnostics(registry, () => listener!.GetSnapshot());
            listener = new NativeListener(new NativeListenerOptions
            {
                Port = port,
                OperationTimeout = TimeSpan.FromSeconds(5),
                ShutdownTimeout = TimeSpan.FromSeconds(2),
            }, registry, new NativeListenerHooks
            {
                Delivery = hook,
                ConnectionEvent = connectionEvent => diagnostics.OnConnectionEvent(connectionEvent),
            });
            listener.Start();

            connection = await QueueDeliveryClient.ConnectAsync(port);
            AmqpSession session = await QueueDeliveryClient.OpenSessionAsync(connection);
            await QueueDeliveryClient.OpenLinkAsync(session, QueueDeliveryClient.SenderSettings(entity));
            await QueueDeliveryClient.UntilAsync(() =>
                diagnostics.GetConnections() is { Connections.Count: 1, SessionCount: 1, Links.Count: 1 },
                "connection snapshot");

            ConnectionActivity snapshot = diagnostics.GetConnections();
            ActivityConnection connectionInfo = Assert.Single(snapshot.Connections);
            Assert.True(connectionInfo.StartedUtc >= DateTimeOffset.UnixEpoch);
            Assert.True(connectionInfo.LastActivityUtc >= connectionInfo.StartedUtc);
            if (connectionInfo.ContainerIdHash is not null)
            {
                Assert.True(connectionInfo.ContainerIdHash.Length <= 64);
                Assert.All(connectionInfo.ContainerIdHash, character => Assert.True(char.IsAsciiHexDigit(character)));
            }
            ActivityLink link = Assert.Single(snapshot.Links);
            Assert.Equal(connectionInfo.Id, link.ConnectionId);
            Assert.True(link.Role is "Sender" or "Receiver");
            Assert.Equal(entity, link.EntityPath);
            Assert.True(link.LastActivityUtc >= DateTimeOffset.UnixEpoch);
            Assert.Equal(0, link.DeliveryCount);
            Assert.False(snapshot.IsTruncated);

            await connection.CloseAsync(TimeSpan.FromSeconds(2));
            connection = null;
            await QueueDeliveryClient.UntilAsync(() =>
                diagnostics.GetConnections() is { Connections.Count: 0, SessionCount: 0, Links.Count: 0 },
                "connection snapshot cleanup");
            Assert.False(diagnostics.GetConnections().IsTruncated);
        }
        finally
        {
            if (connection is not null)
            {
                try { await connection.CloseAsync(TimeSpan.FromSeconds(2)); }
                catch (Exception) { connection.Abort(); }
            }
            listener?.Dispose();
            diagnostics?.Dispose();
        }
    }

    [Fact]
    public void Connection_tracker_bounds_entries_and_reports_truncation()
    {
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry());
        for (long id = 1; id <= NativeDiagnosticsLimits.MaxConnections + 1; id++)
        {
            diagnostics.OnConnectionEvent(new NativeConnectionEvent(
                NativeConnectionEventKind.ConnectionOpened,
                id,
                SessionId: null,
                LinkId: null,
                ContainerIdHash: null,
                RemoteEndpoint: "127.0.0.1:1",
                EntityPath: null,
                LinkKind: null,
                ClientRole: null,
                ErrorCondition: null,
                TimestampUtc: DateTimeOffset.UnixEpoch));
        }

        ConnectionActivity snapshot = diagnostics.GetConnections();
        Assert.True(snapshot.IsTruncated);
        Assert.Equal(NativeDiagnosticsLimits.MaxConnections, snapshot.Connections.Count);
    }
}
