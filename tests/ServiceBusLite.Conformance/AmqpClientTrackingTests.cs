using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Amqp;
using Amqp.Handler;
using Amqp.Sasl;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Native.Diagnostics;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class AmqpClientTrackingTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Only_explicit_safe_labels_are_exposed_and_duplicate_labels_remain_distinct()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        var connections = new List<Connection>();
        try
        {
            foreach (
                var label in new[]
                {
                    "sbl-display:sorting",
                    "sbl-display:sorting",
                    "sbl-display:127.0.0.1",
                    "ordinary-private-container",
                }
            )
            {
                var factory = new ConnectionFactory
                {
                    SASL = { Profile = SaslProfile.Anonymous },
                    AMQP = { ContainerId = label },
                };
                var connection = await factory.CreateAsync(
                    new Address($"amqp://127.0.0.1:{port}"),
                    ct
                );
                connections.Add(connection);
                var session = new Session(connection);
                _ = new ReceiverLink(session, $"r-{connections.Count}", "orders");
            }
            await Until(host, s => s.Links.Count == 4, ct);
            var activity = (
                (ServiceBusLite.Management.IActivityReader)host.CreateManagementReader()
            ).GetConnections();
            Assert.Equal(2, activity.Connections.Count(c => c.DisplayLabel == "sorting"));
            Assert.Equal(2, activity.Connections.Count(c => c.DisplayLabel is null));
            Assert.Equal(4, activity.Connections.Select(c => c.Id).Distinct().Count());
            var json = JsonSerializer.Serialize(activity);
            Assert.DoesNotContain("127.0.0.1", json, StringComparison.Ordinal);
            Assert.DoesNotContain("ordinary-private-container", json, StringComparison.Ordinal);
            var instance = $"labels-{Guid.NewGuid():N}"[..16];
            await using var local = await LocalManagementServer.StartAsync(
                new LocalManagementServerOptions
                {
                    Enabled = true,
                    Instance = instance,
                    Reader = host.CreateManagementReader(),
                },
                ct
            );
            await using var client = await LocalManagementClient.ConnectAsync(
                new LocalManagementClientOptions { Instance = instance },
                ct
            );
            var channel = client.GetConnections();
            Assert.Equal(2, channel.Connections.Count(c => c.DisplayLabel == "sorting"));
            Assert.DoesNotContain(
                "127.0.0.1",
                JsonSerializer.Serialize(channel),
                StringComparison.Ordinal
            );
        }
        finally
        {
            foreach (var connection in connections)
            {
                await connection.CloseAsync(Wait);
            }
        }
    }

    [Fact]
    public async Task Sdk_receivers_are_distinct_and_failed_or_closed_links_are_absent()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using (
            var client = new ServiceBusClient(
                $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=private-key-name;SharedAccessKey=secret-key;UseDevelopmentEmulator=true;",
                new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = Wait } }
            )
        )
        {
            await using var sender = client.CreateSender("orders");
            await using var first = client.CreateReceiver("orders");
            await using var second = client.CreateReceiver("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("private-body"), ct);
            var one = await first.ReceiveMessageAsync(Wait, ct);
            Assert.NotNull(one);
            var firstId = Assert.Single(host.GetAmqpSnapshot().Links, l => l.Role == "Receiver").Id;
            await sender.SendMessageAsync(new ServiceBusMessage("second"), ct);
            var two = await second.ReceiveMessageAsync(Wait, ct);
            Assert.NotNull(two);

            await using var missing = client.CreateReceiver("missing");
            var failure = await Assert.ThrowsAsync<ServiceBusException>(() =>
                missing.ReceiveMessageAsync(Wait, ct)
            );
            Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, failure.Reason);
            await second.PeekMessageAsync(cancellationToken: ct);

            var snapshot = host.GetAmqpSnapshot();
            Assert.False(snapshot.IsTruncated);
            var connection = Assert.Single(snapshot.Connections);
            Assert.StartsWith("127.0.0.1:", connection.RemoteEndpoint);
            Assert.All(snapshot.Sessions, s => Assert.Equal(connection.Id, s.ConnectionId));
            static (string Role, string? Path, long Count) Activity(AmqpLinkSnapshot l) =>
                (l.Role, l.EntityPath, l.DeliveryCount);
            Assert.Equal(
                AmqpSnapshotExamples.Orders.Links.Select(Activity).Order(),
                snapshot.Links.Select(Activity).Order()
            );
            Assert.All(snapshot.Links, link =>
            {
                Assert.Contains(snapshot.Sessions, s => s.Id == link.AmqpSessionId);
                Assert.True(link.LastActivityUtc >= link.StartedUtc);
                Assert.Null(link.Credit);
                Assert.Null(link.UnsettledCount);
            });
            var json = JsonSerializer.Serialize(snapshot);
            foreach (
                var secret in new[]
                {
                    "private-body",
                    "private-key-name",
                    "secret-key",
                    "$cbs",
                    "SharedAccessSignature",
                    one.LockToken,
                    two.LockToken,
                    Convert.ToHexString(Guid.Parse(one.LockToken).ToByteArray()),
                }
            )
            {
                Assert.DoesNotContain(secret, json, StringComparison.OrdinalIgnoreCase);
            }
            var instance = $"graph-{Guid.NewGuid():N}"[..16];
            await using (
                var local = await LocalManagementServer.StartAsync(
                    new LocalManagementServerOptions
                    {
                        Enabled = true,
                        Instance = instance,
                        Reader = host.CreateManagementReader(),
                    },
                    ct
                )
            )
            await using (
                var management = await LocalManagementClient.ConnectAsync(
                    new LocalManagementClientOptions { Instance = instance },
                    ct
                )
            )
            {
                var connections = management.GetConnections();
                Assert.Equal(2, connections.Links.Count(l => l.Role == "Receiver"));
                Assert.All(connections.Links.Where(l => l.Role == "Receiver"), link =>
                {
                    Assert.True(link.DeliveryCount > 0);
                    Assert.NotNull(link.Credit);
                    Assert.False(link.IsSession);
                });
                var projectedJson = JsonSerializer.Serialize(connections);
                foreach (
                    var secret in new[]
                    {
                        "127.0.0.1",
                        "private-body",
                        "private-key-name",
                        "secret-key",
                    }
                )
                {
                    Assert.DoesNotContain(
                        secret,
                        projectedJson,
                        StringComparison.OrdinalIgnoreCase
                    );
                }
            }

            await first.CompleteMessageAsync(one, ct);
            await second.CompleteMessageAsync(two, ct);
            await first.CloseAsync(ct);
            await Until(host, s => s.Links.Count == 2, ct);
            await using var reopened = client.CreateReceiver("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("third"), ct);
            var three = await reopened.ReceiveMessageAsync(Wait, ct);
            Assert.NotNull(three);
            await reopened.CompleteMessageAsync(three, ct);
            var current = host.GetAmqpSnapshot();
            Assert.Equal(2, current.Links.Count(l => l.Role == "Receiver"));
            Assert.DoesNotContain(current.Links, l => l.Id == firstId);
            Assert.Equal(json, JsonSerializer.Serialize(snapshot));
        }
        await Until(host, Empty, ct);
    }

    [Fact]
    public async Task Links_beyond_the_snapshot_limit_can_send_and_session_close_clears_the_overflow()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        var factory = new ConnectionFactory { SASL = { Profile = SaslProfile.Anonymous } };
        var connection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"), ct);
        try
        {
            var session = new Session(connection);
            for (int i = 0; i < NativeDiagnosticsLimits.MaxLinks; i++)
            {
                _ = new SenderLink(session, $"sender-{i}", "orders");
            }

            var extraSession = new Session(connection);
            var extra = new SenderLink(extraSession, "overflow", "orders");
            using var message = new Message("still accepted");
            await extra.SendAsync(message, Wait).WaitAsync(ct);
            var snapshot = host.GetAmqpSnapshot();
            Assert.True(snapshot.IsTruncated);
            Assert.Equal(NativeDiagnosticsLimits.MaxLinks, snapshot.Links.Count);
            await extraSession.CloseAsync(Wait);
            await Until(host, s => !s.IsTruncated && s.Sessions.Count == 1, ct);
            await session.CloseAsync(Wait);
            await Until(host, s => s.Sessions.Count == 0 && s.Links.Count == 0, ct);
        }
        finally
        {
            await connection.CloseAsync(Wait);
        }
        await Until(host, Empty, ct);
    }

    [Fact]
    public async Task Abrupt_disconnect_and_reconnect_with_the_same_client_and_link_names_leave_no_stale_entries()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = timeout.Token;
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        var factory = new ConnectionFactory
        {
            SASL = { Profile = SaslProfile.Anonymous },
            AMQP = { ContainerId = "private-client" },
        };
        long? previous = null;
        for (int attempt = 0; attempt < 2; attempt++)
        {
            var transport = new ClientTransport();
            var connection = await factory.CreateAsync(
                new Address($"amqp://127.0.0.1:{port}"),
                ct,
                transport
            );
            using var socket = Assert.IsType<Socket>(transport.Socket);
            var session = new Session(connection);
            var receiver = new ReceiverLink(
                session,
                "private-link",
                "amqp://user:private-password@localhost/orders?sig=private-token"
            );
            receiver.SetCredit(1, autoRestore: false);
            var snapshot = await Until(host, s => s.Links.Count == 1, ct);
            var activity = (
                (ServiceBusLite.Management.IActivityReader)host.CreateManagementReader()
            ).GetConnections();
            var idle = Assert.Single(activity.Links);
            Assert.Equal(0, idle.DeliveryCount);
            Assert.Equal("Receiver", idle.Role);
            Assert.DoesNotContain(
                "private",
                JsonSerializer.Serialize(activity),
                StringComparison.OrdinalIgnoreCase
            );
            var client = Assert.Single(snapshot.Connections);
            Assert.NotEqual(previous, client.Id);
            previous = client.Id;
            Assert.NotNull(client.ContainerIdHash);
            Assert.Equal("ORDERS", Assert.Single(snapshot.Links).EntityPath);
            Assert.DoesNotContain(
                "private",
                JsonSerializer.Serialize(snapshot),
                StringComparison.OrdinalIgnoreCase
            );
            socket.Dispose();
            await Until(host, Empty, ct);
        }
    }

    [Fact]
    public async Task Client_tracking_timestamps_follow_the_injected_time_provider()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var start = new DateTimeOffset(2030, 5, 6, 7, 8, 9, TimeSpan.Zero);
        var clock = new ControllableTimeProvider(start);
        var port = FreePort();
        using var host = new AmqpHost(port, timeProvider: clock);
        host.Start();
        var factory = new ConnectionFactory { SASL = { Profile = SaslProfile.Anonymous } };
        var connection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"), ct);
        try
        {
            var session = new Session(connection);
            var sender = new SenderLink(session, "clock-sender", "orders");
            var opened = await Until(host, s => s.Links.Count == 1, ct);
            Assert.All(opened.Connections, c =>
            {
                Assert.Equal(start, c.StartedUtc);
                Assert.Equal(start, c.LastActivityUtc);
            });
            Assert.All(opened.Sessions, s =>
            {
                Assert.Equal(start, s.StartedUtc);
                Assert.Equal(start, s.LastActivityUtc);
            });
            var link = Assert.Single(opened.Links);
            Assert.Equal(start, link.StartedUtc);
            Assert.Equal(start, link.LastActivityUtc);

            var later = start.AddMinutes(5);
            clock.Now = later;
            using var message = new Message("clock");
            await sender.SendAsync(message, Wait).WaitAsync(ct);
            var delivered = await Until(
                host,
                s => s.Links.Count == 1 && s.Links[0].DeliveryCount == 1,
                ct
            );
            Assert.Equal(later, Assert.Single(delivered.Links).LastActivityUtc);
            Assert.All(delivered.Connections, c => Assert.Equal(later, c.LastActivityUtc));
            Assert.All(delivered.Sessions, s => Assert.Equal(later, s.LastActivityUtc));
            await sender.CloseAsync(Wait);
            await session.CloseAsync(Wait);
        }
        finally
        {
            await connection.CloseAsync(Wait);
        }
        await Until(host, Empty, ct);
    }

    private sealed class ClientTransport : IHandler
    {
        public Socket? Socket { get; private set; }

        public bool CanHandle(EventId id) => id == EventId.SocketConnect;

        public void Handle(Event e) => Socket = (Socket)e.Context;
    }

    private static bool Empty(AmqpSnapshot s) =>
        !s.IsTruncated && s.Connections.Count == 0 && s.Sessions.Count == 0 && s.Links.Count == 0;

    private static async Task<AmqpSnapshot> Until(
        AmqpHost host,
        Func<AmqpSnapshot, bool> ready,
        CancellationToken ct
    )
    {
        var snapshot = host.GetAmqpSnapshot();
        while (!ready(snapshot))
        {
            await Task.Delay(10, ct);
            snapshot = host.GetAmqpSnapshot();
        }
        return snapshot;
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
