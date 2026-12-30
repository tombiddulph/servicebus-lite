using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Clock;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class IdleRoutingTests : IDisposable
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(5);
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory();
    private readonly ManualBrokerClock _clock = new(Start);
    private readonly QueueMetadataStore _metadata;
    private readonly SqliteConnection _observer;

    public IdleRoutingTests()
    {
        var path = Path.Combine(_directory.FullName, "broker.db");
        _metadata = new QueueMetadataStore(path) { Clock = _clock };
        _observer = new SqliteConnection(
            new SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString()
        );
        _observer.Open();
    }

    public void Dispose()
    {
        _observer.Dispose();
        _metadata.Dispose();
        _directory.Delete(true);
    }

    private static QueueMetadata Queue(string name, string settings = "") =>
        new(
            name,
            $"""<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle>{settings}</QueueDescription>"""
        );

    private void Execute(string sql)
    {
        using var command = _observer.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private void RejectActivity(string name) =>
        Execute(
            $"""
            CREATE TRIGGER reject_activity BEFORE UPDATE OF last_activity_at ON queue_metadata
            WHEN OLD.normalized_name = '{name.ToUpperInvariant()}'
            BEGIN SELECT RAISE(ABORT, 'test activity failure'); END;
            """
        );

    [Fact]
    public async Task Failed_activity_does_not_consume_receive_and_delete_delivery()
    {
        Assert.True(_metadata.TryAdd(Queue("orders")));
        using var host = new AmqpHost(
            SessionTestSupport.FreePort(),
            _metadata,
            timeProvider: _clock
        );
        host.Start();
        var reader = (NativeReader)host.CreateManagementReader(configFile: false);
        var id = Assert
            .Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items)
            .Id;
        await reader.SendAsync(new(id, "keep"u8.ToArray(), MessageId: "original"), default);
        using var session = reader.CreateSession();
        var request = new ReceiveRequest(
            id,
            Mode: DeliveryMode.ReceiveAndDelete,
            ConfirmDelete: true
        );
        _clock.Advance(TimeSpan.FromMinutes(4));
        RejectActivity("orders");
        await Assert.ThrowsAsync<ManagementException>(() => session.ReceiveAsync(request, default));
        Execute("DROP TRIGGER reject_activity;");
        var delivery = Assert.Single((await session.ReceiveAsync(request, default)).Items);
        Assert.Equal("original", delivery.Message.Summary.MessageId);
        Assert.Equal(_clock.GetUtcNow(), _metadata.GetQueueLastActivity("orders"));
    }

    [Fact]
    public async Task Failed_detach_write_keeps_messages_until_the_full_idle_window()
    {
        using var queues = new NativeQueues(_metadata, _clock);
        Assert.True(_metadata.TryAdd(Queue("orders")));
        Assert.True(queues.Registry.TryGet("orders", out var binding));
        binding.Queue.Enqueue(new Message { MessageId = "keep" });
        using var fixture = TransactionListenerFixture.Start(
            registry => registry.Register("orders", binding.Queue),
            timeProvider: _clock
        );
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        var sender = await client.OpenSenderAsync("orders");
        await TransactionTestClient.WaitForAnyHandleAsync(fixture);
        await TransactionTestClient.WaitUntilAsync(
            () => binding.Queue.HasActiveLinks && fixture.Delivery.TrackedHandleCount == 1,
            "delivery link attach"
        );
        var detached = _clock.Advance(TimeSpan.FromMinutes(6));
        RejectActivity("orders");
        await SessionTestSupport.CloseLinkAsync(sender);
        await TransactionTestClient.WaitUntilAsync(
            () =>
                !binding.Queue.HasActiveLinks
                && fixture.Delivery.TrackedHandleCount == 0
                && fixture.Events.Any(e =>
                    e.Kind == NativeConnectionEventKind.LinkClosed
                    && string.Equals(e.EntityPath, "orders", StringComparison.OrdinalIgnoreCase)
                ),
            "delivery link cleanup"
        );
        Assert.Equal(Start, _metadata.GetQueueLastActivity("orders"));
        Execute("DROP TRIGGER reject_activity;");

        queues.RunAutoDeleteSweep();
        Assert.True(queues.Registry.TryGet("orders", out var stillLive));
        Assert.Equal(1, stillLive.Queue.Count);
        Assert.Equal(detached, _metadata.GetQueueLastActivity("orders"));
        _clock.Advance(Window);
        queues.RunAutoDeleteSweep();
        Assert.False(queues.Registry.TryGet("orders", out _));
    }

    [Fact]
    public async Task Session_detach_releases_lease_even_when_activity_fails()
    {
        using var queues = new NativeQueues(_metadata, _clock);
        Assert.True(_metadata.TryAdd(Queue("sessions", "<RequiresSession>true</RequiresSession>")));
        Assert.True(queues.Registry.TryGet("sessions", out var binding));
        using var fixture = new SessionListenerFixture(binding.Queue, _clock);
        var connection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            var session = await SessionTestSupport.OpenSessionAsync(connection);
            var link = await SessionTestSupport.OpenReceiverLinkAsync(
                session,
                "owner",
                "sessions",
                "alpha"
            );
            await SessionTestSupport.WaitUntilAsync(
                () =>
                    binding.Queue.HasActiveLinks
                    && fixture.Events.Any(e =>
                        e.Kind == NativeConnectionEventKind.LinkOpened
                        && string.Equals(e.EntityPath, "sessions", StringComparison.OrdinalIgnoreCase)
                    ),
                "session link attach"
            );
            var owner = fixture.Sessions.ResolveSessionOwner(
                fixture.Events.First().ConnectionId,
                "owner"
            );
            Assert.NotNull(owner);
            _clock.Advance(TimeSpan.FromSeconds(1));
            RejectActivity("sessions");
            await SessionTestSupport.CloseLinkAsync(link);
            await SessionTestSupport.WaitUntilAsync(
                () =>
                    !binding.Queue.HasActiveLinks
                    && fixture.Sessions.ActiveLeaseCount == 0
                    && !binding.Queue.ValidateSessionLock("alpha", owner)
                    && fixture.Events.Any(e =>
                        e.Kind == NativeConnectionEventKind.LinkClosed
                        && string.Equals(e.EntityPath, "sessions", StringComparison.OrdinalIgnoreCase)
                    ),
                "session release after storage error"
            );
            Execute("DROP TRIGGER reject_activity;");
            Assert.NotNull(binding.Queue.TryAcquireSession("alpha", "next"));
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(connection);
        }
    }

    private void AddTopic(string name, string? forwardTo, bool configured = false)
    {
        var sub = new SubscriptionConfiguration(
            "west",
            new SubscriptionProperties(
                null,
                null,
                null,
                null,
                null,
                null,
                forwardTo,
                AutoDeleteOnIdle: Window
            ),
            []
        );
        var topic = new TopicConfiguration(
            name,
            new TopicProperties(null, null, null, AutoDeleteOnIdle: Window),
            [sub]
        );
        Assert.Equal(
            TopicMutationResult.Success,
            _metadata.TryAddTopic(
                TopicMetadataOptionsMapper.FromConfiguration(topic) with
                {
                    IsConfigurationOwned = configured,
                }
            )
        );
    }

    [Fact]
    public void Exempt_topic_and_subscription_do_not_attempt_idle_writes()
    {
        using var queues = new NativeQueues(_metadata, _clock);
        AddTopic("configured", null, configured: true);
        var topic = queues.Routing.GetTopic("configured");
        // Exempt configuration can have no metadata rows. Reject even attempts
        // to open a write transaction, which a row-count assertion would miss.
        var store = (object)queues.Storage!;
        var field = store
            .GetType()
            .GetField(
                "_connection",
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic
            );
        var connection = Assert.IsType<SqliteConnection>(field!.GetValue(store));
        using var command = connection.CreateCommand();
        command.CommandText = "PRAGMA query_only=ON;";
        command.ExecuteNonQuery();
        _clock.Advance(TimeSpan.FromMinutes(4));
        Assert.Empty(topic.Scheduled.Peek(1));
        Assert.Empty(topic.Subscriptions["west"].Peek(1));
    }

    [Fact]
    public void Expiration_move_to_local_dlq_keeps_root_alive_across_reopen()
    {
        using (var queues = new NativeQueues(_metadata, _clock))
        {
            Assert.True(
                _metadata.TryAdd(
                    Queue(
                        "orders",
                        "<DeadLetteringOnMessageExpiration>true</DeadLetteringOnMessageExpiration>"
                    )
                )
            );
            Assert.True(queues.Registry.TryGet("orders", out var source));
            source.Queue.Enqueue(
                new Message { MessageId = "expired", TimeToLive = TimeSpan.FromMinutes(4) }
            );
            _clock.Advance(TimeSpan.FromMinutes(4));
            Assert.Equal(0, source.Queue.Count);
            Assert.Equal(_clock.GetUtcNow(), _metadata.GetQueueLastActivity("orders"));
        }
        _clock.Advance(TimeSpan.FromMinutes(2));
        using var reopened = new NativeQueues(_metadata, _clock);
        reopened.RunAutoDeleteSweep();
        Assert.True(reopened.Registry.TryGet("orders", out var binding));
        Assert.Equal("expired", Assert.Single(binding.Queue.DeadLetterQueue.Peek(1)).MessageId);
    }

    [Fact]
    public void Routed_send_touches_each_intermediate_and_forwarded_subscription()
    {
        using var queues = new NativeQueues(_metadata, _clock);
        Assert.True(_metadata.TryAdd(Queue("sink")));
        AddTopic("downstream", "sink");
        Assert.True(_metadata.TryAdd(Queue("middle", "<ForwardTo>downstream</ForwardTo>")));
        AddTopic("upstream", "middle");
        var now = _clock.Advance(TimeSpan.FromMinutes(4));
        queues.Routing.Publish("upstream", RoutingMessages.Encode(messageId: "routed"));
        foreach (var topic in new[] { "upstream", "downstream" })
        {
            Assert.Equal(now, _metadata.GetTopicLastActivity(topic));
            Assert.Equal(now, _metadata.GetSubscriptionLastActivity(topic, "west"));
        }
        Assert.Equal(now, _metadata.GetQueueLastActivity("middle"));
        Assert.Equal(now, _metadata.GetQueueLastActivity("sink"));
        _clock.Advance(TimeSpan.FromMinutes(2));
        queues.RunAutoDeleteSweep();
        Assert.True(queues.Routing.GetTopic("downstream").Subscriptions.ContainsKey("west"));
        Assert.True(queues.Registry.TryGet("sink", out var sink));
        Assert.Equal("routed", Assert.Single(sink.Queue.Peek(1)).MessageId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Forwarded_move_commits_activity_with_the_message(bool deadLetter)
    {
        using var queues = new NativeQueues(_metadata, _clock);
        Assert.True(_metadata.TryAdd(Queue("sink")));
        Assert.True(_metadata.TryAdd(Queue("middle", "<ForwardTo>sink</ForwardTo>")));
        var dlq = deadLetter
            ? "<ForwardDeadLetteredMessagesTo>middle</ForwardDeadLetteredMessagesTo>"
            : "";
        Assert.True(_metadata.TryAdd(Queue("source", dlq)));
        Assert.True(queues.Registry.TryGet("source", out var source));
        Assert.True(queues.Registry.TryGet("sink", out var sink));
        source.Queue.Enqueue(
            new Message { Payload = RoutingMessages.Encode(messageId: "move"), MessageId = "move" }
        );
        var now = _clock.Advance(TimeSpan.FromMinutes(4));
        RejectActivity("sink");
        if (deadLetter)
        {
            var received = source.Queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Throws<SqliteException>(() =>
                source.Queue.DeadLetter(received.LockToken!, "reason")
            );
            Execute("DROP TRIGGER reject_activity;");
            Assert.Equal(Start, _metadata.GetQueueLastActivity("middle"));
            Assert.Equal(
                Broker.SettlementResult.Success,
                source.Queue.DeadLetter(received.LockToken!, "reason")
            );
        }
        else
        {
            Assert.True(_metadata.TryUpdate(Queue("source", "<ForwardTo>middle</ForwardTo>")));
            Assert.Equal(1, source.Queue.Count);
            Assert.Equal(0, sink.Queue.Count);
            Assert.Equal(Start, _metadata.GetQueueLastActivity("middle"));
            Execute("DROP TRIGGER reject_activity;");
            queues.Routing.DrainQueueForwarding(source.Queue);
        }
        Assert.Equal(0, source.Queue.Count);
        Assert.Equal(now, _metadata.GetQueueLastActivity("middle"));
        Assert.Equal(now, _metadata.GetQueueLastActivity("sink"));
        Assert.Equal("move", Assert.Single(sink.Queue.Peek(1)).MessageId);
    }
}
