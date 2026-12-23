using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;
using static ServiceBusLite.Management.SettlementAction;
using static ServiceBusLite.Management.SettlementOutcome;

namespace ServiceBusLite.Conformance;

public sealed class ManagementReceiverTests
{
    [Fact]
    public async Task Suspension_blocks_new_work_but_keeps_inspection_and_outstanding_locks()
    {
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var manager = new EntityManager(store);
        var created = await manager.CreateAsync(new(new(EntityKind.Queue, "orders")), default);
        var reader = host.CreateManagementReader();
        var queue = await Queue(reader);
        using var session = Session(reader);
        var sender = (IMessageSender)reader;
        await sender.SendAsync(new(queue, "first"u8.ToArray()), default);
        await sender.SendAsync(new(queue, "second"u8.ToArray()), default);
        var held = Assert.Single((await session.ReceiveAsync(new(queue), default)).Items);
        var disabled = await manager.UpdateAsync(new(created.Target, created.Version, new(null, Status: "Disabled")), default);
        var summary = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items);
        Assert.False(summary.CanSend);
        Assert.False(summary.CanReceive);
        Assert.Equal("Disabled", summary.Settings?.Status);
        Assert.Equal(1, (await reader.GetCountsAsync(queue, default)).Active);
        await Assert.ThrowsAsync<ManagementException>(() => sender.SendAsync(new(queue, "blocked"u8.ToArray()), default));
        await Assert.ThrowsAsync<ManagementException>(() => session.ReceiveAsync(new(queue), default));
        await Assert.ThrowsAsync<ManagementException>(() => session.ReceiveAsync(new(queue, Subqueue.DeadLetter), default));
        Assert.Equal(Succeeded, (await One(session, new(queue, [held.Handle!.Value], Complete))).Outcome);
        await manager.UpdateAsync(new(created.Target, disabled.Version, new(null, Status: "Active")), default);
        Assert.Single((await session.ReceiveAsync(new(queue), default)).Items);
    }

    [Fact]
    public async Task SDK_locks_are_not_handles_and_abandon_returns_the_exact_message_to_the_SDK()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = await Queue(reader);
        using var session = Session(reader);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = new Azure.Messaging.ServiceBus.ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
        await using var receiver = client.CreateReceiver(queue.Name);
        await ((IMessageSender)reader).SendAsync(new(queue, "body"u8.ToArray()), ct);
        var sdk = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(sdk);
        Assert.True((await session.ReceiveAsync(new(queue), ct)).TimedOut);
        Assert.Equal(LockLost, (await One(session, new(queue, [Guid.Parse(sdk.LockToken)], Complete))).Outcome);
        await receiver.DeferMessageAsync(sdk, cancellationToken: ct);
        var delivery = Assert.Single((await session.ReceiveDeferredAsync(new(queue, [sdk.SequenceNumber]), ct)).Items);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250), ct));
        Assert.Equal(Succeeded, (await One(session, new(queue, [delivery.Handle!.Value], Abandon))).Outcome);
        var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(redelivered);
        Assert.Equal(sdk.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal("body", redelivered.Body.ToString());
        await receiver.CompleteMessageAsync(redelivered, ct);
    }

    [Fact]
    public async Task Competing_sessions_cannot_use_each_others_handles_and_complete_wins_against_renew()
    {
        using var host = new AmqpHost(FreePort());
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = await Queue(reader);
        using var first = Session(reader);
        using var second = Session(reader);
        await ((IMessageSender)reader).SendAsync(new(queue, "first"u8.ToArray()), default);
        var results = await Task.WhenAll(Task.Run(() => first.ReceiveAsync(new(queue), default)),
            Task.Run(() => second.ReceiveAsync(new(queue), default)));
        var delivery = Assert.Single(results.SelectMany(r => r.Items));
        var owner = results[0].TimedOut ? second : first;
        var other = results[0].TimedOut ? first : second;
        Assert.Single(results, r => r.TimedOut);
        Assert.Equal("first"u8.ToArray(), delivery.Message.Body.ToArray());
        Assert.Equal(DeliveryState.Locked, delivery.Message.Summary.State);
        var handle = delivery.Handle!.Value;
        var complete = new SettlementRequest(queue, [handle], Complete);
        Assert.Equal(LockLost, (await One(other, complete)).Outcome);
        Assert.Equal(LockLost, (await One(owner, complete with { Subqueue = Subqueue.DeadLetter })).Outcome);
        Assert.Equal(LockLost, (await One(owner, complete with { Handles = [Guid.Empty] })).Outcome);
        Assert.Equal(1, (await reader.GetCountsAsync(queue, default)).Locked);

        var renew = complete with { Action = Renew };
        var race = await Task.WhenAll(Task.Run(() => One(owner, complete)), Task.Run(() => One(owner, renew)));
        Assert.Equal(Succeeded, race[0].Outcome);
        Assert.True(race[1].Outcome is Succeeded or LockLost);
        Assert.Equal(LockLost, (await One(owner, renew)).Outcome);
        Assert.Equal(LockLost, (await One(owner, complete)).Outcome);
        Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);
    }

    [Fact]
    public async Task Renew_moves_the_deadline_and_disposal_leaves_the_lock_until_expiry()
    {
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(FreePort(), store);
        var clock = new Clock();
        RegisterQueue(host, new Broker.MessageQueue("clock", timeProvider: clock), true);
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = await Queue(reader);
        using var session = Session(reader);
        using var other = Session(reader);
        await ((IMessageSender)reader).SendAsync(new(queue, default), default);
        var first = Assert.Single((await session.ReceiveAsync(new(queue), default)).Items);
        var renew = new SettlementRequest(queue, [first.Handle!.Value], Renew);
        clock.Now = first.Message.Summary.LockedUntil!.Value.AddTicks(-1);
        var renewed = await One(session, renew);
        Assert.Equal(clock.Now.AddMinutes(1), renewed.LockedUntil);
        clock.Now = first.Message.Summary.LockedUntil.Value;
        Assert.True((await other.ReceiveAsync(new(queue), default)).TimedOut);
        clock.Now = renewed.LockedUntil!.Value;
        Assert.Equal(LockLost, (await One(session, renew)).Outcome);
        var next = Assert.Single((await session.ReceiveAsync(new(queue), default)).Items);
        Assert.Equal(2, next.Message.Summary.DeliveryCount);
        Assert.Equal(LockLost, (await One(session, renew with { Action = Complete })).Outcome);
        session.Dispose();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => One(session, renew with { Handles = [next.Handle!.Value] }));
        Assert.True((await other.ReceiveAsync(new(queue), default)).TimedOut);
        clock.Now = next.Message.Summary.LockedUntil!.Value;
        var third = Assert.Single((await other.ReceiveAsync(new(queue), default)).Items);
        Assert.Equal(3, third.Message.Summary.DeliveryCount);
        Assert.NotEqual(next.Handle, third.Handle);
    }

    [Fact]
    public async Task Waiting_rechecks_the_incarnation_and_old_handles_cannot_touch_a_recreated_queue()
    {
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var manager = new EntityManager(store);
        var original = await manager.CreateAsync(new(new(EntityKind.Queue, "orders")), default);
        var reader = host.CreateManagementReader();
        var queue = await Queue(reader);
        using var session = Session(reader);
        await ((IMessageSender)reader).SendAsync(new(queue, default), default);
        var delivery = Assert.Single((await session.ReceiveAsync(new(queue), default)).Items);
        var waiting = session.ReceiveAsync(new(queue, WaitSeconds: 5), default);
        await manager.DeleteAsync(new(original.Target, original.Version, "orders"), default);
        await manager.CreateAsync(new(original.Target), default);
        var replacement = await Queue(reader);
        await ((IMessageSender)reader).SendAsync(new(replacement, default), default);
        await Expect(ManagementError.StaleTarget, () => waiting);
        var complete = new SettlementRequest(queue, [delivery.Handle!.Value], Complete);
        Assert.Equal(StaleTarget, (await One(session, complete)).Outcome);
        Assert.Equal(LockLost, (await One(session, complete with { Entity = replacement })).Outcome);
        Assert.Equal(1, (await reader.GetCountsAsync(replacement, default)).Active);
    }

    [Fact]
    public async Task Validation_cancellation_and_timeout_are_distinct_and_delete_requires_confirmation()
    {
        using var host = new AmqpHost(FreePort());
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = await Queue(reader);
        using var session = Session(reader);
        using var cancel = new CancellationTokenSource();
        var waiting = session.ReceiveAsync(new(queue, WaitSeconds: 30), cancel.Token);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        Assert.True((await session.ReceiveAsync(new(queue, WaitSeconds: 1), default)).TimedOut);
        var pending = session.ReceiveAsync(new(queue, WaitSeconds: 5, Mode: DeliveryMode.ReceiveAndDelete,
            ConfirmDelete: true), default);
        await ((IMessageSender)reader).SendAsync(new(queue, "delete"u8.ToArray()), default);
        var deleted = Assert.Single((await pending).Items);
        Assert.Null(deleted.Handle);
        Assert.Null(deleted.Message.Summary.LockedUntil);
        Assert.Equal("delete"u8.ToArray(), deleted.Message.Body.ToArray());
        Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);

        await ((IMessageSender)reader).SendAsync(new(queue, default), default);
        foreach (var invalid in new ReceiveRequest[]
        {
            new(queue, MaxMessages: 0), new(queue, MaxMessages: 101), new(queue, WaitSeconds: -1),
            new(queue, WaitSeconds: 31), new(queue, Mode: (DeliveryMode)42), new(queue, (Subqueue)42),
            new(queue, Mode: DeliveryMode.ReceiveAndDelete), new(queue, ConfirmDelete: true),
            new(queue with { Kind = EntityKind.Topic }), new(null!)
        })
        {
            await Expect(ManagementError.InvalidRequest, () => session.ReceiveAsync(invalid, default));
        }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => session.ReceiveAsync(new(queue), new(true)));
        Assert.Equal(1, (await reader.GetCountsAsync(queue, default)).Active);
    }

    [Theory]
    [InlineData(DeliveryMode.PeekLock)]
    [InlineData(DeliveryMode.ReceiveAndDelete)]
    public async Task Deferred_batch_is_atomic_and_ordered_in_both_modes(DeliveryMode mode)
    {
        using var host = new AmqpHost(FreePort());
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = await Queue(reader);
        using var session = Session(reader);
        var sender = (IMessageSender)reader;
        await sender.SendAsync(new(queue, "first"u8.ToArray()), default);
        await sender.SendAsync(new(queue, "last"u8.ToArray()), default);
        var items = (await session.ReceiveAsync(new(queue, MaxMessages: 2), default)).Items;
        var deferred = await session.SettleAsync(new(queue, [.. items.Select(i => i.Handle!.Value)], Defer), default);
        Assert.Equal([Succeeded, Succeeded], deferred.Select(r => r.Outcome));
        Assert.True((await session.ReceiveAsync(new(queue), default)).TimedOut);
        var deleting = mode == DeliveryMode.ReceiveAndDelete;
        var request = new DeferredRequest(queue, [2, 1], Mode: mode, ConfirmDelete: deleting);
        foreach (var invalid in new IReadOnlyList<long>[] { [], [0], [-1], [1, 1], new long[101] })
        {
            await Expect(ManagementError.InvalidRequest, () =>
                session.ReceiveDeferredAsync(request with { SequenceNumbers = invalid }, default));
        }

        await Expect(ManagementError.InvalidRequest, () => session.ReceiveDeferredAsync(
            request with { Mode = DeliveryMode.ReceiveAndDelete, ConfirmDelete = false }, default));
        await Expect(ManagementError.NotFound, () =>
            session.ReceiveDeferredAsync(request with { SequenceNumbers = [2, long.MaxValue] }, default));
        Assert.Equal(2, (await reader.GetCountsAsync(queue, default)).Deferred);
        var json = JsonSerializer.Serialize(request with { SequenceNumbers = [long.MaxValue] });
        Assert.Contains("\"9223372036854775807\"", json);
        Assert.Equal(long.MaxValue, Assert.Single(JsonSerializer.Deserialize<DeferredRequest>(json)!.SequenceNumbers));
        var retrieved = (await session.ReceiveDeferredAsync(request, default)).Items;
        Assert.Equal([2L, 1L], retrieved.Select(d => d.Message.Summary.Key.SequenceNumber));
        Assert.Equal("last"u8.ToArray(), retrieved[0].Message.Body.ToArray());
        Assert.All(retrieved, d => Assert.Equal(deleting, d.Handle is null));
        Assert.Equal(deleting ? 0 : 2, (await reader.GetCountsAsync(queue, default)).Locked);
    }

    [Fact]
    public async Task Subscription_dead_letters_retain_reason_and_redeliver_without_recursion()
    {
        using var store = new QueueMetadataStore();
        var manager = new EntityManager(store);
        var topic = await manager.CreateAsync(new(new(EntityKind.Topic, "events")), default);
        await manager.CreateAsync(new(new(EntityKind.Subscription, "all", "events"), ParentVersion: topic.Version), default);
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = host.CreateManagementReader();
        var parent = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;
        var sub = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Subscription, parent), default)).Items).Id;
        using var session = Session(reader);
        await ((IMessageSender)reader).SendAsync(new(parent, default), default);
        var item = Assert.Single((await session.ReceiveAsync(new(sub), default)).Items);
        var reject = new SettlementRequest(sub, [item.Handle!.Value], DeadLetter, Reason: "invalid", Description: "details");
        foreach (var invalid in new[]
        {
            reject with { Reason = " " }, reject with { Description = new string('x', 4097) },
            reject with { Action = (SettlementAction)42 }, reject with { Action = Complete },
            reject with { Handles = [] }, reject with { Handles = new Guid[101] }
        })
        {
            await Expect(ManagementError.InvalidRequest, () => session.SettleAsync(invalid, default));
        }

        Assert.Equal(Succeeded, (await One(session, reject)).Outcome);
        var dead = new ReceiveRequest(sub, Subqueue.DeadLetter);
        var first = Assert.Single((await session.ReceiveAsync(dead, default)).Items);
        Assert.Equal("invalid", first.Message.Summary.DeadLetterReason);
        Assert.Equal("details", first.Message.DeadLetterDescription);
        await Expect(ManagementError.InvalidRequest, () => session.SettleAsync(
            reject with { Handles = [first.Handle!.Value], Subqueue = Subqueue.DeadLetter }, default));
        var release = new SettlementRequest(sub, [first.Handle!.Value], Abandon, Subqueue.DeadLetter);
        Assert.Equal(Succeeded, (await One(session, release)).Outcome);
        var second = Assert.Single((await session.ReceiveAsync(dead, default)).Items);
        Assert.Equal(2, second.Message.Summary.DeliveryCount);
        var results = await session.SettleAsync(release with
        {
            Action = Complete,
            Handles = [first.Handle.Value, second.Handle!.Value, second.Handle.Value]
        }, default);
        Assert.Equal([LockLost, Succeeded, LockLost], results.Select(r => r.Outcome));
        Assert.Equal(0, (await reader.GetCountsAsync(sub, default)).DeadLetter);
    }

    [Fact]
    public async Task SQLite_reports_each_failure_preserves_handles_on_rollback_and_rejects_handles_after_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-receive-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            SettlementRequest complete;
            using (var store = new QueueMetadataStore(path))
            {
                await new EntityManager(store).CreateAsync(new(new(EntityKind.Queue, "orders")), default);
                using var host = new AmqpHost(FreePort(), store);
                host.Start();
                var reader = host.CreateManagementReader();
                var queue = await Queue(reader);
                using var session = Session(reader);
                var sender = (IMessageSender)reader;
                await sender.SendAsync(new(queue, default), default);
                await sender.SendAsync(new(queue, default), default);
                using var db = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString());
                db.Open();
                using var sql = db.CreateCommand();
                sql.CommandText = """
                    CREATE TRIGGER refuse BEFORE UPDATE ON queue_messages WHEN OLD.sequence_number = 2
                    BEGIN SELECT RAISE(ABORT, 'rejected'); END;
                    """;
                sql.ExecuteNonQuery();
                var batch = await session.ReceiveAsync(new(queue, MaxMessages: 2), default);
                Assert.Equal(ManagementError.Unavailable, batch.Error);
                var first = Assert.Single(batch.Items);
                sql.CommandText = "SELECT lock_token FROM queue_messages WHERE sequence_number = 1;";
                var token = (string)sql.ExecuteScalar()!;
                Assert.False(JsonSerializer.Serialize(batch).Replace("-", "").Contains(token, StringComparison.OrdinalIgnoreCase));
                sql.CommandText = "DROP TRIGGER refuse;";
                sql.ExecuteNonQuery();
                var second = Assert.Single((await session.ReceiveAsync(new(queue), default)).Items);
                complete = new(queue, [first.Handle!.Value, second.Handle!.Value], Complete);
                sql.CommandText = """
                    CREATE TRIGGER refuse BEFORE DELETE ON queue_messages WHEN OLD.sequence_number = 2
                    BEGIN SELECT RAISE(ABORT, 'rejected'); END;
                    """;
                sql.ExecuteNonQuery();
                var settled = await session.SettleAsync(complete, default);
                Assert.Equal([Succeeded, Unavailable], settled.Select(r => r.Outcome));
                Assert.Equal(Succeeded, (await One(session, complete with { Handles = [second.Handle.Value], Action = Renew })).Outcome);
            }
            using var reopened = new QueueMetadataStore(path);
            using var restarted = new AmqpHost(FreePort(), reopened);
            restarted.Start();
            var current = restarted.CreateManagementReader();
            var replacement = await Queue(current);
            using var fresh = Session(current);
            Assert.All(await fresh.SettleAsync(complete, default), r => Assert.Equal(StaleTarget, r.Outcome));
            Assert.All(await fresh.SettleAsync(complete with { Entity = replacement }, default), r => Assert.Equal(LockLost, r.Outcome));
            Assert.Equal(2, Assert.Single((await current.ListMessagesAsync(new(replacement), default)).Items).Key.SequenceNumber);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static IReceiveSession Session(IManagementReader reader) => ((IManagementReceiver)reader).CreateSession();

    private static async Task<EntityId> Queue(IManagementReader reader) =>
        Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;

    private static async Task<SettlementResult> One(IReceiveSession session, SettlementRequest request) =>
        Assert.Single(await session.SettleAsync(request, default));

    private static async Task Expect(ManagementError error, Func<Task> action) =>
        Assert.Equal(error, (await Assert.ThrowsAsync<ManagementException>(action)).Error);

    // The host normally constructs its own queues with the system clock.
    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "RegisterQueue")]
    private static extern void RegisterQueue(AmqpHost host, Broker.MessageQueue queue, bool allowSend);

    private sealed class Clock : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = DateTimeOffset.UtcNow;
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
