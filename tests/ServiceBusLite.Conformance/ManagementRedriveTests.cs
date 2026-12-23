using System.Net;
using System.Net.Sockets;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class ManagementRedriveTests
{
    [Fact]
    public async Task Batch_subscription_preview_matches_committed_copies_and_cancellation_requires_fresh_review()
    {
        using var store = new QueueMetadataStore();
        using var host = Start(store);
        var reader = host.CreateManagementReader();
        var topic = await Entity(reader, EntityKind.Topic);
        var sub = await Entity(reader, EntityKind.Subscription, topic);
        await ((IMessageSender)reader).SendAsync(Matching(topic), default);
        await FailTwo(reader, sub);
        var session = ((IMessageRemoval)reader).CreateRemovalSession();
        var review = session.PreviewRedrive(new(sub, Subqueue.DeadLetter, [1, 2]), default);
        Assert.Equal(topic, review.Destination);
        Assert.All(review.Items, i => Assert.Equal(2, i.Copies["events/Subscriptions/west"]));
        var confirm = new ConfirmRemoval(review.ReviewId, sub, Subqueue.DeadLetter, sub.Name);
        using var stop = new CancellationTokenSource();
        var results = session.Redrive(confirm, stop.Token, _ => stop.Cancel());
        Assert.Equal([RedriveOutcome.Committed, RedriveOutcome.Cancelled], results.Select(r => r.Outcome));
        Assert.Throws<ManagementException>(() => session.Redrive(confirm, default));
        Assert.Equal(2, (await reader.GetCountsAsync(sub, default)).Active);
        Assert.Equal(2, Assert.Single((await reader.ListMessagesAsync(new(sub, Subqueue.DeadLetter), default)).Items).Key.SequenceNumber);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Batch_sqlite_failures_preserve_uncommitted_items_and_stop_on_unknown(bool uncertain)
    {
        var directory = Directory.CreateTempSubdirectory("sbl-batch-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            using (var store = new QueueMetadataStore(path))
            using (var host = Start(store))
            {
                var reader = host.CreateManagementReader();
                var queue = await Entity(reader, EntityKind.Queue);
                foreach (var id in new[] { "first", "second", "sibling" })
                {
                    await ((IMessageSender)reader).SendAsync(new(queue, default, MessageId: id), default);
                }

                await FailTwo(reader, queue);
                var session = ((IMessageRemoval)reader).CreateRemovalSession();
                var review = session.PreviewRedrive(new(queue, Subqueue.DeadLetter, [1, 2]), default);
                // Force a live index collision after commit, or roll back only the first replacement.
                Execute(path, uncertain ? """
                    DELETE FROM queue_messages WHERE message_id = 'sibling';
                    UPDATE queue_sequences SET last_value=2 WHERE queue_name='ORDERS';
                    """ : """
                    CREATE TRIGGER fail_first BEFORE INSERT ON queue_messages
                    WHEN NEW.message_id = 'first' BEGIN SELECT RAISE(ABORT, 'rejected'); END;
                    """);
                var results = session.Redrive(new(review.ReviewId, queue, Subqueue.DeadLetter, queue.Name), default);
                Assert.Equal(uncertain ? RedriveOutcome.Unknown : RedriveOutcome.Failed, results[0].Outcome);
                Assert.Equal(uncertain ? RedriveOutcome.Cancelled : RedriveOutcome.Committed, results[1].Outcome);
            }
            using var reopened = new QueueMetadataStore(path);
            using var restarted = Start(reopened);
            var final = restarted.CreateManagementReader();
            var source = await Entity(final, EntityKind.Queue);
            Assert.Equal(uncertain ? "second" : "first",
                Assert.Single((await final.ListMessagesAsync(new(source, Subqueue.DeadLetter), default)).Items).MessageId);
            var active = (await final.ListMessagesAsync(new(source), default)).Items;
            Assert.Equal(uncertain ? ["first"] : ["sibling", "second"], active.Select(r => r.MessageId));
            var next = await ((IMessageSender)final).SendAsync(new(source, default), default);
            Assert.Equal(active[^1].Key.SequenceNumber + 1, next.SequenceNumber);
        }
        finally { directory.Delete(recursive: true); }
    }

    private static async Task FailTwo(IManagementReader reader, EntityId entity)
    {
        using var receiver = ((IManagementReceiver)reader).CreateSession();
        var received = await receiver.ReceiveAsync(new(entity, MaxMessages: 2), default);
        Assert.Equal(2, received.Items.Count);
        var settled = await receiver.SettleAsync(new(entity, [.. received.Items.Select(d => d.Handle!.Value)],
            SettlementAction.DeadLetter, Reason: "Test"), default);
        Assert.All(settled, s => Assert.Equal(SettlementOutcome.Succeeded, s.Outcome));
    }

    [Fact]
    public async Task Same_queue_replacement_requires_the_exact_source_and_a_valid_immediate_send()
    {
        using var host = Start();
        var reader = host.CreateManagementReader();
        var queue = await Entity(reader, EntityKind.Queue);
        var sender = (IMessageSender)reader;
        var redrive = (IRedrive)reader;
        var original = await sender.SendAsync(new(queue, "old"u8.ToArray()), default);
        var key = new MessageKey(queue, Subqueue.Main, original.SequenceNumber!.Value);
        var replacement = new SendRequest(queue, "new"u8.ToArray());
        var request = new RedriveRequest(key, replacement, queue.Name);
        var stale = queue with { InstanceId = Guid.NewGuid() };
        var alias = queue with { Name = queue.Name.ToUpperInvariant() };
        var scheduled = replacement with { ScheduledFor = DateTimeOffset.UtcNow.AddHours(1) };

        await Reject(redrive, request with { Confirmation = alias.Name });
        await Reject(redrive, request with { Source = key with { Entity = alias }, Confirmation = alias.Name });
        await Reject(redrive, request with { Source = key with { Entity = stale } }, ManagementError.StaleTarget);
        await Reject(redrive, request with { Replacement = replacement with { Destination = stale } }, ManagementError.StaleTarget);
        await Reject(redrive, request with { Replacement = replacement with { Body = new byte[256 * 1024] } });
        await Reject(redrive, request with { Replacement = scheduled });
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => redrive.RedriveAsync(request, new CancellationToken(true)));
        Assert.Equal(original.MessageId, Assert.Single((await reader.ListMessagesAsync(new(queue), default)).Items).MessageId);

        var sent = await redrive.RedriveAsync(request, default);
        await Reject(redrive, request, ManagementError.StaleTarget);
        var row = Assert.Single((await reader.ListMessagesAsync(new(queue), default)).Items);
        Assert.Equal(key.SequenceNumber + 1, sent.SequenceNumber);
        Assert.Equal(sent.SequenceNumber, row.Key.SequenceNumber);
        Assert.Equal(sent.MessageId, row.MessageId);
        Assert.Equal("new"u8.ToArray(), (await reader.GetMessageAsync(row.Key, default)).Body.ToArray());

        var future = await sender.SendAsync(scheduled, default);
        await Reject(redrive, request with { Source = key with { SequenceNumber = future.SequenceNumber!.Value } },
            ManagementError.StaleTarget);
        Assert.Equal(1, (await reader.GetCountsAsync(queue, default)).Scheduled);
    }

    [Fact]
    public async Task Competing_receiver_keeps_its_lock_and_deferred_message()
    {
        using var host = Start();
        var reader = host.CreateManagementReader();
        var queue = await Entity(reader, EntityKind.Queue);
        await ((IMessageSender)reader).SendAsync(new(queue, default), default);
        var key = Assert.Single((await reader.ListMessagesAsync(new(queue), default)).Items).Key;
        var request = new RedriveRequest(key, new(queue, default), queue.Name);
        using var receiver = ((IManagementReceiver)reader).CreateSession();
        var delivery = Assert.Single((await receiver.ReceiveAsync(new(queue), default)).Items);
        await Reject((IRedrive)reader, request, ManagementError.StaleTarget);
        var settled = await receiver.SettleAsync(new(queue, [delivery.Handle!.Value], SettlementAction.Defer), default);
        Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(settled).Outcome);
        await Reject((IRedrive)reader, request, ManagementError.StaleTarget);
        Assert.Equal(DeliveryState.Deferred, Assert.Single((await reader.ListMessagesAsync(new(queue), default)).Items).State);
    }

    [Fact]
    public async Task Subscription_dead_letter_replay_requires_a_match_and_commits_every_previewed_action()
    {
        using var store = new QueueMetadataStore();
        using var host = Start(store);
        var reader = host.CreateManagementReader();
        var topic = await Entity(reader, EntityKind.Topic);
        var sub = await Entity(reader, EntityKind.Subscription, topic);
        var send = Matching(topic);
        await ((IMessageSender)reader).SendAsync(send, default);
        var dead = await DeadLetter(reader, sub);
        var replay = new RedriveRequest(dead.Summary.Key, send with { ApplicationProperties = dead.ApplicationProperties }, sub.Name);
        await Reject((IRedrive)reader, replay with { Replacement = new(topic, default) });
        await Reject((IRedrive)reader, replay with { Replacement = new(sub, default) });
        Assert.Equal(1, (await reader.GetCountsAsync(sub, default)).DeadLetter);
        var sibling = Assert.Single((await reader.ListMessagesAsync(new(sub), default)).Items);
        var preview = ((IRoutingPreview)reader).Preview(replay.Replacement, default);
        Assert.Equal(2, Assert.Single(preview.Subscriptions).Copies);
        var sent = await ((IRedrive)reader).RedriveAsync(replay, default);
        Assert.Null(sent.SequenceNumber);
        Assert.Equal(0, (await reader.GetCountsAsync(sub, default)).DeadLetter);
        var rows = (await reader.ListMessagesAsync(new(sub), default)).Items;
        Assert.Equal(sibling.Key, rows[0].Key);
        Assert.Equal(3, rows.Count);
        var actions = new List<string?>();
        foreach (var row in rows.Skip(1))
        {
            Assert.Equal(sent.MessageId, row.MessageId);
            var detail = await reader.GetMessageAsync(row.Key, default);
            Assert.DoesNotContain("DeadLetterReason", detail.ApplicationProperties.Keys);
            Assert.DoesNotContain("DeadLetterErrorDescription", detail.ApplicationProperties.Keys);
            actions.Add(detail.ApplicationProperties["routed"].Value);
        }
        Assert.Equal(["first", "second"], actions);
    }

    [Fact]
    public async Task Failure_after_sqlite_commit_is_uncertain_and_never_retried()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-redrive-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            using (var store = new QueueMetadataStore(path))
            using (var host = Start(store))
            {
                var reader = host.CreateManagementReader();
                var queue = await Entity(reader, EntityKind.Queue);
                var sender = (IMessageSender)reader;
                await sender.SendAsync(new(queue, default), default);
                var second = await sender.SendAsync(new(queue, default), default);
                var key = new MessageKey(queue, Subqueue.Main, second.SequenceNumber!.Value);
                // Force a collision in the live index only, after SQLite commits the replacement.
                Execute(path, "DELETE FROM queue_messages WHERE sequence_number = 1; DELETE FROM queue_sequences;");
                await Reject((IRedrive)reader, new(key, new(queue, default, MessageId: "moved"), queue.Name),
                    ManagementError.Uncertain);
            }

            using var reopened = new QueueMetadataStore(path);
            using var restarted = Start(reopened);
            var final = restarted.CreateManagementReader();
            var source = await Entity(final, EntityKind.Queue);
            Assert.Equal("moved", Assert.Single((await final.ListMessagesAsync(new(source), default)).Items).MessageId);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Sqlite_reopen_preserves_the_source_on_second_insert_failure_then_only_the_committed_copies()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-redrive-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            MessageKey key;
            using (var store = new QueueMetadataStore(path))
            using (var host = Start(store))
            {
                var reader = host.CreateManagementReader();
                var queue = await Entity(reader, EntityKind.Queue);
                var topic = await Entity(reader, EntityKind.Topic);
                await ((IMessageSender)reader).SendAsync(new(queue, default), default);
                key = (await DeadLetter(reader, queue)).Summary.Key;
                Execute(path, """
                    CREATE TRIGGER fail_second BEFORE INSERT ON queue_messages
                    WHEN NEW.sequence_number = 2
                    BEGIN SELECT RAISE(ABORT, 'second insert failed'); END;
                    """);
                await Reject((IRedrive)reader, new(key, Matching(topic), queue.Name), ManagementError.Unavailable);
                Assert.Equal(1, (await reader.GetCountsAsync(queue, default)).DeadLetter);
                var sub = await Entity(reader, EntityKind.Subscription, topic);
                Assert.Equal(0, (await reader.GetCountsAsync(sub, default)).Active);
                Execute(path, "DROP TRIGGER fail_second;");
            }

            using (var store = new QueueMetadataStore(path))
            using (var host = Start(store))
            {
                var reader = host.CreateManagementReader();
                var queue = await Entity(reader, EntityKind.Queue);
                var topic = await Entity(reader, EntityKind.Topic);
                var sub = await Entity(reader, EntityKind.Subscription, topic);
                Assert.Equal(0, (await reader.GetCountsAsync(sub, default)).Active);
                var current = Assert.Single((await reader.ListMessagesAsync(new(queue, Subqueue.DeadLetter), default)).Items);
                Assert.Equal(key.SequenceNumber, current.Key.SequenceNumber);
                await Reject((IRedrive)reader, new(key, Matching(topic), queue.Name), ManagementError.StaleTarget);
                await ((IRedrive)reader).RedriveAsync(new(current.Key, Matching(topic), queue.Name), default);
            }

            using var reopened = new QueueMetadataStore(path);
            using var restarted = Start(reopened);
            var final = restarted.CreateManagementReader();
            var source = await Entity(final, EntityKind.Queue);
            Assert.Equal(0, (await final.GetCountsAsync(source, default)).DeadLetter);
            var destination = await Entity(final, EntityKind.Subscription, await Entity(final, EntityKind.Topic));
            var copies = (await final.ListMessagesAsync(new(destination), default)).Items;
            Assert.Equal([1L, 2L], copies.Select(row => row.Key.SequenceNumber));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static async Task<MessageDetail> DeadLetter(IManagementReader reader, EntityId entity)
    {
        using var receiver = ((IManagementReceiver)reader).CreateSession();
        var delivery = Assert.Single((await receiver.ReceiveAsync(new(entity), default)).Items);
        var result = await receiver.SettleAsync(new(entity, [delivery.Handle!.Value], SettlementAction.DeadLetter,
            Reason: "invalid", Description: "rejected"), default);
        Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(result).Outcome);
        var row = Assert.Single((await reader.ListMessagesAsync(new(entity, Subqueue.DeadLetter), default)).Items);
        return await reader.GetMessageAsync(row.Key, default);
    }

    private static SendRequest Matching(EntityId topic) => new(topic, "body"u8.ToArray(),
        new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") });

    private static async Task Reject(IRedrive service, RedriveRequest request, ManagementError error = ManagementError.InvalidRequest) =>
        Assert.Equal(error, (await Assert.ThrowsAsync<ManagementException>(() => service.RedriveAsync(request, default))).Error);

    private static async Task<EntityId> Entity(IManagementReader reader, EntityKind kind, EntityId? parent = null) =>
        Assert.Single((await reader.ListEntitiesAsync(new(kind, parent), default)).Items).Id;

    private static void Execute(string path, string sql)
    {
        using var db = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString());
        db.Open();
        using var command = db.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static AmqpHost Start(QueueMetadataStore? store = null)
    {
        if (store is not null)
        {
            var config = ConfigJsonParser.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Config.json")));
            var topic = Assert.Single(config.Topics);
            var sub = topic.Subscriptions.Single(s => s.Name == "west");
            var rule = Assert.Single(sub.Rules);
            sub = sub with
            {
                Rules = [rule with { ActionExpression = "SET routed = 'first'" },
                rule with { Name = "other", ActionExpression = "SET routed = 'second'" }]
            };
            store.SeedQueues(config with { Topics = [topic with { Subscriptions = [sub] }] }, Assert.Fail);
        }
        int port;
        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            port = ((IPEndPoint)listener.LocalEndpoint).Port;
        }
        var host = new AmqpHost(port, store);
        host.Start();
        return host;
    }
}
