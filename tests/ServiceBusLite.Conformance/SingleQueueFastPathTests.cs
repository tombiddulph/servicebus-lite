using System.Net;
using System.Net.Sockets;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class SingleQueueFastPathTests
{
    [Fact]
    public async Task Forwarding_changes_race_single_queue_sends_without_loss_or_duplicates()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("target", QueueXml())));
        Assert.True(store.TryAdd(new QueueMetadata("source", QueueXml())));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var reader = host.CreateManagementReader();
        var entities = (await reader.ListEntitiesAsync(new(EntityKind.Queue), ct)).Items;
        var source = entities.Single(item => item.Id.Name == "source").Id;
        var target = entities.Single(item => item.Id.Name == "target").Id;
        var sender = (IMessageSender)reader;
        const int total = 120;

        var sends = Task.Run(async () =>
        {
            for (var index = 0; index < total; index++)
            {
                await sender.SendAsync(new SendRequest(source, new[] { (byte)index }, MessageId: $"message-{index}"), ct);
                if ((index & 7) == 0)
                {
                    await Task.Yield();
                }
            }
        }, ct);

        var updates = Task.Run(() =>
        {
            for (var index = 0; index < 30; index++)
            {
                Assert.True(store.TryUpdate(new QueueMetadata(
                    "source", QueueXml(forwardTo: (index & 1) == 0 ? "target" : null))));
                Thread.Yield();
            }
            Assert.True(store.TryUpdate(new QueueMetadata("source", QueueXml())));
        }, ct);

        await Task.WhenAll(sends, updates).WaitAsync(ct);

        var sourceCounts = await reader.GetCountsAsync(source, ct);
        var targetCounts = await reader.GetCountsAsync(target, ct);
        Assert.Equal(total,
            sourceCounts.Active + sourceCounts.Locked + sourceCounts.Deferred +
            targetCounts.Active + targetCounts.Locked + targetCounts.Deferred);

        // Exercise the forwarding slow path after a dynamic option change.
        Assert.True(store.TryUpdate(new QueueMetadata("source", QueueXml(forwardTo: "target"))));
        var before = (await reader.GetCountsAsync(target, ct)).Active;
        await sender.SendAsync(new SendRequest(source, "forwarded"u8.ToArray(), MessageId: "forwarded"), ct);
        var after = (await reader.GetCountsAsync(target, ct)).Active;
        Assert.Equal(before + 1, after);
    }

    [Fact]
    public async Task Duplicate_detection_is_preserved_on_single_queue_fast_path()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml(duplicate: true))));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var reader = host.CreateManagementReader();
        var entity = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), ct)).Items).Id;
        var sender = (IMessageSender)reader;

        await Task.WhenAll(Enumerable.Range(0, 8).Select(index =>
            sender.SendAsync(new SendRequest(entity, new[] { (byte)index }, MessageId: "same-id"), ct))).WaitAsync(ct);

        var counts = await reader.GetCountsAsync(entity, ct);
        Assert.Equal(1, counts.Active);
    }

    [Fact]
    public async Task Dead_letter_forwarding_uses_the_forwarding_closure_concurrently()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("dead-target", QueueXml())));
        Assert.True(store.TryAdd(new QueueMetadata("source", QueueXml(deadLetterForwardTo: "dead-target"))));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var reader = host.CreateManagementReader();
        var entities = (await reader.ListEntitiesAsync(new(EntityKind.Queue), ct)).Items;
        var source = entities.Single(item => item.Id.Name == "source").Id;
        var target = entities.Single(item => item.Id.Name == "dead-target").Id;
        var sender = (IMessageSender)reader;
        var receiver = (IManagementReceiver)reader;
        using var sourceSession = receiver.CreateSession();
        using var targetSession = receiver.CreateSession();
        const int total = 12;

        for (var index = 0; index < total; index++)
        {
            await sender.SendAsync(new SendRequest(source, new[] { (byte)index }, MessageId: $"dead-{index}"), ct);
        }

        var deadLettering = Task.Run(async () =>
        {
            for (var index = 0; index < total; index++)
            {
                var received = await ReceiveAsync(sourceSession, source, Subqueue.Main, ct);
                var settled = await sourceSession.SettleAsync(
                    new SettlementRequest(source, [received.Handle!.Value], SettlementAction.DeadLetter,
                        Reason: "poison", Description: "detail"), ct);
                Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(settled).Outcome);
            }
        }, ct);

        var forwarding = Task.Run(async () =>
        {
            for (var index = 0; index < total; index++)
            {
                var received = await ReceiveAsync(targetSession, target, Subqueue.Main, ct);
                Assert.Equal("poison", received.Message.Summary.DeadLetterReason);
                Assert.Equal("detail", received.Message.DeadLetterDescription);
                var settled = await targetSession.SettleAsync(
                    new SettlementRequest(target, [received.Handle!.Value], SettlementAction.Complete), ct);
                Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(settled).Outcome);
            }
        }, ct);

        await Task.WhenAll(deadLettering, forwarding).WaitAsync(ct);
        Assert.Equal(0, (await reader.GetCountsAsync(source, ct)).Active);
        Assert.Equal(0, (await reader.GetCountsAsync(target, ct)).Active);
    }

    [Fact]
    public async Task Concurrent_single_queue_sends_receives_and_completes_stay_consistent()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml())));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var reader = host.CreateManagementReader();
        var entity = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), ct)).Items).Id;
        var sender = (IMessageSender)reader;
        var receiver = (IManagementReceiver)reader;
        using var session = receiver.CreateSession();
        const int workers = 4;
        const int perWorker = 15;
        const int total = workers * perWorker;

        var sends = Enumerable.Range(0, workers).Select(worker => Task.Run(async () =>
        {
            for (var index = 0; index < perWorker; index++)
            {
                await sender.SendAsync(new SendRequest(entity,
                    new[] { (byte)((worker * perWorker + index) & 255) },
                    MessageId: $"{worker}-{index}"), ct);
            }
        }, ct)).ToArray();

        var receives = Task.Run(async () =>
        {
            for (var index = 0; index < total; index++)
            {
                var delivery = await ReceiveAsync(session, entity, Subqueue.Main, ct);
                var settled = await session.SettleAsync(
                    new SettlementRequest(entity, [delivery.Handle!.Value], SettlementAction.Complete), ct);
                Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(settled).Outcome);
            }
        }, ct);

        await Task.WhenAll(sends.Append(receives)).WaitAsync(ct);
        var counts = await reader.GetCountsAsync(entity, ct);
        Assert.Equal(0, counts.Active);
        Assert.Equal(0, counts.Locked);
    }

    private static async Task<Delivery> ReceiveAsync(IReceiveSession session, EntityId entity, Subqueue subqueue,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            var result = await session.ReceiveAsync(new ReceiveRequest(entity, Subqueue: subqueue, WaitSeconds: 5),
                cancellationToken);
            if (result.Items.Count > 0)
            {
                return Assert.Single(result.Items);
            }
        }
    }

    private static string QueueXml(bool duplicate = false, string? forwardTo = null,
        string? deadLetterForwardTo = null) =>
        $"""
         <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
           {(duplicate ? "<RequiresDuplicateDetection>true</RequiresDuplicateDetection>" : "")}
           {(forwardTo is null ? "" : $"<ForwardTo>{forwardTo}</ForwardTo>")}
           {(deadLetterForwardTo is null ? "" : $"<ForwardDeadLetteredMessagesTo>{deadLetterForwardTo}</ForwardDeadLetteredMessagesTo>")}
         </QueueDescription>
         """;

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
