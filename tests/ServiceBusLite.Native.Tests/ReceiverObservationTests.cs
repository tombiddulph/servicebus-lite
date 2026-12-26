using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Xml.Linq;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ReceiverObservationTests
{
    private const string ActiveQueueXml = """
        <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
          <MaxDeliveryCount>5</MaxDeliveryCount>
        </QueueDescription>
        """;

    private const string SessionQueueXml = """
        <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
          <RequiresSession>true</RequiresSession>
        </QueueDescription>
        """;

    private const string PausedQueueXml = """
        <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
          <Status>ReceiveDisabled</Status>
        </QueueDescription>
        """;

    [Fact]
    public async Task Attach_credit_loss_detach_and_reconnect_update_counts_without_receiving_messages()
    {
        var clock = new ObservationClock(new DateTimeOffset(2026, 7, 1, 9, 0, 0, TimeSpan.Zero));
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("labels", ActiveQueueXml)));
        var port = FreePort();
        using var host = new AmqpHost(port, store, timeProvider: clock);
        host.Start();
        var reader = (NativeReader)host.CreateManagementReader(configFile: false);
        var labels = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;

        // 1. Backlog with no attached receivers: waiting query includes labels.
        var firstSentAt = clock.GetUtcNow();
        await reader.SendAsync(new(labels, "label-1"u8.ToArray(), MessageId: "lbl-1"), default);
        clock.Advance(TimeSpan.FromSeconds(45));
        await reader.SendAsync(new(labels, "label-2"u8.ToArray(), MessageId: "lbl-2"), default);
        clock.Advance(TimeSpan.FromSeconds(15));

        var offline = await reader.GetCountsAsync(labels, default);
        Assert.Equal(2, offline.Active);
        Assert.Equal(0, offline.Locked);
        Assert.Equal(0, offline.AttachedReceivers);
        Assert.Equal(0, offline.SessionReceivers);
        Assert.Equal(0L, offline.AvailableCredit);
        Assert.Equal(firstSentAt, offline.OldestActiveEnqueuedAt);
        Assert.Equal(TimeSpan.FromSeconds(60), offline.ObservedAt - offline.OldestActiveEnqueuedAt!.Value);
        Assert.Null(offline.LastSettledAt);
        Assert.False(offline.RequiresSession);
        Assert.Equal("Active", offline.Status);

        var waitingOffline = await reader.ListWaitingEntitiesAsync(cancellationToken: default);
        var waitingLabels = Assert.Single(waitingOffline.Items);
        Assert.Equal(labels, waitingLabels.Id);
        Assert.Equal(2, waitingLabels.Active);
        Assert.Equal(0, waitingLabels.AttachedReceivers);
        Assert.Equal(firstSentAt, waitingLabels.OldestActiveEnqueuedAt);
        Assert.False(waitingLabels.IsPaused);
        Assert.False(waitingLabels.RequiresSession);

        // 2. Attach AMQP receiver with 0 credit -> view updates without consuming any message.
        var connection = await QueueDeliveryClient.ConnectAsync(port);
        try
        {
            var session = await QueueDeliveryClient.OpenSessionAsync(connection);
            var delivered = new ConcurrentQueue<AmqpMessage>();
            var zeroCreditReceiver = new ReceivingAmqpLink(
                session,
                QueueDeliveryClient.ReceiverSettings("labels", credit: 0, autoSendFlow: false));
            zeroCreditReceiver.RegisterMessageListener(msg => delivered.Enqueue(msg));
            await zeroCreditReceiver.OpenAsync(TimeSpan.FromSeconds(5));

            var attachedNoCredit = await PollCountsAsync(reader, labels, c => c.AttachedReceivers == 1);
            Assert.Equal(2, attachedNoCredit.Active);
            Assert.Equal(0, attachedNoCredit.Locked);
            Assert.Equal(1, attachedNoCredit.AttachedReceivers);
            Assert.Equal(0, attachedNoCredit.SessionReceivers);
            Assert.Equal(0L, attachedNoCredit.AvailableCredit);
            Assert.Empty(delivered);
            Assert.Empty((await reader.ListWaitingEntitiesAsync(cancellationToken: default)).Items);

            // A DLQ receiver does NOT count toward main-queue receivers.
            var dlqReceiver = new ReceivingAmqpLink(
                session,
                QueueDeliveryClient.ReceiverSettings("labels/$deadletterqueue", credit: 5, autoSendFlow: false));
            await dlqReceiver.OpenAsync(TimeSpan.FromSeconds(5));
            var withDlqReceiver = await reader.GetCountsAsync(labels, default);
            Assert.Equal(1, withDlqReceiver.AttachedReceivers);
            Assert.Equal(0L, withDlqReceiver.AvailableCredit);
            await dlqReceiver.CloseAsync(TimeSpan.FromSeconds(5));

            // 3. Detach -> returns to 0 receivers and reappears in waiting entities; messages still untouched.
            await zeroCreditReceiver.CloseAsync(TimeSpan.FromSeconds(5));
            var detached = await PollCountsAsync(reader, labels, c => c.AttachedReceivers == 0);
            Assert.Equal(2, detached.Active);
            Assert.Equal(0, detached.Locked);
            Assert.Equal(0L, detached.AvailableCredit);
            Assert.Single((await reader.ListWaitingEntitiesAsync(cancellationToken: default)).Items);

            // 4. Verify credit grant, loss of credit (drain), detach, and reconnect WITHOUT receiving any message
            // on an empty queue.
            Assert.True(store.TryAdd(new QueueMetadata("idle-printers", ActiveQueueXml)));
            var idle = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Search: "idle-printers", ExactName: true), default))
                .Items.Single().Id;

            var receiver1 = new ReceivingAmqpLink(
                session,
                QueueDeliveryClient.ReceiverSettings("idle-printers", credit: 0, autoSendFlow: false));
            await receiver1.OpenAsync(TimeSpan.FromSeconds(5));
            var afterAttach = await PollCountsAsync(reader, idle, c => c.AttachedReceivers == 1);
            Assert.Equal(0L, afterAttach.AvailableCredit);

            // Grant credit = 5 without any messages on the queue.
            receiver1.IssueCredit(5, drain: false, AmqpConstants.NullBinary);
            var afterGrant = await PollCountsAsync(reader, idle, c => c.AvailableCredit == 5);
            Assert.Equal(1, afterGrant.AttachedReceivers);
            Assert.Equal(5L, afterGrant.AvailableCredit);

            // Loss of credit via drain -> credit drops back to 0 while still attached.
            receiver1.IssueCredit(0, drain: true, AmqpConstants.NullBinary);
            var afterLoss = await PollCountsAsync(reader, idle, c => c.AvailableCredit == 0);
            Assert.Equal(1, afterLoss.AttachedReceivers);
            Assert.Equal(0L, afterLoss.AvailableCredit);

            // Detach receiver1.
            await receiver1.CloseAsync(TimeSpan.FromSeconds(5));
            var afterDetach = await PollCountsAsync(reader, idle, c => c.AttachedReceivers == 0);
            Assert.Equal(0, afterDetach.AttachedReceivers);
            Assert.Equal(0L, afterDetach.AvailableCredit);

            // Reconnect receiver2 with credit = 3.
            var receiver2 = new ReceivingAmqpLink(
                session,
                QueueDeliveryClient.ReceiverSettings("idle-printers", credit: 3, autoSendFlow: false));
            await receiver2.OpenAsync(TimeSpan.FromSeconds(5));
            var afterReconnect = await PollCountsAsync(reader, idle, c => c.AttachedReceivers == 1 && c.AvailableCredit == 3);
            Assert.Equal(1, afterReconnect.AttachedReceivers);
            Assert.Equal(3L, afterReconnect.AvailableCredit);
            Assert.Equal(0, afterReconnect.Active);
            Assert.Null(afterReconnect.LastSettledAt);
            await receiver2.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }

        // Verify no client address/port/credentials leak into serialized observation contracts.
        var json = JsonSerializer.Serialize(offline) + JsonSerializer.Serialize(waitingOffline);
        Assert.DoesNotContain("127.0.0.1", json, StringComparison.Ordinal);
        Assert.DoesNotContain("SharedAccessKey", json, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("unhealthy", json, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Distinguishes_session_receivers_paused_entities_subscriptions_and_tracks_settlements()
    {
        var clock = new ObservationClock(new DateTimeOffset(2026, 7, 1, 14, 0, 0, TimeSpan.Zero));
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("sessions", SessionQueueXml)));
        Assert.True(store.TryAdd(new QueueMetadata("paused-labels", PausedQueueXml)));

        var topic = TopicMetadataOptionsMapper.FromDescription("events",
            XElement.Parse("""<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Active</Status></TopicDescription>"""));
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(topic));
        Assert.Equal(TopicMutationResult.Success, store.TryAddSubscription("events",
            new SubscriptionConfiguration("printers",
                new SubscriptionProperties(false, null, null, null, null, null, null), [])));
        Assert.Equal(TopicMutationResult.Success, store.TryAddSubscription("events",
            new SubscriptionConfiguration("paused-sub",
                new SubscriptionProperties(false, null, null, null, null, null, null, Status: MessagingStatus.ReceiveDisabled), [])));

        var port = FreePort();
        using var host = new AmqpHost(port, store, timeProvider: clock);
        host.Start();
        var reader = (NativeReader)host.CreateManagementReader(configFile: false);

        var queues = (await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items;
        var sessionQueue = queues.Single(q => q.Id.Name == "sessions").Id;
        var pausedQueue = queues.Single(q => q.Id.Name == "paused-labels").Id;
        var topicId = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;
        var subs = (await reader.ListEntitiesAsync(new(EntityKind.Subscription, topicId), default)).Items;
        var printersSub = subs.Single(s => s.Id.Name == "printers").Id;
        var pausedSub = subs.Single(s => s.Id.Name == "paused-sub").Id;

        await reader.SendAsync(new(sessionQueue, "s-msg"u8.ToArray(), SessionId: "printer-a"), default);
        await reader.SendAsync(new(pausedQueue, "p-msg"u8.ToArray()), default);
        var subEnqueuedAt = clock.GetUtcNow();
        await reader.SendAsync(new(topicId, "event-1"u8.ToArray()), default);
        clock.Advance(TimeSpan.FromSeconds(20));
        var secondSubEnqueuedAt = clock.GetUtcNow();
        await reader.SendAsync(new(topicId, "event-2"u8.ToArray()), default);

        // Topics leave receiver telemetry null.
        var topicCounts = await reader.GetCountsAsync(topicId, default);
        Assert.Null(topicCounts.AttachedReceivers);
        Assert.Null(topicCounts.SessionReceivers);
        Assert.Null(topicCounts.AvailableCredit);
        Assert.Null(topicCounts.OldestActiveEnqueuedAt);
        Assert.Null(topicCounts.LastSettledAt);

        // Waiting query returns all 4 entities with active messages and 0 receivers, distinguishing paused and session.
        var allWaiting = await reader.ListWaitingEntitiesAsync(cancellationToken: default);
        Assert.Equal(4, allWaiting.TotalWaiting);
        Assert.Contains(allWaiting.Items, i => i.Id == sessionQueue && i.RequiresSession && !i.IsPaused);
        Assert.Contains(allWaiting.Items, i => i.Id == pausedQueue && !i.RequiresSession && i.IsPaused && i.Status == "ReceiveDisabled");
        Assert.Contains(allWaiting.Items, i => i.Id == printersSub && !i.RequiresSession && !i.IsPaused && i.OldestActiveEnqueuedAt == subEnqueuedAt);
        Assert.Contains(allWaiting.Items, i => i.Id == pausedSub && !i.RequiresSession && i.IsPaused && i.Status == "ReceiveDisabled");

        // Filtering excludes paused or session entities cleanly.
        var activeOnly = await reader.ListWaitingEntitiesAsync(new WaitingEntitiesQuery(IncludePaused: false), default);
        Assert.Equal(2, activeOnly.TotalWaiting);
        Assert.All(activeOnly.Items, item => Assert.False(item.IsPaused));

        var nonSessionOnly = await reader.ListWaitingEntitiesAsync(
            new WaitingEntitiesQuery(IncludeSessionEntities: false), default);
        Assert.Equal(3, nonSessionOnly.TotalWaiting);
        Assert.All(nonSessionOnly.Items, item => Assert.False(item.RequiresSession));

        // Attach a session receiver with 0 credit and a subscription receiver with credit.
        var connection = await QueueDeliveryClient.ConnectAsync(port);
        try
        {
            var session = await QueueDeliveryClient.OpenSessionAsync(connection);
            var sessionLink = new ReceivingAmqpLink(
                session,
                SessionReceiverSettings("sessions", "printer-a", credit: 0));
            await sessionLink.OpenAsync(TimeSpan.FromSeconds(5));

            var sessionCounts = await PollCountsAsync(reader, sessionQueue, c => c.AttachedReceivers == 1);
            Assert.Equal(1, sessionCounts.AttachedReceivers);
            Assert.Equal(1, sessionCounts.SessionReceivers);
            Assert.Equal(0L, sessionCounts.AvailableCredit);
            Assert.True(sessionCounts.RequiresSession);
            Assert.Equal(1, sessionCounts.Active);

            // Attach subscription receiver, receive 1 message, settle it, and verify LastSettledAt + OldestActive advance.
            var delivered = new ConcurrentQueue<AmqpMessage>();
            var subLink = new ReceivingAmqpLink(
                session,
                QueueDeliveryClient.ReceiverSettings("events/Subscriptions/printers", credit: 0, autoSendFlow: false));
            subLink.RegisterMessageListener(msg => delivered.Enqueue(msg));
            await subLink.OpenAsync(TimeSpan.FromSeconds(5));

            var subAttached = await PollCountsAsync(reader, printersSub, c => c.AttachedReceivers == 1);
            Assert.Equal(1, subAttached.AttachedReceivers);
            Assert.Equal(0, subAttached.SessionReceivers);
            Assert.Equal(0L, subAttached.AvailableCredit);

            // Receive one message via credit=1, then disconnect a receiver without settling to confirm ReleaseLock does NOT set LastSettledAt.
            subLink.IssueCredit(1, drain: false, AmqpConstants.NullBinary);
            await WaitUntilAsync(() => !delivered.IsEmpty);
            Assert.True(delivered.TryDequeue(out var firstMsg));
            firstMsg.Dispose();
            await subLink.CloseAsync(TimeSpan.FromSeconds(5));
            var afterDisconnect = await PollCountsAsync(reader, printersSub, c => c.AttachedReceivers == 0 && c.Active == 2);
            Assert.Null(afterDisconnect.LastSettledAt);

            // Reconnect, receive one message, and Complete it -> LastSettledAt updates and OldestActive advances.
            var subLink2 = new ReceivingAmqpLink(
                session,
                QueueDeliveryClient.ReceiverSettings("events/Subscriptions/printers", credit: 1, autoSendFlow: false));
            subLink2.RegisterMessageListener(msg => delivered.Enqueue(msg));
            await subLink2.OpenAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => !delivered.IsEmpty);
            Assert.True(delivered.TryDequeue(out var settledMsg));

            clock.Advance(TimeSpan.FromSeconds(30));
            var settledAt = clock.GetUtcNow();
            var outcome = await QueueDeliveryClient.DisposeAsync(subLink2, settledMsg, new Accepted());
            Assert.IsType<Accepted>(outcome);
            settledMsg.Dispose();

            var afterSettle = await reader.GetCountsAsync(printersSub, default);
            Assert.Equal(1, afterSettle.Active);
            Assert.Equal(secondSubEnqueuedAt, afterSettle.OldestActiveEnqueuedAt);
            Assert.Equal(settledAt, afterSettle.LastSettledAt);
            Assert.Equal(1, afterSettle.AttachedReceivers);
            Assert.Equal(0L, afterSettle.AvailableCredit);

            await subLink2.CloseAsync(TimeSpan.FromSeconds(5));
            await sessionLink.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static AmqpLinkSettings SessionReceiverSettings(string address, string sessionId, uint credit) => new()
    {
        LinkName = "sr-" + Guid.NewGuid().ToString("N"),
        Role = true,
        Source = new Source
        {
            Address = address,
            FilterSet = new FilterSet
            {
                { new MapKey("com.microsoft:session-filter"), sessionId }
            }
        },
        Target = new Target(),
        TotalLinkCredit = credit,
        AutoSendFlow = false,
        SettleType = SettleMode.SettleOnDispose
    };

    private static async Task<MessageCounts> PollCountsAsync(
        NativeReader reader,
        EntityId entity,
        Func<MessageCounts, bool> predicate)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        MessageCounts last;
        while (true)
        {
            last = await reader.GetCountsAsync(entity, default);
            if (predicate(last) || DateTime.UtcNow >= deadline)
            {
                return last;
            }

            await Task.Delay(25);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20);
        }

        Assert.True(condition(), "Condition was not met before timeout.");
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class ObservationClock(DateTimeOffset now) : TimeProvider
    {
        private long _ticks = now.UtcTicks;
        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _ticks), TimeSpan.Zero);
        public void Advance(TimeSpan delta) => Interlocked.Add(ref _ticks, delta.Ticks);
    }
}
