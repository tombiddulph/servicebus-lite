using System.Net;
using System.Net.Sockets;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Transport;
using Xunit;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Native.Tests;

public sealed class NativePerformanceFixesTests
{
    [Fact]
    public void NativeConnectionTracker_removes_connection_session_and_link_hierarchy_accurately()
    {
        var tracker = new NativeConnectionTracker();
        var now = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

        // Two connections, two sessions per connection, two links per session.
        for (long connId = 1; connId <= 2; connId++)
        {
            tracker.Observe(ConnEvent(NativeConnectionEventKind.ConnectionOpened, connId, containerIdHash: "abcdef01", timestamp: now));
            for (long s = 0; s < 2; s++)
            {
                long sessId = connId * 10 + s;
                tracker.Observe(ConnEvent(NativeConnectionEventKind.SessionOpened, connId, sessionId: sessId, timestamp: now));
                for (long l = 0; l < 2; l++)
                {
                    long linkId = sessId * 10 + l;
                    tracker.Observe(ConnEvent(NativeConnectionEventKind.LinkOpened, connId, sessionId: sessId, linkId: linkId,
                        entityPath: "orders", clientRole: NativeClientRole.Receiver, timestamp: now));
                }
            }
        }

        NativeConnectionTracker.NativeTrackedSnapshot initial = tracker.Snapshot();
        Assert.Equal(2, initial.Connections.Count);
        Assert.Equal(4, initial.Sessions.Count);
        Assert.Equal(8, initial.Links.Count);

        // Close a single link on conn 1, session 10.
        tracker.Observe(ConnEvent(NativeConnectionEventKind.LinkClosed, 1, sessionId: 10, linkId: 100, timestamp: now.AddSeconds(1)));
        Assert.Equal(7, tracker.Snapshot().Links.Count);

        // Close session 10 on conn 1 -> removes remaining link 101 only.
        tracker.Observe(ConnEvent(NativeConnectionEventKind.SessionClosed, 1, sessionId: 10, timestamp: now.AddSeconds(2)));
        NativeConnectionTracker.NativeTrackedSnapshot afterSession = tracker.Snapshot();
        Assert.Equal(3, afterSession.Sessions.Count);
        Assert.Equal(6, afterSession.Links.Count);
        Assert.DoesNotContain(afterSession.Links, l => l.SessionId == 10);

        // Close conn 1 -> removes session 11 and its 2 links, leaving conn 2 completely untouched.
        tracker.Observe(ConnEvent(NativeConnectionEventKind.ConnectionClosed, 1, timestamp: now.AddSeconds(3)));
        NativeConnectionTracker.NativeTrackedSnapshot afterConn = tracker.Snapshot();
        Assert.Equal([2L], afterConn.Connections.Select(c => c.Id));
        Assert.Equal([20L, 21L], afterConn.Sessions.Select(s => s.Id));
        Assert.Equal([200L, 201L, 210L, 211L], afterConn.Links.Select(l => l.Id));
    }

    [Fact]
    public void GetActivityStatus_reports_exact_bounds_across_eviction_clear_and_disable()
    {
        var history = new DiagnosticHistory(capacity: 10);
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);

        ActivityStatus empty = diagnostics.GetActivityStatus();
        Assert.Equal(history.BrokerInstanceId, empty.BrokerInstanceId);
        Assert.Equal(0, empty.Latest);
        Assert.Equal(0, empty.MissingThrough);
        Assert.True(empty.Enabled);
        Assert.False(empty.CaptureBodies);

        for (int i = 0; i < 15; i++)
        {
            history.Record(Published, new DiagnosticMessage($"m-{i}"), "orders", sequenceNumber: i + 1);
        }

        ActivityStatus evicted = diagnostics.GetActivityStatus();
        Assert.Equal(15, evicted.Latest);
        Assert.Equal(5, evicted.MissingThrough);
        Assert.True(evicted.Enabled);

        diagnostics.SetBodyCapture(true);
        Assert.True(diagnostics.GetActivityStatus().CaptureBodies);

        diagnostics.ClearHistory();
        ActivityStatus cleared = diagnostics.GetActivityStatus();
        Assert.Equal(15, cleared.Latest);
        Assert.Equal(15, cleared.MissingThrough);

        diagnostics.SetCapture(false);
        history.Record(Published, new DiagnosticMessage("ignored"), "orders", sequenceNumber: 16);
        ActivityStatus disabled = diagnostics.GetActivityStatus();
        Assert.False(disabled.Enabled);
        Assert.False(disabled.CaptureBodies);
        Assert.Equal(16, disabled.Latest);
        Assert.Equal(16, disabled.MissingThrough);
    }

    [Fact]
    public async Task NativeReader_fast_search_matches_body_properties_non_text_control_chars_and_paging()
    {
        const string configJson = """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "native-search",
                  "Queues": [{
                    "Name": "orders",
                    "Properties": { "MaxDeliveryCount": 5 }
                  }]
                }]
              }
            }
            """;

        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(configJson), _ => { });
        using var host = new AmqpHost(FreePort(), store);
        host.Start();

        IManagementReader reader = host.CreateManagementReader();
        Assert.IsAssignableFrom<IMessageSearch>(reader);
        EntityId queueEntity = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        Assert.True(host.Registry.TryGet("orders", out NativeEntityBinding? binding));
        MessageQueue queue = binding.RootQueue;

        // 1. Standard Data body with application properties (string, int, bool, null)
        EnqueueEncoded(queue, EncodeDataMessage("m-match", "hello needle\r\n\tworld"u8.ToArray(),
            new Dictionary<string, object?> { ["region"] = "west", ["count"] = 42, ["flag"] = true, ["empty"] = null }));

        // 2. AmqpValue string body with needle
        EnqueueEncoded(queue, EncodeValueMessage("m-value-str", "amqp value needle here"));

        // 3. AmqpValue binary body (NonText)
        EnqueueEncoded(queue, EncodeValueMessage("m-value-bin", "needle"u8.ToArray()));

        // 4. Invalid UTF-8 bytes in Data body (NonText)
        EnqueueEncoded(queue, EncodeDataMessage("m-bad-utf8", [0x6E, 0xFF, 0x65]));

        // 5. C0 NUL control char in Data body (NonText)
        EnqueueEncoded(queue, EncodeDataMessage("m-c0", "\0needle"u8.ToArray()));

        // 6. C1 control char (U+0085 = 0xC2 0x85) in Data body (NonText)
        EnqueueEncoded(queue, EncodeDataMessage("m-c1", [0x61, 0xC2, 0x85, 0x62]));

        // 7. Multi-Data section body where "needle" spans across section boundary
        EnqueueEncoded(queue, EncodeMultiDataMessage("m-multi", ["prefix-nee"u8.ToArray(), "dle-suffix"u8.ToArray()]));

        // 8. Valid non-ASCII UTF-8 body with needle
        EnqueueEncoded(queue, EncodeDataMessage("m-utf8", "café needle 🚀"u8.ToArray()));

        MessageSearchPage bodyPage = await reader.SearchMessagesAsync(
            new MessageSearchQuery(queueEntity, BodyContains: "needle"), 0, default);
        Assert.Equal(["m-match", "m-value-str", "m-multi", "m-utf8"], bodyPage.Items.Select(i => i.MessageId));
        Assert.Equal(4, bodyPage.NonText);
        Assert.Equal(0, bodyPage.Oversized);
        Assert.Equal(8, bodyPage.Scanned);
        Assert.Null(bodyPage.NextSequence);

        // Property search: exact type + value
        MessageSearchPage propInt = await reader.SearchMessagesAsync(
            new MessageSearchQuery(queueEntity, PropertyName: "count", Property: new("int", "42")), 0, default);
        Assert.Equal(["m-match"], propInt.Items.Select(i => i.MessageId));

        // Property mismatch on type (string vs int)
        MessageSearchPage propWrongType = await reader.SearchMessagesAsync(
            new MessageSearchQuery(queueEntity, PropertyName: "count", Property: new("string", "42")), 0, default);
        Assert.Empty(propWrongType.Items);

        // Null property value distinguishes present-null from absent key
        MessageSearchPage propNull = await reader.SearchMessagesAsync(
            new MessageSearchQuery(queueEntity, PropertyName: "empty", Property: new("null", null)), 0, default);
        Assert.Equal(["m-match"], propNull.Items.Select(i => i.MessageId));

        // Combined Property + BodyContains: non-matching property must NOT increment NonText
        MessageSearchPage combined = await reader.SearchMessagesAsync(
            new MessageSearchQuery(queueEntity, PropertyName: "region", Property: new("string", "west"), BodyContains: "needle"),
            0, default);
        Assert.Equal(["m-match"], combined.Items.Select(i => i.MessageId));
        Assert.Equal(0, combined.NonText);

        // DeadLetterReason synthetic property override on DLQ
        ReceivedMessage locked = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(Broker.SettlementResult.Success, queue.DeadLetter(locked.LockToken!, "BadFormat", "invalid json"));
        MessageSearchPage dlqProp = await reader.SearchMessagesAsync(
            new MessageSearchQuery(queueEntity, Subqueue.DeadLetter,
                PropertyName: "DeadLetterReason", Property: new("string", "BadFormat")), 0, default);
        Assert.Equal(["m-match"], dlqProp.Items.Select(i => i.MessageId));

        // Pagination respects MaxDetails = 100
        for (int i = 0; i < 120; i++)
        {
            EnqueueEncoded(queue, EncodeDataMessage($"bulk-{i}", System.Text.Encoding.UTF8.GetBytes($"payload-{i}")));
        }

        MessageSearchPage page1 = await reader.SearchMessagesAsync(
            new MessageSearchQuery(queueEntity, BodyContains: "payload-115"), 0, default);
        Assert.Empty(page1.Items);
        Assert.Equal(MessageSearchOperations.MaxDetails, page1.Scanned);
        Assert.NotNull(page1.NextSequence);

        MessageSearchPage page2 = await reader.SearchMessagesAsync(
            new MessageSearchQuery(queueEntity, BodyContains: "payload-115"), page1.NextSequence!.Value, default);
        Assert.Equal(["bulk-115"], page2.Items.Select(i => i.MessageId));
        Assert.Null(page2.NextSequence);

        // Cancellation honored
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            reader.SearchMessagesAsync(new MessageSearchQuery(queueEntity, BodyContains: "needle"), 0, cts.Token));
    }

    [Fact]
    public void TraceMessage_and_DeadLetterDeliveryHistory_stay_accurate_on_full_10k_ring()
    {
        var history = new DiagnosticHistory(capacity: 10_000);
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);

        for (int i = 0; i < 3_300; i++)
        {
            var msg = new DiagnosticMessage($"noise-{i}", $"corr-noise-{i}", "Noise");
            history.Record(Published, msg, "orders", sequenceNumber: i + 1);
            history.Record(Delivered, msg, "orders", sequenceNumber: i + 1, deliveryAttempt: 1);
            history.Record(Completed, msg, "orders", sequenceNumber: i + 1, deliveryAttempt: 1);
        }

        var target = new DiagnosticMessage("target-id", "shared-corr", "TargetSubject");
        var related = new DiagnosticMessage("related-id", "shared-corr", "RelatedSubject");
        history.Record(Published, target, "orders", sequenceNumber: 9001);
        history.Record(Delivered, target, "orders", sequenceNumber: 9001, deliveryAttempt: 1);
        history.Record(Abandoned, target, "orders", sequenceNumber: 9001, deliveryAttempt: 1);
        history.Record(DeadLettered, target, "orders/$deadletterqueue", sequenceNumber: 77, deliveryAttempt: 1);
        history.Record(Published, related, "other", sequenceNumber: 1);

        MessageTraceResult trace = diagnostics.TraceMessage(new MessageTraceQuery(MessageId: "target-id"));
        Assert.Equal(MessageTraceResolution.Resolved, trace.Resolution);
        Assert.Equal(target.InstanceId, trace.Target!.PublicationId);
        Assert.Equal(4, trace.BrokerObservedEvents.Count);
        RelatedMessageTrace relatedTrace = Assert.Single(trace.RelatedSends);
        Assert.Equal(related.InstanceId, relatedTrace.Summary.PublicationId);

        DeadLetterDeliveryHistory dlq = diagnostics.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("orders", 77));
        Assert.Equal(DeadLetterHistoryStatus.Complete, dlq.Status);
        Assert.Equal(target.InstanceId, dlq.Sample.InstanceId);
        DeadLetterDeliveryAttempt attempt = Assert.Single(dlq.Attempts);
        Assert.Equal("Abandoned", attempt.Outcome);
        Assert.True(attempt.LedToDeadLetter);
    }

    private static void EnqueueEncoded(MessageQueue queue, byte[] wire)
    {
        IReadOnlyList<Message> decoded = AmqpMessageCodec.DecodeOwnedSend(wire, AmqpMessageCodec.MessageFormat);
        foreach (Message msg in decoded)
        {
            queue.EnqueueOwned(msg);
        }
    }

    private static byte[] EncodeDataMessage(string messageId, byte[] body, Dictionary<string, object?>? properties = null)
    {
        using var amqp = AmqpMessage.Create(new Data { Value = new ArraySegment<byte>(body) });
        amqp.Properties.MessageId = messageId;
        if (properties is not null)
        {
            foreach (KeyValuePair<string, object?> pair in properties)
            {
                amqp.ApplicationProperties.Map[pair.Key] = pair.Value;
            }
        }

        return AmqpMessageCodec.Encode(amqp);
    }

    private static byte[] EncodeValueMessage(string messageId, object value)
    {
        using var amqp = AmqpMessage.Create(new AmqpValue { Value = value });
        amqp.Properties.MessageId = messageId;
        return AmqpMessageCodec.Encode(amqp);
    }

    private static byte[] EncodeMultiDataMessage(string messageId, byte[][] parts)
    {
        Data[] sections = [.. parts.Select(part => new Data { Value = new ArraySegment<byte>(part) })];
        using var amqp = AmqpMessage.Create(sections);
        amqp.Properties.MessageId = messageId;
        return AmqpMessageCodec.Encode(amqp);
    }

    private static NativeConnectionEvent ConnEvent(
        NativeConnectionEventKind kind,
        long connectionId,
        long? sessionId = null,
        long? linkId = null,
        string? containerIdHash = null,
        string? entityPath = null,
        NativeClientRole? clientRole = null,
        DateTimeOffset timestamp = default) =>
        new(kind, connectionId, sessionId, linkId, containerIdHash, null, entityPath, null, clientRole, null, timestamp);

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
