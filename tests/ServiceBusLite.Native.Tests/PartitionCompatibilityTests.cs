using System.Net;
using System.Net.Sockets;
using System.Xml.Linq;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using Xunit;
using static ServiceBusLite.Native.Tests.QueueDeliveryClient;

namespace ServiceBusLite.Native.Tests;

public sealed class PartitionCompatibilityTests
{
    private const string ServiceBusNamespace =
        "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    [Fact]
    public void Queue_and_topic_partitioning_metadata_round_trips_and_is_immutable()
    {
        var options = QueueMetadataOptionsMapper.Parse(
            $"""<QueueDescription xmlns="{ServiceBusNamespace}"><EnablePartitioning>true</EnablePartitioning></QueueDescription>""");
        Assert.True(options.EnablePartitioning);

        using var seeded = new QueueMetadataStore();
        var warnings = new List<string>();
        seeded.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[{"Name":"partitioned-queue","Properties":{"EnablePartitioning":true}}],
              "Topics":[{"Name":"partitioned-topic","Properties":{"EnablePartitioning":true},
                "Subscriptions":[{"Name":"all"}]}]}]}}
            """), warnings.Add);

        Assert.Equal(2, warnings.Count);
        Assert.Contains(warnings, warning => warning.Contains("partitioned-queue", StringComparison.Ordinal));
        Assert.Contains(warnings, warning => warning.Contains("partitioned-topic", StringComparison.Ordinal));
        Assert.Contains("<EnablePartitioning>true</EnablePartitioning>",
            seeded.Get("partitioned-queue")!.DescriptionXml, StringComparison.Ordinal);
        Assert.Contains("<EnablePartitioning>true</EnablePartitioning>",
            seeded.GetTopic("partitioned-topic")!.DescriptionXml, StringComparison.Ordinal);
        Assert.True(QueueMetadataOptionsMapper.Parse(seeded.Get("partitioned-queue")!.DescriptionXml).EnablePartitioning);
        Assert.True(seeded.GetTopic("partitioned-topic")!.Configuration.Properties.EnablePartitioning);

        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("queue", QueueXml("true"))));
        Assert.Throws<InvalidOperationException>(() =>
            store.TryUpdate(new QueueMetadata("queue", QueueXml("false"))));
        Assert.True(store.TryUpdate(new QueueMetadata("queue", QueueXml("true", maxDeliveryCount: "4"))));
        Assert.Equal("4", XElement.Parse(store.Get("queue")!.DescriptionXml)
            .Element(XName.Get("MaxDeliveryCount", ServiceBusNamespace))?.Value);

        var topic = TopicMetadataOptionsMapper.FromDescription("topic", XElement.Parse(TopicXml("true")));
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(topic));
        Assert.Throws<InvalidOperationException>(() => store.TryUpdateTopic(
            TopicMetadataOptionsMapper.FromDescription("topic", XElement.Parse(TopicXml("false")))));
        Assert.Equal(TopicMutationResult.Success, store.TryUpdateTopic(
            TopicMetadataOptionsMapper.FromDescription("topic",
                XElement.Parse(TopicXml("true", ttl: "PT1H")))));
        Assert.True(store.GetTopic("topic")!.Configuration.Properties.EnablePartitioning);
        Assert.Equal("PT1H", XElement.Parse(store.GetTopic("topic")!.DescriptionXml)
            .Element(XName.Get("DefaultMessageTimeToLive", ServiceBusNamespace))?.Value);
    }

    [Fact]
    public void Routing_validates_partition_key_length_and_session_match_for_partitioned_topics()
    {
        using var store = new QueueMetadataStore();
        var warnings = new List<string>();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"partitioned",
              "Properties":{"EnablePartitioning":true},"Subscriptions":[{"Name":"all"}]}]}]}}
            """), warnings.Add);
        Assert.Contains(warnings, warning => warning.Contains("is not simulated", StringComparison.Ordinal));
        using var routing = new NativeRouting(store, new NativeEntityRegistry(), sharedStorage: null);

        var mismatch = Assert.Throws<AmqpException>(() =>
            routing.Publish("partitioned", RoutingMessages.Encode(sessionId: "session-a", partitionKey: "partition-b")));
        Assert.Equal(AmqpErrorCode.InvalidField, mismatch.Error.Condition);

        var oversized = Assert.Throws<AmqpException>(() =>
            routing.Publish("partitioned", RoutingMessages.Encode(partitionKey: new string('p', 129))));
        Assert.Equal(AmqpErrorCode.InvalidField, oversized.Error.Condition);

        routing.Publish("partitioned", RoutingMessages.Encode(sessionId: "session-a", partitionKey: "session-a"));
        ReceivedMessage received = Assert.Single(
            RoutingMessages.Receive(routing.GetTopic("partitioned").Subscriptions["all"], 1));
        Assert.Equal("session-a", received.SessionId);
        Assert.Equal("session-a", received.PartitionKey);
    }

    [Fact]
    public async Task Queue_delivery_rejects_mismatched_partition_key_with_invalid_field()
    {
        using var queue = new MessageQueue("partitioned", new QueueOptions { EnablePartitioning = true });
        using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("partitioned", queue));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("partitioned"));
            byte[] wire = RoutingMessages.Encode(sessionId: "session-a", partitionKey: "partition-b");
            Outcome outcome = await SendAsync(sender, wire);
            var rejected = Assert.IsType<Rejected>(outcome);
            Assert.Equal(AmqpErrorCode.InvalidField.ToString(), rejected.Error!.Condition.ToString());
            Assert.Equal(0, queue.Count);
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Local_management_send_validates_and_preserves_partition_metadata()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders",
            $"""<QueueDescription xmlns="{ServiceBusNamespace}"/>""")));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = host.CreateManagementReader();
        var target = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var sender = (IMessageSender)reader;

        var mismatch = await Assert.ThrowsAsync<ManagementException>(() => sender.SendAsync(
            new SendRequest(target, "body"u8.ToArray(), PartitionKey: "partition-a", SessionId: "session-b"),
            default));
        Assert.Equal(ManagementError.InvalidRequest, mismatch.Error);

        await sender.SendAsync(
            new SendRequest(target, "body"u8.ToArray(), PartitionKey: "session-a", SessionId: "session-a"),
            default);
        Assert.True(host.Registry.TryGet("orders", out var binding));
        ReceivedMessage stored = Assert.Single(binding.Queue.Peek(1));
        Assert.Equal("session-a", stored.PartitionKey);
        Assert.Equal("session-a", stored.SessionId);
    }

    private static string QueueXml(string partitioning, string? maxDeliveryCount = null) => new XElement(
        XName.Get("QueueDescription", ServiceBusNamespace),
        new XElement(XName.Get("EnablePartitioning", ServiceBusNamespace), partitioning),
        maxDeliveryCount is null
            ? null
            : new XElement(XName.Get("MaxDeliveryCount", ServiceBusNamespace), maxDeliveryCount))
        .ToString(SaveOptions.DisableFormatting);

    private static string TopicXml(string partitioning, string? ttl = null) => new XElement(
        XName.Get("TopicDescription", ServiceBusNamespace),
        ttl is null ? null : new XElement(XName.Get("DefaultMessageTimeToLive", ServiceBusNamespace), ttl),
        new XElement(XName.Get("EnablePartitioning", ServiceBusNamespace), partitioning))
        .ToString(SaveOptions.DisableFormatting);

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
