using System.Xml.Linq;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;
using BrokerQueueProperties = ServiceBusLite.Broker.Configuration.QueueProperties;
using BrokerTopicProperties = ServiceBusLite.Broker.Configuration.TopicProperties;

namespace ServiceBusLite.Conformance.Administration;

public sealed class QueueMetadataStoreSeedTests
{
    [Fact]
    public async Task Seeded_queue_is_readable_by_the_official_administration_client()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(Configuration(
            new QueueConfiguration("orders", new BrokerQueueProperties(
                DeadLetteringOnMessageExpiration: false,
                DefaultMessageTimeToLive: TimeSpan.FromHours(1),
                DuplicateDetectionHistoryTimeWindow: TimeSpan.FromSeconds(20),
                LockDuration: TimeSpan.FromMinutes(1),
                MaxDeliveryCount: 3,
                RequiresDuplicateDetection: false,
                RequiresSession: false,
                ForwardDeadLetteredMessagesTo: null,
                ForwardTo: null))), _ => throw new Xunit.Sdk.XunitException("Unexpected warning."));

        var description = XElement.Parse(store.Get("orders")!.DescriptionXml);
        XNamespace serviceBus = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
        Assert.Equal(serviceBus + "QueueDescription", description.Name);
        Assert.Equal(
            ["LockDuration", "RequiresDuplicateDetection", "RequiresSession", "DefaultMessageTimeToLive",
                "DeadLetteringOnMessageExpiration", "DuplicateDetectionHistoryTimeWindow", "MaxDeliveryCount"],
            description.Elements().Select(element => element.Name.LocalName));
        Assert.Equal("PT1M", (string?)description.Element(serviceBus + "LockDuration"));
        Assert.Equal("PT1H", (string?)description.Element(serviceBus + "DefaultMessageTimeToLive"));

        await using var server = await QueueAdministrationServer.StartAsync(store);
        var admin = CreateAdminClient(server);
        var queue = (await admin.GetQueueAsync("orders")).Value;

        Assert.Equal("orders", queue.Name);
        Assert.Equal(TimeSpan.FromMinutes(1), queue.LockDuration);
        Assert.Equal(TimeSpan.FromHours(1), queue.DefaultMessageTimeToLive);
        Assert.Equal(TimeSpan.FromSeconds(20), queue.DuplicateDetectionHistoryTimeWindow);
        Assert.Equal(3, queue.MaxDeliveryCount);
        Assert.False(queue.DeadLetteringOnMessageExpiration);
        Assert.False(queue.RequiresDuplicateDetection);
        Assert.False(queue.RequiresSession);
    }

    [Theory]
    [InlineData("$Resources/queues")]
    [InlineData("health")]
    [InlineData("HEALTH")]
    [InlineData("team/orders")]
    [InlineData(@"team\orders")]
    [InlineData("space name")]
    [InlineData("non\u00a0breaking")]
    [InlineData("control\u0001name")]
    [InlineData("control\u0085name")]
    public void Invalid_queue_name_rejects_the_whole_seed(string name)
    {
        using var store = new QueueMetadataStore();

        Assert.Throws<ArgumentException>(() => store.SeedQueues(
            Configuration(Queue("first"), Queue(name)),
            _ => throw new Xunit.Sdk.XunitException("Unexpected warning.")));

        Assert.Empty(store.GetAll());
    }

    [Fact]
    public void Duplicate_names_are_rejected_case_insensitively_before_writing()
    {
        using var store = new QueueMetadataStore();

        Assert.Throws<ArgumentException>(() => store.SeedQueues(
            Configuration(Queue("orders"), Queue("ORDERS")),
            _ => throw new Xunit.Sdk.XunitException("Unexpected warning.")));

        Assert.Empty(store.GetAll());
    }

    [Fact]
    public void Topic_names_are_reserved_and_cannot_replace_a_persisted_queue()
    {
        using var store = new QueueMetadataStore();
        var config = Configuration(Queue("orders")) with
        {
            Topics = [new TopicConfiguration("events", new BrokerTopicProperties(null, null, null), [])]
        };

        store.SeedQueues(config, _ => { });
        Assert.False(store.TryAdd(new QueueMetadata("EVENTS", "<QueueDescription/>")));
        using var existing = new QueueMetadataStore();
        Assert.True(existing.TryAdd(new QueueMetadata("events", "<QueueDescription/>")));
        Assert.Throws<InvalidOperationException>(() => existing.SeedQueues(config, _ => { }));
        Assert.Null(existing.Get("orders"));
    }

    [Fact]
    public void Existing_mismatch_warns_without_logging_xml_or_replacing_record()
    {
        using var store = new QueueMetadataStore();
        var existing = new QueueMetadata("orders", "<QueueDescription>private</QueueDescription>");
        Assert.True(store.TryAdd(existing));
        var warnings = new List<string>();

        store.SeedQueues(Configuration(Queue("orders"), Queue("new-queue")), warnings.Add);

        Assert.Equal(existing, store.Get("orders"));
        Assert.NotNull(store.Get("new-queue"));
        var warning = Assert.Single(warnings);
        Assert.Contains("orders", warning);
        Assert.DoesNotContain(existing.DescriptionXml, warning);
    }

    [Fact]
    public void Failed_warning_callback_rolls_back_new_seeded_records()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("existing", "<QueueDescription/>")));

        Assert.Throws<InvalidOperationException>(() => store.SeedQueues(
            Configuration(Queue("new-queue"), Queue("existing")),
            _ => throw new InvalidOperationException()));

        Assert.Null(store.Get("new-queue"));
        Assert.Equal("<QueueDescription/>", store.Get("existing")!.DescriptionXml);
    }

    private static BrokerConfiguration Configuration(params QueueConfiguration[] queues) =>
        new("sbemulatorns", queues, [], null);

    private static QueueConfiguration Queue(string name) =>
        new(name, new BrokerQueueProperties(null, null, null, null, null, null, null, null, null));

    private static ServiceBusAdministrationClient CreateAdminClient(QueueAdministrationServer server) =>
        new($"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            });
}
