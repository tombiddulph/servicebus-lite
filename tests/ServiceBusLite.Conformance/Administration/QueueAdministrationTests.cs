using System.Xml.Linq;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class QueueAdministrationTests
{
    [Fact]
    public async Task Atom_ids_use_the_listener_and_preserve_queue_casing_in_entries_and_feeds()
    {
        await using var server = await QueueAdministrationServer.StartAsync();
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        http.DefaultRequestHeaders.Host = $"localhost:{server.Port}";
        http.DefaultRequestHeaders.Add("X-Forwarded-Host", "untrusted.invalid");
        await CreateAdminClient(server).CreateQueueAsync("OrderQueue");
        XNamespace atom = "http://www.w3.org/2005/Atom";
        foreach (var path in new[] { "orderqueue", "$Resources/Queues" })
        {
            var document = XDocument.Parse(await http.GetStringAsync(path));
            var entry = Assert.Single(document.Descendants(atom + "entry"));
            Assert.Equal($"http://127.0.0.1:{server.Port}/OrderQueue", entry.Element(atom + "id")?.Value);
            Assert.Equal("OrderQueue", entry.Element(atom + "title")?.Value);
        }
    }

    [Fact]
    public async Task Official_client_manages_queues_over_development_emulator_http_endpoint()
    {
        await using var server = await QueueAdministrationServer.StartAsync();
        var admin = CreateAdminClient(server);
        const string queueName = "orders";

        var created = await admin.CreateQueueAsync(new CreateQueueOptions(queueName) { MaxDeliveryCount = 8 });
        Assert.Equal(queueName, created.Value.Name);
        Assert.Equal(8, created.Value.MaxDeliveryCount);
        Assert.Contains("MaxDeliveryCount", server.Store.Get(queueName)!.DescriptionXml);

        var fetched = await admin.GetQueueAsync(queueName);
        Assert.Equal(8, fetched.Value.MaxDeliveryCount);

        var listed = new List<QueueProperties>();
        await foreach (var queue in admin.GetQueuesAsync())
        {
            listed.Add(queue);
        }
        Assert.Contains(listed, queue => queue.Name == queueName);

        fetched.Value.MaxDeliveryCount = 3;
        var updated = await admin.UpdateQueueAsync(fetched.Value);
        Assert.Equal(3, updated.Value.MaxDeliveryCount);
        Assert.Equal(3, (await admin.GetQueueAsync(queueName)).Value.MaxDeliveryCount);

        var duplicate = await Assert.ThrowsAsync<ServiceBusException>(
            () => admin.CreateQueueAsync(new CreateQueueOptions(queueName)));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityAlreadyExists, duplicate.Reason);

        await admin.DeleteQueueAsync(queueName);
        Assert.Null(server.Store.Get(queueName));
        var missing = await Assert.ThrowsAsync<ServiceBusException>(() => admin.GetQueueAsync(queueName));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, missing.Reason);

        var missingDelete = await Assert.ThrowsAsync<ServiceBusException>(() => admin.DeleteQueueAsync(queueName));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, missingDelete.Reason);
    }

    [Fact]
    public async Task File_backed_metadata_survives_host_restart_and_deleted_queues_stay_deleted()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"servicebus-lite-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        var databasePath = Path.Combine(directory, "queues.db");
        const string queueName = "durable-orders";
        QueueMetadata persistedMetadata;

        try
        {
            {
                using var store = new QueueMetadataStore(databasePath);
                await using var server = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(server);

                await admin.CreateQueueAsync(new CreateQueueOptions(queueName) { MaxDeliveryCount = 8 });
                var properties = (await admin.GetQueueAsync(queueName)).Value;
                properties.MaxDeliveryCount = 3;
                await admin.UpdateQueueAsync(properties);
                persistedMetadata = server.Store.Get(queueName)!;
            }

            {
                using var store = new QueueMetadataStore(databasePath);
                await using var server = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(server);

                Assert.Equal(persistedMetadata, server.Store.Get(queueName));
                Assert.Equal(3, (await admin.GetQueueAsync(queueName)).Value.MaxDeliveryCount);
                await admin.DeleteQueueAsync(queueName);
            }

            {
                using var store = new QueueMetadataStore(databasePath);
                await using var server = await QueueAdministrationServer.StartAsync(store);
                Assert.Null(server.Store.Get(queueName));
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task Rejects_invalid_descriptions_without_creating_a_queue()
    {
        await using var server = await QueueAdministrationServer.StartAsync();
        using var client = new HttpClient { BaseAddress = server.Endpoint };
        const string description = "<QueueDescription xmlns='http://schemas.microsoft.com/netservices/2010/10/servicebus/connect'/>";
        foreach (var body in new[]
        {
            "<broken",
            "<!DOCTYPE entry><entry/>",
            $"<entry xmlns='http://www.w3.org/2005/Atom'><content>{description}{description}</content></entry>"
        })
        {
            using var response = await client.PutAsync("orders", new StringContent(body));
            Assert.Equal(System.Net.HttpStatusCode.BadRequest, response.StatusCode);
        }
        Assert.Empty(server.Store.GetAll());
    }

    [Fact]
    public void File_backed_metadata_store_serializes_competing_creates_and_rejects_case_insensitive_duplicates()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"servicebus-lite-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        try
        {
            using var store = new QueueMetadataStore(Path.Combine(directory, "queues.db"));
            var winners = 0;
            Parallel.For(0, 32, _ =>
            {
                if (store.TryAdd(new QueueMetadata("orders", "<QueueDescription />")))
                {
                    Interlocked.Increment(ref winners);
                }
            });

            Assert.Equal(1, winners);
            Assert.Single(store.GetAll());
            Assert.False(store.TryAdd(new QueueMetadata("ORDERS", "<QueueDescription />")));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static ServiceBusAdministrationClient CreateAdminClient(QueueAdministrationServer server) =>
        new($"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            });
}
