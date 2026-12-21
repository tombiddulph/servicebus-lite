using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class QueueAdministrationTests
{
    [Fact]
    public async Task Official_client_manages_queues_over_development_emulator_http_endpoint()
    {
        await using var server = await QueueAdministrationServer.StartAsync();
        var connectionString = $"Endpoint=sb://localhost:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
        var admin = new ServiceBusAdministrationClient(connectionString, new ServiceBusAdministrationClientOptions
        {
            Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
        });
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
    public void Metadata_store_serializes_competing_creates()
    {
        var store = new QueueMetadataStore();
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
    }
}
