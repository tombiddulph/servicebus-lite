using System.Net;
using System.Net.Sockets;
using System.Transactions;
using System.Xml.Linq;
using Amqp;
using Amqp.Framing;
using Amqp.Sasl;
using Amqp.Types;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Testing;
using Xunit;
using AmqpMessage = Amqp.Message;

namespace ServiceBusLite.Conformance;

public sealed class PartitionCompatibilityTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly TransactionOptions Serializable = new()
    {
        IsolationLevel = IsolationLevel.Serializable
    };

    [Fact]
    public async Task Queue_partitioning_metadata_round_trips_updates_and_survives_sqlite_restart()
    {
        var work = Directory.CreateTempSubdirectory("sbl-partition-queue-");
        var databasePath = Path.Combine(work.FullName, "broker.db");
        try
        {
            using (var store = new QueueMetadataStore(databasePath))
            {
                await using var server = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(server.Port);
                var created = await admin.CreateQueueAsync(new CreateQueueOptions("partitioned-queue")
                {
                    EnablePartitioning = true
                });
                Assert.True(created.Value.EnablePartitioning);
                Assert.Contains("<EnablePartitioning>true</EnablePartitioning>",
                    store.Get("partitioned-queue")!.DescriptionXml, StringComparison.Ordinal);

                var fetched = (await admin.GetQueueAsync("partitioned-queue")).Value;
                Assert.True(fetched.EnablePartitioning);
                var listed = new List<QueueProperties>();
                await foreach (var item in admin.GetQueuesAsync())
                {
                    listed.Add(item);
                }

                Assert.True(Assert.Single(listed, item => item.Name == "partitioned-queue").EnablePartitioning);

                fetched.MaxDeliveryCount = 7;
                var updated = (await admin.UpdateQueueAsync(fetched)).Value;
                Assert.True(updated.EnablePartitioning);
                Assert.Equal(7, updated.MaxDeliveryCount);

                using var http = new HttpClient { BaseAddress = server.Endpoint };
                using var turnOff = await PutAtomAsync(http, "partitioned-queue", "QueueDescription", "false");
                Assert.Equal(HttpStatusCode.BadRequest, turnOff.StatusCode);
                Assert.True((await admin.GetQueueAsync("partitioned-queue")).Value.EnablePartitioning);
                Assert.Equal(7, (await admin.GetQueueAsync("partitioned-queue")).Value.MaxDeliveryCount);

                await admin.CreateQueueAsync(new CreateQueueOptions("plain-queue"));
                Assert.False((await admin.GetQueueAsync("plain-queue")).Value.EnablePartitioning);
                using var turnOn = await PutAtomAsync(http, "plain-queue", "QueueDescription", "true");
                Assert.Equal(HttpStatusCode.BadRequest, turnOn.StatusCode);
                Assert.False((await admin.GetQueueAsync("plain-queue")).Value.EnablePartitioning);
            }

            using (var reopened = new QueueMetadataStore(databasePath))
            {
                await using var server = await QueueAdministrationServer.StartAsync(reopened);
                var admin = CreateAdminClient(server.Port);
                var fetched = (await admin.GetQueueAsync("partitioned-queue")).Value;
                Assert.True(fetched.EnablePartitioning);
                Assert.Equal(7, fetched.MaxDeliveryCount);
                Assert.False((await admin.GetQueueAsync("plain-queue")).Value.EnablePartitioning);
            }
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Topic_partitioning_metadata_round_trips_updates_and_survives_sqlite_restart()
    {
        var work = Directory.CreateTempSubdirectory("sbl-partition-topic-");
        var databasePath = Path.Combine(work.FullName, "broker.db");
        try
        {
            using (var store = new QueueMetadataStore(databasePath))
            {
                await using var server = await QueueAdministrationServer.StartAsync(store);
                var admin = CreateAdminClient(server.Port);
                var created = await admin.CreateTopicAsync(new CreateTopicOptions("partitioned-topic")
                {
                    EnablePartitioning = true
                });
                Assert.True(created.Value.EnablePartitioning);
                Assert.Contains("<EnablePartitioning>true</EnablePartitioning>",
                    store.GetTopic("partitioned-topic")!.DescriptionXml, StringComparison.Ordinal);

                var fetched = (await admin.GetTopicAsync("partitioned-topic")).Value;
                Assert.True(fetched.EnablePartitioning);
                var listed = new List<TopicProperties>();
                await foreach (var item in admin.GetTopicsAsync())
                {
                    listed.Add(item);
                }

                Assert.True(Assert.Single(listed, item => item.Name == "partitioned-topic").EnablePartitioning);

                fetched.DefaultMessageTimeToLive = TimeSpan.FromHours(2);
                var updated = (await admin.UpdateTopicAsync(fetched)).Value;
                Assert.True(updated.EnablePartitioning);
                Assert.Equal(TimeSpan.FromHours(2), updated.DefaultMessageTimeToLive);

                using var http = new HttpClient { BaseAddress = server.Endpoint };
                using var turnOff = await PutAtomAsync(http, "partitioned-topic", "TopicDescription", "false");
                Assert.Equal(HttpStatusCode.BadRequest, turnOff.StatusCode);
                Assert.True((await admin.GetTopicAsync("partitioned-topic")).Value.EnablePartitioning);

                await admin.CreateTopicAsync(new CreateTopicOptions("plain-topic"));
                Assert.False((await admin.GetTopicAsync("plain-topic")).Value.EnablePartitioning);
                using var turnOn = await PutAtomAsync(http, "plain-topic", "TopicDescription", "true");
                Assert.Equal(HttpStatusCode.BadRequest, turnOn.StatusCode);
                Assert.False((await admin.GetTopicAsync("plain-topic")).Value.EnablePartitioning);
            }

            using (var reopened = new QueueMetadataStore(databasePath))
            {
                await using var server = await QueueAdministrationServer.StartAsync(reopened);
                var admin = CreateAdminClient(server.Port);
                var fetched = (await admin.GetTopicAsync("partitioned-topic")).Value;
                Assert.True(fetched.EnablePartitioning);
                Assert.Equal(TimeSpan.FromHours(2), fetched.DefaultMessageTimeToLive);
                Assert.False((await admin.GetTopicAsync("plain-topic")).Value.EnablePartitioning);
            }
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Config_json_partitioning_metadata_round_trips_for_queues_and_topics()
    {
        var work = Directory.CreateTempSubdirectory("sbl-partition-config-");
        var configPath = Path.Combine(work.FullName, "Config.json");
        try
        {
            await File.WriteAllTextAsync(configPath, """
                {
                  "UserConfig": {
                    "Namespaces": [{
                      "Name": "sbemulatorns",
                      "Queues": [{
                        "Name": "configured-partitioned-queue",
                        "Properties": { "EnablePartitioning": true, "MaxDeliveryCount": 4 }
                      }],
                      "Topics": [{
                        "Name": "configured-partitioned-topic",
                        "Properties": { "EnablePartitioning": true },
                        "Subscriptions": [{ "Name": "all" }]
                      }]
                    }]
                  }
                }
                """);

            await using var host = await ServiceBusLiteHost.StartAsync(options => options.ConfigurationPath = configPath);
            var queue = (await host.Administration.GetQueueAsync("configured-partitioned-queue")).Value;
            Assert.True(queue.EnablePartitioning);
            Assert.Equal(4, queue.MaxDeliveryCount);
            var topic = (await host.Administration.GetTopicAsync("configured-partitioned-topic")).Value;
            Assert.True(topic.EnablePartitioning);

            var listedQueues = new List<QueueProperties>();
            await foreach (var item in host.Administration.GetQueuesAsync())
            {
                listedQueues.Add(item);
            }

            Assert.True(Assert.Single(listedQueues, item => item.Name == "configured-partitioned-queue").EnablePartitioning);
            var listedTopics = new List<TopicProperties>();
            await foreach (var item in host.Administration.GetTopicsAsync())
            {
                listedTopics.Add(item);
            }

            Assert.True(Assert.Single(listedTopics, item => item.Name == "configured-partitioned-topic").EnablePartitioning);

            using var store = new QueueMetadataStore();
            var warnings = new List<string>();
            store.SeedQueues(ServiceBusLite.Broker.Configuration.ConfigJsonParser.Parse(await File.ReadAllTextAsync(configPath)), warnings.Add);
            Assert.Contains("<EnablePartitioning>true</EnablePartitioning>",
                store.Get("configured-partitioned-queue")!.DescriptionXml, StringComparison.Ordinal);
            Assert.Contains("<EnablePartitioning>true</EnablePartitioning>",
                store.GetTopic("configured-partitioned-topic")!.DescriptionXml, StringComparison.Ordinal);
            Assert.Contains(warnings, warning => warning.Contains("configured-partitioned-queue", StringComparison.Ordinal));
            Assert.Contains(warnings, warning => warning.Contains("configured-partitioned-topic", StringComparison.Ordinal));

            var preview = new ConfigurationPreview(store);
            var export = preview.Export();
            var exportedJson = System.Text.Encoding.UTF8.GetString(export.Json);
            Assert.Contains("\"EnablePartitioning\": true", exportedJson, StringComparison.Ordinal);
            Assert.Empty(preview.Compare(await File.ReadAllBytesAsync(configPath)));
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Partition_key_round_trips_for_partitioned_and_non_partitioned_entities_forwarding_and_transactions()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        var admin = host.Administration;
        await admin.CreateQueueAsync(new CreateQueueOptions("partitioned-orders") { EnablePartitioning = true });
        await admin.CreateQueueAsync("plain-orders");
        await admin.CreateQueueAsync("forward-target");
        await admin.CreateQueueAsync(new CreateQueueOptions("forward-source") { ForwardTo = "forward-target" });
        await admin.CreateTopicAsync(new CreateTopicOptions("partitioned-events") { EnablePartitioning = true });
        await admin.CreateSubscriptionAsync("partitioned-events", "all");
        await admin.CreateTopicAsync("plain-events");
        await admin.CreateSubscriptionAsync("plain-events", "all");

        await using var client = host.CreateClient();

        foreach (var queueName in new[] { "partitioned-orders", "plain-orders" })
        {
            await using var sender = client.CreateSender(queueName);
            await using var receiver = client.CreateReceiver(queueName);
            await sender.SendMessageAsync(new ServiceBusMessage(queueName)
            {
                PartitionKey = "pk-queue",
                TransactionPartitionKey = "via-queue"
            });
            var peeked = await receiver.PeekMessageAsync(cancellationToken: default);
            Assert.NotNull(peeked);
            Assert.Equal("pk-queue", peeked.PartitionKey);
            Assert.Equal("via-queue", peeked.TransactionPartitionKey);
            var received = await receiver.ReceiveMessageAsync(CallTimeout);
            Assert.NotNull(received);
            Assert.Equal("pk-queue", received.PartitionKey);
            Assert.Equal("via-queue", received.TransactionPartitionKey);
            Assert.Equal(queueName, received.Body.ToString());
            await receiver.CompleteMessageAsync(received);
        }

        foreach (var topicName in new[] { "partitioned-events", "plain-events" })
        {
            await using var sender = client.CreateSender(topicName);
            await using var receiver = client.CreateReceiver(topicName, "all");
            await sender.SendMessageAsync(new ServiceBusMessage(topicName) { PartitionKey = "pk-topic" });
            var peeked = await receiver.PeekMessageAsync(cancellationToken: default);
            Assert.NotNull(peeked);
            Assert.Equal("pk-topic", peeked.PartitionKey);
            var received = await receiver.ReceiveMessageAsync(CallTimeout);
            Assert.NotNull(received);
            Assert.Equal("pk-topic", received.PartitionKey);
            Assert.Equal(topicName, received.Body.ToString());
            await receiver.CompleteMessageAsync(received);
        }

        await using (var sender = client.CreateSender("forward-source"))
        await using (var receiver = client.CreateReceiver("forward-target"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("forwarded") { PartitionKey = "pk-forward" });
            var received = await receiver.ReceiveMessageAsync(CallTimeout);
            Assert.NotNull(received);
            Assert.Equal("pk-forward", received.PartitionKey);
            Assert.Equal("forwarded", received.Body.ToString());
            await receiver.CompleteMessageAsync(received);
        }

        await using (var sender = client.CreateSender("partitioned-orders"))
        await using (var receiver = client.CreateReceiver("partitioned-orders"))
        {
            await CompleteScopeAsync(() =>
                sender.SendMessageAsync(new ServiceBusMessage("transactional") { PartitionKey = "pk-tx" }));
            var received = await receiver.ReceiveMessageAsync(CallTimeout);
            Assert.NotNull(received);
            Assert.Equal("pk-tx", received.PartitionKey);
            Assert.Equal("transactional", received.Body.ToString());
            await receiver.CompleteMessageAsync(received);
        }
    }

    [Fact]
    public async Task Matching_partition_key_and_session_id_succeeds_for_partitioned_queue_and_topic()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        var admin = host.Administration;
        await admin.CreateQueueAsync(new CreateQueueOptions("partitioned-sessions")
        {
            EnablePartitioning = true,
            RequiresSession = true
        });
        await admin.CreateTopicAsync(new CreateTopicOptions("partitioned-session-events")
        {
            EnablePartitioning = true
        });
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("partitioned-session-events", "sessions")
        {
            RequiresSession = true
        });
        await using var client = host.CreateClient();

        await using (var sender = client.CreateSender("partitioned-sessions"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("queued-session")
            {
                SessionId = "session-1",
                PartitionKey = "session-1"
            });
            await using var receiver = await client.AcceptSessionAsync("partitioned-sessions", "session-1");
            var received = await receiver.ReceiveMessageAsync(CallTimeout);
            Assert.NotNull(received);
            Assert.Equal("session-1", received.SessionId);
            Assert.Equal("session-1", received.PartitionKey);
            await receiver.CompleteMessageAsync(received);
        }

        await using (var sender = client.CreateSender("partitioned-session-events"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("topic-session")
            {
                SessionId = "session-2",
                PartitionKey = "session-2"
            });
            await using var receiver = await client.AcceptSessionAsync(
                "partitioned-session-events", "sessions", "session-2", cancellationToken: default);
            var received = await receiver.ReceiveMessageAsync(CallTimeout);
            Assert.NotNull(received);
            Assert.Equal("session-2", received.SessionId);
            Assert.Equal("session-2", received.PartitionKey);
            await receiver.CompleteMessageAsync(received);
        }
    }

    [Fact]
    public async Task Mismatched_or_oversized_partition_key_is_rejected_for_partitioned_entities()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        var admin = CreateAdminClient(server.Port);
        await admin.CreateQueueAsync(new CreateQueueOptions("partitioned-queue")
        {
            EnablePartitioning = true,
            RequiresSession = true
        });
        await admin.CreateTopicAsync(new CreateTopicOptions("partitioned-topic")
        {
            EnablePartitioning = true
        });
        await admin.CreateSubscriptionAsync("partitioned-topic", "all");

        var factory = new ConnectionFactory();
        factory.SASL.Profile = SaslProfile.Anonymous;
        using var connectTimeout = new CancellationTokenSource(CallTimeout);
        var connection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"), connectTimeout.Token);
        try
        {
            foreach (var entity in new[] { "partitioned-queue", "partitioned-topic" })
            {
                var session = new Session(connection);
                var sender = new SenderLink(session, $"mismatch-{entity}", entity);
                using var mismatch = new AmqpMessage("mismatch")
                {
                    Properties = new Properties { GroupId = "session-a" },
                    MessageAnnotations = new MessageAnnotations()
                };
                mismatch.MessageAnnotations.Map[new Symbol("x-opt-partition-key")] = "partition-b";
                var mismatchError = await Assert.ThrowsAsync<AmqpException>(() => sender.SendAsync(mismatch, CallTimeout));
                Assert.Equal("amqp:invalid-field", mismatchError.Error.Condition.ToString());

                using var oversized = new AmqpMessage("oversized")
                {
                    MessageAnnotations = new MessageAnnotations()
                };
                oversized.MessageAnnotations.Map[new Symbol("x-opt-partition-key")] = new string('p', 129);
                var lengthError = await Assert.ThrowsAsync<AmqpException>(() => sender.SendAsync(oversized, CallTimeout));
                Assert.Equal("amqp:invalid-field", lengthError.Error.Condition.ToString());
            }
        }
        finally
        {
            await connection.CloseAsync(CallTimeout);
        }

        var queueCounts = (await admin.GetQueueRuntimePropertiesAsync("partitioned-queue")).Value;
        Assert.Equal(0, queueCounts.TotalMessageCount);
        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
        });
        await using var topicReceiver = client.CreateReceiver("partitioned-topic", "all");
        Assert.Null(await topicReceiver.PeekMessageAsync(cancellationToken: default));
    }

    private static async Task<HttpResponseMessage> PutAtomAsync(
        HttpClient client, string path, string descriptionName, string enablePartitioning)
    {
        XNamespace atom = "http://www.w3.org/2005/Atom";
        XNamespace serviceBus = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
        var description = new XElement(serviceBus + descriptionName,
            new XElement(serviceBus + "EnablePartitioning", enablePartitioning));
        var entry = new XElement(atom + "entry",
            new XElement(atom + "content", new XAttribute("type", "application/xml"), description));
        using var request = new HttpRequestMessage(HttpMethod.Put, path)
        {
            Content = new StringContent(entry.ToString(SaveOptions.DisableFormatting))
        };
        request.Headers.TryAddWithoutValidation("If-Match", "*");
        return await client.SendAsync(request);
    }

    private static ServiceBusAdministrationClient CreateAdminClient(int port) => new(
        ConnectionString(port),
        new ServiceBusAdministrationClientOptions
        {
            Retry = { MaxRetries = 0, NetworkTimeout = CallTimeout }
        });

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static async Task CompleteScopeAsync(Func<Task> action)
    {
        using var scope = new TransactionScope(TransactionScopeOption.Required, Serializable,
            TransactionScopeAsyncFlowOption.Enabled);
        await action();
        scope.Complete();
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
