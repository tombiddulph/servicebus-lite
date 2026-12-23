using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class DurablePublishTests
{
    [Fact]
    public async Task FailedTopicCommitLeavesNoPartialFanOutAndCanBeRetried()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            using var store = new QueueMetadataStore(path);
            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Pooling = false
            }.ToString());
            database.Open();
            using var sql = database.CreateCommand();
            sql.CommandText = """
                CREATE TABLE test_required_parent (id INTEGER PRIMARY KEY);
                CREATE TABLE test_commit_constraint (
                    parent_id INTEGER REFERENCES test_required_parent (id) DEFERRABLE INITIALLY DEFERRED
                );
                CREATE TRIGGER simulate_failed_commit AFTER INSERT ON queue_messages
                WHEN NEW.queue_name = 'EVENTS/SUBSCRIPTIONS/SECOND'
                BEGIN
                    INSERT INTO test_commit_constraint VALUES (1);
                END;
                """;
            sql.ExecuteNonQuery();

            var topic = ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                    {"Name":"events","Subscriptions":[{"Name":"first"},{"Name":"second"}]}
                ]}]}}
                """).Topics.Single();
            var port = GetFreeLoopbackPort();
            using var host = new AmqpHost(port, store);
            host.AddTopic(topic);
            host.Start();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            await using (var client = CreateClient(port))
            await using (var sender = client.CreateSender("events"))
            {
                var batch = new[] { new ServiceBusMessage("one"), new ServiceBusMessage("two") };
                var error = await Assert.ThrowsAsync<ServiceBusException>(() => sender.SendMessagesAsync(batch, ct));
                Assert.Equal(ServiceBusFailureReason.GeneralError, error.Reason);
                Assert.Contains("Message storage failed.", error.Message);
                sql.CommandText = "SELECT COUNT(*) FROM queue_messages;";
                Assert.Equal(0L, sql.ExecuteScalar());

                sql.CommandText = "DROP TRIGGER simulate_failed_commit;";
                sql.ExecuteNonQuery();
                await sender.SendMessagesAsync(batch, ct);
            }
            host.Dispose();

            var restartedPort = GetFreeLoopbackPort();
            using var restarted = new AmqpHost(restartedPort, store);
            Assert.True(restarted.Routing.TryGetTopic(topic.Name, out _));
            restarted.Start();
            await using var restartedClient = CreateClient(restartedPort);
            foreach (var subscription in new[] { "first", "second" })
            {
                await using var receiver = restartedClient.CreateReceiver("events", subscription);
                foreach (var body in new[] { "one", "two" })
                {
                    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                    Assert.NotNull(received);
                    Assert.Equal(body, received.Body.ToString());
                    await receiver.CompleteMessageAsync(received, ct);
                }
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static ServiceBusClient CreateClient(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) } });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
