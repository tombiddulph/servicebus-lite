using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class TopicSchedulingTests
{
    [Fact]
    public async Task TopicSchedulesFanOutAfterRestartAndCancellationSurvives()
    {
        var directory = Directory.CreateTempSubdirectory("servicebus-lite-");
        try
        {
            var databasePath = Path.Combine(directory.FullName, "broker.db");
            var config = ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                    {"Name":"events","Subscriptions":[{"Name":"first"},{"Name":"second"}]}
                ]}]}}
                """);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            var ct = timeout.Token;
            DateTimeOffset due;
            {
                using var store = new QueueMetadataStore(databasePath);
                store.SeedQueues(config, _ => { });
                var port = GetFreeLoopbackPort();
                using var host = new AmqpHost(port, store);
                host.Start();
                host.History.CaptureBodies = true;
                await using var client = CreateClient(port);
                await using var sender = client.CreateSender("events");
                await using var receiver = client.CreateReceiver("events", "first");
                // Establish the AMQP connection before starting the scheduling deadline.
                Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
                due = DateTimeOffset.UtcNow.AddSeconds(10);
                var sequences = await sender.ScheduleMessagesAsync(
                    [new ServiceBusMessage("cancel"), new ServiceBusMessage("first due")], due, ct);
                Assert.Equal(2, sequences.Count);
                Assert.NotEqual(sequences[0], sequences[1]);
                await sender.CancelScheduledMessageAsync(sequences[0], ct);
                await sender.SendMessageAsync(new ServiceBusMessage("second due") { ScheduledEnqueueTime = due }, ct);
                var scheduled = host.History.ReadAfter().Events.Where(e => e.Kind == DiagnosticEventKind.Scheduled);
                Assert.Equal(["cancel", "first due", "second due"], scheduled.Select(e =>
                    System.Text.Encoding.UTF8.GetString(host.History.ReadBody(e.Cursor)!)));
                Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(200), ct));
            }
            {
                using var store = new QueueMetadataStore(databasePath);
                store.SeedQueues(config, _ => { });
                using var database = new SqliteConnection(new SqliteConnectionStringBuilder
                {
                    DataSource = databasePath,
                    Pooling = false
                }.ToString());
                database.Open();
                using var sql = database.CreateCommand();
                sql.CommandText = """
                    CREATE TRIGGER fail_activation BEFORE INSERT ON queue_messages
                    WHEN NEW.queue_name = 'EVENTS/SUBSCRIPTIONS/SECOND'
                    BEGIN
                        SELECT RAISE(ABORT, 'simulated fan-out failure');
                    END;
                    """;
                sql.ExecuteNonQuery();
                var port = GetFreeLoopbackPort();
                using var host = new AmqpHost(port, store);
                host.Start();
                Assert.False(host.History.CaptureBodies);
                await using var client = CreateClient(port);
                await using (var receiver = client.CreateReceiver("events", "first"))
                {
                    var untilDue = due - DateTimeOffset.UtcNow;
                    if (untilDue > TimeSpan.Zero)
                    {
                        await Task.Delay(untilDue, ct);
                    }

                    Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250), ct));
                }
                sql.CommandText = "SELECT COUNT(*) FROM queue_messages WHERE queue_name = 'EVENTS/$SCHEDULED';";
                Assert.Equal(2L, sql.ExecuteScalar());
                sql.CommandText = "SELECT COUNT(*) FROM queue_messages WHERE queue_name <> 'EVENTS/$SCHEDULED';";
                Assert.Equal(0L, sql.ExecuteScalar());
                sql.CommandText = "DROP TRIGGER fail_activation;";
                sql.ExecuteNonQuery();
                foreach (var subscription in new[] { "first", "second" })
                {
                    await using var receiver = client.CreateReceiver("events", subscription);
                    foreach (var expected in new[] { "first due", "second due" })
                    {
                        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(8), ct);
                        Assert.NotNull(received);
                        Assert.Equal(expected, received.Body.ToString());
                        await receiver.CompleteMessageAsync(received, ct);
                    }
                    Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
                }
                Assert.All(host.History.ReadAfter().Events, e => Assert.Null(e.CapturedBodyBytes));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
