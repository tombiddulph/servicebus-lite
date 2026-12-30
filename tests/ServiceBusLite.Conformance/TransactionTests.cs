using System.Net;
using System.Net.Sockets;
using System.Transactions;
using Azure.Messaging.ServiceBus;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class TransactionTests
{
    private static readonly TransactionOptions Serializable = new()
    {
        IsolationLevel = IsolationLevel.Serializable
    };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transaction_send_commits_and_rolls_back(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite);
        await using var client = broker.CreateClient(crossEntity: false);
        await using var sender = client.CreateSender("source");
        await using var receiver = client.CreateReceiver("source");

        await CompleteScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("committed")));

        var committed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(committed);
        Assert.Equal("committed", committed.Body.ToString());
        await receiver.CompleteMessageAsync(committed);

        await RollbackScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("rolled back")));
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
        Assert.Null(await receiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transaction_complete_commits_and_rolls_back(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite);
        await using var client = broker.CreateClient(crossEntity: false);
        await using var sender = client.CreateSender("source");
        await using var receiver = client.CreateReceiver("source", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await sender.SendMessageAsync(new ServiceBusMessage("committed"));
        await sender.SendMessageAsync(new ServiceBusMessage("rolled back"));

        var committed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(committed);
        await CompleteScopeAsync(() => receiver.CompleteMessageAsync(committed));

        var rolledBack = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(rolledBack);
        Assert.Equal("rolled back", rolledBack.Body.ToString());
        await RollbackScopeAsync(() => receiver.CompleteMessageAsync(rolledBack));

        // The rollback discarded the completion, so the original lock still settles.
        await receiver.CompleteMessageAsync(rolledBack);
        Assert.Null(await receiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Cross_entity_send_and_complete_commit_or_roll_back_together(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite);
        await using var client = broker.CreateClient(crossEntity: true);
        await using var sourceSender = client.CreateSender("source");
        await using var sourceReceiver = client.CreateReceiver("source", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var destinationSender = client.CreateSender("destination");
        await using var destinationReceiver = client.CreateReceiver("destination", new ServiceBusReceiverOptions { PrefetchCount = 0 });

        await sourceSender.SendMessageAsync(new ServiceBusMessage("move-committed"));
        var first = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        await CompleteScopeAsync(async () =>
        {
            await sourceReceiver.CompleteMessageAsync(first);
            await destinationSender.SendMessageAsync(new ServiceBusMessage("move-committed"));
        });
        Assert.Null(await sourceReceiver.PeekMessageAsync());
        var moved = await destinationReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(moved);
        Assert.Equal("move-committed", moved.Body.ToString());
        await destinationReceiver.CompleteMessageAsync(moved);

        await sourceSender.SendMessageAsync(new ServiceBusMessage("move-rolled-back"));
        var second = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(second);
        await RollbackScopeAsync(async () =>
        {
            await sourceReceiver.CompleteMessageAsync(second);
            await destinationSender.SendMessageAsync(new ServiceBusMessage("move-rolled-back"));
        });

        Assert.Null(await destinationReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
        await sourceReceiver.CompleteMessageAsync(second);
        Assert.Null(await sourceReceiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transaction_topic_publish_commits_or_rolls_back_all_subscriptions(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite);
        await using var client = broker.CreateClient(crossEntity: false);
        await using var sender = client.CreateSender("events");
        await using var all = client.CreateReceiver("events", "all", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var west = client.CreateReceiver("events", "west", new ServiceBusReceiverOptions { PrefetchCount = 0 });

        await CompleteScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("committed") { ApplicationProperties = { ["region"] = "west" } }));
        var allMessage = await all.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var westMessage = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(allMessage);
        Assert.NotNull(westMessage);
        Assert.Equal("committed", allMessage.Body.ToString());
        Assert.Equal("committed", westMessage.Body.ToString());
        await all.CompleteMessageAsync(allMessage);
        await west.CompleteMessageAsync(westMessage);

        await RollbackScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("rolled back") { ApplicationProperties = { ["region"] = "west" } }));
        Assert.Null(await all.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
        Assert.Null(await west.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rollback_does_not_consume_duplicate_ids(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite);
        await using var client = broker.CreateClient(crossEntity: false);
        await using var sender = client.CreateSender("source");
        await using var receiver = client.CreateReceiver("source", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var topicSender = client.CreateSender("events");
        await using var topicReceiver = client.CreateReceiver("events", "all", new ServiceBusReceiverOptions { PrefetchCount = 0 });

        await RollbackScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("rolled-back") { MessageId = "queue-id" }));
        await CompleteScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("accepted") { MessageId = "queue-id" }));
        var queueMessage = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(queueMessage);
        Assert.Equal("accepted", queueMessage.Body.ToString());
        await receiver.CompleteMessageAsync(queueMessage);
        await CompleteScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "queue-id" }));
        Assert.Null(await receiver.PeekMessageAsync());

        await RollbackScopeAsync(() => topicSender.SendMessageAsync(new ServiceBusMessage("rolled-back") { MessageId = "topic-id" }));
        await CompleteScopeAsync(() => topicSender.SendMessageAsync(new ServiceBusMessage("topic-accepted") { MessageId = "topic-id" }));
        var topicMessage = await topicReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(topicMessage);
        Assert.Equal("topic-accepted", topicMessage.Body.ToString());
        await topicReceiver.CompleteMessageAsync(topicMessage);
        await CompleteScopeAsync(() => topicSender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "topic-id" }));
        Assert.Null(await topicReceiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Failed_commit_does_not_consume_duplicate_ids_or_stage_work(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite);
        await using var client = broker.CreateClient(crossEntity: true);
        await using var sourceSender = client.CreateSender("source");
        await using var sourceReceiver = client.CreateReceiver("source", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var destinationSender = client.CreateSender("destination");
        await using var destinationReceiver = client.CreateReceiver("destination", new ServiceBusReceiverOptions { PrefetchCount = 0 });

        await sourceSender.SendMessageAsync(new ServiceBusMessage("first"));
        await sourceSender.SendMessageAsync(new ServiceBusMessage("second"));
        var first = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var second = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        Assert.NotNull(second);

        await Assert.ThrowsAnyAsync<Exception>(() => CompleteScopeAsync(async () =>
        {
            await destinationSender.SendMessageAsync(new ServiceBusMessage("discarded") { MessageId = "retry-id" });
            await sourceReceiver.CompleteMessageAsync(first);
            await sourceReceiver.CompleteMessageAsync(second);
            using (new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
            {
                await sourceReceiver.AbandonMessageAsync(second);
            }
        }));

        Assert.Null(await destinationReceiver.PeekMessageAsync());
        // The first staged completion was rolled back, so its original lock can still settle.
        await sourceReceiver.CompleteMessageAsync(first);
        var redelivered = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(second.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal(2, redelivered.DeliveryCount);
        await sourceReceiver.CompleteMessageAsync(redelivered);

        await CompleteScopeAsync(() => destinationSender.SendMessageAsync(new ServiceBusMessage("retried") { MessageId = "retry-id" }));
        var destination = await destinationReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(destination);
        Assert.Equal("retried", destination.Body.ToString());
        await destinationReceiver.CompleteMessageAsync(destination);
        Assert.Null(await destinationReceiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Failed_topic_publish_does_not_consume_duplicate_id_or_fan_out(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite);
        await using var client = broker.CreateClient(crossEntity: true);
        await using var sourceSender = client.CreateSender("source");
        await using var sourceReceiver = client.CreateReceiver("source", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var topicSender = client.CreateSender("events");
        await using var topicReceiver = client.CreateReceiver("events", "all", new ServiceBusReceiverOptions { PrefetchCount = 0 });

        await sourceSender.SendMessageAsync(new ServiceBusMessage("hold-first"));
        await sourceSender.SendMessageAsync(new ServiceBusMessage("hold-second"));
        var first = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var second = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        Assert.NotNull(second);

        await Assert.ThrowsAnyAsync<Exception>(() => CompleteScopeAsync(async () =>
        {
            await topicSender.SendMessageAsync(new ServiceBusMessage("discarded") { MessageId = "topic-retry-id" });
            await sourceReceiver.CompleteMessageAsync(first);
            await sourceReceiver.CompleteMessageAsync(second);
            using (new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
            {
                await sourceReceiver.AbandonMessageAsync(second);
            }
        }));

        Assert.Null(await topicReceiver.PeekMessageAsync());
        await sourceReceiver.CompleteMessageAsync(first);
        var redelivered = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(second.SequenceNumber, redelivered.SequenceNumber);
        await sourceReceiver.CompleteMessageAsync(redelivered);

        await CompleteScopeAsync(() => topicSender.SendMessageAsync(new ServiceBusMessage("topic-retried") { MessageId = "topic-retry-id" }));
        var message = await topicReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        Assert.Equal("topic-retried", message.Body.ToString());
        await topicReceiver.CompleteMessageAsync(message);
        Assert.Null(await topicReceiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transaction_settlement_outcomes_commit_and_roll_back(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite);
        await using var client = broker.CreateClient(crossEntity: false);
        await using var sender = client.CreateSender("source");
        await using var receiver = client.CreateReceiver("source", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var deadLetters = client.CreateReceiver("source", new ServiceBusReceiverOptions
        {
            PrefetchCount = 0,
            SubQueue = SubQueue.DeadLetter
        });

        await sender.SendMessageAsync(new ServiceBusMessage("abandon-rollback"));
        var abandonRollback = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(abandonRollback);
        await RollbackScopeAsync(() => receiver.AbandonMessageAsync(abandonRollback));
        await receiver.CompleteMessageAsync(abandonRollback);
        Assert.Null(await receiver.PeekMessageAsync());

        await sender.SendMessageAsync(new ServiceBusMessage("defer-commit"));
        var deferred = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(deferred);
        await CompleteScopeAsync(() => receiver.DeferMessageAsync(deferred));
        var retrieved = await receiver.ReceiveDeferredMessageAsync(deferred.SequenceNumber);
        Assert.NotNull(retrieved);
        Assert.Equal("defer-commit", retrieved.Body.ToString());
        await receiver.CompleteMessageAsync(retrieved);

        await sender.SendMessageAsync(new ServiceBusMessage("dead-letter-rollback"));
        var deadLetterRollback = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(deadLetterRollback);
        await RollbackScopeAsync(() => receiver.DeadLetterMessageAsync(deadLetterRollback, "rollback", "test"));
        Assert.Null(await deadLetters.PeekMessageAsync());
        await receiver.CompleteMessageAsync(deadLetterRollback);

        await sender.SendMessageAsync(new ServiceBusMessage("dead-letter-commit"));
        var deadLetterCommit = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(deadLetterCommit);
        await CompleteScopeAsync(() => receiver.DeadLetterMessageAsync(deadLetterCommit, "committed", "test"));
        var deadLetter = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(deadLetter);
        Assert.Equal("committed", deadLetter.DeadLetterReason);
        await deadLetters.CompleteMessageAsync(deadLetter);

        await sender.SendMessageAsync(new ServiceBusMessage("abandon-commit"));
        var abandoned = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(abandoned);
        await CompleteScopeAsync(() => receiver.AbandonMessageAsync(abandoned));
        var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(abandoned.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal(2, redelivered.DeliveryCount);
        await receiver.CompleteMessageAsync(redelivered);
    }

    [Fact]
    public async Task Durable_commit_failure_rolls_back_staged_complete_and_send()
    {
        await using var broker = await Broker.StartAsync(sqlite: true);
        using var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = broker.DatabasePath,
            Pooling = false
        }.ToString());
        database.Open();
        using var sql = database.CreateCommand();
        sql.CommandText = """
            CREATE TRIGGER fail_transaction_insert BEFORE INSERT ON queue_messages
            WHEN NEW.queue_name = 'DESTINATION'
            BEGIN
                SELECT RAISE(ABORT, 'simulated transaction failure');
            END;
            """;
        sql.ExecuteNonQuery();

        await using var client = broker.CreateClient(crossEntity: true);
        await using var sourceSender = client.CreateSender("source");
        await using var sourceReceiver = client.CreateReceiver("source", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var destinationSender = client.CreateSender("destination");
        await using var destinationReceiver = client.CreateReceiver("destination", new ServiceBusReceiverOptions { PrefetchCount = 0 });

        await sourceSender.SendMessageAsync(new ServiceBusMessage("source-message"));
        var received = await sourceReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(received);

        await Assert.ThrowsAnyAsync<Exception>(() => CompleteScopeAsync(async () =>
        {
            await sourceReceiver.CompleteMessageAsync(received);
            await destinationSender.SendMessageAsync(new ServiceBusMessage("discarded") { MessageId = "retry-after-trigger" });
        }));

        Assert.Null(await destinationReceiver.PeekMessageAsync());
        // The source message is still locked by its original token, so it can be completed later.
        await sourceReceiver.CompleteMessageAsync(received);
        Assert.Null(await sourceReceiver.PeekMessageAsync());

        sql.CommandText = "DROP TRIGGER fail_transaction_insert;";
        sql.ExecuteNonQuery();
        await CompleteScopeAsync(async () =>
        {
            await destinationSender.SendMessageAsync(new ServiceBusMessage("destination-message") { MessageId = "retry-after-trigger" });
        });
        var destination = await destinationReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(destination);
        Assert.Equal("destination-message", destination.Body.ToString());
        await destinationReceiver.CompleteMessageAsync(destination);
    }

    private static async Task CompleteScopeAsync(Func<Task> action)
    {
        using var scope = new TransactionScope(TransactionScopeOption.Required, Serializable,
            TransactionScopeAsyncFlowOption.Enabled);
        await action();
        scope.Complete();
    }

    private static async Task RollbackScopeAsync(Func<Task> action)
    {
        using var scope = new TransactionScope(TransactionScopeOption.Required, Serializable,
            TransactionScopeAsyncFlowOption.Enabled);
        await action();
    }

    private sealed class Broker : IAsyncDisposable
    {
        private readonly DirectoryInfo? _directory;
        private readonly QueueMetadataStore _store;
        private readonly AmqpHost _host;

        private Broker(DirectoryInfo? directory, QueueMetadataStore store, AmqpHost host, int port)
        {
            _directory = directory;
            _store = store;
            _host = host;
            Port = port;
            DatabasePath = store.DatabasePath ?? "";
        }

        public int Port { get; }
        public string DatabasePath { get; }

        public static Task<Broker> StartAsync(bool sqlite)
        {
            var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-transactions-") : null;
            var path = directory is null ? null : Path.Combine(directory.FullName, "broker.db");
            var config = ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local",
                  "Queues":[
                    {"Name":"source","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}},
                    {"Name":"destination","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
                  ],
                  "Topics":[{"Name":"events","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},"Subscriptions":[{"Name":"all"},{"Name":"west","Rules":[{"Name":"western","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"region = 'west'"}}}]}]}]
                }]}}
                """);
            var store = new QueueMetadataStore(path);
            try
            {
                store.SeedQueues(config, _ => { });
                for (var attempt = 0; ; attempt++)
                {
                    var port = GetFreeLoopbackPort();
                    var host = new AmqpHost(port, store);
                    try
                    {
                        host.Start();
                        return Task.FromResult(new Broker(directory, store, host, port));
                    }
                    catch (Exception ex) when (attempt < 9 &&
                        ex.GetBaseException() is SocketException { SocketErrorCode: SocketError.AddressAlreadyInUse })
                    {
                        host.Dispose();
                    }
                    catch
                    {
                        host.Dispose();
                        throw;
                    }
                }
            }
            catch
            {
                store.Dispose();
                directory?.Delete(recursive: true);
                throw;
            }
        }

        public ServiceBusClient CreateClient(bool crossEntity) => new(
            $"Endpoint=sb://127.0.0.1:{Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                EnableCrossEntityTransactions = crossEntity,
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(30) }
            });

        public ValueTask DisposeAsync()
        {
            _host.Dispose();
            _store.Dispose();
            _directory?.Delete(recursive: true);
            return ValueTask.CompletedTask;
        }

        private static int GetFreeLoopbackPort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
    }
}
