using System.Net;
using System.Net.Sockets;
using System.Transactions;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Testing;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class ForwardingTransactionTests
{
    private static readonly TransactionOptions Serializable = new()
    {
        IsolationLevel = IsolationLevel.Serializable
    };

    [Fact]
    public async Task Transactional_send_only_advances_forwarding_path_on_commit()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
            await using var host = await ServiceBusLiteHost.StartAsync(options =>
            {
                options.DatabasePath = path;
                options.InitialTime = start;
            });
            string? target = null;
            foreach (var name in new[] { "sink", "middle", "source" })
            {
                await host.Administration.CreateQueueAsync(new CreateQueueOptions(name)
                {
                    AutoDeleteOnIdle = TimeSpan.FromMinutes(5),
                    ForwardTo = target
                });
                target = name;
            }
            await using var client = host.CreateClient(new ServiceBusClientOptions { EnableCrossEntityTransactions = true });
            await using var sender = client.CreateSender("source");
            await sender.SendMessageAsync(new ServiceBusMessage("attach"));
            host.AdvanceTime(TimeSpan.FromMinutes(4));
            using var observer = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Pooling = false
            }.ToString());
            observer.Open();
            using var command = observer.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM queue_metadata WHERE last_activity_at = $time;";
            command.Parameters.AddWithValue("$time", start.AddMinutes(4).UtcTicks);
            await RollbackScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("rollback")));
            Assert.Equal(0L, command.ExecuteScalar());
            await CompleteScopeAsync(() => sender.SendMessageAsync(new ServiceBusMessage("commit")));
            Assert.Equal(3L, command.ExecuteScalar());
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Converging_subscriptions_preserve_each_action_and_shared_hops(bool sqlite, bool reverse)
    {
        static string Subscription(string name, string target) => $$$"""
            {"Name":"{{{name}}}","Properties":{"ForwardTo":"{{{target}}}"},"Rules":[
              {"Name":"tag","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"1=1"},
                "Action":{"SqlExpression":"SET route = '{{{name}}}'"} }}
            ]}
            """;

        string[] names = reverse ? ["shipping", "billing"] : ["billing", "shipping"];
        foreach (var target in new[] { "sink", "middle" })
        {
            var subscriptions = string.Join(",", names.Select(name => Subscription(name, target)));
            await using var broker = await Broker.StartAsync(sqlite, $$$"""
                {"UserConfig":{"Namespaces":[{"Name":"local",
                  "Queues":[{"Name":"inbox","Properties":{"ForwardTo":"events"}},
                    {"Name":"middle","Properties":{"ForwardTo":"sink"}},{"Name":"sink"}],
                  "Topics":[{"Name":"events","Subscriptions":[{{{subscriptions}}}]}]}]}}
                """);
            await using var client = broker.CreateClient(crossEntity: true);
            await using var sink = client.CreateReceiver("sink");
            foreach (var source in new[] { "events", "inbox" })
            {
                await using var sender = client.CreateSender(source);
                await sender.SendMessageAsync(new ServiceBusMessage("body-" + source) { MessageId = source });
                var copies = await sink.PeekMessagesAsync(3, fromSequenceNumber: 0);
                Assert.Equal(2, copies.Count);
                Assert.Equal(names.Order(),
                    copies.Select(copy => (string)copy.ApplicationProperties["route"]).Order());
                foreach (var copy in copies)
                {
                    Assert.Equal(source, copy.MessageId);
                    Assert.Equal("body-" + source, copy.Body.ToString());
                    var received = await sink.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                    Assert.NotNull(received);
                    await sink.CompleteMessageAsync(received);
                }
            }
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Forwarding_validates_the_whole_schedule_batch_before_delivery(bool sqlite, bool transactional)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"source","Properties":{"ForwardTo":"sink","RequiresDuplicateDetection":true,
                "DuplicateDetectionHistoryTimeWindow":"PT5M"}},
              {"Name":"sink","Properties":{"RequiresDuplicateDetection":true,
                "DuplicateDetectionHistoryTimeWindow":"PT5M"}},
              {"Name":"regular"}
            ]}]}}
            """);
        await using var client = broker.CreateClient(crossEntity: true);
        await using var sender = client.CreateSender("source");
        await using var sink = client.CreateReceiver("sink");
        await using var regular = client.CreateSender("regular");
        await using var scheduled = client.CreateReceiver("regular");
        var future = DateTimeOffset.UtcNow.AddHours(1);
        Task SendAsync(Func<Task> send) => transactional ? CompleteScopeAsync(send) : send();
        ServiceBusMessage Later() => new("later") { MessageId = "second", ScheduledEnqueueTime = future };

        var rejected = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            SendAsync(() => sender.SendMessageAsync(Later())));
        Assert.Contains("Scheduling messages on a forwarding queue is not supported.", rejected.Message);
        await SendAsync(async () =>
        {
            // Complete even after the rejected transfer to expose any partially staged prefix.
            var batchError = await Assert.ThrowsAsync<InvalidOperationException>(() => sender.SendMessagesAsync([
                new ServiceBusMessage("invalid prefix") { MessageId = "first" }, Later()]));
            Assert.Contains("Scheduling messages on a forwarding queue is not supported.", batchError.Message);
        });
        Assert.Empty(await sink.PeekMessagesAsync(10, fromSequenceNumber: 0));

        Task SendValidAsync() => sender.SendMessagesAsync([
            new ServiceBusMessage("immediate") { MessageId = "first" },
            new ServiceBusMessage("default") { MessageId = "second", ScheduledEnqueueTime = default },
            new ServiceBusMessage("past") { MessageId = "third", ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddHours(-1) }
        ]);
        if (transactional)
        {
            await RollbackScopeAsync(SendValidAsync);
            Assert.Empty(await sink.PeekMessagesAsync(10, fromSequenceNumber: 0));
        }

        await SendAsync(SendValidAsync);
        var messages = await sink.PeekMessagesAsync(10, fromSequenceNumber: 0);
        Assert.Equal(["immediate", "default", "past"], messages.Select(item => item.Body.ToString()));
        Assert.All(messages, item => Assert.Equal(ServiceBusMessageState.Active, item.State));
        await SendAsync(() => regular.SendMessageAsync(Later()));
        var pending = Assert.Single(await scheduled.PeekMessagesAsync(10, fromSequenceNumber: 0));
        Assert.Equal(ServiceBusMessageState.Scheduled, pending.State);
        Assert.Equal("later", pending.Body.ToString());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transactional_forwarding_send_rolls_back_and_commits_with_duplicate_checks(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"source","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                "ForwardTo":"middle"}},
              {"Name":"middle","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                "ForwardTo":"destination"}},
              {"Name":"destination","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
            ]}]}}
            """);
        await using var client = broker.CreateClient(crossEntity: true);
        await using var sender = client.CreateSender("source");
        await using var destination = client.CreateReceiver("destination");

        await RollbackScopeAsync(() =>
            sender.SendMessageAsync(new ServiceBusMessage("rolled back") { MessageId = "forward-tx" }));
        Assert.Null(await destination.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));

        await CompleteScopeAsync(() =>
            sender.SendMessageAsync(new ServiceBusMessage("accepted") { MessageId = "forward-tx" }));
        var received = await destination.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(received);
        Assert.Equal("accepted", received.Body.ToString());
        await destination.CompleteMessageAsync(received);

        await CompleteScopeAsync(() =>
            sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "forward-tx" }));
        Assert.Null(await destination.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transactional_forwarding_to_topic_fanout_rolls_back_and_commits_with_duplicate_checks(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[
                {"Name":"sink","Properties":{
                  "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}},
                {"Name":"topic-source","Properties":{
                  "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                  "ForwardTo":"events"}}
              ],
              "Topics":[
                {"Name":"events","Properties":{
                  "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                 "Subscriptions":[
                   {"Name":"plain"},
                   {"Name":"also-forwarded","Properties":{"ForwardTo":"sink"}},
                   {"Name":"forwarded","Properties":{"ForwardTo":"sink"}}
                 ]}
              ]}]}}
            """);
        await using var client = broker.CreateClient(crossEntity: true);
        await using var sender = client.CreateSender("topic-source");
        await using var plain = client.CreateReceiver("events", "plain");
        await using var sink = client.CreateReceiver("sink");

        await RollbackScopeAsync(() =>
            sender.SendMessageAsync(new ServiceBusMessage("rolled back") { MessageId = "topic-tx" }));
        Assert.Null(await plain.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
        Assert.Null(await sink.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));

        await CompleteScopeAsync(() =>
            sender.SendMessageAsync(new ServiceBusMessage("accepted") { MessageId = "topic-tx" }));
        var plainMessage = await plain.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var sinkMessage = await sink.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(plainMessage);
        Assert.NotNull(sinkMessage);
        Assert.Equal("accepted", plainMessage.Body.ToString());
        Assert.Equal("accepted", sinkMessage.Body.ToString());
        await plain.CompleteMessageAsync(plainMessage);
        await sink.CompleteMessageAsync(sinkMessage);
        Assert.Empty(await sink.PeekMessagesAsync(10, fromSequenceNumber: 0));

        await CompleteScopeAsync(() =>
            sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "topic-tx" }));
        Assert.Null(await plain.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
        Assert.Null(await sink.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Failed_transaction_restores_forwarded_destination_and_duplicate_history(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"hold"},
              {"Name":"forward-source","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                "ForwardTo":"forward-target"}},
              {"Name":"forward-target","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
            ]}]}}
            """);
        await using var client = broker.CreateClient(crossEntity: true);
        await using var holdSender = client.CreateSender("hold");
        await using var holdReceiver = client.CreateReceiver("hold",
            new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var forwardSender = client.CreateSender("forward-source");
        await using var forwardTarget = client.CreateReceiver("forward-target");

        await holdSender.SendMessageAsync(new ServiceBusMessage("first"));
        await holdSender.SendMessageAsync(new ServiceBusMessage("second"));
        var first = await holdReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var second = await holdReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        Assert.NotNull(second);

        await Assert.ThrowsAnyAsync<Exception>(() => CompleteScopeAsync(async () =>
        {
            await forwardSender.SendMessageAsync(new ServiceBusMessage("discarded") { MessageId = "forward-retry" });
            await holdReceiver.CompleteMessageAsync(first);
            await holdReceiver.CompleteMessageAsync(second);
            using (new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
            {
                await holdReceiver.AbandonMessageAsync(second);
            }
        }));

        Assert.Null(await forwardTarget.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
        await holdReceiver.CompleteMessageAsync(first);
        var redelivered = await holdReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redelivered);
        Assert.Equal(second.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal(2, redelivered.DeliveryCount);
        await holdReceiver.CompleteMessageAsync(redelivered);

        await CompleteScopeAsync(() =>
            forwardSender.SendMessageAsync(new ServiceBusMessage("retried") { MessageId = "forward-retry" }));
        var forwarded = await forwardTarget.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(forwarded);
        Assert.Equal("retried", forwarded.Body.ToString());
        await forwardTarget.CompleteMessageAsync(forwarded);

        await CompleteScopeAsync(() =>
            forwardSender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "forward-retry" }));
        Assert.Null(await forwardTarget.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transactional_dead_letter_forwarding_rolls_back_and_commits_destination_duplicate_history(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"source","Properties":{"ForwardDeadLetteredMessagesTo":"dead-target"}},
              {"Name":"dead-target","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
            ]}]}}
            """);
        await using var client = broker.CreateClient(crossEntity: true);
        await using var sender = client.CreateSender("source");
        await using var source = client.CreateReceiver("source",
            new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var target = client.CreateReceiver("dead-target");

        await sender.SendMessageAsync(new ServiceBusMessage("dead-tx") { MessageId = "dead-forward-tx" });
        var message = await source.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);

        await RollbackScopeAsync(() => source.DeadLetterMessageAsync(message, "rollback"));
        Assert.Null(await target.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300)));

        await CompleteScopeAsync(() => source.DeadLetterMessageAsync(message, "committed"));
        var forwarded = await target.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(forwarded);
        Assert.Equal("dead-tx", forwarded.Body.ToString());
        Assert.Equal("committed", forwarded.DeadLetterReason);
        Assert.Equal("source", forwarded.DeadLetterSource);
        await target.CompleteMessageAsync(forwarded);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transactional_forwarding_expansion_counts_toward_staged_delivery_and_byte_limits(bool sqlite)
    {
        var deliverySubscriptions = string.Join(",", Enumerable
            .Range(0, Native.Transactions.NativeTransactions.MaxStagedDeliveriesPerTransaction)
            .Select(index => $$"""{"Name":"sub-{{index}}"}"""));
        var byteSubscriptions = string.Join(",", Enumerable
            .Range(0, 20)
            .Select(index => $$"""{"Name":"byte-sub-{{index}}"}"""));
        await using var broker = await Broker.StartAsync(sqlite, $$$"""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[
                {"Name":"fanout-source","Properties":{"ForwardTo":"fanout"}},
                {"Name":"byte-source","Properties":{"ForwardTo":"byte-fanout"}}
              ],
              "Topics":[
                {"Name":"fanout","Subscriptions":[{{{deliverySubscriptions}}}]},
                {"Name":"byte-fanout","Subscriptions":[{{{byteSubscriptions}}}]}
              ]}]}}
            """);
        await using var client = broker.CreateClient(crossEntity: true);

        await using (var sender = client.CreateSender("fanout-source"))
        {
            var error = await Assert.ThrowsAsync<ServiceBusException>(() => CompleteScopeAsync(() =>
                sender.SendMessageAsync(new ServiceBusMessage("expanded") { MessageId = "delivery-limit" })));
            Assert.Equal(ServiceBusFailureReason.QuotaExceeded, error.Reason);
        }
        await using (var receiver = client.CreateReceiver("fanout", "sub-0"))
        {
            Assert.Null(await receiver.PeekMessageAsync());
        }

        await using (var sender = client.CreateSender("byte-source"))
        {
            var error = await Assert.ThrowsAsync<ServiceBusException>(() => CompleteScopeAsync(() =>
                sender.SendMessageAsync(new ServiceBusMessage(new byte[250 * 1024]) { MessageId = "byte-limit" })));
            Assert.Equal(ServiceBusFailureReason.QuotaExceeded, error.Reason);
        }
        await using (var receiver = client.CreateReceiver("byte-fanout", "byte-sub-0"))
        {
            Assert.Null(await receiver.PeekMessageAsync());
        }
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
        }

        public int Port { get; }

        public static Task<Broker> StartAsync(bool sqlite, string json)
        {
            var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-forward-transactions-") : null;
            var path = directory is null ? null : Path.Combine(directory.FullName, "broker.db");
            var config = ConfigJsonParser.Parse(json);
            var store = new QueueMetadataStore(path);
            try
            {
                store.SeedQueues(config, _ => { });
                // Another test host can take the port between selection and Start.
                for (var attempt = 0; ; attempt++)
                {
                    var port = GetFreeLoopbackPort();
                    var host = new AmqpHost(port, store);
                    try
                    {
                        host.Start();
                        return Task.FromResult(new Broker(directory, store, host, port));
                    }
                    catch (Exception ex)
                    {
                        host.Dispose();
                        if (attempt >= 4 || ex.GetBaseException() is not SocketException
                            { SocketErrorCode: SocketError.AddressAlreadyInUse })
                        {
                            throw;
                        }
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
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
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
