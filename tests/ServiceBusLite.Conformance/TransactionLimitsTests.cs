using System.Net;
using System.Net.Sockets;
using System.Transactions;
using Amqp;
using Amqp.Framing;
using Amqp.Transactions;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class TransactionLimitsTests
{
    private static readonly TransactionOptions Serializable = new()
    {
        IsolationLevel = IsolationLevel.Serializable
    };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Pending_transactions_are_bounded_per_connection_and_released(bool sqlite)
    {
        await using var broker = await LimitBroker.StartAsync(sqlite);
        using var raw = await TransactionRawClient.ConnectAsync(broker.Port);
        var transactions = new List<byte[]>();
        for (var index = 0; index < Native.Transactions.NativeTransactions.MaxPendingTransactionsPerConnection; index++)
        {
            var declared = Assert.IsType<Declared>(await raw.SendCommandAsync(new Declare()));
            Assert.NotEmpty(declared.TxnId);
            transactions.Add(declared.TxnId);
        }

        var rejected = Assert.IsType<Rejected>(await raw.SendCommandAsync(new Declare()));
        Assert.Equal(ErrorCode.ResourceLimitExceeded, rejected.Error.Condition.ToString());

        using (var other = await TransactionRawClient.ConnectAsync(broker.Port))
        {
            var declared = Assert.IsType<Declared>(await other.SendCommandAsync(new Declare()));
            Assert.NotEmpty(declared.TxnId);
        }

        Assert.IsType<Accepted>(await raw.DischargeAsync(transactions[0], true));
        var replacement = Assert.IsType<Declared>(await raw.SendCommandAsync(new Declare()));
        Assert.NotEmpty(replacement.TxnId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Overlimit_staged_operations_fault_transaction_without_partial_commit_or_duplicate_consumption(
        bool sqlite)
    {
        await using var broker = await LimitBroker.StartAsync(sqlite);
        using var raw = await TransactionRawClient.ConnectAsync(broker.Port);
        var transaction = Assert.IsType<Declared>(await raw.SendCommandAsync(new Declare())).TxnId;
        for (var index = 0; index < Native.Transactions.NativeTransactions.MaxStagedOperationsPerTransaction; index++)
        {
            var outcome = await raw.SendTransactedAsync("orders", transaction, $"staged-{index}", $"operation-{index}");
            Assert.IsType<Accepted>(outcome);
        }

        var rejected = Assert.IsType<Rejected>(
            await raw.SendTransactedAsync("orders", transaction, "overlimit", "operation-overlimit-id"));
        Assert.Equal(ErrorCode.ResourceLimitExceeded, rejected.Error.Condition.ToString());
        var commit = Assert.IsType<Rejected>(await raw.DischargeAsync(transaction, false));
        Assert.Equal(ErrorCode.ResourceLimitExceeded, commit.Error.Condition.ToString());

        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        Assert.Null(await receiver.PeekMessageAsync());

        var retry = Assert.IsType<Declared>(await raw.SendCommandAsync(new Declare())).TxnId;
        Assert.IsType<Accepted>(
            await raw.SendTransactedAsync("orders", retry, "operation-retried", "operation-overlimit-id"));
        Assert.IsType<Accepted>(
            await raw.SendTransactedAsync("orders", retry, "operation-prior-retried", "operation-0"));
        Assert.IsType<Accepted>(await raw.DischargeAsync(retry, false));
        var messages = await TransactionDeliveries.ReceiveAsync(receiver, 2);
        Assert.Equal(["operation-prior-retried", "operation-retried"],
            messages.Select(message => message.Body.ToString()).Order());
        foreach (var message in messages)
        {
            await receiver.CompleteMessageAsync(message);
        }

        Assert.Null(await receiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Overlimit_staged_bytes_fault_transaction_without_partial_commit_or_duplicate_consumption(
        bool sqlite)
    {
        await using var broker = await LimitBroker.StartAsync(sqlite);
        using var raw = await TransactionRawClient.ConnectAsync(broker.Port);
        var transaction = Assert.IsType<Declared>(await raw.SendCommandAsync(new Declare())).TxnId;
        var large = new byte[250 * 1024];
        for (var index = 0; index < 16; index++)
        {
            var outcome = await raw.SendTransactedAsync("orders", transaction, large, $"byte-{index}");
            Assert.IsType<Accepted>(outcome);
        }

        var rejected = Assert.IsType<Rejected>(
            await raw.SendTransactedAsync("orders", transaction, large, "bytes-overlimit-id"));
        Assert.Equal(ErrorCode.ResourceLimitExceeded, rejected.Error.Condition.ToString());
        var commit = Assert.IsType<Rejected>(await raw.DischargeAsync(transaction, false));
        Assert.Equal(ErrorCode.ResourceLimitExceeded, commit.Error.Condition.ToString());

        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        Assert.Null(await receiver.PeekMessageAsync());

        var retry = Assert.IsType<Declared>(await raw.SendCommandAsync(new Declare())).TxnId;
        Assert.IsType<Accepted>(
            await raw.SendTransactedAsync("orders", retry, "bytes-retried", "bytes-overlimit-id"));
        Assert.IsType<Accepted>(
            await raw.SendTransactedAsync("orders", retry, "bytes-prior-retried", "byte-0"));
        Assert.IsType<Accepted>(await raw.DischargeAsync(retry, false));
        var messages = await TransactionDeliveries.ReceiveAsync(receiver, 2);
        Assert.Equal(["bytes-prior-retried", "bytes-retried"],
            messages.Select(message => message.Body.ToString()).Order());
        foreach (var message in messages)
        {
            await receiver.CompleteMessageAsync(message);
        }

        Assert.Null(await receiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Sdk_batch_over_delivery_limit_rolls_back_without_partial_commit_or_duplicate_consumption(
        bool sqlite)
    {
        await using var broker = await LimitBroker.StartAsync(sqlite);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        using var batch = await sender.CreateMessageBatchAsync();
        var count = Native.Transactions.NativeTransactions.MaxStagedDeliveriesPerTransaction + 1;
        for (var index = 0; index < count; index++)
        {
            var messageId = index == count - 1 ? "delivery-overlimit-id" : $"delivery-{index}";
            Assert.True(batch.TryAddMessage(new ServiceBusMessage("batch") { MessageId = messageId }));
        }

        var batchError = await Assert.ThrowsAsync<ServiceBusException>(() =>
            CompleteScopeAsync(() => sender.SendMessagesAsync(batch)));
        Assert.Equal(ServiceBusFailureReason.QuotaExceeded, batchError.Reason);
        Assert.Null(await receiver.PeekMessageAsync());

        await CompleteScopeAsync(async () =>
        {
            await sender.SendMessageAsync(new ServiceBusMessage("delivery-retried") { MessageId = "delivery-overlimit-id" });
            await sender.SendMessageAsync(new ServiceBusMessage("delivery-prior-retried") { MessageId = "delivery-0" });
        });
        var retried = await TransactionDeliveries.ReceiveAsync(receiver, 2);
        Assert.Equal(["delivery-prior-retried", "delivery-retried"],
            retried.Select(message => message.Body.ToString()).Order());
        foreach (var message in retried)
        {
            await receiver.CompleteMessageAsync(message);
        }

        Assert.Null(await receiver.PeekMessageAsync());

        using var smallBatch = await sender.CreateMessageBatchAsync();
        for (var index = 0; index < 5; index++)
        {
            Assert.True(smallBatch.TryAddMessage(new ServiceBusMessage($"small-{index}") { MessageId = $"small-{index}" }));
        }

        await CompleteScopeAsync(() => sender.SendMessagesAsync(smallBatch));
        var small = await TransactionDeliveries.ReceiveAsync(receiver, 5);
        Assert.Equal(5, small.Count);
        Assert.Equal(Enumerable.Range(0, 5).Select(index => $"small-{index}"), small.Select(message => message.Body.ToString()));
        foreach (var message in small)
        {
            await receiver.CompleteMessageAsync(message);
        }

        Assert.Null(await receiver.PeekMessageAsync());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Sdk_transaction_over_byte_limit_rolls_back_without_partial_commit_or_duplicate_consumption(
        bool sqlite)
    {
        await using var broker = await LimitBroker.StartAsync(sqlite);
        await using var client = broker.CreateClient();
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions { PrefetchCount = 0 });
        var large = new byte[250 * 1024];

        var byteError = await Assert.ThrowsAsync<ServiceBusException>(() => CompleteScopeAsync(async () =>
        {
            for (var index = 0; index < 16; index++)
            {
                await sender.SendMessageAsync(new ServiceBusMessage(large) { MessageId = $"sdk-large-{index}" });
            }

            await sender.SendMessageAsync(new ServiceBusMessage(large) { MessageId = "sdk-byte-overlimit-id" });
        }));
        Assert.Equal(ServiceBusFailureReason.QuotaExceeded, byteError.Reason);
        Assert.Null(await receiver.PeekMessageAsync());

        await CompleteScopeAsync(async () =>
        {
            await sender.SendMessageAsync(new ServiceBusMessage("byte-retried") { MessageId = "sdk-byte-overlimit-id" });
            await sender.SendMessageAsync(new ServiceBusMessage("byte-prior-retried") { MessageId = "sdk-large-0" });
        });
        var retried = await TransactionDeliveries.ReceiveAsync(receiver, 2);
        Assert.Equal(["byte-prior-retried", "byte-retried"],
            retried.Select(message => message.Body.ToString()).Order());
        foreach (var message in retried)
        {
            await receiver.CompleteMessageAsync(message);
        }

        Assert.Null(await receiver.PeekMessageAsync());
    }

    private static async Task CompleteScopeAsync(Func<Task> action)
    {
        using var scope = new TransactionScope(TransactionScopeOption.Required, Serializable,
            TransactionScopeAsyncFlowOption.Enabled);
        await action();
        scope.Complete();
    }

    private sealed class LimitBroker : IAsyncDisposable
    {
        private readonly DirectoryInfo? _directory;
        private readonly QueueMetadataStore _store;
        private readonly AmqpHost _host;

        private LimitBroker(DirectoryInfo? directory, QueueMetadataStore store, AmqpHost host, int port)
        {
            _directory = directory;
            _store = store;
            _host = host;
            Port = port;
        }

        public int Port { get; }

        public static Task<LimitBroker> StartAsync(bool sqlite)
        {
            var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-transaction-limits-") : null;
            var path = directory is null ? null : Path.Combine(directory.FullName, "broker.db");
            var store = new QueueMetadataStore(path);
            try
            {
                store.SeedQueues(ConfigJsonParser.Parse("""
                    {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                      {"Name":"orders","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
                    ]}]}}
                    """), _ => { });
                var port = FreePort();
                var host = new AmqpHost(port, store);
                host.Start();
                return Task.FromResult(new LimitBroker(directory, store, host, port));
            }
            catch
            {
                store.Dispose();
                directory?.Delete(recursive: true);
                throw;
            }
        }

        public ServiceBusClient CreateClient() => new(
            $"Endpoint=sb://127.0.0.1:{Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(15) }
            });

        public ValueTask DisposeAsync()
        {
            _host.Dispose();
            _store.Dispose();
            _directory?.Delete(recursive: true);
            return ValueTask.CompletedTask;
        }

        private static int FreePort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
    }
}
