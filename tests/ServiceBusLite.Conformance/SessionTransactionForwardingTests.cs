using System.Net;
using System.Net.Sockets;
using System.Transactions;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance;

[Collection("sessions")]
public sealed class SessionTransactionForwardingTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly TransactionOptions Serializable = new()
    {
        IsolationLevel = IsolationLevel.Serializable
    };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transactional_session_sends_and_session_forwarding_preserve_session_ids(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"direct-session","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}},
              {"Name":"tx-forward","Properties":{
                "RequiresSession":true,"LockDuration":"PT30S",
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                "ForwardTo":"tx-target"}},
              {"Name":"tx-target","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}}
            ]}]}}
            """);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await using var client = broker.CreateClient(crossEntity: true);

        await using var directSender = client.CreateSender("direct-session");
        await RollbackScopeAsync(() =>
            directSender.SendMessageAsync(new ServiceBusMessage("rolled-back") { SessionId = "direct-s" }, ct));
        await using (var empty = await client.AcceptSessionAsync("direct-session", "direct-s", cancellationToken: ct))
        {
            Assert.Null(await empty.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        }

        await CompleteScopeAsync(() =>
            directSender.SendMessageAsync(new ServiceBusMessage("direct-committed") { SessionId = "direct-s" }, ct));
        await using var directReceiver = await client.AcceptSessionAsync("direct-session", "direct-s", cancellationToken: ct);
        var direct = await directReceiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(direct);
        Assert.Equal("direct-committed", direct.Body.ToString());
        Assert.Equal("direct-s", direct.SessionId);
        await directReceiver.CompleteMessageAsync(direct, ct);
        Assert.Null(await directReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await using var forwardSender = client.CreateSender("tx-forward");
        await RollbackScopeAsync(() =>
            forwardSender.SendMessageAsync(new ServiceBusMessage("forward-rolled-back")
            {
                MessageId = "forward-tx",
                SessionId = "tx-session"
            }, ct));
        await using (var emptyTarget = await client.AcceptSessionAsync("tx-target", "tx-session", cancellationToken: ct))
        {
            Assert.Null(await emptyTarget.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        }

        await CompleteScopeAsync(() =>
            forwardSender.SendMessageAsync(new ServiceBusMessage("forward-committed")
            {
                MessageId = "forward-tx",
                SessionId = "tx-session"
            }, ct));
        await using var targetReceiver = await client.AcceptSessionAsync("tx-target", "tx-session", cancellationToken: ct);
        var forwarded = await targetReceiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(forwarded);
        Assert.Equal("forward-committed", forwarded.Body.ToString());
        Assert.Equal("tx-session", forwarded.SessionId);
        Assert.Equal("forward-tx", forwarded.MessageId);
        await targetReceiver.CompleteMessageAsync(forwarded, ct);

        await CompleteScopeAsync(() =>
            forwardSender.SendMessageAsync(new ServiceBusMessage("duplicate")
            {
                MessageId = "forward-tx",
                SessionId = "tx-session"
            }, ct));
        Assert.Null(await targetReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Queue_and_dead_letter_forwarding_preserve_session_ids_and_reject_missing_ids(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"forward-source","Properties":{"RequiresSession":true,"ForwardTo":"forward-target"}},
              {"Name":"forward-target","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}},
              {"Name":"dead-source","Properties":{
                "RequiresSession":true,"ForwardDeadLetteredMessagesTo":"dead-target"}},
              {"Name":"dead-target","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}},
              {"Name":"topic-sink","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}},
              {"Name":"plain-source","Properties":{"ForwardTo":"forward-target"}}
            ],"Topics":[{"Name":"session-events","Subscriptions":[
              {"Name":"worker","Properties":{"RequiresSession":true,"ForwardTo":"topic-sink"}}
            ]}]}]}}
            """);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await using var client = broker.CreateClient(crossEntity: false);

        await using var forwardSender = client.CreateSender("forward-source");
        await forwardSender.SendMessageAsync(new ServiceBusMessage("forwarded") { SessionId = "forward-session" }, ct);
        await using (var target = await client.AcceptSessionAsync("forward-target", "forward-session", cancellationToken: ct))
        {
            var message = await target.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            Assert.Equal("forwarded", message.Body.ToString());
            Assert.Equal("forward-session", message.SessionId);
            await target.CompleteMessageAsync(message, ct);
            Assert.Null(await target.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        }

        await using var deadSender = client.CreateSender("dead-source");
        await deadSender.SendMessageAsync(new ServiceBusMessage("dead-lettered") { SessionId = "dead-session" }, ct);
        await using (var source = await client.AcceptSessionAsync("dead-source", "dead-session", cancellationToken: ct))
        {
            var message = await source.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            Assert.Equal("dead-session", message.SessionId);
            await source.DeadLetterMessageAsync(message, "poison", "invalid", ct);
        }
        await using (var target = await client.AcceptSessionAsync("dead-target", "dead-session", cancellationToken: ct))
        {
            var forwarded = await target.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(forwarded);
            Assert.Equal("dead-lettered", forwarded.Body.ToString());
            Assert.Equal("dead-session", forwarded.SessionId);
            Assert.Equal("poison", forwarded.DeadLetterReason);
            Assert.Equal("invalid", forwarded.DeadLetterErrorDescription);
            await target.CompleteMessageAsync(forwarded, ct);
        }

        await using var topicSender = client.CreateSender("session-events");
        await topicSender.SendMessageAsync(new ServiceBusMessage("topic-forwarded") { SessionId = "topic-session" }, ct);
        await using (var sink = await client.AcceptSessionAsync("topic-sink", "topic-session", cancellationToken: ct))
        {
            var forwarded = await sink.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(forwarded);
            Assert.Equal("topic-forwarded", forwarded.Body.ToString());
            Assert.Equal("topic-session", forwarded.SessionId);
            await sink.CompleteMessageAsync(forwarded, ct);
        }

        await using var plainSender = client.CreateSender("plain-source");
        await Assert.ThrowsAsync<ServiceBusException>(() =>
            plainSender.SendMessageAsync(new ServiceBusMessage("missing-session"), ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transactional_session_settlement_is_explicitly_rejected(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"tx-settle","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}}
            ]}]}}
            """);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await using var client = broker.CreateClient(crossEntity: false);
        await using var sender = client.CreateSender("tx-settle");
        await sender.SendMessageAsync(new ServiceBusMessage("not-transactional") { SessionId = "settle-s" }, ct);
        await using var receiver = await client.AcceptSessionAsync("tx-settle", "settle-s", cancellationToken: ct);

        var first = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(first);
        var rejected = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            RollbackScopeAsync(() => receiver.CompleteMessageAsync(first, ct)));
        Assert.Contains("Transactional settlement is not supported for session receivers", rejected.Message);
        await receiver.CloseAsync(ct);

        await using var replacement = await client.AcceptSessionAsync("tx-settle", "settle-s", cancellationToken: ct);
        var redelivered = await replacement.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(redelivered);
        Assert.Equal("not-transactional", redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);
        await replacement.CompleteMessageAsync(redelivered, ct);
        Assert.Null(await replacement.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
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
            var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-session-forward-transactions-") : null;
            var path = directory is null ? null : Path.Combine(directory.FullName, "broker.db");
            var config = ConfigJsonParser.Parse(json);
            var store = new QueueMetadataStore(path);
            try
            {
                store.SeedQueues(config, _ => Assert.Fail("Unexpected warning."));
                var port = GetFreeLoopbackPort();
                var host = new AmqpHost(port, store);
                host.Start();
                return Task.FromResult(new Broker(directory, store, host, port));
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
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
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
