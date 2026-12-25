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
    public async Task Transactional_session_complete_with_send_commits_and_rolls_back(bool sqlite)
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
        await sender.SendMessageAsync(new ServiceBusMessage("original") { SessionId = "settle-s" }, ct);
        await using var receiver = await client.AcceptSessionAsync("tx-settle", "settle-s", cancellationToken: ct);

        var first = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(first);

        await RollbackScopeAsync(async () =>
        {
            await receiver.CompleteMessageAsync(first, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("follow-up-rolled-back") { SessionId = "settle-s" }, ct);
        });
        // Rollback leaves the original locked by the active session and discards the send.
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await CompleteScopeAsync(async () =>
        {
            await receiver.CompleteMessageAsync(first, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("follow-up-committed") { SessionId = "settle-s" }, ct);
        });

        var followUp = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(followUp);
        Assert.Equal("follow-up-committed", followUp.Body.ToString());
        Assert.Equal("settle-s", followUp.SessionId);
        await receiver.CompleteMessageAsync(followUp, ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transactional_session_abandon_defer_and_dead_letter_commit_and_roll_back(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"tx-outcomes","Properties":{"RequiresSession":true,"LockDuration":"PT30S","MaxDeliveryCount":5}},
              {"Name":"tx-dlq-forward","Properties":{
                "RequiresSession":true,"LockDuration":"PT30S",
                "ForwardDeadLetteredMessagesTo":"tx-dlq-target"}},
              {"Name":"tx-dlq-target","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}}
            ]}]}}
            """);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await using var client = broker.CreateClient(crossEntity: false);
        await using var sender = client.CreateSender("tx-outcomes");
        await sender.SendMessageAsync(new ServiceBusMessage("abandon-me") { SessionId = "s1" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("defer-me") { SessionId = "s1" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("dlq-me") { SessionId = "s1" }, ct);

        await using var receiver = await client.AcceptSessionAsync("tx-outcomes", "s1", cancellationToken: ct);
        var toAbandon = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        var toDefer = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        var toDeadLetter = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(toAbandon);
        Assert.NotNull(toDefer);
        Assert.NotNull(toDeadLetter);

        // Rollback leaves all three locked with no side effects.
        await RollbackScopeAsync(async () =>
        {
            await receiver.AbandonMessageAsync(toAbandon, cancellationToken: ct);
            await receiver.DeferMessageAsync(toDefer, cancellationToken: ct);
            await receiver.DeadLetterMessageAsync(toDeadLetter, "rolled-back", "ignored", ct);
        });
        Assert.Empty(broker.PeekDeadLetters("tx-outcomes"));
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        // Commit all three atomically using the same lock tokens.
        await CompleteScopeAsync(async () =>
        {
            await receiver.AbandonMessageAsync(toAbandon, cancellationToken: ct);
            await receiver.DeferMessageAsync(toDefer, cancellationToken: ct);
            await receiver.DeadLetterMessageAsync(toDeadLetter, "tx-reason", "tx-details", ct);
        });

        var redelivered = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(redelivered);
        Assert.Equal("abandon-me", redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);
        await receiver.CompleteMessageAsync(redelivered, ct);

        var deferred = await receiver.ReceiveDeferredMessageAsync(toDefer.SequenceNumber, ct);
        Assert.NotNull(deferred);
        Assert.Equal("defer-me", deferred.Body.ToString());
        await receiver.CompleteMessageAsync(deferred, ct);

        var dead = Assert.Single(broker.PeekDeadLetters("tx-outcomes"));
        Assert.Equal("dlq-me", ServiceBusLite.Native.Codec.AmqpMessageCodec.DecodeEnvelope(dead.Payload).Body.DataBytes.Length > 0
            ? System.Text.Encoding.UTF8.GetString(ServiceBusLite.Native.Codec.AmqpMessageCodec.DecodeEnvelope(dead.Payload).Body.DataBytes.Span)
            : ServiceBusLite.Native.Codec.AmqpMessageCodec.DecodeEnvelope(dead.Payload).Body.Value?.ToString());
        Assert.Equal("s1", dead.SessionId);
        Assert.Equal("tx-reason", dead.DeadLetterReason);
        Assert.Equal("tx-details", dead.DeadLetterDescription);

        // Transactional dead-letter forwarding on a session queue (rollback & commit).
        await using var fwdSender = client.CreateSender("tx-dlq-forward");
        await fwdSender.SendMessageAsync(new ServiceBusMessage("fwd-poison") { SessionId = "fwd-s" }, ct);
        await using var fwdReceiver = await client.AcceptSessionAsync("tx-dlq-forward", "fwd-s", cancellationToken: ct);
        await using var fwdTarget = await client.AcceptSessionAsync("tx-dlq-target", "fwd-s", cancellationToken: ct);

        var poison = await fwdReceiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(poison);
        await RollbackScopeAsync(() =>
            fwdReceiver.DeadLetterMessageAsync(poison, "fwd-rollback", "should-not-forward", ct));
        Assert.Null(await fwdTarget.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await CompleteScopeAsync(() =>
            fwdReceiver.DeadLetterMessageAsync(poison, "fwd-reason", "fwd-details", ct));
        var forwarded = await fwdTarget.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(forwarded);
        Assert.Equal("fwd-poison", forwarded.Body.ToString());
        Assert.Equal("fwd-s", forwarded.SessionId);
        Assert.Equal("fwd-reason", forwarded.DeadLetterReason);
        Assert.Equal("fwd-details", forwarded.DeadLetterErrorDescription);
        await fwdTarget.CompleteMessageAsync(forwarded, ct);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Transactional_session_settlement_fails_and_rolls_back_send_when_session_lock_expires(bool sqlite)
    {
        var clock = new ControllableTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"tx-expiry","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}},
              {"Name":"tx-expiry-target","Properties":{"LockDuration":"PT30S"}}
            ]}]}}
            """, clock);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await using var client = broker.CreateClient(crossEntity: true);
        await using var sourceSender = client.CreateSender("tx-expiry");
        await using var targetSender = client.CreateSender("tx-expiry-target");
        await using var targetReceiver = client.CreateReceiver("tx-expiry-target");

        await sourceSender.SendMessageAsync(new ServiceBusMessage("expiring") { SessionId = "exp-s" }, ct);
        await using var receiver = await client.AcceptSessionAsync("tx-expiry", "exp-s", cancellationToken: ct);
        var original = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(original);

        var commitFailure = await Assert.ThrowsAsync<TransactionInDoubtException>(async () =>
        {
            using var scope = new TransactionScope(TransactionScopeOption.Required, Serializable,
                TransactionScopeAsyncFlowOption.Enabled);
            await receiver.CompleteMessageAsync(original, ct);
            await targetSender.SendMessageAsync(new ServiceBusMessage("must-roll-back"), ct);
            clock.Now = clock.Now.AddSeconds(31);
            broker.AdvanceTime();
            scope.Complete();
        });
        var lockLost = Assert.IsType<ServiceBusException>(commitFailure.InnerException);
        Assert.Equal(ServiceBusFailureReason.SessionLockLost, lockLost.Reason);

        Assert.Null(await targetReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        await receiver.CloseAsync(ct);

        await using var replacement = await client.AcceptSessionAsync("tx-expiry", "exp-s", cancellationToken: ct);
        var available = await replacement.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(available);
        Assert.Equal("expiring", available.Body.ToString());
        Assert.Equal(2, available.DeliveryCount);
        await replacement.CompleteMessageAsync(available, ct);
        Assert.Null(await replacement.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Cross_entity_session_receive_settle_and_send_commit_or_roll_back_together(bool sqlite)
    {
        await using var broker = await Broker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"x-session-src","Properties":{"RequiresSession":true,"LockDuration":"PT30S"}},
              {"Name":"x-plain-dst","Properties":{"LockDuration":"PT30S"}}
            ]}]}}
            """);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await using var client = broker.CreateClient(crossEntity: true);
        await using var srcSender = client.CreateSender("x-session-src");
        await using var dstSender = client.CreateSender("x-plain-dst");
        await using var dstReceiver = client.CreateReceiver("x-plain-dst");

        await srcSender.SendMessageAsync(new ServiceBusMessage("cross-msg") { SessionId = "xs" }, ct);
        await using var srcReceiver = await client.AcceptSessionAsync("x-session-src", "xs", cancellationToken: ct);
        var received = await srcReceiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(received);

        await RollbackScopeAsync(async () =>
        {
            await srcReceiver.CompleteMessageAsync(received, ct);
            await dstSender.SendMessageAsync(new ServiceBusMessage("cross-rolled-back"), ct);
        });
        Assert.Null(await dstReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await CompleteScopeAsync(async () =>
        {
            await srcReceiver.CompleteMessageAsync(received, ct);
            await dstSender.SendMessageAsync(new ServiceBusMessage("cross-committed"), ct);
        });
        var moved = await dstReceiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(moved);
        Assert.Equal("cross-committed", moved.Body.ToString());
        await dstReceiver.CompleteMessageAsync(moved, ct);
        Assert.Null(await srcReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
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

        public static Task<Broker> StartAsync(bool sqlite, string json, TimeProvider? timeProvider = null)
        {
            var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-session-forward-transactions-") : null;
            var path = directory is null ? null : Path.Combine(directory.FullName, "broker.db");
            var config = ConfigJsonParser.Parse(json);
            var store = new QueueMetadataStore(path);
            try
            {
                store.SeedQueues(config, _ => Assert.Fail("Unexpected warning."));
                var port = GetFreeLoopbackPort();
                var host = new AmqpHost(port, store, timeProvider: timeProvider);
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

        public void AdvanceTime() => _host.AdvanceTime();

        public IReadOnlyList<ServiceBusLite.Broker.ReceivedMessage> PeekDeadLetters(string queueName)
        {
            Assert.True(_host.Registry.TryGet(queueName, out var binding));
            return binding.Queue.DeadLetterQueue.Peek();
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
