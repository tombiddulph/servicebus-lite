using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Transactions;
using Amqp;
using Amqp.Framing;
using Amqp.Sasl;
using Amqp.Transactions;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;
using AmqpMessage = Amqp.Message;

namespace ServiceBusLite.Conformance;

public sealed class TransactionBoundaryTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly TransactionOptions Serializable = new()
    {
        IsolationLevel = IsolationLevel.Serializable
    };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rejected_commit_for_disabled_forwarding_route_rolls_back_settlement_and_send(bool sqlite)
    {
        await using var broker = await BoundaryBroker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"hold","Properties":{"LockDuration":"PT30S"}},
              {"Name":"routed-source","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                "ForwardTo":"routed-target"}},
              {"Name":"routed-target","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
            ]}]}}
            """, withAdmin: true);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = broker.CreateAdmin();
        await using var client = broker.CreateClient(crossEntity: true);
        await using var holdSender = client.CreateSender("hold");
        await using var holdReceiver = client.CreateReceiver("hold",
            new ServiceBusReceiverOptions { PrefetchCount = 0 });
        await using var routedSender = client.CreateSender("routed-source");
        await using var targetReceiver = client.CreateReceiver("routed-target",
            new ServiceBusReceiverOptions { PrefetchCount = 0 });

        await holdSender.SendMessageAsync(new ServiceBusMessage("held"), ct);
        var held = await holdReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(held);

        var inDoubt = await Assert.ThrowsAsync<TransactionInDoubtException>(() =>
            CompleteScopeAsync(async () =>
            {
                await holdReceiver.CompleteMessageAsync(held, ct);
                await routedSender.SendMessageAsync(
                    new ServiceBusMessage("discarded") { MessageId = "route-retry-id" }, ct);
                var route = (await admin.GetQueueAsync("routed-source", ct)).Value;
                route.Status = EntityStatus.SendDisabled;
                await admin.UpdateQueueAsync(route, ct);
            }));
        var rejected = Assert.IsType<ServiceBusException>(inDoubt.InnerException);
        Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, rejected.Reason);

        // The rejected commit leaves no forwarded message, no duplicate-history entry,
        // and the original source lock still settles outside the failed transaction.
        Assert.Null(await targetReceiver.PeekMessageAsync(cancellationToken: ct));
        await holdReceiver.CompleteMessageAsync(held, ct);
        Assert.Null(await holdReceiver.PeekMessageAsync(cancellationToken: ct));

        var restored = (await admin.GetQueueAsync("routed-source", ct)).Value;
        restored.Status = EntityStatus.Active;
        await admin.UpdateQueueAsync(restored, ct);

        await CompleteScopeAsync(() => routedSender.SendMessageAsync(
            new ServiceBusMessage("retried") { MessageId = "route-retry-id" }, ct));
        var retried = await targetReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(retried);
        Assert.Equal("retried", retried.Body.ToString());
        await targetReceiver.CompleteMessageAsync(retried, ct);
        Assert.Null(await targetReceiver.PeekMessageAsync(cancellationToken: ct));

        await CompleteScopeAsync(() => routedSender.SendMessageAsync(
            new ServiceBusMessage("duplicate") { MessageId = "route-retry-id" }, ct));
        Assert.Null(await targetReceiver.PeekMessageAsync(cancellationToken: ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Coordinator_link_disconnect_rolls_back_staged_work_and_releases_transaction_slots(bool sqlite)
    {
        await using var broker = await BoundaryBroker.StartAsync(sqlite, """
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"source","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}},
              {"Name":"destination","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
            ]}]}}
            """, withAdmin: false);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;

        await using (var setup = broker.CreateClient(crossEntity: false))
        await using (var seedSender = setup.CreateSender("source"))
        {
            await seedSender.SendMessageAsync(new ServiceBusMessage("source-original"), ct);
        }

        var reader = broker.CreateManagementReader();
        var sourceId = (await reader.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), ct))
            .Items.Single(item => item.Id.Name == "source").Id;
        var destinationId = (await reader.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), ct))
            .Items.Single(item => item.Id.Name == "destination").Id;

        using var raw = await RawTransactionConnection.ConnectAsync(broker.Port);
        var firstCoordinator = raw.CreateCoordinatorLink();
        var transaction = Assert.IsType<Declared>(
            await RawTransactionConnection.SendCommandAsync(firstCoordinator, new Declare())).TxnId;
        Assert.IsType<Accepted>(await raw.SendTransactedAsync(
            "destination", transaction, "staged", "disconnect-retry-id"));

        var receiver = await raw.AttachReceiverAsync("source");
        using var delivery = await receiver.ReceiveAsync(CallTimeout)
            ?? throw new InvalidOperationException("No source message was delivered.");
        Assert.Equal("source-original",
            Encoding.UTF8.GetString(Assert.IsType<Data>(delivery.BodySection).Binary));
        receiver.Complete(delivery, new TransactionalState
        {
            TxnId = transaction,
            Outcome = new Accepted()
        });

        // A coordinator round trip guarantees the transactional disposition was staged
        // before the coordinator link is detached.
        var barrier = Assert.IsType<Declared>(
            await RawTransactionConnection.SendCommandAsync(firstCoordinator, new Declare())).TxnId;
        Assert.IsType<Accepted>(await RawTransactionConnection.DischargeAsync(firstCoordinator, barrier, fail: true));

        // Fill the remaining per-connection slots so link detach must release every transaction.
        for (var index = 1; index < Native.Transactions.NativeTransactions.MaxPendingTransactionsPerConnection; index++)
        {
            Assert.IsType<Declared>(await RawTransactionConnection.SendCommandAsync(firstCoordinator, new Declare()));
        }

        firstCoordinator.Close(TimeSpan.FromSeconds(5));

        var secondCoordinator = raw.CreateCoordinatorLink();
        var unknown = Assert.IsType<Rejected>(
            await RawTransactionConnection.DischargeAsync(secondCoordinator, transaction, fail: false));
        Assert.Equal(ErrorCode.TransactionUnknownId, unknown.Error.Condition.ToString());

        var counts = await reader.GetCountsAsync(sourceId, ct);
        Assert.Equal(0, counts.Active);
        Assert.Equal(1, counts.Locked);
        Assert.Equal(0, (await reader.GetCountsAsync(destinationId, ct)).Active);

        var fresh = new List<byte[]>();
        for (var index = 0; index < Native.Transactions.NativeTransactions.MaxPendingTransactionsPerConnection; index++)
        {
            fresh.Add(Assert.IsType<Declared>(
                await RawTransactionConnection.SendCommandAsync(secondCoordinator, new Declare())).TxnId);
        }

        await using var client = broker.CreateClient(crossEntity: false);
        await using var destinationReceiver = client.CreateReceiver("destination",
            new ServiceBusReceiverOptions { PrefetchCount = 0 });
        Assert.Null(await destinationReceiver.PeekMessageAsync(cancellationToken: ct));

        Assert.IsType<Accepted>(await raw.SendTransactedAsync(
            "destination", fresh[0], "retried", "disconnect-retry-id"));
        Assert.IsType<Accepted>(await RawTransactionConnection.DischargeAsync(secondCoordinator, fresh[0], fail: false));
        var retried = await destinationReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(retried);
        Assert.Equal("retried", retried.Body.ToString());
        await destinationReceiver.CompleteMessageAsync(retried, ct);
        Assert.Null(await destinationReceiver.PeekMessageAsync(cancellationToken: ct));

        Assert.IsType<Accepted>(await raw.SendTransactedAsync(
            "destination", fresh[1], "duplicate", "disconnect-retry-id"));
        Assert.IsType<Accepted>(await RawTransactionConnection.DischargeAsync(secondCoordinator, fresh[1], fail: false));
        Assert.Null(await destinationReceiver.PeekMessageAsync(cancellationToken: ct));

        foreach (var unused in fresh.Skip(2))
        {
            Assert.IsType<Accepted>(
                await RawTransactionConnection.DischargeAsync(secondCoordinator, unused, fail: true));
        }
    }

    private static async Task CompleteScopeAsync(Func<Task> action)
    {
        using var scope = new TransactionScope(TransactionScopeOption.Required, Serializable,
            TransactionScopeAsyncFlowOption.Enabled);
        await action();
        scope.Complete();
    }

    private sealed class BoundaryBroker : IAsyncDisposable
    {
        private readonly DirectoryInfo? _directory;
        private readonly QueueMetadataStore _store;
        private readonly AmqpHost _host;
        private readonly QueueAdministrationServer? _server;

        private BoundaryBroker(DirectoryInfo? directory, QueueMetadataStore store, AmqpHost host, int port,
            QueueAdministrationServer? server)
        {
            _directory = directory;
            _store = store;
            _host = host;
            _server = server;
            Port = port;
        }

        public int Port { get; }

        public static async Task<BoundaryBroker> StartAsync(bool sqlite, string json, bool withAdmin)
        {
            var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-transaction-boundaries-") : null;
            var path = directory is null ? null : Path.Combine(directory.FullName, "broker.db");
            var store = new QueueMetadataStore(path);
            try
            {
                store.SeedQueues(ConfigJsonParser.Parse(json), _ => { });
                for (var attempt = 0; ; attempt++)
                {
                    var port = GetFreeLoopbackPort();
                    var host = new AmqpHost(port, store);
                    try
                    {
                        host.Start();
                        var server = withAdmin
                            ? await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady)
                            : null;
                        return new BoundaryBroker(directory, store, host, port, server);
                    }
                    catch (Exception ex) when (attempt < 4 &&
                        ex.GetBaseException() is SocketException
                        {
                            SocketErrorCode: SocketError.AddressAlreadyInUse
                        })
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
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
            });

        public ServiceBusAdministrationClient CreateAdmin() => new(
            $"Endpoint=sb://127.0.0.1:{_server!.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = CallTimeout }
            });

        public IManagementReader CreateManagementReader() => _host.CreateManagementReader();

        public async ValueTask DisposeAsync()
        {
            if (_server is not null)
            {
                await _server.DisposeAsync();
            }

            _host.Dispose();
            _store.Dispose();
            _directory?.Delete(recursive: true);
        }

        private static int GetFreeLoopbackPort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
    }

    private sealed class RawTransactionConnection : IDisposable
    {
        private readonly Connection _connection;
        private readonly Session _session;
        private readonly List<AmqpObject> _links = [];
        private readonly Dictionary<string, SenderLink> _senders = [with(StringComparer.Ordinal)];

        private RawTransactionConnection(Connection connection)
        {
            _connection = connection;
            _session = new Session(connection);
        }

        public static async Task<RawTransactionConnection> ConnectAsync(int port)
        {
            var factory = new ConnectionFactory();
            factory.SASL.Profile = SaslProfile.Anonymous;
            var connection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"))
                .WaitAsync(CallTimeout);
            return new RawTransactionConnection(connection);
        }

        public SenderLink CreateCoordinatorLink()
        {
            var link = new SenderLink(_session, $"coordinator-{Guid.NewGuid():N}", new Attach
            {
                Source = new Source(),
                Target = new Amqp.Transactions.Coordinator()
            }, null);
            _links.Add(link);
            return link;
        }

        public static async Task<Outcome> SendCommandAsync(SenderLink coordinator, object command)
        {
            var completion = new TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously);
            var message = new AmqpMessage(command);
            try
            {
                coordinator.Send(message, (_, _, outcome, state) =>
                    ((TaskCompletionSource<Outcome>)state).TrySetResult(outcome), completion);
                return await completion.Task.WaitAsync(CallTimeout);
            }
            finally
            {
                message.Dispose();
            }
        }

        public static Task<Outcome> DischargeAsync(SenderLink coordinator, byte[] txnId, bool fail) =>
            SendCommandAsync(coordinator, new Discharge { TxnId = txnId, Fail = fail });

        public async Task<Outcome> SendTransactedAsync(string address, byte[] txnId, string body,
            string? messageId = null)
        {
            var link = GetSenderLink(address);
            var completion = new TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously);
            var message = new AmqpMessage
            {
                BodySection = new Data { Binary = Encoding.UTF8.GetBytes(body) }
            };
            if (messageId is not null)
            {
                message.Properties ??= new Properties();
                message.Properties.SetMessageId(messageId);
            }

            try
            {
                link.Send(message, new TransactionalState { TxnId = txnId },
                    (_, _, outcome, state) =>
                        ((TaskCompletionSource<Outcome>)state).TrySetResult(outcome), completion);
                return await completion.Task.WaitAsync(CallTimeout);
            }
            finally
            {
                message.Dispose();
            }
        }

        public async Task<ReceiverLink> AttachReceiverAsync(string address)
        {
            var attached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var link = new ReceiverLink(_session, $"receiver-{Guid.NewGuid():N}",
                new Attach { Source = new Source { Address = address }, Target = new Target() },
                (_, _) => attached.TrySetResult());
            _links.Add(link);
            await attached.Task.WaitAsync(CallTimeout);
            link.SetCredit(1, autoRestore: false);
            return link;
        }

        private SenderLink GetSenderLink(string address)
        {
            if (_senders.TryGetValue(address, out var existing))
            {
                return existing;
            }

            var link = new SenderLink(_session, $"transaction-{Guid.NewGuid():N}", address);
            _links.Add(link);
            _senders.Add(address, link);
            return link;
        }

        public void Dispose()
        {
            foreach (var link in _links)
            {
                try
                {
                    link.Close(TimeSpan.Zero);
                }
                catch
                {
                }
            }

            try
            {
                _session.Close(TimeSpan.Zero);
            }
            catch
            {
            }

            try
            {
                _connection.Close(TimeSpan.Zero);
            }
            catch
            {
            }
        }
    }
}
