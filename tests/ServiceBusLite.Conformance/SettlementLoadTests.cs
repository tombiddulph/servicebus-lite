using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;
using Xunit.Abstractions;
using Xunit.Sdk;

namespace ServiceBusLite.Conformance;

/// <summary>
/// Exercises complete, abandon/redeliver, defer/retrieve and dead-letter/DLQ completion on four
/// independent queues and clients against both memory and SQLite stores. Receivers use one-minute
/// locks, zero prefetch, no lock auto-renewal and disabled retries. The concurrent workers contend
/// on the shared broker/store; each path asserts identity, delivery count, preserved message
/// properties, DLQ reason/description, lock freshness, unique settlement and an empty queue.
/// CI runs a bounded 10 cycles per queue. Set SBL_SETTLEMENT_STRESS=1 for the heavier 4 x 500
/// workload (8,000 settlements per store), bounded by cancellation, timing output and failure
/// diagnostics that keep payloads and lock tokens out of logs.
/// </summary>
public sealed class SettlementLoadTests(ITestOutputHelper output)
{
    private const int WorkerCount = 4;
    private const int BoundedCycles = 10;
    private const int StressCycles = 500;
    private const string ContentType = "application/cbor";
    private const string TraceParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
    private const string SettlementMarker = "original";
    private const string DeadLetterReason = "poison";
    private const string DeadLetterDescription = "details";
    private static readonly byte[] Payload = [42];
    private static readonly string[] Operations = ["complete", "abandon", "defer", "dead_letter"];
    private static readonly TimeSpan LockDuration = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan MinimumLockRemaining = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan ReceiveWait = TimeSpan.FromSeconds(10);

    private static bool Stress => Environment.GetEnvironmentVariable("SBL_SETTLEMENT_STRESS") == "1";
    private static int Cycles => Stress ? StressCycles : BoundedCycles;
    private static TimeSpan RunTimeout => Stress ? TimeSpan.FromMinutes(10) : TimeSpan.FromSeconds(60);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Settlement_paths_complete_under_competing_load_in_both_stores(bool sqlite)
    {
        var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-settlement-") : null;
        try
        {
            var path = sqlite ? Path.Combine(directory!.FullName, "broker.db") : null;
            var cycles = Cycles;
            using var store = new QueueMetadataStore(path);
            SeedQueues(store);
            var port = GetFreeLoopbackPort();
            using var host = new AmqpHost(port, store);
            host.Start();

            var elapsed = Stopwatch.StartNew();
            using var run = new CancellationTokenSource(RunTimeout);
            var failures = new ConcurrentQueue<Exception>();
            var workers = Enumerable.Range(0, WorkerCount)
                .Select(index => RunWorkerGuardedAsync(index, port, sqlite, cycles, run, failures))
                .ToArray();
            await Task.WhenAll(workers);

            if (failures.TryPeek(out var failure))
            {
                throw failure;
            }

            if (run.IsCancellationRequested)
            {
                throw new XunitException(
                    $"Settlement load cancelled after {elapsed.Elapsed.TotalSeconds:F1}s ({Mode(sqlite)} store, {WorkerCount} clients x {cycles} cycles).");
            }

            await AssertDrainedAsync(host);
            output.WriteLine(
                $"settlement {Mode(sqlite)}: {WorkerCount} clients x {cycles} cycles x {Operations.Length} paths, " +
                $"{WorkerCount * cycles * Operations.Length} messages, {elapsed.Elapsed.TotalSeconds:F1}s");
        }
        finally
        {
            directory?.Delete(recursive: true);
        }
    }

    private static async Task RunWorkerGuardedAsync(int index, int port, bool sqlite, int cycles,
        CancellationTokenSource run, ConcurrentQueue<Exception> failures)
    {
        try
        {
            await RunWorkerAsync(index, port, sqlite, cycles, run.Token);
        }
        catch (OperationCanceledException) when (run.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            failures.Enqueue(exception);
            run.Cancel();
        }
    }

    private static async Task RunWorkerAsync(int index, int port, bool sqlite, int cycles, CancellationToken ct)
    {
        var queueName = QueueName(index);
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender(queueName);
        await using var receiver = client.CreateReceiver(queueName, ReceiverOptions());
        await using var deadLetters = client.CreateReceiver(queueName, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            PrefetchCount = 0,
            SubQueue = SubQueue.DeadLetter
        });

        var settled = new HashSet<string>(StringComparer.Ordinal);
        for (int cycle = 0; cycle < cycles; cycle++)
        {
            foreach (string operation in Operations)
            {
                string messageId = $"{cycle}-{operation}";
                await RunOperationAsync(queueName, sqlite, cycle, operation, messageId, sender, receiver, deadLetters, ct);
                Assert.True(settled.Add(messageId), $"Duplicate settlement of message {messageId}.");
            }
        }

        Assert.Equal(cycles * Operations.Length, settled.Count);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
        Assert.Null(await deadLetters.PeekMessageAsync(cancellationToken: ct));
    }

    private static async Task RunOperationAsync(string queueName, bool sqlite, int cycle, string operation,
        string messageId, ServiceBusSender sender, ServiceBusReceiver receiver, ServiceBusReceiver deadLetters,
        CancellationToken ct)
    {
        var trace = new OperationTrace();
        var started = Stopwatch.GetTimestamp();
        try
        {
            trace.Stage = "send";
            await sender.SendMessageAsync(CreateMessage(messageId), ct);
            var incoming = await ReceiveMainAsync(receiver, messageId, 1, trace, "receive", ct);
            switch (operation)
            {
                case "complete":
                    trace.Stage = "complete";
                    AssertLockAlive(incoming.LockedUntil);
                    await receiver.CompleteMessageAsync(incoming, ct);
                    break;
                case "abandon":
                    trace.Stage = "abandon";
                    AssertLockAlive(incoming.LockedUntil);
                    await receiver.AbandonMessageAsync(incoming, SettlementProperties(), ct);
                    var redelivered = await ReceiveMainAsync(receiver, messageId, 2, trace, "redelivery", ct);
                    Assert.True(redelivered.SequenceNumber == incoming.SequenceNumber, "Abandon changed sequence number.");
                    Assert.True(!string.Equals(redelivered.LockToken, incoming.LockToken, StringComparison.Ordinal),
                        "Redelivery reused lock token.");
                    trace.Stage = "complete-redelivery";
                    AssertLockAlive(redelivered.LockedUntil);
                    await receiver.CompleteMessageAsync(redelivered, ct);
                    break;
                case "defer":
                    trace.Stage = "defer";
                    AssertLockAlive(incoming.LockedUntil);
                    await receiver.DeferMessageAsync(incoming, SettlementProperties(), ct);
                    trace.Stage = "retrieve-deferred";
                    var deferred = await receiver.ReceiveDeferredMessageAsync(incoming.SequenceNumber, ct) ?? throw new XunitException($"Deferred retrieval returned no message for sequence {incoming.SequenceNumber}.");
                    trace.Capture(deferred);
                    AssertDelivery(deferred, messageId, 2, expectDeadLetter: false);
                    Assert.True(deferred.SequenceNumber == incoming.SequenceNumber, "Deferred retrieval changed sequence number.");
                    Assert.True(!string.Equals(deferred.LockToken, incoming.LockToken, StringComparison.Ordinal),
                        "Deferred retrieval reused lock token.");
                    trace.Stage = "complete-deferred";
                    AssertLockAlive(deferred.LockedUntil);
                    await receiver.CompleteMessageAsync(deferred, ct);
                    break;
                case "dead_letter":
                    trace.Stage = "dead-letter";
                    AssertLockAlive(incoming.LockedUntil);
                    await receiver.DeadLetterMessageAsync(
                        incoming, SettlementProperties(), DeadLetterReason, DeadLetterDescription, ct);
                    var dead = await ReceiveAsync(deadLetters, messageId, 1, trace, "dlq-receive", ct);
                    Assert.True(dead.DeadLetterReason == DeadLetterReason, "DLQ reason changed.");
                    Assert.True(dead.DeadLetterErrorDescription == DeadLetterDescription, "DLQ description changed.");
                    trace.Stage = "complete-dlq";
                    AssertLockAlive(dead.LockedUntil);
                    await deadLetters.CompleteMessageAsync(dead, ct);
                    break;
                default:
                    throw new InvalidOperationException($"Unknown settlement operation {operation}.");
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            var elapsedMilliseconds = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            throw new XunitException(DescribeFailure(
                queueName, sqlite, cycle, operation, messageId, trace, elapsedMilliseconds, exception));
        }
    }

    private static async Task<ServiceBusReceivedMessage> ReceiveMainAsync(ServiceBusReceiver receiver,
        string messageId, int expectedDeliveryCount, OperationTrace trace, string stage, CancellationToken ct)
    {
        var message = await ReceiveAsync(receiver, messageId, expectedDeliveryCount, trace, stage, ct);
        Assert.True(message.DeadLetterReason is null && message.DeadLetterErrorDescription is null,
            "Main-queue delivery unexpectedly had dead-letter metadata.");
        return message;
    }

    private static async Task<ServiceBusReceivedMessage> ReceiveAsync(ServiceBusReceiver receiver,
        string messageId, int expectedDeliveryCount, OperationTrace trace, string stage, CancellationToken ct)
    {
        trace.Stage = stage;
        var message = await receiver.ReceiveMessageAsync(ReceiveWait, ct) ?? throw new XunitException($"No {stage} delivery.");
        trace.Capture(message);
        AssertDelivery(message, messageId, expectedDeliveryCount, expectDeadLetter: stage == "dlq-receive");
        return message;
    }

    private static void AssertDelivery(ServiceBusReceivedMessage message, string expectedMessageId,
        int expectedDeliveryCount, bool expectDeadLetter)
    {
        Assert.Equal(expectedMessageId, message.MessageId);
        Assert.Equal(expectedDeliveryCount, message.DeliveryCount);
        Assert.True(message.SequenceNumber > 0, "Delivery missing sequence number.");
        Assert.False(string.IsNullOrEmpty(message.LockToken), "Delivery missing lock token.");
        Assert.True(message.ContentType == ContentType, "Content type changed.");
        Assert.Equal(TraceParent, message.ApplicationProperties.GetValueOrDefault("traceparent"));
        Assert.Equal(SettlementMarker, message.ApplicationProperties.GetValueOrDefault("settlement-marker"));
        Assert.True(message.Body.ToArray().AsSpan().SequenceEqual(Payload), "Message payload changed.");
        AssertLockAlive(message.LockedUntil);
        if (!expectDeadLetter)
        {
            Assert.True(message.DeadLetterReason is null, "Unexpected dead-letter reason on main delivery.");
        }
    }

    private static void AssertLockAlive(DateTimeOffset lockedUntil)
    {
        var remaining = lockedUntil - DateTimeOffset.UtcNow;
        Assert.True(remaining > MinimumLockRemaining,
            $"Lock expires prematurely ({remaining.TotalSeconds:F1}s remaining).");
        Assert.True(remaining <= LockDuration + TimeSpan.FromSeconds(5),
            $"Lock exceeds the configured one minute ({remaining.TotalSeconds:F1}s remaining).");
    }

    private static async Task AssertDrainedAsync(AmqpHost host)
    {
        var reader = host.CreateManagementReader();
        var entities = (await reader.ListEntitiesAsync(new(EntityKind.Queue), CancellationToken.None)).Items;
        for (int index = 0; index < WorkerCount; index++)
        {
            var name = QueueName(index);
            var entity = entities.Single(item => item.Id.Name.Equals(name, StringComparison.OrdinalIgnoreCase));
            var counts = await reader.GetCountsAsync(entity.Id, CancellationToken.None);
            Assert.Equal(0, counts.Active);
            Assert.Equal(0, counts.Locked);
            Assert.Equal(0, counts.Deferred);
            Assert.Equal(0, counts.Scheduled);
            Assert.Equal(0, counts.DeadLetter);
        }
    }

    private static void SeedQueues(QueueMetadataStore store)
    {
        for (int index = 0; index < WorkerCount; index++)
        {
            var name = QueueName(index);
            Assert.True(store.TryAdd(new QueueMetadata(name, """
                <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                  <LockDuration>PT1M</LockDuration>
                  <MaxDeliveryCount>10</MaxDeliveryCount>
                  <DefaultMessageTimeToLive>PT1H</DefaultMessageTimeToLive>
                  <DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>
                </QueueDescription>
                """)), $"Could not create queue {name}.");
        }
    }

    private static ServiceBusMessage CreateMessage(string messageId)
    {
        var message = new ServiceBusMessage(Payload) { MessageId = messageId, ContentType = ContentType };
        message.ApplicationProperties["traceparent"] = TraceParent;
        message.ApplicationProperties["settlement-marker"] = SettlementMarker;
        return message;
    }

    private static Dictionary<string, object> SettlementProperties() => new() { ["settlement-test"] = "preserved" };

    private static ServiceBusReceiverOptions ReceiverOptions() => new()
    {
        ReceiveMode = ServiceBusReceiveMode.PeekLock,
        PrefetchCount = 0
    };

    private static ServiceBusClient CreateClient(int port) => new(ConnectionString(port), new ServiceBusClientOptions
    {
        RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
    });

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static string QueueName(int index) => $"settlement-{index}";

    private static string Mode(bool sqlite) => sqlite ? "sqlite" : "memory";

    private static string DescribeFailure(string queueName, bool sqlite, int cycle, string operation,
        string messageId, OperationTrace trace, double elapsedMilliseconds, Exception exception)
    {
        var reason = exception is ServiceBusException serviceBus ? $"({serviceBus.Reason})" : "";
        var detail = exception is XunitException ? $" detail={exception.Message}" : "";
        return $"Settlement load failed: store={Mode(sqlite)}, queue={queueName}, cycle={cycle}, operation={operation}, " +
            $"messageId={messageId}, stage={trace.Stage}, sequence={trace.SequenceNumber?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "-"}, " +
            $"deliveryCount={trace.DeliveryCount?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "-"}, deadLetterReason={trace.DeadLetterReason ?? "-"}, " +
            $"lockedUntil={trace.LockedUntil?.ToString("O") ?? "-"}, elapsedMs={elapsedMilliseconds:F1}, " +
            $"error={exception.GetType().Name}{reason}{detail}";
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class OperationTrace
    {
        public string Stage { get; set; } = "start";
        public long? SequenceNumber { get; private set; }
        public int? DeliveryCount { get; private set; }
        public DateTimeOffset? LockedUntil { get; private set; }
        public string? DeadLetterReason { get; private set; }

        public void Capture(ServiceBusReceivedMessage message)
        {
            SequenceNumber = message.SequenceNumber;
            DeliveryCount = message.DeliveryCount;
            LockedUntil = message.LockedUntil;
            DeadLetterReason = message.DeadLetterReason;
        }
    }
}
