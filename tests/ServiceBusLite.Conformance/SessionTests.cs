using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance;

[Collection("sessions")]
public sealed class SessionTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Reopening_receiver_waits_for_previous_session_end_behind_transfer()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("held"), ct);
        await using var first = client.CreateReceiver("orders");
        await using var next = client.CreateReceiver("orders");

        // The SDK and broker share the logger. The transfer callback runs after
        // the write, and the broker may send END from another thread.
        var listener = Microsoft.Azure.Amqp.AmqpTrace.FrameLogger;
        using var resume = new ManualResetEventSlim();
        int heldChannel = -1;
        int endsWritten = 0;
        var paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var overtookEnd = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            Microsoft.Azure.Amqp.AmqpTrace.FrameLogger = frame =>
            {
                var separator = frame.IndexOf('|');
                if (separator < 0 || frame.Length < separator + 6 ||
                    !int.TryParse(frame.AsSpan(separator + 3, 2), System.Globalization.NumberStyles.HexNumber,
                        System.Globalization.CultureInfo.InvariantCulture, out var channel))
                {
                    return;
                }

                var command = frame.AsSpan(separator + 6);
                var sending = frame.Contains(" SEND FRM(", StringComparison.Ordinal);
                // Channel zero carries CBS exchanges for the SDK connection.
                if (sending && channel != 0 && command.StartsWith("transfer", StringComparison.OrdinalIgnoreCase) &&
                    Interlocked.CompareExchange(ref heldChannel, channel, -1) == -1)
                {
                    paused.SetResult();
                    resume.Wait(CallTimeout);
                }
                if (channel != Volatile.Read(ref heldChannel))
                {
                    return;
                }

                if (sending && command.StartsWith("end", StringComparison.OrdinalIgnoreCase))
                {
                    Interlocked.Increment(ref endsWritten);
                    ending.TrySetResult();
                }

                if (Volatile.Read(ref endsWritten) < 2 && sending && command.StartsWith("begin", StringComparison.OrdinalIgnoreCase) &&
                    frame.Contains("remote-channel", StringComparison.Ordinal))
                {
                    overtookEnd.TrySetResult();
                }
            };
            Assert.NotNull(await first.ReceiveMessageAsync(CallTimeout, ct));
            await paused.Task.WaitAsync(ct);
            var closing = first.CloseAsync(ct);
            await ending.Task.WaitAsync(ct);
            var receive = next.ReceiveMessageAsync(CallTimeout, ct);
            // Give a pipelined BEGIN the opportunity to overtake the blocked END.
            await Task.WhenAny(overtookEnd.Task, Task.Delay(250, ct));
            resume.Set();
            await closing;
            var message = await receive;
            Assert.False(overtookEnd.Task.IsCompleted, "Channel reused before END was written.");
            Assert.NotNull(message);
            Assert.Equal("held", message.Body.ToString());
            Assert.Equal(2, message.DeliveryCount);
            await next.CompleteMessageAsync(message, ct);
        }
        finally
        {
            resume.Set();
            Microsoft.Azure.Amqp.AmqpTrace.FrameLogger = listener;
        }
    }

    [Fact]
    public async Task Session_queue_orders_delivery_and_supports_state_renewal_and_exclusivity()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var admin = Admin(http.Port);
        await admin.CreateQueueAsync(new CreateQueueOptions("sessions")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30)
        }, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("sessions");
        await sender.SendMessageAsync(new ServiceBusMessage("b1") { SessionId = "beta" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("a1") { SessionId = "alpha" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("b2") { SessionId = "beta" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("a2") { SessionId = "alpha" }, ct);

        var listed = new List<string>();
        await foreach (var id in client.GetMessageSessionsAsync("sessions", ct))
        {
            listed.Add(id);
        }

        Assert.Equal(["alpha", "beta"], listed);

        await using var alpha = await client.AcceptSessionAsync("sessions", "alpha", cancellationToken: ct);
        Assert.Equal("alpha", alpha.SessionId);
        Assert.True(alpha.SessionLockedUntil > DateTimeOffset.UtcNow);
        var peeked = await alpha.PeekMessageAsync(cancellationToken: ct);
        Assert.NotNull(peeked);
        Assert.Equal("a1", peeked.Body.ToString());

        var first = await alpha.ReceiveMessageAsync(CallTimeout, ct);
        var second = await alpha.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(first);
        Assert.NotNull(second);
        Assert.Equal("a1", first.Body.ToString());
        Assert.Equal("a2", second.Body.ToString());
        Assert.Equal("alpha", first.SessionId);
        Assert.Equal("alpha", second.SessionId);
        await alpha.CompleteMessageAsync(first, ct);
        await alpha.CompleteMessageAsync(second, ct);

        Assert.Null(await alpha.GetSessionStateAsync(ct));
        await alpha.SetSessionStateAsync(new BinaryData("cursor-2"), ct);
        Assert.Equal("cursor-2", (await alpha.GetSessionStateAsync(ct))!.ToString());

        var beforeRenew = alpha.SessionLockedUntil;
        await alpha.RenewSessionLockAsync(ct);
        Assert.True(alpha.SessionLockedUntil > beforeRenew);

        var conflict = await Assert.ThrowsAsync<ServiceBusException>(() =>
            client.AcceptSessionAsync("sessions", "alpha", cancellationToken: ct));
        Assert.Equal(ServiceBusFailureReason.SessionCannotBeLocked, conflict.Reason);

        await using var beta = await client.AcceptNextSessionAsync("sessions", cancellationToken: ct);
        Assert.Equal("beta", beta.SessionId);
        var betaPeek = await beta.PeekMessageAsync(cancellationToken: ct);
        Assert.NotNull(betaPeek);
        Assert.Equal("b1", betaPeek.Body.ToString());
        var firstBeta = await beta.ReceiveMessageAsync(CallTimeout, ct);
        var secondBeta = await beta.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(firstBeta);
        Assert.NotNull(secondBeta);
        Assert.Equal("b1", firstBeta.Body.ToString());
        Assert.Equal("b2", secondBeta.Body.ToString());
        await beta.CompleteMessageAsync(firstBeta, ct);
        await beta.CompleteMessageAsync(secondBeta, ct);

        await alpha.CloseAsync(ct);
        await using var resumed = await client.AcceptSessionAsync("sessions", "alpha", cancellationToken: ct);
        Assert.Equal("alpha", resumed.SessionId);
        Assert.Equal("cursor-2", (await resumed.GetSessionStateAsync(ct))!.ToString());
        Assert.Null(await resumed.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Fact]
    public async Task Session_lock_expiry_loses_lease_and_disconnect_releases_it()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var admin = Admin(http.Port);
        await admin.CreateQueueAsync(new CreateQueueOptions("short-sessions")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(2)
        }, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("short-sessions");
        await sender.SendMessageAsync(new ServiceBusMessage("one") { SessionId = "s1" }, ct);

        await using (var expired = await client.AcceptSessionAsync("short-sessions", "s1", cancellationToken: ct))
        {
            var held = await expired.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(held);
            Assert.Equal(1, held.DeliveryCount);
            await Task.Delay(TimeSpan.FromMilliseconds(2300), ct);
            var lost = await Assert.ThrowsAsync<ServiceBusException>(() => expired.RenewSessionLockAsync(ct));
            Assert.Equal(ServiceBusFailureReason.SessionLockLost, lost.Reason);
        }

        await using var reacquired = await client.AcceptSessionAsync("short-sessions", "s1", cancellationToken: ct);
        var redelivered = await reacquired.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(redelivered);
        Assert.Equal("one", redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);

        // Closing without settling releases the session immediately and returns the held message.
        await reacquired.CloseAsync(ct);
        await using var afterDisconnect = await client.AcceptSessionAsync("short-sessions", "s1", cancellationToken: ct);
        Assert.Equal("s1", afterDisconnect.SessionId);
        var released = await afterDisconnect.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(released);
        Assert.Equal("one", released.Body.ToString());
        Assert.Equal(3, released.DeliveryCount);
        await afterDisconnect.CompleteMessageAsync(released, ct);
        Assert.Null(await afterDisconnect.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Fact]
    public async Task Session_subscription_orders_messages_sent_to_a_topic()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var admin = Admin(http.Port);
        await admin.CreateTopicAsync("events", ct);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("events", "ordered")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30)
        }, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("events");
        await sender.SendMessageAsync(new ServiceBusMessage("e1") { SessionId = "thread" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("other") { SessionId = "other-thread" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("e2") { SessionId = "thread" }, ct);

        await using var receiver = await client.AcceptSessionAsync("events", "ordered", "thread", cancellationToken: ct);
        Assert.Equal("thread", receiver.SessionId);
        var first = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        var second = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(first);
        Assert.NotNull(second);
        Assert.Equal("e1", first.Body.ToString());
        Assert.Equal("e2", second.Body.ToString());
        await receiver.CompleteMessageAsync(first, ct);
        await receiver.CompleteMessageAsync(second, ct);
        await receiver.SetSessionStateAsync(new BinaryData("subscription-state"), ct);
        Assert.Equal("subscription-state", (await receiver.GetSessionStateAsync(ct))!.ToString());
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Fact]
    public async Task Session_deferred_retrieval_is_cross_session_isolated_and_completes_via_management()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await Admin(http.Port).CreateQueueAsync(new CreateQueueOptions("deferred-sessions")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30)
        }, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("deferred-sessions");
        await sender.SendMessageAsync(new ServiceBusMessage("a1") { SessionId = "alpha" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("b1") { SessionId = "beta" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("a2") { SessionId = "alpha" }, ct);

        await using var alpha = await client.AcceptSessionAsync("deferred-sessions", "alpha", cancellationToken: ct);
        var alphaFirst = await alpha.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(alphaFirst);
        await alpha.DeferMessageAsync(alphaFirst, cancellationToken: ct);

        await using var beta = await client.AcceptSessionAsync("deferred-sessions", "beta", cancellationToken: ct);
        var betaFirst = await beta.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(betaFirst);
        await beta.DeferMessageAsync(betaFirst, cancellationToken: ct);

        var cross = await Assert.ThrowsAsync<ServiceBusException>(() =>
            beta.ReceiveDeferredMessageAsync(alphaFirst.SequenceNumber, ct));
        Assert.Equal(ServiceBusFailureReason.MessageNotFound, cross.Reason);
        var betaPeek = await beta.PeekMessageAsync(cancellationToken: ct);
        Assert.NotNull(betaPeek);
        Assert.Equal(betaFirst.SequenceNumber, betaPeek.SequenceNumber);
        Assert.Equal(ServiceBusMessageState.Deferred, betaPeek.State);

        var betaDeferred = await beta.ReceiveDeferredMessageAsync(betaFirst.SequenceNumber, ct);
        Assert.NotNull(betaDeferred);
        Assert.Equal("b1", betaDeferred.Body.ToString());
        Assert.Equal(ServiceBusMessageState.Deferred, betaDeferred.State);
        await beta.CompleteMessageAsync(betaDeferred, ct);

        var alphaDeferred = await alpha.ReceiveDeferredMessageAsync(alphaFirst.SequenceNumber, ct);
        Assert.NotNull(alphaDeferred);
        Assert.Equal("a1", alphaDeferred.Body.ToString());
        Assert.Equal(ServiceBusMessageState.Deferred, alphaDeferred.State);
        await alpha.CompleteMessageAsync(alphaDeferred, ct);
        var alphaSecond = await alpha.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(alphaSecond);
        Assert.Equal("a2", alphaSecond.Body.ToString());
        await alpha.CompleteMessageAsync(alphaSecond, ct);
        Assert.Null(await alpha.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Fact]
    public async Task Session_management_operations_report_session_lock_loss_after_expiry()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        await Admin(http.Port).CreateQueueAsync(new CreateQueueOptions("expired-management")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(2)
        }, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("expired-management");
        await sender.SendMessageAsync(new ServiceBusMessage("held") { SessionId = "s1" }, ct);

        await using var expired = await client.AcceptSessionAsync("expired-management", "s1", cancellationToken: ct);
        var held = await expired.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(held);
        await expired.DeferMessageAsync(held, cancellationToken: ct);
        var deferred = await expired.ReceiveDeferredMessageAsync(held.SequenceNumber, ct);
        Assert.NotNull(deferred);
        Assert.Equal("held", deferred.Body.ToString());

        await Task.Delay(TimeSpan.FromMilliseconds(2300), ct);
        var peek = await Assert.ThrowsAsync<ServiceBusException>(() => expired.PeekMessageAsync(cancellationToken: ct));
        Assert.Equal(ServiceBusFailureReason.SessionLockLost, peek.Reason);
        var retrieve = await Assert.ThrowsAsync<ServiceBusException>(() =>
            expired.ReceiveDeferredMessageAsync(held.SequenceNumber, ct));
        Assert.Equal(ServiceBusFailureReason.SessionLockLost, retrieve.Reason);
        var settle = await Assert.ThrowsAsync<ServiceBusException>(() =>
            expired.CompleteMessageAsync(deferred, ct));
        Assert.Equal(ServiceBusFailureReason.SessionLockLost, settle.Reason);
    }

    [Fact]
    public async Task Session_duplicate_detection_is_entity_wide_and_persists_after_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-session-dedup-");
        try
        {
            var database = Path.Combine(directory.FullName, "broker.db");
            const string config = """
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"dedup-sessions","Properties":{
                    "RequiresSession":true,
                    "RequiresDuplicateDetection":true,
                    "DuplicateDetectionHistoryTimeWindow":"PT5M",
                    "LockDuration":"PT30S"
                  }}
                ]}]}}
                """;
            var port = GetFreeLoopbackPort();
            using (var store = new QueueMetadataStore(database))
            {
                store.SeedQueues(ConfigJsonParser.Parse(config), _ => Assert.Fail("Unexpected warning."));
                using var host = new AmqpHost(port, store);
                host.Start();
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var ct = timeout.Token;
                await using var client = CreateClient(port);
                await using var sender = client.CreateSender("dedup-sessions");
                await sender.SendMessageAsync(new ServiceBusMessage("first")
                {
                    MessageId = "shared",
                    SessionId = "alpha"
                }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("duplicate-cross-session")
                {
                    MessageId = "shared",
                    SessionId = "beta"
                }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("beta-first")
                {
                    MessageId = "beta-1",
                    SessionId = "beta"
                }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("alpha-second")
                {
                    MessageId = "alpha-2",
                    SessionId = "alpha"
                }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("duplicate-same-session")
                {
                    MessageId = "beta-1",
                    SessionId = "beta"
                }, ct);

                await using var alpha = await client.AcceptSessionAsync("dedup-sessions", "alpha", cancellationToken: ct);
                var alphaFirst = await alpha.ReceiveMessageAsync(CallTimeout, ct);
                var alphaSecond = await alpha.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(alphaFirst);
                Assert.NotNull(alphaSecond);
                Assert.Equal(["first", "alpha-second"],
                    [alphaFirst.Body.ToString(), alphaSecond.Body.ToString()]);
                await alpha.CompleteMessageAsync(alphaFirst, ct);
                await alpha.CompleteMessageAsync(alphaSecond, ct);
                Assert.Null(await alpha.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

                await using var beta = await client.AcceptSessionAsync("dedup-sessions", "beta", cancellationToken: ct);
                var betaFirst = await beta.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(betaFirst);
                Assert.Equal("beta-first", betaFirst.Body.ToString());
                await beta.CompleteMessageAsync(betaFirst, ct);
                Assert.Null(await beta.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            }

            var reopenedPort = GetFreeLoopbackPort();
            using (var store = new QueueMetadataStore(database))
            {
                store.SeedQueues(ConfigJsonParser.Parse(config), _ => Assert.Fail("Unexpected warning."));
                using var host = new AmqpHost(reopenedPort, store);
                host.Start();
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var ct = timeout.Token;
                await using var client = CreateClient(reopenedPort);
                await using var sender = client.CreateSender("dedup-sessions");
                await sender.SendMessageAsync(new ServiceBusMessage("duplicate-after-restart")
                {
                    MessageId = "shared",
                    SessionId = "gamma"
                }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("gamma-first")
                {
                    MessageId = "gamma-1",
                    SessionId = "gamma"
                }, ct);

                await using var gamma = await client.AcceptSessionAsync("dedup-sessions", "gamma", cancellationToken: ct);
                var only = await gamma.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(only);
                Assert.Equal("gamma-first", only.Body.ToString());
                await gamma.CompleteMessageAsync(only, ct);
                Assert.Null(await gamma.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Session_topic_subscription_shares_topic_duplicate_detection_across_sessions()
    {
        var config = ConfigJsonParser.Parse("""
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Topics": [{
                    "Name": "session-dedup-events",
                    "Properties": {
                      "RequiresDuplicateDetection": true,
                      "DuplicateDetectionHistoryTimeWindow": "PT5M"
                    },
                    "Subscriptions": [{
                      "Name": "ordered",
                      "Properties": { "RequiresSession": true, "LockDuration": "PT30S" }
                    }]
                  }]
                }]
              }
            }
            """);
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.AddTopic(config.Topics.Single());
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("session-dedup-events");
        await sender.SendMessageAsync(new ServiceBusMessage("first")
        {
            MessageId = "topic-shared",
            SessionId = "thread-a"
        }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("duplicate-cross-session")
        {
            MessageId = "topic-shared",
            SessionId = "thread-b"
        }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("second")
        {
            MessageId = "topic-other",
            SessionId = "thread-b"
        }, ct);

        await using var alpha = await client.AcceptSessionAsync(
            "session-dedup-events", "ordered", "thread-a", cancellationToken: ct);
        var first = await alpha.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(first);
        Assert.Equal("first", first.Body.ToString());
        await alpha.CompleteMessageAsync(first, ct);
        Assert.Null(await alpha.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await using var beta = await client.AcceptSessionAsync(
            "session-dedup-events", "ordered", "thread-b", cancellationToken: ct);
        var second = await beta.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(second);
        Assert.Equal("second", second.Body.ToString());
        await beta.CompleteMessageAsync(second, ct);
        Assert.Null(await beta.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [Fact]
    public async Task Session_messages_and_state_survive_sqlite_reopen()
    {
        var directory = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        var database = Path.Combine(directory, "sessions.db");
        var port = GetFreeLoopbackPort();
        try
        {
            long sequenceNumber;
            using (var store = new QueueMetadataStore(database))
            using (var host = new AmqpHost(port, store))
            await using (var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady))
            {
                host.Start();
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var ct = timeout.Token;
                await Admin(http.Port).CreateQueueAsync(new CreateQueueOptions("durable-sessions")
                {
                    RequiresSession = true,
                    LockDuration = TimeSpan.FromSeconds(30)
                }, ct);
                await using var client = CreateClient(port);
                await using var sender = client.CreateSender("durable-sessions");
                await sender.SendMessageAsync(new ServiceBusMessage("m1") { SessionId = "durable" }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("m2") { SessionId = "durable" }, ct);
                await using var receiver = await client.AcceptSessionAsync("durable-sessions", "durable", cancellationToken: ct);
                var first = await receiver.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(first);
                sequenceNumber = first.SequenceNumber;
                await receiver.CompleteMessageAsync(first, ct);
                await receiver.SetSessionStateAsync(new BinaryData("durable-state"), ct);
                await receiver.CloseAsync(ct);
            }

            var reopenedPort = GetFreeLoopbackPort();
            using (var store = new QueueMetadataStore(database))
            using (var host = new AmqpHost(reopenedPort, store))
            {
                host.Start();
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var ct = timeout.Token;
                await using var client = CreateClient(reopenedPort);
                await using var receiver = await client.AcceptSessionAsync("durable-sessions", "durable", cancellationToken: ct);
                Assert.Equal("durable-state", (await receiver.GetSessionStateAsync(ct))!.ToString());
                var remaining = await receiver.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(remaining);
                Assert.Equal("m2", remaining.Body.ToString());
                Assert.Equal("durable", remaining.SessionId);
                Assert.True(remaining.SequenceNumber > sequenceNumber);
                await receiver.CompleteMessageAsync(remaining, ct);
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public async Task Session_rejects_messages_without_session_id_and_accept_next_times_out()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = timeout.Token;
        await Admin(http.Port).CreateQueueAsync(new CreateQueueOptions("session-required")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30)
        }, ct);

        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(1) }
            });
        await using var sender = client.CreateSender("session-required");
        await Assert.ThrowsAsync<ServiceBusException>(() =>
            sender.SendMessageAsync(new ServiceBusMessage("missing-session"), ct));
        var missing = await Assert.ThrowsAsync<ServiceBusException>(() =>
            client.AcceptNextSessionAsync("session-required", cancellationToken: ct));
        Assert.Equal(ServiceBusFailureReason.ServiceTimeout, missing.Reason);
    }

    [Fact]
    public async Task Session_processor_renews_leases_during_a_handler_longer_than_the_lock_duration()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var admin = Admin(http.Port);
        await admin.CreateQueueAsync(new CreateQueueOptions("processor-sessions")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(2)
        }, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("processor-sessions");
        var errors = new ConcurrentQueue<Exception>();
        var handled = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var processor = client.CreateSessionProcessor("processor-sessions", new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = 1,
            MaxConcurrentCallsPerSession = 1,
            AutoCompleteMessages = true,
            MaxAutoLockRenewalDuration = TimeSpan.FromSeconds(20),
            SessionIdleTimeout = TimeSpan.FromSeconds(10)
        });
        processor.ProcessMessageAsync += async args =>
        {
            await Task.Delay(TimeSpan.FromSeconds(5), args.CancellationToken);
            Assert.Equal("renew-session", args.SessionId);
            Assert.Equal("renew-me", args.Message.Body.ToString());
            handled.TrySetResult(args.Message.Body.ToString());
        };
        processor.ProcessErrorAsync += args =>
        {
            errors.Enqueue(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(ct);
        try
        {
            await sender.SendMessageAsync(new ServiceBusMessage("renew-me") { SessionId = "renew-session" }, ct);
            Assert.Equal("renew-me", await handled.Task.WaitAsync(ct));
        }
        finally
        {
            using var stopTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await processor.StopProcessingAsync(stopTimeout.Token);
            await processor.CloseAsync(stopTimeout.Token);
        }

        Assert.Empty(errors);
        await using var receiver = await AcceptWhenReleasedAsync(client, "processor-sessions", "renew-session", ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    [OptInLongSessionFact]
    public async Task Official_sdk_session_processor_completes_after_handler_longer_than_five_minutes()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        var ct = timeout.Token;
        var admin = Admin(http.Port);
        await admin.CreateQueueAsync(new CreateQueueOptions("long-sessions")
        {
            RequiresSession = true,
            LockDuration = TimeSpan.FromSeconds(30)
        }, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("long-sessions");
        var errors = new ConcurrentQueue<Exception>();
        var handled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var processor = client.CreateSessionProcessor("long-sessions", new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = 1,
            MaxConcurrentCallsPerSession = 1,
            AutoCompleteMessages = true,
            MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(7),
            SessionIdleTimeout = TimeSpan.FromSeconds(10)
        });
        processor.ProcessMessageAsync += async args =>
        {
            await Task.Delay(TimeSpan.FromMinutes(5) + TimeSpan.FromSeconds(5), args.CancellationToken);
            handled.TrySetResult();
        };
        processor.ProcessErrorAsync += args =>
        {
            errors.Enqueue(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(ct);
        try
        {
            await sender.SendMessageAsync(new ServiceBusMessage("long-handler") { SessionId = "long-session" }, ct);
            await handled.Task.WaitAsync(ct);
        }
        finally
        {
            using var stopTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await processor.StopProcessingAsync(stopTimeout.Token);
            await processor.CloseAsync(stopTimeout.Token);
        }

        Assert.Empty(errors);
        await using var receiver = await client.AcceptSessionAsync("long-sessions", "long-session", cancellationToken: ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
    }

    private static async Task<ServiceBusSessionReceiver> AcceptWhenReleasedAsync(
        ServiceBusClient client, string queue, string sessionId, CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (true)
        {
            try
            {
                return await client.AcceptSessionAsync(queue, sessionId, cancellationToken: cancellationToken);
            }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.SessionCannotBeLocked &&
                                                 DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(50, cancellationToken);
            }
        }
    }

    private static ServiceBusAdministrationClient Admin(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions { Retry = { MaxRetries = 0, NetworkTimeout = CallTimeout } });

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}


[CollectionDefinition("sessions", DisableParallelization = true)]
public sealed class SessionTestCollectionDefinition;

public sealed class OptInLongSessionFactAttribute : FactAttribute
{
    public OptInLongSessionFactAttribute()
    {
        if (!string.Equals(
                Environment.GetEnvironmentVariable("SERVICEBUSLITE_SESSION_LONG_RUNNING"),
                "YES",
                StringComparison.Ordinal))
        {
            Skip = "Set SERVICEBUSLITE_SESSION_LONG_RUNNING=YES to run the elapsed-time session handler check.";
        }
    }
}
