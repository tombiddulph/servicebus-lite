using System.IO.Pipes;
using System.Runtime.CompilerServices;
using System.Text.Json;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;
using static ServiceBusLite.Fixtures.ManagementExamples;

namespace ServiceBusLite.Management.Tests;

public sealed class LocalManagementChannelTests
{
    private static string NewInstance() => $"lm-{Guid.NewGuid():N}"[..16];

    private static Task<LocalManagementServer> StartAsync(IManagementReader reader,
        string instance, int? maxOwnerLeases = null, TimeSpan? requestTimeout = null) =>
        LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader,
            MaxOwnerLeases = maxOwnerLeases ?? LocalManagementChannel.DefaultMaxOwnerLeases,
            RequestTimeout = requestTimeout ?? TimeSpan.FromSeconds(45)
        });

    private static Task<LocalManagementClient> ConnectAsync(string instance, TimeSpan? requestTimeout = null) =>
        LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            RequestTimeout = requestTimeout ?? TimeSpan.FromSeconds(45)
        });

    [Fact]
    public async Task Disabled_server_does_not_listen_or_publish_a_descriptor()
    {
        var instance = NewInstance();
        var options = new LocalManagementServerOptions { Instance = instance, Reader = new ManagementExamples() };
        await Assert.ThrowsAsync<InvalidOperationException>(() => LocalManagementServer.StartAsync(options));
        Assert.False(File.Exists(LocalManagementChannel.GetDescriptorPath(instance)));
    }

    [Fact]
    public async Task Handshake_requires_local_capability_version_and_fixed_descriptor()
    {
        var instance = NewInstance();
        var descriptorPath = LocalManagementChannel.GetDescriptorPath(instance);
        var server = await StartAsync(new ManagementExamples(), instance);
        try
        {
            Assert.True(File.Exists(descriptorPath));
            if (!OperatingSystem.IsWindows())
            {
                var mode = File.GetUnixFileMode(descriptorPath);
                Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, mode);
            }

            var second = await Assert.ThrowsAsync<InvalidOperationException>(
                () => StartAsync(new ManagementExamples(), instance));
            Assert.Contains("already running", second.Message, StringComparison.OrdinalIgnoreCase);

            var unauthorized = await Assert.ThrowsAsync<LocalChannelException>(() =>
                LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
                {
                    Instance = instance,
                    Capability = "not-the-capability"
                }));
            Assert.Equal(LocalChannelError.Unauthorized, unauthorized.Error);

            var mismatch = await Assert.ThrowsAsync<LocalChannelException>(() =>
                LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
                {
                    Instance = instance,
                    Capability = server.Capability,
                    ProtocolVersion = 99
                }));
            Assert.Equal(LocalChannelError.VersionMismatch, mismatch.Error);

            await using (var client = await ConnectAsync(instance))
            {
                Assert.Equal(LocalManagementCapabilities.Reader, client.Capabilities);
                Assert.True(client.IsConnected);
            }
        }
        finally
        {
            await server.DisposeAsync();
        }

        Assert.False(File.Exists(descriptorPath));
        var unavailable = await Assert.ThrowsAsync<LocalChannelException>(() => ConnectAsync(instance));
        Assert.Equal(LocalChannelError.Unavailable, unavailable.Error);
    }

    [Fact]
    public async Task Reads_round_trip_over_real_ipc_with_error_and_cancellation_mapping()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        var hugeSequence = 9_007_199_254_740_993L;
        services.Examples.Messages.Add(Example(Orders, hugeSequence));
        await using var server = await StartAsync(services, instance);
        await using var client = await ConnectAsync(instance);

        var broker = await client.GetBrokerAsync(default);
        Assert.True(broker.Ready);
        Assert.Equal("test", broker.Version);

        var entities = await client.ListEntitiesAsync(
            new EntityQuery(EntityKind.Queue, Search: "orders", Limit: 1, ExactName: true), default);
        Assert.Equal(Orders, Assert.Single(entities.Items).Id);
        Assert.True(services.LastEntityQuery?.ExactName);

        var counts = await client.GetCountsAsync(Orders, default);
        Assert.Equal(3, counts.Active);
        Assert.Equal(1, counts.DeadLetter);

        var messages = await client.ListMessagesAsync(new MessageQuery(Orders, Limit: 100), default);
        long[] expectedSequences = [42L, 45L, hugeSequence];
        long[] actualSequences = [.. messages.Items.Select(m => m.Key.SequenceNumber)];
        Assert.Equal(expectedSequences, actualSequences);

        var detail = await client.GetMessageAsync(new MessageKey(Orders, Subqueue.Main, hugeSequence), default);
        Assert.Equal(hugeSequence, detail.Summary.Key.SequenceNumber);
        Assert.Equal(services.PublicationId, detail.PublicationId);
        Assert.DoesNotContain("PublicationId", JsonSerializer.Serialize(detail), StringComparison.OrdinalIgnoreCase);
        Assert.Equal("""{"orderId":97}""", System.Text.Encoding.UTF8.GetString(detail.Body.Span));

        var search = await client.SearchMessagesAsync(new MessageSearchQuery(Orders, Subject: "created"), 0, default);
        Assert.Equal(3, search.Items.Count);

        var exported = await client.ExportSelectedAsync([messages.Items[0]], default);
        Assert.Empty(exported.StaleSequences);
        Assert.Contains("order-97", System.Text.Encoding.UTF8.GetString(exported.Json), StringComparison.Ordinal);

        services.Examples.Messages.RemoveAll(m => m.Summary.Key == new MessageKey(Orders, Subqueue.Main, 42));
        var missing = await Assert.ThrowsAsync<ManagementException>(
            () => client.GetMessageAsync(new MessageKey(Orders, Subqueue.Main, 42), default));
        Assert.Equal(ManagementError.NotFound, missing.Error);
        var staleExport = await client.ExportSelectedAsync([messages.Items[0]], default);
        Assert.Equal([42L], staleExport.StaleSequences);

        services.Examples.Entities[0] = services.Examples.Entities[0] with { Id = Orders with { InstanceId = Guid.NewGuid() } };
        var stale = await Assert.ThrowsAsync<ManagementException>(() => client.GetCountsAsync(Orders, default));
        Assert.Equal(ManagementError.StaleTarget, stale.Error);
        services.Examples.Entities[0] = services.Examples.Entities[0] with { Id = Orders };

        services.Examples.Failure = ManagementError.Busy;
        var busy = await Assert.ThrowsAsync<ManagementException>(() => client.GetBrokerAsync(default));
        Assert.Equal(ManagementError.Busy, busy.Error);
        services.Examples.Failure = ManagementError.Uncertain;
        var uncertain = await Assert.ThrowsAsync<ManagementException>(() => client.GetCountsAsync(Orders, default));
        Assert.Equal(ManagementError.Uncertain, uncertain.Error);
        services.Examples.Failure = null;

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => client.GetBrokerAsync(new CancellationToken(canceled: true)));
    }

    [Fact]
    public async Task Capability_negotiation_rejects_unavailable_commands()
    {
        var instance = NewInstance();
        await using var server = await StartAsync(new ManagementExamples(), instance);
        await using var client = await ConnectAsync(instance);
        Assert.Equal(LocalManagementCapabilities.Reader, client.Capabilities);
        await Assert.ThrowsAsync<NotSupportedException>(
            () => ((IMessageSender)client).SendAsync(new SendRequest(Orders, "body"u8.ToArray()), default));
        Assert.Throws<NotSupportedException>(() => ((IMetricReader)client).GetMetrics());
        Assert.Throws<NotSupportedException>(() => client.CreateSession());
        Assert.Throws<NotSupportedException>(() => client.CreateRemovalSession());
    }

    [Fact]
    public async Task Separate_commands_and_optional_read_contracts_round_trip()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        await using var server = await StartAsync(services, instance);
        await using var client = await ConnectAsync(instance);

        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.Sender));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.Redrive));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.RoutingPreview));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.Metrics));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.Activity));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.ActivityCapture));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.ConfigurationPreview));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.EntityManager));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.RuleManager));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.Receiver));
        Assert.True(client.Capabilities.HasFlag(LocalManagementCapabilities.Removal));

        services.Examples.Entities[0] = services.Examples.Entities[0] with { RequiresSession = true };
        var listed = await client.ListEntitiesAsync(
            new EntityQuery(EntityKind.Queue, Search: "orders", Limit: 1, ExactName: true), default);
        Assert.True(Assert.Single(listed.Items).RequiresSession);

        var send = await ((IMessageSender)client).SendAsync(
            new SendRequest(Orders, "hello"u8.ToArray(), MessageId: "m1", SessionId: "order-42",
                ReplyToSessionId: "reply-7"), default);
        Assert.Equal("m1", send.MessageId);
        var recorded = Assert.Single(services.Sends);
        Assert.Equal("hello"u8.ToArray(), recorded.Body.ToArray());
        Assert.Equal("order-42", recorded.SessionId);
        Assert.Equal("reply-7", recorded.ReplyToSessionId);

        await ((IMessageSender)client).CancelAsync(new MessageKey(Orders, Subqueue.Main, 7), default);
        Assert.Equal(7, Assert.Single(services.Cancels).SequenceNumber);

        var redrive = await client.RedriveAsync(new RedriveRequest(
            new MessageKey(Orders, Subqueue.Main, 42),
            new SendRequest(Orders, "move"u8.ToArray()), "orders"), default);
        Assert.Equal(99, redrive.SequenceNumber);
        Assert.Equal("orders", Assert.Single(services.Redrives).Confirmation);

        var routing = client.Preview(new SendRequest(Orders, "routing"u8.ToArray(), SessionId: "order-42",
            ReplyToSessionId: "reply-7"), default);
        Assert.Equal("all", Assert.Single(routing.Subscriptions).Name);
        Assert.False(routing.Recursive);
        Assert.Equal("order-42", services.LastPreviewRequest?.SessionId);
        Assert.Equal("reply-7", services.LastPreviewRequest?.ReplyToSessionId);

        var recursiveRouting = client.Preview(
            new SendRequest(Orders, "routing"u8.ToArray()),
            new RoutingPreviewOptions(Recursive: true, MaxDepth: 4),
            default);
        Assert.True(recursiveRouting.Recursive);
        Assert.Equal(4, services.LastPreviewOptions?.MaxDepth);
        Assert.Equal(2, recursiveRouting.Hops?.Count);
        Assert.Equal("depot-bristol", Assert.Single(recursiveRouting.FinalDeliveries!).Name);
        Assert.Equal("SET depot = 'bristol'", Assert.Single(Assert.Single(recursiveRouting.Subscriptions).Rules).Action);
        var invalidLimit = Assert.Throws<ManagementException>(() => client.Preview(
            new SendRequest(Orders, "routing"u8.ToArray()),
            new RoutingPreviewOptions(Recursive: true, MaxDepth: RoutingPreviewOptions.MaxAllowedDepth + 1),
            default));
        Assert.Equal(ManagementError.InvalidRequest, invalidLimit.Error);

        var metrics = ((IMetricReader)client).GetMetrics(15);
        Assert.Equal(1, Assert.Single(metrics.Samples).Entities![Orders].Gauges.Active);
        Assert.Equal(15, metrics.WindowMinutes);
        Assert.Equal(15, services.MetricsWindow);
        Assert.Equal(1, Assert.Single(metrics.Samples).Gauges.Active);

        var status = client.GetActivityStatus();
        client.SetCapture(true);
        client.SetBodyCapture(true);
        Assert.True(services.CaptureEnabled);
        Assert.True(services.BodyCaptureEnabled);
        Assert.Equal([1, 2, 3], client.ReadCapturedBody(status.BrokerInstanceId, 4));
        services.CapturedBody = null;
        Assert.Null(client.ReadCapturedBody(status.BrokerInstanceId, 4));
        var activityQuery = new ActivityQuery(status.BrokerInstanceId, 10, Entity: "orders", Result: "Published");
        var activity = client.ReadActivity(activityQuery);
        Assert.Equal(activityQuery, services.LastActivityQuery);
        Assert.Single(activity.Events);
        Assert.Single(client.GetConnections().Connections);
        client.ClearHistory();
        Assert.Equal(1, services.ClearHistoryCalls);

        Assert.Equal("orders", Assert.Single(client.ListDefinitions()).Name);
        Assert.Equal([1, 2, 3], client.Export(new ConfigurationTarget("orders", true)).Json);
        Assert.Equal("orders", services.LastExportTarget?.Name);
        Assert.Equal(["changed"], client.Compare(new byte[] { 1, 2 }));
        Assert.Equal(2, services.CompareBytes);

        IEntityManager entities = client;
        var queueTarget = new EntityTarget(EntityKind.Queue, "orders");
        Assert.Equal("v1", (await entities.GetAsync(queueTarget, default)).Version);
        Assert.Equal("v1", (await entities.CreateAsync(
            new CreateEntity(queueTarget, new EntitySettings(Status: "Active")), default)).Version);
        Assert.Equal("Active", services.LastSettings?.Value);
        Assert.Equal("v2", (await entities.UpdateAsync(
            new UpdateEntity(queueTarget, "v1", new EntitySettings(MaxDeliveryCount: 3)), default)).Version);
        await entities.DeleteAsync(new DeleteEntity(queueTarget, "v2", "orders"), default);

        IRuleManager rules = client;
        var subscription = new EntityTarget(EntityKind.Subscription, "all", "events");
        var rule = new RuleDefinition("r1", SqlFilter: "1=1");
        Assert.Equal("v1", (await rules.GetAsync(subscription, default)).Version);
        await rules.CreateAsync(new SaveRule(subscription, "v1", rule), default);
        await rules.UpdateAsync(new SaveRule(subscription, "v2", rule), default);
        await rules.DeleteAsync(new DeleteRule(subscription, "v3", "r1", "r1"), default);
        Assert.Equal(2, services.SaveRuleCalls);
        Assert.Equal(1, services.DeleteRuleCalls);
        var trial = rules.Simulate(rule, new Dictionary<string, JsonElement>
        {
            ["region"] = JsonSerializer.SerializeToElement("west")
        });
        Assert.True(trial.Matched);
        Assert.Equal("y", trial.Changes["x"].Value);

        var removal = client.CreateRemovalSession();
        var selection = new RemovalSelection(Orders, Subqueue.Main, [1, 2]);
        var review = removal.Preview(selection, default);
        Assert.Equal([1, 2], review.Eligible);
        var outcome = removal.Remove(new ConfirmRemoval(review.ReviewId, Orders, Subqueue.Main, "orders"), default);
        Assert.Equal([1], outcome.Removed);
        var redriveReview = removal.PreviewRedrive(new RemovalSelection(Orders, Subqueue.DeadLetter, [1, 2]), default);
        var progress = new List<RedriveResult>();
        var results = removal.Redrive(
            new ConfirmRemoval(redriveReview.ReviewId, Orders, Subqueue.DeadLetter, "orders"), default, progress.Add);
        Assert.Equal(2, results.Count);
        long[] progressSequences = [.. progress.Select(p => p.SequenceNumber)];
        Assert.Equal([1L, 2L], progressSequences);
        Assert.Equal(1, Assert.Single(services.RemovalSessions).RedriveCalls);
    }

    [Fact]
    public async Task Owner_session_is_scoped_cancellable_and_released_on_dispose()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        await using var server = await StartAsync(services, instance);
        await using var client = await ConnectAsync(instance);

        var session = client.CreateSession();
        var received = await session.ReceiveAsync(new ReceiveRequest(Orders, MaxMessages: 1), default);
        var handle = Assert.Single(received.Items).Handle;
        Assert.NotNull(handle);
        var first = Assert.Single(services.Sessions);
        Assert.False(first.IsDisposed);

        using (var cancellation = new CancellationTokenSource())
        {
            var wait = session.ReceiveAsync(new ReceiveRequest(Orders, MaxMessages: 1, WaitSeconds: 30),
                cancellation.Token);
            cancellation.CancelAfter(100);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
            await first.CancellationObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }

        var deferred = await session.ReceiveDeferredAsync(
            new DeferredRequest(Orders, [42, 45], Mode: DeliveryMode.ReceiveAndDelete, ConfirmDelete: true), default);
        Assert.Equal(2, deferred.Items.Count);
        Assert.All(deferred.Items, item => Assert.Null(item.Handle));
        var afterCancel = await session.ReceiveAsync(new ReceiveRequest(Orders), default);
        Assert.Single(afterCancel.Items);

        session.Dispose();
        await WaitUntilAsync(() => first.IsDisposed);
        Assert.Equal(0, first.HandleCount);

        using var secondSession = client.CreateSession();
        var stale = await secondSession.SettleAsync(
            new SettlementRequest(Orders, [handle.Value], SettlementAction.Complete), default);
        Assert.Equal(SettlementOutcome.LockLost, Assert.Single(stale).Outcome);
        Assert.Equal(2, services.Sessions.Count);
        var second = services.Sessions[1];
        secondSession.Dispose();
        await WaitUntilAsync(() => second.IsDisposed);
    }

    [Fact]
    public async Task Idle_connection_releases_its_receive_owner_without_another_handshake()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true, Instance = instance, Reader = services, IdleTimeout = TimeSpan.FromMilliseconds(500)
        });
        await using var client = await ConnectAsync(instance);
        using var session = client.CreateSession();
        await session.ReceiveAsync(new ReceiveRequest(Orders), default);
        var owner = Assert.Single(services.Sessions);
        await WaitUntilAsync(() => owner.IsDisposed);
        Assert.Equal(0, owner.HandleCount);
    }

    [Fact]
    public async Task Owner_lease_limit_rejects_a_second_connection()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        await using var server = await StartAsync(services, instance, maxOwnerLeases: 1);
        await using var first = await ConnectAsync(instance);
        var busy = await Assert.ThrowsAsync<LocalChannelException>(() => ConnectAsync(instance));
        Assert.Equal(LocalChannelError.Busy, busy.Error);
    }

    [Fact]
    public async Task Cancellation_stops_only_the_request_and_never_retries_automatically()
    {
        var instance = NewInstance();
        var services = new LocalTestServices { BlockSends = true };
        await using var server = await StartAsync(services, instance);
        await using var client = await ConnectAsync(instance);

        using var cancellation = new CancellationTokenSource();
        var pending = ((IMessageSender)client).SendAsync(
            new SendRequest(Orders, "first"u8.ToArray()), cancellation.Token);
        await services.SendEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
        await services.SendCancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Single(services.Sends);
        Assert.True(client.IsConnected);

        services.BlockSends = false;
        await ((IMessageSender)client).SendAsync(new SendRequest(Orders, "second"u8.ToArray()), default);
        Assert.Equal(2, services.Sends.Count);
    }

    [Fact]
    public async Task Bounded_payloads_are_validated_server_side_and_frame_limit_keeps_connection_alive()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        await using var server = await StartAsync(services, instance);
        await using var client = await ConnectAsync(instance);

        var send = await Assert.ThrowsAsync<ManagementException>(
            () => ((IMessageSender)client).SendAsync(new SendRequest(Orders, new byte[300 * 1024]), default));
        Assert.Equal(ManagementError.InvalidRequest, send.Error);
        Assert.Empty(services.Sends);

        var compare = Assert.Throws<ManagementException>(
            () => client.Compare(new byte[IConfigurationPreview.MaxBytes + 1]));
        Assert.Equal(ManagementError.InvalidRequest, compare.Error);
        Assert.Equal(0, services.CompareCalls);

        var metrics = Assert.Throws<ManagementException>(() => client.GetMetrics(2));
        Assert.Equal(ManagementError.InvalidRequest, metrics.Error);

        var search = await Assert.ThrowsAsync<ManagementException>(
            () => client.SearchMessagesAsync(new MessageSearchQuery(Orders), -1, default));
        Assert.Equal(ManagementError.InvalidRequest, search.Error);

        var session = client.CreateSession();
        var receive = await Assert.ThrowsAsync<ManagementException>(
            () => session.ReceiveAsync(new ReceiveRequest(Orders, MaxMessages: 101), default));
        Assert.Equal(ManagementError.InvalidRequest, receive.Error);
        session.Dispose();

        var tooLarge = await Assert.ThrowsAsync<LocalChannelException>(
            () => ((IMessageSender)client).SendAsync(new SendRequest(Orders, new byte[2 * 1024 * 1024]), default));
        Assert.Equal(LocalChannelError.FrameTooLarge, tooLarge.Error);
        Assert.True(client.IsConnected);
        Assert.True((await client.GetBrokerAsync(default)).Ready);
    }

    [Theory]
    [InlineData("server")]
    [InlineData("client")]
    [InlineData("peer")]
    public async Task Synchronous_metrics_handlers_remain_bounded_after_read_timeout_or_cancellation(string cause)
    {
        var instance = NewInstance();
        using var gate = new ManualResetEventSlim(false);
        var services = new LocalTestServices { MetricsGate = gate };
        var guard = TimeSpan.FromSeconds(8);
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true, Instance = instance, Reader = services, MaxConcurrentRequests = 1,
            RequestTimeout = TimeSpan.FromSeconds(cause == "server" ? 1 : 30)
        });
        await using var client = await ConnectAsync(instance, TimeSpan.FromSeconds(cause == "client" ? 1 : 30));
        using var cancellation = new CancellationTokenSource();
        try
        {
            var read = cause == "server"
                ? Task.Run(() => ((IMetricReader)client).GetMetrics(1))
                : client.GetMetricsAsync(1, cancellation.Token);
            await services.MetricsEntered.Task.WaitAsync(guard);
            if (cause == "peer")
            {
                cancellation.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read).WaitAsync(guard);
            }
            else
            {
                await Assert.ThrowsAsync<TimeoutException>(() => read).WaitAsync(guard);
            }

            var busy = await Assert.ThrowsAsync<ManagementException>(() => client.GetBrokerAsync(default))
                .WaitAsync(guard);
            Assert.Equal(ManagementError.Busy, busy.Error);
        }
        finally
        {
            gate.Set();
        }

        await services.MetricsExited.Task.WaitAsync(guard);
        await AssertRecoveredAsync(client);
    }

    [Theory]
    [InlineData("client", false)]
    [InlineData("server", true)]
    [InlineData("peer", false)]
    [InlineData("peer", true)]
    [InlineData("disconnect", true)]
    public async Task Cancelled_dispatch_holds_capacity_until_the_handler_exits(string cause, bool failLate)
    {
        var instance = NewInstance();
        var deadline = TimeSpan.FromSeconds(1);
        var guard = TimeSpan.FromSeconds(8);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var exited = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int active = 0, peak = 0;
        var services = new LocalTestServices
        {
            BeforeAcknowledgement = async () =>
            {
                var count = Interlocked.Increment(ref active);
                Interlocked.Exchange(ref peak, Math.Max(count, Volatile.Read(ref peak)));
                try
                {
                    // A second admission must be observable immediately, even on a broken server.
                    if (count == 1)
                    {
                        await release.Task;
                        if (failLate)
                        {
                            throw new InvalidOperationException("Late handler failure");
                        }
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref active);
                    exited.TrySetResult();
                }
            }
        };
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true, Instance = instance, Reader = services, MaxConcurrentRequests = 1,
            RequestTimeout = cause == "server" ? deadline : TimeSpan.FromSeconds(30)
        });
        await using var client = await ConnectAsync(instance, cause == "client" ? deadline : TimeSpan.FromSeconds(30));
        using var cancellation = new CancellationTokenSource();
        var request = new SendRequest(Orders, "one"u8.ToArray());
        try
        {
            var send = client.SendAsync(request, cancellation.Token);
            await services.SendEntered.Task.WaitAsync(guard);
            if (cause == "disconnect")
            {
                await client.DisposeAsync().AsTask().WaitAsync(guard);
                var disconnected = await Assert.ThrowsAsync<ManagementException>(() => send);
                Assert.Equal(ManagementError.Uncertain, disconnected.Error);
                await server.DisposeAsync().AsTask().WaitAsync(guard);
            }
            else if (cause == "peer")
            {
                cancellation.Cancel();
                var cancelled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => send).WaitAsync(guard);
                Assert.Equal(cancellation.Token, cancelled.CancellationToken);
            }
            else
            {
                var error = await Assert.ThrowsAsync<ManagementException>(() => send).WaitAsync(guard);
                Assert.Equal(ManagementError.Uncertain, error.Error);
            }

            await services.SendCancelled.Task.WaitAsync(guard);
            if (cause != "disconnect")
            {
                for (var i = 0; i < 2; i++)
                {
                    var busy = await Assert.ThrowsAsync<ManagementException>(() => client.SendAsync(request, default))
                        .WaitAsync(guard);
                    Assert.Equal(ManagementError.Busy, busy.Error);
                }
            }

            Assert.Equal(1, Volatile.Read(ref active));
            Assert.Equal(1, Volatile.Read(ref peak));
        }
        finally
        {
            release.TrySetResult();
        }

        await exited.Task.WaitAsync(guard);
        Assert.Single(services.Sends);
        if (cause != "disconnect")
        {
            await AssertRecoveredAsync(client);
        }
    }

    private static async Task AssertRecoveredAsync(LocalManagementClient client)
    {
        // Handler exit precedes dispatch serialization and removal from the admission table.
        using var recovery = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        while (true)
        {
            try
            {
                Assert.True((await client.GetBrokerAsync(recovery.Token)).Ready);
                return;
            }
            catch (ManagementException ex) when (ex.Error == ManagementError.Busy)
            {
                await Task.Delay(10, recovery.Token);
            }
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Constructor)]
    private static extern LocalManagementClient CreateConnectedClient(NamedPipeClientStream pipe,
        LocalManagementClientOptions options, LocalManagementCapabilities capabilities,
        int maxRequestBytes, int maxResponseBytes, int maxConcurrentRequests);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_writeLock")]
    private static extern ref SemaphoreSlim WriteLock(LocalManagementClient client);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_readLoop")]
    private static extern ref Task ReadLoop(LocalManagementClient client);

    [Fact]
    public async Task Fault_while_queued_prevents_transmission_even_when_pipe_remains_writable()
    {
        using var guard = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var name = LocalManagementChannel.GetPipeName(NewInstance());
        const PipeOptions options = PipeOptions.Asynchronous | PipeOptions.CurrentUserOnly;
        await using var peer = new NamedPipeServerStream(name, PipeDirection.InOut, 1,
            PipeTransmissionMode.Byte, options);
        await using var pipe = new NamedPipeClientStream(".", name, PipeDirection.InOut, options);
        var accept = peer.WaitForConnectionAsync(guard.Token);
        await pipe.ConnectAsync(guard.Token);
        await accept;

        // Bypass only the handshake so the peer can inject a malformed response and
        // inspect every byte sent afterwards, without racing a server dispatch task.
        await using var client = CreateConnectedClient(pipe, new LocalManagementClientOptions(),
            LocalManagementCapabilities.Sender, 65536, 65536, 2);
        var writer = WriteLock(client);
        await writer.WaitAsync(guard.Token);
        Task<SendResult> queued;
        try
        {
            var request = new SendRequest(Orders, "queued"u8.ToArray());
            using var caller = new CancellationTokenSource();
            var cancelled = client.SendAsync(request, caller.Token);
            caller.Cancel();
            var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled).WaitAsync(guard.Token);
            Assert.Equal(caller.Token, error.CancellationToken);
            Assert.True(client.IsConnected);

            queued = client.SendAsync(request, default);
            Assert.False(queued.IsCompleted);
            await peer.WriteAsync(new byte[4], guard.Token); // Invalid zero-length response.
            await ReadLoop(client).WaitAsync(guard.Token);
            Assert.False(client.IsConnected);
        }
        finally
        {
            writer.Release();
        }

        var unavailable = await Assert.ThrowsAsync<ManagementException>(() => queued).WaitAsync(guard.Token);
        Assert.Equal(ManagementError.Unavailable, unavailable.Error);
        await client.DisposeAsync();
        Assert.Equal(0, await peer.ReadAsync(new byte[1], guard.Token));
    }

    [Fact]
    public async Task Transport_loss_reports_uncertain_for_mutations_and_does_not_retry()
    {
        var instance = NewInstance();
        var services = new LocalTestServices { BlockSends = true };
        var server = await StartAsync(services, instance);
        try
        {
            var client = await ConnectAsync(instance);
            try
            {
                var pending = ((IMessageSender)client).SendAsync(new SendRequest(Orders, "one"u8.ToArray()), default);
                await services.SendEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await server.DisposeAsync();

                var uncertain = await Assert.ThrowsAsync<ManagementException>(() => pending);
                Assert.Equal(ManagementError.Uncertain, uncertain.Error);
                Assert.Single(services.Sends);
                Assert.False(client.IsConnected);
                var unavailable = await Assert.ThrowsAsync<ManagementException>(() => client.GetBrokerAsync(default));
                Assert.Equal(ManagementError.Unavailable, unavailable.Error);
            }
            finally
            {
                await client.DisposeAsync();
            }
        }
        finally
        {
            await server.DisposeAsync();
        }
    }

    [Theory]
    [InlineData("a")]
    [InlineData("bus-1")]
    [InlineData("0123456789abcdefABCDEF01")]
    public void ValidateInstance_accepts_valid_tokens_and_bounds_pipe_length(string instance)
    {
        Assert.Equal(instance, LocalManagementChannel.ValidateInstance(instance));
        var pipeName = LocalManagementChannel.GetPipeName(instance);
        Assert.StartsWith("sbl.mgmt.v1.", pipeName, StringComparison.Ordinal);
        Assert.True(pipeName.Length <= 36);
        var descriptorPath = LocalManagementChannel.GetDescriptorPath(instance);
        Assert.EndsWith($"management-v1.{instance}.json", descriptorPath, StringComparison.Ordinal);
        Assert.Equal(
            Path.GetDirectoryName(LocalManagementChannel.DescriptorPath),
            Path.GetDirectoryName(descriptorPath));
    }

    [Fact]
    public void ValidateInstance_null_returns_default_pipe_and_descriptor()
    {
        Assert.Null(LocalManagementChannel.ValidateInstance(null));
        Assert.Equal(LocalManagementChannel.PipeName, LocalManagementChannel.GetPipeName(null));
        Assert.Equal(LocalManagementChannel.DescriptorPath, LocalManagementChannel.GetDescriptorPath(null));
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("-a")]
    [InlineData("a-")]
    [InlineData("../x")]
    [InlineData("a.b")]
    [InlineData("a/b")]
    [InlineData("0123456789abcdefABCDEF012")]
    public void ValidateInstance_rejects_invalid_tokens(string instance)
    {
        var ex = Assert.Throws<ArgumentException>(() => LocalManagementChannel.ValidateInstance(instance));
        Assert.Equal("instance", ex.ParamName);
    }

    [Fact]
    public async Task Scoped_instances_run_concurrently_without_crosstalk()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var alphaId = $"alpha-{suffix}";
        var betaId = $"beta-{suffix}";
        var gammaId = $"gamma-{suffix}";
        var alphaServices = new InstanceReader(alphaId);
        var betaServices = new InstanceReader(betaId);
        var gammaServices = new InstanceReader(gammaId);

        var alphaDescriptor = LocalManagementChannel.GetDescriptorPath(alphaId);
        var betaDescriptor = LocalManagementChannel.GetDescriptorPath(betaId);
        var gammaDescriptor = LocalManagementChannel.GetDescriptorPath(gammaId);

        var alpha = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = alphaId,
            Reader = alphaServices
        });
        var beta = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = betaId,
            Reader = betaServices
        });
        var gamma = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = gammaId,
            Reader = gammaServices
        });

        try
        {
            Assert.True(File.Exists(alphaDescriptor));
            Assert.True(File.Exists(betaDescriptor));
            Assert.True(File.Exists(gammaDescriptor));

            var duplicate = await Assert.ThrowsAsync<InvalidOperationException>(() => LocalManagementServer.StartAsync(
                new LocalManagementServerOptions
                {
                    Enabled = true,
                    Instance = alphaId,
                    Reader = alphaServices
                }));
            Assert.Contains("already running", duplicate.Message, StringComparison.OrdinalIgnoreCase);

            var wrongCapability = await Assert.ThrowsAsync<LocalChannelException>(() =>
                LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
                {
                    Instance = alphaId,
                    Capability = beta.Capability
                }));
            Assert.Equal(LocalChannelError.Unauthorized, wrongCapability.Error);

            await using var alphaClient = await LocalManagementClient.ConnectAsync(
                new LocalManagementClientOptions { Instance = alphaId });
            await using var betaClient = await LocalManagementClient.ConnectAsync(
                new LocalManagementClientOptions { Instance = betaId });
            await using var gammaClient = await LocalManagementClient.ConnectAsync(
                new LocalManagementClientOptions { Instance = gammaId });

            Assert.Equal(alphaId, (await alphaClient.GetBrokerAsync(default)).Version);
            Assert.Equal(betaId, (await betaClient.GetBrokerAsync(default)).Version);
            Assert.Equal(gammaId, (await gammaClient.GetBrokerAsync(default)).Version);

            Assert.Equal($"queue-{alphaId}",
                Assert.Single((await alphaClient.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), default)).Items).Id.Name);
            Assert.Equal($"queue-{betaId}",
                Assert.Single((await betaClient.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), default)).Items).Id.Name);
            Assert.Equal($"queue-{gammaId}",
                Assert.Single((await gammaClient.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), default)).Items).Id.Name);

            await alpha.DisposeAsync();
            Assert.False(File.Exists(alphaDescriptor));
            Assert.True(File.Exists(betaDescriptor));
            Assert.True(File.Exists(gammaDescriptor));

            Assert.Equal(betaId, (await betaClient.GetBrokerAsync(default)).Version);
            Assert.Equal(gammaId, (await gammaClient.GetBrokerAsync(default)).Version);
        }
        finally
        {
            await alpha.DisposeAsync();
            await beta.DisposeAsync();
            await gamma.DisposeAsync();
        }

        Assert.False(File.Exists(alphaDescriptor));
        Assert.False(File.Exists(betaDescriptor));
        Assert.False(File.Exists(gammaDescriptor));
    }

    private sealed class InstanceReader(string tag) : IManagementReader
    {
        private readonly EntityId _queue = new(EntityKind.Queue, $"queue-{tag}", Guid.NewGuid());

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, tag, "in-memory", ManagementExamples.Now));

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(new EntityPage(
                query.Kind == EntityKind.Queue
                    ? [new EntitySummary(_queue, ConfigurationOwned: false, CanEdit: true, CanSend: true, CanReceive: true)]
                    : [],
                null));

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            Task.FromResult(new MessageCounts(0, 0, 0, 0, 0, ManagementExamples.Now));

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(new MessagePage([], null));

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
            throw new ManagementException(ManagementError.NotFound, "Not found.");
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Condition was not met in time.");
            }

            await Task.Delay(20);
        }
    }
}
