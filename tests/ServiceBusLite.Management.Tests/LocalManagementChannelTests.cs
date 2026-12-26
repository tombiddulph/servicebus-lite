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
        string? instance = null, int? maxOwnerLeases = null, TimeSpan? requestTimeout = null) =>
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
        var options = new LocalManagementServerOptions { Reader = new ManagementExamples() };
        await Assert.ThrowsAsync<InvalidOperationException>(() => LocalManagementServer.StartAsync(options));
        Assert.False(File.Exists(LocalManagementChannel.DescriptorPath));
    }

    [Fact]
    public async Task Handshake_requires_local_capability_version_and_fixed_descriptor()
    {
        var server = await StartAsync(new ManagementExamples());
        try
        {
            Assert.True(File.Exists(LocalManagementChannel.DescriptorPath));
            if (!OperatingSystem.IsWindows())
            {
                var mode = File.GetUnixFileMode(LocalManagementChannel.DescriptorPath);
                Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, mode);
            }

            var second = await Assert.ThrowsAsync<InvalidOperationException>(
                () => StartAsync(new ManagementExamples()));
            Assert.Contains("already running", second.Message, StringComparison.OrdinalIgnoreCase);

            var unauthorized = await Assert.ThrowsAsync<LocalChannelException>(() =>
                LocalManagementClient.ConnectAsync(new LocalManagementClientOptions { Capability = "not-the-capability" }));
            Assert.Equal(LocalChannelError.Unauthorized, unauthorized.Error);

            var mismatch = await Assert.ThrowsAsync<LocalChannelException>(() =>
                LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
                {
                    Capability = server.Capability,
                    ProtocolVersion = 99
                }));
            Assert.Equal(LocalChannelError.VersionMismatch, mismatch.Error);

            await using (var client = await LocalManagementClient.ConnectAsync())
            {
                Assert.Equal(LocalManagementCapabilities.Reader, client.Capabilities);
                Assert.True(client.IsConnected);
            }
        }
        finally
        {
            await server.DisposeAsync();
        }

        Assert.False(File.Exists(LocalManagementChannel.DescriptorPath));
        var unavailable = await Assert.ThrowsAsync<LocalChannelException>(() => LocalManagementClient.ConnectAsync());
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

    [Fact]
    public async Task Synchronous_operations_are_bounded_by_the_request_timeout()
    {
        var instance = NewInstance();
        var services = new LocalTestServices();
        using var gate = new ManualResetEventSlim(false);
        services.MetricsGate = gate;
        await using var server = await StartAsync(services, instance, requestTimeout: TimeSpan.FromMilliseconds(150));
        await using var client = await ConnectAsync(instance, requestTimeout: TimeSpan.FromSeconds(5));

        try
        {
            var timeout = Assert.Throws<TimeoutException>(() => ((IMetricReader)client).GetMetrics(1));
            Assert.NotNull(timeout);
            await services.MetricsEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            gate.Set();
        }

        Assert.True((await client.GetBrokerAsync(default)).Ready);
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
    public async Task Scoped_instances_run_concurrently_alongside_default_without_crosstalk()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var alphaId = $"alpha-{suffix}";
        var betaId = $"beta-{suffix}";
        var alphaServices = new InstanceReader(alphaId);
        var betaServices = new InstanceReader(betaId);
        var defaultServices = new InstanceReader("default");

        var alphaDescriptor = LocalManagementChannel.GetDescriptorPath(alphaId);
        var betaDescriptor = LocalManagementChannel.GetDescriptorPath(betaId);
        var defaultDescriptor = LocalManagementChannel.DescriptorPath;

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
        var defaultServer = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = null,
            Reader = defaultServices
        });

        try
        {
            Assert.True(File.Exists(alphaDescriptor));
            Assert.True(File.Exists(betaDescriptor));
            Assert.True(File.Exists(defaultDescriptor));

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
            await using var defaultClient = await LocalManagementClient.ConnectAsync();

            Assert.Equal(alphaId, (await alphaClient.GetBrokerAsync(default)).Version);
            Assert.Equal(betaId, (await betaClient.GetBrokerAsync(default)).Version);
            Assert.Equal("default", (await defaultClient.GetBrokerAsync(default)).Version);

            Assert.Equal($"queue-{alphaId}",
                Assert.Single((await alphaClient.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), default)).Items).Id.Name);
            Assert.Equal($"queue-{betaId}",
                Assert.Single((await betaClient.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), default)).Items).Id.Name);
            Assert.Equal("queue-default",
                Assert.Single((await defaultClient.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), default)).Items).Id.Name);

            await alpha.DisposeAsync();
            Assert.False(File.Exists(alphaDescriptor));
            Assert.True(File.Exists(betaDescriptor));
            Assert.True(File.Exists(defaultDescriptor));

            Assert.Equal(betaId, (await betaClient.GetBrokerAsync(default)).Version);
            Assert.Equal("default", (await defaultClient.GetBrokerAsync(default)).Version);
        }
        finally
        {
            await alpha.DisposeAsync();
            await beta.DisposeAsync();
            await defaultServer.DisposeAsync();
        }

        Assert.False(File.Exists(alphaDescriptor));
        Assert.False(File.Exists(betaDescriptor));
        Assert.False(File.Exists(defaultDescriptor));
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
