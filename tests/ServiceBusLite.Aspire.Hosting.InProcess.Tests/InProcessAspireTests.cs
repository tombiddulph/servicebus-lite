using System.Diagnostics;
using System.Net;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.InProcess.Tests;

public class InProcessAspireTests
{
    private static readonly int[] InvalidArrayProperty = [1, 2];

    [Fact]
    public void Publish_mode_and_invalid_declarations_fail_before_start()
    {
        var publish = DistributedApplication.CreateBuilder(["--AppHost:Operation=publish"]);
        Assert.Throws<InvalidOperationException>(() => publish.AddInProcessServiceBusLite("messaging"));
        Assert.DoesNotContain(publish.Resources, r => r is ServiceBusLiteInProcessResource);

        var builder = CreateBuilder();
        var bus = builder.AddInProcessServiceBusLite("messaging");
        Assert.Throws<ArgumentException>(() => bus.AddQueue("bad/name"));
        Assert.Throws<ArgumentException>(() => bus.AddTopic("health"));
        Assert.Throws<ArgumentOutOfRangeException>(() => bus.AddQueue("orders", maxDeliveryCount: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => bus.AddTopic("events", TimeSpan.Zero));
        var topic = bus.AddTopic("events");
        Assert.Throws<ArgumentException>(() => bus.AddQueue("EVENTS"));
        Assert.Throws<ArgumentOutOfRangeException>(() => topic.AddSubscription("west", lockDuration: TimeSpan.FromSeconds(-1)));
        var west = topic.AddSubscription("west").WithSqlRule("western", "region = 'west'");
        Assert.Throws<ArgumentException>(() => west.WithSqlRule("x", " "));
        Assert.Throws<ArgumentException>(() => west.WithCorrelationRule("x",
            new(Properties: new Dictionary<string, object> { ["nested"] = InvalidArrayProperty })));

        // Conflicting WithConfigFile after fluent declarations fails
        Assert.Throws<InvalidOperationException>(() => bus.WithConfigFile("config.json"));

        // Missing file on a fresh broker throws FileNotFoundException
        var fresh = builder.AddInProcessServiceBusLite("fresh");
        Assert.Throws<FileNotFoundException>(() => fresh.WithConfigFile("missing-config.json"));
    }

    [Fact]
    public async Task Container_consumers_are_rejected_before_start()
    {
        var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
        var bus = builder.AddInProcessServiceBusLite("messaging");
        var orders = bus.AddQueue("orders");
        builder.AddContainer("worker", "mcr.microsoft.com/dotnet/aspnet", "11.0.1")
            .WithReference(orders);

        await using var app = builder.Build();
        var model = app.Services.GetRequiredService<DistributedApplicationModel>();
        var error = Assert.Throws<InvalidOperationException>(() =>
            ServiceBusLiteInProcessExtensions.RejectContainerConsumers(model, bus.Resource));
        Assert.Contains("loopback-only", error.Message);
    }

    [DcpFact]
    public async Task End_to_end_messaging_topic_routing_and_waitfor_readiness_without_docker()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = deadline.Token;

        var builder = CreateBuilder();
        var bus = builder.AddInProcessServiceBusLite("messaging");
        var orders = bus.AddQueue("orders", maxDeliveryCount: 3, lockDuration: TimeSpan.FromSeconds(30),
            defaultMessageTimeToLive: TimeSpan.FromHours(1), deadLetteringOnMessageExpiration: true);
        var events = bus.AddTopic("events", TimeSpan.FromHours(1));
        var all = events.AddSubscription("all");
        var west = events.AddSubscription("west", maxDeliveryCount: 4)
            .WithSqlRule("western", "region = 'west'", "SET routed = 'yes'");
        var priority = events.AddSubscription("priority")
            .WithCorrelationRule("match", new(CorrelationId: "tracking",
                Properties: new Dictionary<string, object> { ["priority"] = true }));

        var consumer = builder.AddResource(new TestConsumerResource("consumer"))
            .WithReference(orders)
            .WaitFor(orders, WaitBehavior.StopOnResourceUnavailable);

        Assert.Same(bus.Resource, orders.Resource.Parent);
        Assert.Same(events.Resource, west.Resource.Parent);
        Assert.Same(bus.Resource, west.Resource.Broker);
        Assert.Equal("events/Subscriptions/west", west.Resource.EntityPath);

        Assert.Contains(consumer.Resource.Annotations.OfType<WaitAnnotation>(),
            w => w.Resource == orders.Resource && w.WaitType == WaitType.WaitUntilHealthy);

        await using var app = builder.Build();
        await app.StartAsync(ct);

        await app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync(orders.Resource.Name, WaitBehavior.StopOnResourceUnavailable, ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync(west.Resource.Name, WaitBehavior.StopOnResourceUnavailable, ct);
        await app.ResourceNotifications.WaitForDependenciesAsync(consumer.Resource, ct);

        var envResult = await ExecutionConfigurationBuilder.Create(consumer.Resource)
            .WithEnvironmentVariablesConfig()
            .BuildAsync(new(DistributedApplicationOperation.Run), NullLogger.Instance, ct);
        Assert.Null(envResult.Exception);
        var env = envResult.EnvironmentVariables.ToDictionary();
        Assert.Contains(env, p => p.Key.EndsWith("_ENTITY_NAME", StringComparison.Ordinal) && p.Value == "orders");
        Assert.Contains(env, p => p.Key.EndsWith("_ENTITY_PATH", StringComparison.Ordinal) && p.Value == "orders");

        var adminConnection = await app.GetServiceBusAdministrationConnectionStringAsync("messaging", ct);
        var admin = new ServiceBusAdministrationClient(adminConnection);
        var queueProps = (await admin.GetQueueAsync("orders", ct)).Value;
        Assert.Equal(3, queueProps.MaxDeliveryCount);
        Assert.True(queueProps.DeadLetteringOnMessageExpiration);
        Assert.Equal(4, (await admin.GetSubscriptionAsync("events", "west", ct)).Value.MaxDeliveryCount);

        var connectionString = await app.GetConnectionStringAsync("messaging", ct);
        Assert.NotNull(connectionString);
        await using var client = new ServiceBusClient(connectionString);

        // Queue send & receive
        await using (var sender = client.CreateSender("orders"))
        await using (var receiver = client.CreateReceiver("orders"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("order-1"), ct);
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(received);
            Assert.Equal("order-1", received.Body.ToString());
            await receiver.CompleteMessageAsync(received, ct);
        }

        // Topic SQL + Correlation routing
        await using var topicSender = client.CreateSender("events");
        await topicSender.SendMessageAsync(new ServiceBusMessage("east")
        {
            ApplicationProperties = { ["region"] = "east" }
        }, ct);
        await topicSender.SendMessageAsync(new ServiceBusMessage("west")
        {
            CorrelationId = "tracking",
            ApplicationProperties = { ["region"] = "west", ["priority"] = true }
        }, ct);

        await using var allReceiver = client.CreateReceiver(events.Resource.EntityName, all.Resource.EntityName);
        await using var westReceiver = client.CreateReceiver(events.Resource.EntityName, west.Resource.EntityName);
        await using var priorityReceiver = client.CreateReceiver(events.Resource.EntityName, priority.Resource.EntityName);

        var allFirst = await ReceiveAndCompleteAsync(allReceiver, "east", ct);
        var allSecond = await ReceiveAndCompleteAsync(allReceiver, "west", ct);
        Assert.False(allFirst.ApplicationProperties.ContainsKey("routed"));
        Assert.False(allSecond.ApplicationProperties.ContainsKey("routed"));

        var westMsg = await ReceiveAndCompleteAsync(westReceiver, "west", ct);
        Assert.Equal("yes", westMsg.ApplicationProperties["routed"]);
        Assert.Null(await westReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(150), ct));

        await ReceiveAndCompleteAsync(priorityReceiver, "west", ct);
        Assert.Null(await priorityReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(150), ct));
    }

    [DcpFact]
    public async Task Virtual_clock_advances_scheduled_delivery_deterministically()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        var start = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

        var builder = CreateBuilder();
        var bus = builder.AddInProcessServiceBusLite("messaging", initialTime: start);
        bus.AddQueue("scheduled");

        await using var app = builder.Build();
        await app.StartAsync(ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct);

        var connectionString = await app.GetConnectionStringAsync("messaging", ct);
        await using var client = new ServiceBusClient(connectionString);
        await using var sender = client.CreateSender("scheduled");
        await using var receiver = client.CreateReceiver("scheduled");

        await sender.ScheduleMessageAsync(new ServiceBusMessage("future-work"), start.AddHours(2), ct);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(200), ct));

        app.AdvanceServiceBusTime("messaging", TimeSpan.FromHours(1));
        Assert.Equal(start.AddHours(1), bus.Resource.UtcNow);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(200), ct));

        app.AdvanceServiceBusTime("messaging", TimeSpan.FromHours(1));
        Assert.Equal(start.AddHours(2), bus.Resource.UtcNow);

        var due = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(due);
        Assert.Equal("future-work", due.Body.ToString());
        await receiver.CompleteMessageAsync(due, ct);

        // Also verify dashboard clock command
        var cmdResult = await app.ResourceCommands.ExecuteCommandAsync("messaging", "sbl-advance-1m", ct);
        Assert.True(cmdResult.Success, cmdResult.Message);
        Assert.Equal(start.AddHours(2).AddMinutes(1), bus.Resource.UtcNow);
    }

    [DcpFact]
    public async Task Dashboard_commands_snapshots_logs_and_fast_reset_work_end_to_end()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = deadline.Token;

        var builder = CreateBuilder();
        var bus = builder.AddInProcessServiceBusLite("messaging");
        var orders = bus.AddQueue("orders");
        var events = bus.AddTopic("events");
        var sub = events.AddSubscription("worker");

        await using var app = builder.Build();
        await app.StartAsync(ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync(orders.Resource.Name, WaitBehavior.StopOnResourceUnavailable, ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync(sub.Resource.Name, WaitBehavior.StopOnResourceUnavailable, ct);

        var connectionString = await app.GetConnectionStringAsync("messaging", ct);
        await using var client = new ServiceBusClient(connectionString);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await using var dlqReceiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        // Send and dead-letter one message, then redrive via dashboard command
        await sender.SendMessageAsync(new ServiceBusMessage("poison"), ct);
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(locked);
        await receiver.DeadLetterMessageAsync(locked, "bad-payload", "test dlq", ct);

        var redrive = await app.ResourceCommands.ExecuteCommandAsync(orders.Resource, "sbl-redrive-dlq", ct);
        Assert.True(redrive.Success, redrive.Message);

        var redriven = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(redriven);
        Assert.Equal("poison", redriven.Body.ToString());
        await receiver.CompleteMessageAsync(redriven, ct);
        Assert.Null(await dlqReceiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(150), ct));

        // Pause receives & verify MessagingEntityDisabled, then resume
        var pause = await app.ResourceCommands.ExecuteCommandAsync(orders.Resource, "sbl-pause-receives", ct);
        Assert.True(pause.Success, pause.Message);
        await app.ResourceNotifications.WaitForResourceAsync(orders.Resource.Name, e => e.Snapshot.State?.Text == "Suspended", ct);

        await using (var pausedReceiver = client.CreateReceiver("orders"))
        {
            var disabledEx = await Assert.ThrowsAsync<ServiceBusException>(() =>
                pausedReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, disabledEx.Reason);
        }

        var resume = await app.ResourceCommands.ExecuteCommandAsync(orders.Resource, "sbl-resume", ct);
        Assert.True(resume.Success, resume.Message);
        await app.ResourceNotifications.WaitForResourceAsync(orders.Resource.Name,
            e => e.Snapshot.State?.Text == KnownResourceStates.Running, ct);

        // Also verify subscription pause/resume works on configuration-owned topics
        var pauseSub = await app.ResourceCommands.ExecuteCommandAsync(sub.Resource, "sbl-pause-receives", ct);
        Assert.True(pauseSub.Success, pauseSub.Message);
        await app.ResourceNotifications.WaitForResourceAsync(sub.Resource.Name, e => e.Snapshot.State?.Text == "Suspended", ct);
        await using (var pausedSubReceiver = client.CreateReceiver("events", "worker"))
        {
            var subEx = await Assert.ThrowsAsync<ServiceBusException>(() =>
                pausedSubReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, subEx.Reason);
        }
        var resumeSub = await app.ResourceCommands.ExecuteCommandAsync(sub.Resource, "sbl-resume", ct);
        Assert.True(resumeSub.Success, resumeSub.Message);

        // Populate active + DLQ messages and verify live snapshot properties & purge commands
        await sender.SendMessageAsync(new ServiceBusMessage("active-1"), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("dlq-1"), ct);
        var toDlq = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(toDlq);
        await receiver.DeadLetterMessageAsync(toDlq, "manual", null, ct);

        await app.ResourceNotifications.WaitForResourceAsync(orders.Resource.Name, e =>
            e.Snapshot.Properties.Any(p => p.Name == "ActiveMessages" && Equals(p.Value, 1)) &&
            e.Snapshot.Properties.Any(p => p.Name == "DeadLetterMessages" && Equals(p.Value, 1)), ct);

        var purgeActive = await app.ResourceCommands.ExecuteCommandAsync(orders.Resource, "sbl-purge-active", ct);
        Assert.True(purgeActive.Success, purgeActive.Message);
        var purgeDlq = await app.ResourceCommands.ExecuteCommandAsync(orders.Resource, "sbl-purge-dlq", ct);
        Assert.True(purgeDlq.Success, purgeDlq.Message);
        Assert.Empty(await receiver.PeekMessagesAsync(5, cancellationToken: ct));
        Assert.Empty(await dlqReceiver.PeekMessagesAsync(5, cancellationToken: ct));

        // Populate active, scheduled, DLQ, and topic subscription messages, then fast-reset
        await sender.SendMessageAsync(new ServiceBusMessage("before-reset"), ct);
        await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled-reset"), DateTimeOffset.UtcNow.AddHours(1), ct);
        var msgForDlq = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(msgForDlq);
        await receiver.DeadLetterMessageAsync(msgForDlq, "dlq-reset", null, ct);
        await using var topicSender = client.CreateSender("events");
        await topicSender.SendMessageAsync(new ServiceBusMessage("sub-reset"), ct);

        var sw = Stopwatch.StartNew();
        await app.ResetServiceBusAsync("messaging", ct);
        sw.Stop();
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1), $"Reset took {sw.Elapsed.TotalMilliseconds:F2} ms");

        Assert.Empty(await receiver.PeekMessagesAsync(5, cancellationToken: ct));
        Assert.Empty(await dlqReceiver.PeekMessagesAsync(5, cancellationToken: ct));
        await using var subReceiver = client.CreateReceiver("events", "worker");
        Assert.Empty(await subReceiver.PeekMessagesAsync(5, cancellationToken: ct));

        // Topology remains intact after reset
        var admin = new ServiceBusAdministrationClient(await app.GetServiceBusAdministrationConnectionStringAsync("messaging", ct));
        Assert.True((await admin.QueueExistsAsync("orders", ct)).Value);
        Assert.True((await admin.SubscriptionExistsAsync("events", "worker", ct)).Value);

        await sender.SendMessageAsync(new ServiceBusMessage("after-reset"), ct);
        await ReceiveAndCompleteAsync(receiver, "after-reset", ct);

        // Verify per-entity console logs received activity transitions
        var loggers = app.Services.GetRequiredService<ResourceLoggerService>();
        using var logCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        logCts.CancelAfter(TimeSpan.FromSeconds(2));
        var orderLogs = new List<string>();
        try
        {
            await foreach (var batch in loggers.GetAllAsync(orders.Resource).WithCancellation(logCts.Token))
            {
                orderLogs.AddRange(batch.Select(line => line.Content));
                if (orderLogs.Any(l => l.Contains("orders", StringComparison.OrdinalIgnoreCase)))
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException) when (logCts.IsCancellationRequested)
        {
        }

        Assert.NotEmpty(orderLogs);
        Assert.Contains(orderLogs, l => l.Contains("orders", StringComparison.OrdinalIgnoreCase));
    }

    [DcpFact]
    public async Task WithConfigFile_seeds_topology_and_concurrent_apphosts_isolate_state()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        var configPath = Path.Combine(Path.GetTempPath(), $"sbl-inproc-config-{Guid.NewGuid():N}.json");
        await File.WriteAllTextAsync(configPath, """{"UserConfig":{"Namespaces":[{"Name":"app","Queues":[{"Name":"from-file"}]}]}}""", ct);
        try
        {
            var first = CreateBuilder();
            var second = CreateBuilder();

            var busA = first.AddInProcessServiceBusLite("messaging").WithConfigFile(configPath);
            var busB = second.AddInProcessServiceBusLite("messaging");
            busB.AddQueue("isolated-b");

            await using var appA = first.Build();
            await using var appB = second.Build();
            await Task.WhenAll(appA.StartAsync(ct), appB.StartAsync(ct));
            await Task.WhenAll(
                appA.ResourceNotifications.WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct),
                appB.ResourceNotifications.WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct));

            Assert.NotEqual(busA.Resource.AmqpEndpoint.Port, busB.Resource.AmqpEndpoint.Port);
            Assert.NotEqual(busA.Resource.HttpEndpoint.Port, busB.Resource.HttpEndpoint.Port);

            var adminA = new ServiceBusAdministrationClient(await appA.GetServiceBusAdministrationConnectionStringAsync("messaging", ct));
            var adminB = new ServiceBusAdministrationClient(await appB.GetServiceBusAdministrationConnectionStringAsync("messaging", ct));
            Assert.True((await adminA.QueueExistsAsync("from-file", ct)).Value);
            Assert.False((await adminA.QueueExistsAsync("isolated-b", ct)).Value);
            Assert.True((await adminB.QueueExistsAsync("isolated-b", ct)).Value);
            Assert.False((await adminB.QueueExistsAsync("from-file", ct)).Value);
        }
        finally
        {
            File.Delete(configPath);
        }
    }

    [Fact]
    public async Task InProcess_runtime_supports_virtual_time_reset_and_commands_without_dcp()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        var startTime = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var resource = new ServiceBusLiteInProcessResource("messaging", initialTime: startTime, databasePath: null);
        const string configJson = """{"UserConfig":{"Namespaces":[{"Name":"messaging","Queues":[{"Name":"orders"}]}]}}""";

        await using var runtime = await InProcessBrokerRuntime.StartAsync(
            configJson, databasePath: null, resource.Clock, enableManagementUi: false, _ => { }, ct);
        resource.AttachRuntime(runtime);
        try
        {
            var connectionString = $"Endpoint=sb://127.0.0.1:{runtime.AmqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
            await using var client = new ServiceBusClient(connectionString);
            await using var sender = client.CreateSender("orders");
            await using var receiver = client.CreateReceiver("orders");

            // Schedule +2h, verify unavailable before advancing virtual time, then receive immediately after.
            await sender.ScheduleMessageAsync(new ServiceBusMessage("future"), startTime.AddHours(2), ct);
            Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(200), ct));
            resource.AdvanceTime(TimeSpan.FromHours(2));
            await ReceiveAndCompleteAsync(receiver, "future", ct);

            // Dead-letter a message and redrive via dashboard command handler.
            await sender.SendMessageAsync(new ServiceBusMessage("poison"), ct);
            var poison = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(poison);
            await receiver.DeadLetterMessageAsync(poison, "TestReason", "desc", ct);

            var redrive = await ServiceBusLiteInProcessDashboardCoordinator.ExecuteRedriveDeadLettersAsync(
                resource, ServiceBusLite.Management.EntityKind.Queue, "orders", null, ct);
            Assert.True(redrive.Success, redrive.Message);
            await ReceiveAndCompleteAsync(receiver, "poison", ct);

            // Pause receives, confirm disabled, resume, and verify ResetStateAsync clears messages.
            var pause = await ServiceBusLiteInProcessDashboardCoordinator.ExecuteSetReceiveStatusAsync(
                resource, ServiceBusLite.Management.EntityKind.Queue, "orders", null,
                ServiceBusLite.Broker.Configuration.MessagingStatus.ReceiveDisabled, ct);
            Assert.True(pause.Success, pause.Message);

            var resume = await ServiceBusLiteInProcessDashboardCoordinator.ExecuteSetReceiveStatusAsync(
                resource, ServiceBusLite.Management.EntityKind.Queue, "orders", null,
                ServiceBusLite.Broker.Configuration.MessagingStatus.Active, ct);
            Assert.True(resume.Success, resume.Message);

            await sender.SendMessageAsync(new ServiceBusMessage("before-reset"), ct);
            await resource.ResetStateAsync(ct);
            Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(200), ct));
        }
        finally
        {
            resource.DetachRuntime(runtime);
        }
    }

    [Fact]
    public async Task InProcess_runtime_holds_sqlite_writer_lease_until_disposed()
    {
        var directory = Directory.CreateTempSubdirectory();
        var path = Path.Combine(directory.FullName, "broker.db");
        Task<InProcessBrokerRuntime> StartAsync() => InProcessBrokerRuntime.StartAsync(
            null, path, TimeProvider.System, enableManagementUi: false, _ => { }, CancellationToken.None);
        try
        {
            await using (var runtime = await StartAsync())
            {
                var collision = await Assert.ThrowsAsync<InvalidOperationException>(StartAsync);
                Assert.Contains("exclusive storage access", collision.Message, StringComparison.Ordinal);
            }

            await using var reopened = await StartAsync();
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Fact]
    public async Task InProcess_runtime_with_management_ui_runs_concurrent_isolated_explorers_without_dcp()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        const string configA = """{"UserConfig":{"Namespaces":[{"Name":"bus-a","Queues":[{"Name":"orders-a"}]}]}}""";
        const string configB = """{"UserConfig":{"Namespaces":[{"Name":"bus-b","Queues":[{"Name":"orders-b"}]}]}}""";

        await using var runtimeA = await InProcessBrokerRuntime.StartAsync(
            configA, databasePath: null, TimeProvider.System, enableManagementUi: true, _ => { }, ct);
        await using var runtimeB = await InProcessBrokerRuntime.StartAsync(
            configB, databasePath: null, TimeProvider.System, enableManagementUi: true, _ => { }, ct);

        Assert.NotNull(runtimeA.ExplorerEndpoint);
        Assert.NotNull(runtimeB.ExplorerEndpoint);
        Assert.NotEqual(runtimeA.ExplorerEndpoint, runtimeB.ExplorerEndpoint);

        using var httpA = new HttpClient { BaseAddress = runtimeA.ExplorerEndpoint };
        using var httpB = new HttpClient { BaseAddress = runtimeB.ExplorerEndpoint };
        Assert.Equal(HttpStatusCode.OK, (await httpA.GetAsync("/health", ct)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await httpA.GetAsync("/$explorer/", ct)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await httpB.GetAsync("/health", ct)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await httpB.GetAsync("/$explorer/", ct)).StatusCode);
    }

    internal static IDistributedApplicationBuilder CreateBuilder()
    {
        var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
        if (TryResolveAspirePaths(out var cliPath, out var dashboardPath))
        {
            builder.Configuration["DcpPublisher:CliPath"] ??= cliPath;
            builder.Configuration["DcpPublisher:DashboardPath"] ??= dashboardPath;
        }

        return builder;
    }

    internal static bool TryResolveAspirePaths(out string cliPath, out string dashboardPath)
    {
        var exeName = OperatingSystem.IsWindows() ? "dcp.exe" : "dcp";
        if (Environment.GetEnvironmentVariable("ASPIRE_DCP_PATH") is { Length: > 0 } envDcp)
        {
            var candidate = File.Exists(envDcp) ? envDcp : Path.Combine(envDcp, exeName);
            if (File.Exists(candidate))
            {
                cliPath = candidate;
                dashboardPath = Environment.GetEnvironmentVariable("ASPIRE_DASHBOARD_PATH") ?? AppContext.BaseDirectory;
                return true;
            }
        }

        var userProfile = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
        var searchRoots = new[]
        {
            Path.Combine(userProfile, ".aspire", "versions"),
            Path.Combine(userProfile, ".nuget", "packages")
        };

        foreach (var root in searchRoots)
        {
            if (!Directory.Exists(root))
            {
                continue;
            }

            var match = Directory.EnumerateFiles(root, exeName, SearchOption.AllDirectories).FirstOrDefault();
            if (match is not null)
            {
                var dcpDir = Path.GetDirectoryName(match)!;
                var bundleParent = Directory.GetParent(dcpDir)?.FullName;
                cliPath = match;
                dashboardPath = bundleParent is not null && Directory.Exists(Path.Combine(bundleParent, "dashboard"))
                    ? Path.Combine(bundleParent, "dashboard")
                    : AppContext.BaseDirectory;
                return true;
            }
        }

        cliPath = string.Empty;
        dashboardPath = AppContext.BaseDirectory;
        return false;
    }

    internal sealed class DcpFactAttribute : FactAttribute
    {
        public DcpFactAttribute()
        {
            if (!TryResolveAspirePaths(out _, out _))
            {
                Skip = "Aspire DCP CLI is not installed. Set ASPIRE_DCP_PATH or run 'aspire setup' to run full DistributedApplication startup tests.";
            }
        }
    }

    private static async Task<ServiceBusReceivedMessage> ReceiveAndCompleteAsync(
        ServiceBusReceiver receiver,
        string expectedBody,
        CancellationToken ct)
    {
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(message);
        Assert.Equal(expectedBody, message.Body.ToString());
        await receiver.CompleteMessageAsync(message, ct);
        return message;
    }

    private sealed class TestConsumerResource(string name) : Resource(name), IResourceWithEnvironment, IResourceWithWaitSupport;
}

public class InProcessExplorerTests
{
    [InProcessAspireTests.DcpFact]
    public async Task WithManagementUi_starts_ExplorerHostServer_and_exposes_clickable_links()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = deadline.Token;

        var builder = InProcessAspireTests.CreateBuilder();
        var bus = builder.AddInProcessServiceBusLite("messaging").WithManagementUi();
        var orders = bus.AddQueue("orders").WithExplorerLink();
        var events = bus.AddTopic("events").WithExplorerLink();
        var west = events.AddSubscription("west").WithExplorerLink();

        await using var app = builder.Build();
        await app.StartAsync(ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync(orders.Resource.Name, WaitBehavior.StopOnResourceUnavailable, ct);

        Assert.NotNull(bus.Resource.ExplorerEndpoint);
        var baseUri = bus.Resource.ExplorerEndpoint!;

        Assert.True(app.ResourceNotifications.TryGetCurrentState("messaging", out var brokerEvent));
        Assert.Contains(brokerEvent.Snapshot.Urls, u => u.DisplayProperties?.DisplayName == "Health" && u.Url.EndsWith("/health", StringComparison.Ordinal));
        Assert.Contains(brokerEvent.Snapshot.Urls, u => u.DisplayProperties?.DisplayName == "Explorer" && u.Url.EndsWith("/$explorer/", StringComparison.Ordinal));

        Assert.True(app.ResourceNotifications.TryGetCurrentState(orders.Resource.Name, out var queueEvent));
        Assert.Contains(queueEvent.Snapshot.Urls, u => u.DisplayProperties?.DisplayName == "Explorer" && u.Url.EndsWith("/$explorer/entities?queue=orders", StringComparison.Ordinal));

        Assert.True(app.ResourceNotifications.TryGetCurrentState(events.Resource.Name, out var topicEvent));
        Assert.Contains(topicEvent.Snapshot.Urls, u => u.DisplayProperties?.DisplayName == "Explorer" && u.Url.EndsWith("/$explorer/entities?topic=events", StringComparison.Ordinal));

        Assert.True(app.ResourceNotifications.TryGetCurrentState(west.Resource.Name, out var subEvent));
        Assert.Contains(subEvent.Snapshot.Urls, u => u.DisplayProperties?.DisplayName == "Explorer" && u.Url.EndsWith("/$explorer/entities?topic=events&subscription=west", StringComparison.Ordinal));

        using var http = new HttpClient { BaseAddress = baseUri };
        using var healthResponse = await http.GetAsync("/health", ct);
        Assert.Equal(HttpStatusCode.OK, healthResponse.StatusCode);

        using var explorerResponse = await http.GetAsync("/$explorer/", ct);
        Assert.Equal(HttpStatusCode.OK, explorerResponse.StatusCode);
    }
}
