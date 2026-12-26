using System.Text.Json;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.Azure.Tests;

public class AzureServiceBusLiteTests
{
    private static readonly int[] NestedPropertyValue = [1, 2];

    [Fact]
    public async Task Publish_mode_is_a_noop_and_matches_azure_only_apphost()
    {
        var adapted = DistributedApplication.CreateBuilder(["--AppHost:Operation=publish"]);
        Assert.True(adapted.ExecutionContext.IsPublishMode);

        var configureInvoked = false;
        var bus = adapted.AddAzureServiceBus("bus")
            .RunAsServiceBusLite(_ => configureInvoked = true);
        bus.AddServiceBusQueue("orders");
        bus.AddServiceBusTopic("events")
            .AddServiceBusSubscription("west")
            .WithServiceBusLiteSqlRule("western", "region = 'west'", "SET routed = 'yes'");

        Assert.False(configureInvoked);
        Assert.False(bus.Resource.IsEmulator);
        Assert.Empty(bus.Resource.Annotations.OfType<EmulatorResourceAnnotation>());
        Assert.Empty(bus.Resource.Annotations.OfType<ContainerImageAnnotation>());
        Assert.Empty(bus.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Empty(bus.Resource.Annotations.OfType<ContainerFileSystemCallbackAnnotation>());
        Assert.Empty(bus.Resource.Annotations.OfType<EndpointAnnotation>());
        Assert.Empty(bus.Resource.Annotations.OfType<HealthCheckAnnotation>());
        Assert.Empty(bus.Resource.Annotations.OfType<OtlpExporterAnnotation>());
        Assert.DoesNotContain(adapted.Resources, r => r.GetType().Name.Contains("SqlServer", StringComparison.Ordinal));
        Assert.Equal(bus.Resource.ConnectionStringExpression.ValueExpression, bus.GetAdministrationConnectionString().ValueExpression);

        var baseline = DistributedApplication.CreateBuilder(["--AppHost:Operation=publish"]);
        var baselineBus = baseline.AddAzureServiceBus("bus");
        baselineBus.AddServiceBusQueue("orders");
        baselineBus.AddServiceBusTopic("events").AddServiceBusSubscription("west");

        Assert.Equal(baseline.Resources.Count, adapted.Resources.Count);
        Assert.Equal(baselineBus.Resource.Annotations.Count, bus.Resource.Annotations.Count);
        Assert.Equal(baselineBus.Resource.ConnectionStringExpression.ValueExpression, bus.Resource.ConnectionStringExpression.ValueExpression);

        var adaptedConfig = await ExecutionConfigurationBuilder.Create(bus.Resource)
            .BuildAsync(new(DistributedApplicationOperation.Publish), NullLogger.Instance, CancellationToken.None);
        var baselineConfig = await ExecutionConfigurationBuilder.Create(baselineBus.Resource)
            .BuildAsync(new(DistributedApplicationOperation.Publish), NullLogger.Instance, CancellationToken.None);
        Assert.Null(adaptedConfig.Exception);
        Assert.Null(baselineConfig.Exception);
    }

    [Fact]
    public async Task Run_mode_configures_endpoints_image_health_and_connection_strings_without_sql_server()
    {
        var builder = CreateBuilder();
        var bus = builder.AddAzureServiceBus("bus").RunAsServiceBusLite();
        var orders = bus.AddServiceBusQueue("orders");

        Assert.True(bus.Resource.IsEmulator);
        Assert.Single(bus.Resource.Annotations.OfType<EmulatorResourceAnnotation>());
        Assert.Throws<InvalidOperationException>(() => bus.RunAsServiceBusLite());
        Assert.DoesNotContain(builder.Resources, r => r.GetType().Name.Contains("SqlServer", StringComparison.Ordinal));

        Assert.True(bus.Resource.TryGetContainerImageName(out var image));
        Assert.Equal("ghcr.io/tombiddulph/servicebus-lite:0.2.0-preview.2", image);
        var policy = Assert.Single(bus.Resource.Annotations.OfType<ContainerImagePullPolicyAnnotation>());
        Assert.Equal(ImagePullPolicy.Missing, policy.ImagePullPolicy);

        var emulatorEndpoint = Assert.Single(bus.Resource.Annotations.OfType<EndpointAnnotation>(), e => e.Name == "emulator");
        Assert.Equal(5672, emulatorEndpoint.TargetPort);
        Assert.False(emulatorEndpoint.ExcludeReferenceEndpoint);

        var adminEndpoint = Assert.Single(bus.Resource.Annotations.OfType<EndpointAnnotation>(), e => e.Name == "admin");
        Assert.Equal(5300, adminEndpoint.TargetPort);
        Assert.True(adminEndpoint.ExcludeReferenceEndpoint);

        Assert.Single(bus.Resource.Annotations.OfType<HealthCheckAnnotation>());
        Assert.Contains(bus.Resource.Annotations, a => a.GetType().Name == "ResourceTypeDisplayNameAnnotation");
        var icon = Assert.Single(bus.Resource.Annotations.OfType<ResourceIconAnnotation>());
        Assert.Equal("MailMultiple", icon.IconName);

        var consumer = builder.AddExecutable("consumer", "dotnet", ".", "--version")
            .WithReference(bus)
            .WithReference(orders)
            .WithEnvironment("ADMIN_CONN", bus.GetAdministrationConnectionString());

        Allocate(emulatorEndpoint, "bus", 32201);
        Allocate(adminEndpoint, "bus", 32202);

        var busEnv = await EnvironmentFor(bus.Resource);
        Assert.Equal("true", busEnv["SERVICEBUSLITE_CONTAINER_BIND"]);
        Assert.Equal("bus", busEnv["SERVICEBUSLITE_ADMIN_ALIAS"]);
        Assert.Equal("/app/Config.json", busEnv["SERVICEBUSLITE_CONFIG_PATH"]);

        var urls = await ResolveUrls(builder, bus.Resource);
        var healthUrl = Assert.Single(urls, u => u.DisplayText == "Health");
        Assert.Equal("http://localhost:32202/health", healthUrl.Url);

        var consumerEnv = await EnvironmentFor(consumer.Resource);
        Assert.Equal(
            "Endpoint=sb://localhost:32201;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            consumerEnv["ConnectionStrings__bus"]);
        Assert.Equal(
            "Endpoint=sb://localhost:32201;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;;EntityPath=orders",
            consumerEnv["ConnectionStrings__orders"]);
        Assert.Equal(
            "Endpoint=sb://localhost:32202;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            consumerEnv["ADMIN_CONN"]);
    }

    [Fact]
    public async Task Container_helpers_configure_local_image_volume_diagnostics_logs_and_config_file()
    {
        var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions
        {
            DisableDashboard = true,
            Args = ["--ASPIRE_DASHBOARD_OTLP_ENDPOINT_URL=http://collector.test:4317"]
        });
        var configPath = typeof(AzureServiceBusLiteTests).Assembly.Location;

        var first = builder.AddAzureServiceBus("first")
            .RunAsServiceBusLite(c => c
                .WithLocalImage("test-tag")
                .WithServiceBusLiteDataVolume()
                .WithServiceBusLiteDiagnostics()
                .WithServiceBusLiteOperationLogs());

        Assert.True(first.Resource.TryGetContainerImageName(out var image));
        Assert.Equal("servicebus-lite:test-tag", image);
        var policy = Assert.Single(first.Resource.Annotations.OfType<ContainerImagePullPolicyAnnotation>());
        Assert.Equal(ImagePullPolicy.Never, policy.ImagePullPolicy);

        var mount = Assert.Single(first.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Equal("/data", mount.Target);
        Assert.Equal(ContainerMountType.Volume, mount.Type);
        Assert.False(mount.IsReadOnly);

        Assert.Single(first.Resource.Annotations.OfType<OtlpExporterAnnotation>());

        var firstAdmin = Assert.Single(first.Resource.Annotations.OfType<EndpointAnnotation>(), e => e.Name == "admin");
        Allocate(firstAdmin, "first", 32211);
        var firstEnv = await EnvironmentFor(first.Resource);
        Assert.Equal("/data/broker.db", firstEnv["SERVICEBUSLITE_METADATA_PATH"]);
        Assert.Equal("true", firstEnv["SERVICEBUSLITE_OTEL_ENABLED"]);
        Assert.Equal("http://collector.test:4317", firstEnv["OTEL_EXPORTER_OTLP_ENDPOINT"]);
        Assert.Equal("true", firstEnv["SERVICEBUSLITE_OPERATION_LOGS"]);

        var second = builder.AddAzureServiceBus("second")
            .RunAsServiceBusLite(c =>
            {
                Assert.Throws<InvalidOperationException>(() =>
                    builder.CreateResourceBuilder(new AzureServiceBusEmulatorResource(first.Resource))
                        .WithServiceBusLiteDataVolume("other"));
                Assert.Throws<InvalidOperationException>(() => c.WithServiceBusLiteDataVolume(mount.Source));
                Assert.Throws<ArgumentException>(() => c.WithServiceBusLiteDataVolume("../bad"));
                Assert.Throws<FileNotFoundException>(() => c.WithServiceBusLiteConfigFile(configPath + ".missing"));

                c.WithServiceBusLiteConfigFile(Path.GetRelativePath(builder.AppHostDirectory, configPath))
                    .WithServiceBusLiteOperationLogs(false);
                Assert.Throws<InvalidOperationException>(() => c.WithServiceBusLiteConfigFile(configPath));
            });

        Assert.Empty(second.Resource.Annotations.OfType<ContainerFileSystemCallbackAnnotation>());
        var fileMount = Assert.Single(second.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Equal(configPath, fileMount.Source);
        Assert.Equal("/app/Config.json", fileMount.Target);
        Assert.True(fileMount.IsReadOnly);
        Assert.Equal(ContainerMountType.BindMount, fileMount.Type);

        var secondAdmin = Assert.Single(second.Resource.Annotations.OfType<EndpointAnnotation>(), e => e.Name == "admin");
        Allocate(secondAdmin, "second", 32212);
        var secondEnv = await EnvironmentFor(second.Resource);
        Assert.Equal("/app/Config.json", secondEnv["SERVICEBUSLITE_CONFIG_PATH"]);
        Assert.Equal("false", secondEnv["SERVICEBUSLITE_OPERATION_LOGS"]);

        var unemulated = builder.AddAzureServiceBus("unemulated");
        Assert.Throws<InvalidOperationException>(() => unemulated.GetAdministrationConnectionString());
    }

    [Fact]
    public async Task Topology_export_serializes_queues_topics_subscriptions_correlation_and_sql_rules()
    {
        var builder = CreateBuilder();
        var bus = builder.AddAzureServiceBus("bus").RunAsServiceBusLite();

        bus.AddServiceBusQueue("orders-resource", "orders")
            .WithProperties(q =>
            {
                q.MaxDeliveryCount = 3;
                q.LockDuration = TimeSpan.FromMinutes(1);
                q.DefaultMessageTimeToLive = TimeSpan.FromHours(2);
                q.DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5);
                q.RequiresDuplicateDetection = true;
                q.RequiresSession = true;
                q.DeadLetteringOnMessageExpiration = true;
                q.ForwardTo = "audit";
                q.ForwardDeadLetteredMessagesTo = "dlq";
            });
        bus.AddServiceBusQueue("audit");
        bus.AddServiceBusQueue("dlq");

        var events = bus.AddServiceBusTopic("events-resource", "events")
            .WithProperties(t =>
            {
                t.DefaultMessageTimeToLive = TimeSpan.FromHours(4);
                t.DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10);
                t.RequiresDuplicateDetection = true;
            });

        events.AddServiceBusSubscription("all-resource", "all");

        events.AddServiceBusSubscription("west-resource", "west")
            .WithProperties(s =>
            {
                s.MaxDeliveryCount = 4;
                s.LockDuration = TimeSpan.FromSeconds(45);
                s.DefaultMessageTimeToLive = TimeSpan.FromHours(1);
                s.DeadLetteringOnMessageExpiration = true;
                s.RequiresSession = false;
                s.ForwardTo = "audit";
                s.ForwardDeadLetteredMessagesTo = "dlq";
                s.Rules.Add(new AzureServiceBusRule("corr-west")
                {
                    FilterType = AzureServiceBusFilterType.CorrelationFilter,
                    CorrelationFilter = new AzureServiceBusCorrelationFilter
                    {
                        CorrelationId = "corr-1",
                        ContentType = "application/json",
                        Subject = "order.created",
                        MessageId = "msg-1",
                        ReplyTo = "replies",
                        ReplyToSessionId = "reply-sess",
                        SessionId = "sess-1",
                        SendTo = "dest",
                        Properties =
                        {
                            ["region"] = "west",
                            ["priority"] = 2,
                            ["vip"] = true
                        }
                    }
                });
            })
            .WithServiceBusLiteSqlRule("sql-west", "region = 'west'", "SET routed = 'yes'");

#pragma warning disable CS0618 // Verify obsolete AddTopic(string, string[]) overload exports subscriptions too.
        bus.AddTopic("legacy", ["legacy-sub"]);
#pragma warning restore CS0618

        var other = builder.AddAzureServiceBus("other").RunAsServiceBusLite();
        other.AddServiceBusQueue("other-only");

        var callback = Assert.Single(bus.Resource.Annotations.OfType<ContainerFileSystemCallbackAnnotation>());
        var items = (await callback.Callback(
            new ContainerFileSystemCallbackContext { Model = bus.Resource, Services = new EmptyServiceProvider() },
            CancellationToken.None)).ToList();

        var file = Assert.IsType<ContainerFile>(Assert.Single(items));
        Assert.Equal("Config.json", file.Name);
        Assert.NotNull(file.Contents);

        var parsed = ConfigJsonParser.Parse(file.Contents);
        Assert.Equal("bus", parsed.NamespaceName);
        Assert.Equal(3, parsed.Queues.Count);

        var ordersQueue = Assert.Single(parsed.Queues, q => q.Name == "orders");
        Assert.Equal(3, ordersQueue.Properties.MaxDeliveryCount);
        Assert.Equal(TimeSpan.FromMinutes(1), ordersQueue.Properties.LockDuration);
        Assert.Equal(TimeSpan.FromHours(2), ordersQueue.Properties.DefaultMessageTimeToLive);
        Assert.Equal(TimeSpan.FromMinutes(5), ordersQueue.Properties.DuplicateDetectionHistoryTimeWindow);
        Assert.True(ordersQueue.Properties.RequiresDuplicateDetection);
        Assert.True(ordersQueue.Properties.RequiresSession);
        Assert.True(ordersQueue.Properties.DeadLetteringOnMessageExpiration);
        Assert.Equal("audit", ordersQueue.Properties.ForwardTo);
        Assert.Equal("dlq", ordersQueue.Properties.ForwardDeadLetteredMessagesTo);

        Assert.Equal(2, parsed.Topics.Count);
        var eventsTopic = Assert.Single(parsed.Topics, t => t.Name == "events");
        Assert.Equal(TimeSpan.FromHours(4), eventsTopic.Properties.DefaultMessageTimeToLive);
        Assert.Equal(TimeSpan.FromMinutes(10), eventsTopic.Properties.DuplicateDetectionHistoryTimeWindow);
        Assert.True(eventsTopic.Properties.RequiresDuplicateDetection);
        Assert.Equal(2, eventsTopic.Subscriptions.Count);

        var westSub = Assert.Single(eventsTopic.Subscriptions, s => s.Name == "west");
        Assert.Equal(4, westSub.Properties.MaxDeliveryCount);
        Assert.Equal(TimeSpan.FromSeconds(45), westSub.Properties.LockDuration);
        Assert.Equal(TimeSpan.FromHours(1), westSub.Properties.DefaultMessageTimeToLive);
        Assert.True(westSub.Properties.DeadLetteringOnMessageExpiration);
        Assert.False(westSub.Properties.RequiresSession);
        Assert.Equal("audit", westSub.Properties.ForwardTo);
        Assert.Equal("dlq", westSub.Properties.ForwardDeadLetteredMessagesTo);
        Assert.Equal(2, westSub.Rules.Count);

        var corrRule = Assert.Single(westSub.Rules, r => r.Name == "corr-west");
        var corr = Assert.IsType<ServiceBusLite.Broker.Configuration.CorrelationRuleFilter>(corrRule.Filter);
        Assert.Equal("corr-1", corr.CorrelationId);
        Assert.Equal("application/json", corr.ContentType);
        Assert.Equal("order.created", corr.Label);
        Assert.Equal("msg-1", corr.MessageId);
        Assert.Equal("replies", corr.ReplyTo);
        Assert.Equal("reply-sess", corr.ReplyToSessionId);
        Assert.Equal("sess-1", corr.SessionId);
        Assert.Equal("dest", corr.To);
        Assert.Equal("west", corr.Properties["region"].GetString());
        Assert.Equal(2, corr.Properties["priority"].GetInt32());
        Assert.True(corr.Properties["vip"].GetBoolean());

        var sqlRule = Assert.Single(westSub.Rules, r => r.Name == "sql-west");
        var sql = Assert.IsType<ServiceBusLite.Broker.Configuration.SqlRuleFilter>(sqlRule.Filter);
        Assert.Equal("region = 'west'", sql.Expression);
        Assert.Equal("SET routed = 'yes'", sqlRule.ActionExpression);

        var legacyTopic = Assert.Single(parsed.Topics, t => t.Name == "legacy");
        Assert.Single(legacyTopic.Subscriptions, s => s.Name == "legacy-sub");
    }

    [Fact]
    public async Task Invalid_rules_fail_during_composition_or_export()
    {
        var builder = CreateBuilder();
        var bus = builder.AddAzureServiceBus("bus").RunAsServiceBusLite();
        var topic = bus.AddServiceBusTopic("events");
        var sub = topic.AddServiceBusSubscription("west")
            .WithServiceBusLiteSqlRule("western", "region = 'west'");

        Assert.Throws<ArgumentException>(() => sub.WithServiceBusLiteSqlRule("WESTERN", "1 = 1"));
        Assert.Throws<ArgumentException>(() => sub.WithServiceBusLiteSqlRule("empty", " "));

        sub.WithProperties(s => s.Rules.Add(new AzureServiceBusRule("bad-prop")
        {
            FilterType = AzureServiceBusFilterType.CorrelationFilter,
            CorrelationFilter = new AzureServiceBusCorrelationFilter
            {
                Properties = { ["nested"] = NestedPropertyValue }
            }
        }));

        var callback = Assert.Single(bus.Resource.Annotations.OfType<ContainerFileSystemCallbackAnnotation>());
        await Assert.ThrowsAsync<ArgumentException>(() => callback.Callback(
            new ContainerFileSystemCallbackContext { Model = bus.Resource, Services = new EmptyServiceProvider() },
            CancellationToken.None));

        var sqlBuilder = CreateBuilder();
        var sqlBus = sqlBuilder.AddAzureServiceBus("bus").RunAsServiceBusLite();
        var sqlSub = sqlBus.AddServiceBusTopic("events").AddServiceBusSubscription("sql-only");
        sqlSub.WithProperties(s => s.Rules.Add(new AzureServiceBusRule("unsupported-sql")
        {
            FilterType = AzureServiceBusFilterType.SqlFilter
        }));
        var sqlCallback = Assert.Single(sqlBus.Resource.Annotations.OfType<ContainerFileSystemCallbackAnnotation>());
        await Assert.ThrowsAsync<NotSupportedException>(() => sqlCallback.Callback(
            new ContainerFileSystemCallbackContext { Model = sqlBus.Resource, Services = new EmptyServiceProvider() },
            CancellationToken.None));

        var dupSub = topic.AddServiceBusSubscription("dup");
        dupSub.WithProperties(s => s.Rules.Add(new AzureServiceBusRule("SameName")
        {
            FilterType = AzureServiceBusFilterType.CorrelationFilter
        }));
        Assert.Throws<ArgumentException>(() => dupSub.WithServiceBusLiteSqlRule("samename", "1 = 1"));
    }

    [LocalImageFact]
    public async Task End_to_end_send_receive_and_admin_work_with_local_image()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;

        var builder = CreateBuilder();
        var bus = builder.AddAzureServiceBus("bus")
            .RunAsServiceBusLite(c => c.WithLocalImage(Tag));
        bus.AddServiceBusQueue("orders")
            .WithProperties(q => q.MaxDeliveryCount = 3);

        await using var app = builder.Build();
        await app.StartAsync(ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("bus", WaitBehavior.StopOnResourceUnavailable, ct);

        var admin = new ServiceBusAdministrationClient(await bus.GetAdministrationConnectionString().GetValueAsync(ct));
        var queue = (await admin.GetQueueAsync("orders", ct)).Value;
        Assert.Equal(3, queue.MaxDeliveryCount);

        await using var client = new ServiceBusClient(await bus.Resource.ConnectionStringExpression.GetValueAsync(ct));
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("hello-azure-adapter"), ct);

        await using var receiver = client.CreateReceiver("orders");
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(message);
        Assert.Equal("hello-azure-adapter", message.Body.ToString());
        await receiver.CompleteMessageAsync(message, ct);
    }

    private static IDistributedApplicationBuilder CreateBuilder()
    {
        var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
        builder.Configuration["DcpPublisher:WaitForResourceCleanup"] = "true";
        return builder;
    }

    private static void Allocate(EndpointAnnotation endpoint, string containerHost, int hostPort)
    {
        endpoint.AllocatedEndpoint = new(endpoint, "localhost", hostPort);
        var network = KnownNetworkIdentifiers.DefaultAspireContainerNetwork;
        endpoint.AllAllocatedEndpoints.AddOrUpdateAllocatedEndpoint(network,
            new(endpoint, containerHost, endpoint.TargetPort!.Value, EndpointBindingMode.SingleAddress, null, network));
    }

    private static async Task<IReadOnlyDictionary<string, string>> EnvironmentFor(IResource resource)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var result = await ExecutionConfigurationBuilder.Create(resource)
            .WithEnvironmentVariablesConfig()
            .BuildAsync(new(DistributedApplicationOperation.Run), NullLogger.Instance, deadline.Token);
        Assert.Null(result.Exception);
        return result.EnvironmentVariables.ToDictionary();
    }

    private static async Task<List<ResourceUrlAnnotation>> ResolveUrls(IDistributedApplicationBuilder builder, AzureServiceBusResource bus)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var adminEndpoint = bus.GetEndpoint("admin");
        List<ResourceUrlAnnotation> urls = [new() { Endpoint = adminEndpoint, Url = adminEndpoint.Url }];
        var context = new ResourceUrlsCallbackContext(builder.ExecutionContext, bus, urls, deadline.Token);
        foreach (var callback in bus.Annotations.OfType<ResourceUrlsCallbackAnnotation>())
        {
            await callback.Callback(context);
        }

        return urls;
    }

    private static string Tag => Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE_TAG")!;

    private sealed class EmptyServiceProvider : IServiceProvider
    {
        public object? GetService(Type serviceType) => null;
    }

    private sealed class LocalImageFactAttribute : FactAttribute
    {
        public LocalImageFactAttribute()
        {
            if (string.IsNullOrWhiteSpace(Tag))
            {
                Skip = "Set SERVICEBUSLITE_TEST_IMAGE_TAG to run against a local servicebus-lite image.";
            }
        }
    }
}
