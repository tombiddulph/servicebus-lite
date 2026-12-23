using System.Diagnostics;
using System.Text.Json.Nodes;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Eventing;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.Tests;

public class ServiceBusLiteTopologyTests
{
    private static readonly int[] NestedPropertyValue = [1, 2];

    [Fact]
    public async Task Children_have_stable_distinct_names_and_reference_their_own_namespace()
    {
        var builder = CreateBuilder();
        var first = builder.AddServiceBusLite("first");
        var second = builder.AddServiceBusLite("second");
        var topic = first.AddTopic("events.v1");
        var west = topic.AddSubscription("west");
        var other = second.AddTopic("events.v1").AddSubscription("west");
        var similar = first.AddTopic("events-v1").AddSubscription("west");
        var again = CreateBuilder().AddServiceBusLite("first").AddTopic("events.v1").AddSubscription("west");
        Assert.Equal(again.Resource.Name, west.Resource.Name);
        Assert.NotEqual(other.Resource.Name, west.Resource.Name);
        Assert.NotEqual(similar.Resource.Name, west.Resource.Name);
        Assert.Same(topic.Resource, west.Resource.Parent);
        Assert.Same(first.Resource, west.Resource.Broker);
        Assert.Equal("events.v1/Subscriptions/west", west.Resource.EntityPath);
        Assert.Equal("west", west.Resource.EntityName);
        Assert.Equal("orders..priority", first.AddQueue("orders..priority").Resource.EntityPath);
        Assert.Single(first.Resource.Annotations.OfType<ContainerFileSystemCallbackAnnotation>());

        var consumer = builder.AddExecutable("reader", "dotnet", ".", "--version").WithReference(west);
        var amqp = first.Resource.AmqpEndpoint.EndpointAnnotation;
        amqp.AllocatedEndpoint = new(amqp, "localhost", 32101);
        var http = first.Resource.HttpEndpoint.EndpointAnnotation;
        http.AllocatedEndpoint = new(http, "localhost", 32102);
        var config = await ExecutionConfigurationBuilder.Create(consumer.Resource)
            .WithEnvironmentVariablesConfig()
            .BuildAsync(new(DistributedApplicationOperation.Run), NullLogger.Instance, CancellationToken.None);
        Assert.Null(config.Exception);
        var env = config.EnvironmentVariables.ToDictionary();
        Assert.Contains("localhost:32101", env[$"ConnectionStrings__{west.Resource.Name}"]);
        Assert.Contains(env, p => p.Key.EndsWith("_ADMIN_CONNECTION_STRING", StringComparison.Ordinal) && p.Value.Contains("localhost:32102"));
        Assert.Contains(env, p => p.Key.EndsWith("_ENTITY_PATH", StringComparison.Ordinal) && p.Value == west.Resource.EntityPath);
        Assert.Contains(env, p => p.Key.EndsWith("_ENTITY_NAME", StringComparison.Ordinal) && p.Value == "west");
    }

    [Fact]
    public void Invalid_or_ambiguous_declarations_fail_during_composition()
    {
        var bus = CreateBuilder().AddServiceBusLite("bus");
        Assert.Throws<ArgumentException>(() => bus.AddQueue("bad/name"));
        Assert.Throws<ArgumentException>(() => bus.AddTopic("health"));
        Assert.Throws<ArgumentOutOfRangeException>(() => bus.AddQueue("orders", maxDeliveryCount: 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => bus.AddQueue("orders", duplicateDetectionHistoryTimeWindow: TimeSpan.Zero));
        Assert.Throws<ArgumentException>(() => bus.AddQueue("orders", forwardTo: " "));
        Assert.Throws<ArgumentException>(() => bus.AddQueue("orders", forwardDeadLetteredMessagesTo: " "));
        Assert.Throws<ArgumentException>(() => bus.AddQueue("orders", status: "Unknown"));
        Assert.Throws<ArgumentException>(() => bus.AddQueue("orders", resourceName: " "));
        Assert.Throws<ArgumentOutOfRangeException>(() => bus.AddTopic("events", TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => bus.AddTopic("events", duplicateDetectionHistoryTimeWindow: TimeSpan.Zero));
        Assert.Throws<ArgumentException>(() => bus.AddTopic("events", status: "ReceiveDisabled"));
        Assert.Throws<ArgumentException>(() => bus.AddTopic("events", resourceName: " "));
        var topic = bus.AddTopic("events");
        Assert.Throws<ArgumentException>(() => bus.AddQueue("EVENTS"));
        Assert.Throws<ArgumentOutOfRangeException>(() => topic.AddSubscription("west", lockDuration: TimeSpan.FromSeconds(-1)));
        Assert.Throws<ArgumentException>(() => topic.AddSubscription("west", status: "SendDisabled"));
        Assert.Throws<ArgumentException>(() => topic.AddSubscription("west", forwardTo: " "));
        Assert.Throws<ArgumentException>(() => topic.AddSubscription("west", forwardDeadLetteredMessagesTo: " "));
        Assert.Throws<ArgumentException>(() => topic.AddSubscription("west", resourceName: " "));
        var west = topic.AddSubscription("west").WithSqlRule("western", "region = 'west'");
        Assert.Throws<ArgumentException>(() => topic.AddSubscription("WEST"));
        Assert.Throws<ArgumentException>(() => west.WithSqlRule("x", " "));
        Assert.Throws<ArgumentException>(() => west.WithCorrelationRule("WESTERN", new(CorrelationId: "123")));
        Assert.Throws<ArgumentException>(() => west.WithCorrelationRule("x", new(Properties:
            new Dictionary<string, object> { ["nested"] = NestedPropertyValue })));
    }

    [Fact]
    public async Task Topology_parity_properties_resourceName_simple_correlation_and_WaitFor_are_configured()
    {
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLite("bus");
        var dlq = bus.AddQueue("dlq", resourceName: "dead-letter-queue");
        var orders = bus.AddQueue("orders",
            maxDeliveryCount: 5,
            lockDuration: TimeSpan.FromSeconds(45),
            defaultMessageTimeToLive: TimeSpan.FromHours(2),
            deadLetteringOnMessageExpiration: true,
            requiresSession: true,
            requiresDuplicateDetection: true,
            duplicateDetectionHistoryTimeWindow: TimeSpan.FromMinutes(15),
            forwardTo: "events",
            forwardDeadLetteredMessagesTo: "dlq",
            status: "senddisabled",
            resourceName: "orders-queue");
        var topic = bus.AddTopic("events",
            defaultMessageTimeToLive: TimeSpan.FromHours(4),
            requiresDuplicateDetection: true,
            duplicateDetectionHistoryTimeWindow: TimeSpan.FromMinutes(5),
            status: "Active",
            resourceName: "events-topic");
        var sub = topic.AddSubscription("west",
            maxDeliveryCount: 3,
            lockDuration: TimeSpan.FromSeconds(30),
            defaultMessageTimeToLive: TimeSpan.FromMinutes(30),
            deadLetteringOnMessageExpiration: false,
            requiresSession: true,
            forwardTo: "dlq",
            forwardDeadLetteredMessagesTo: "dlq",
            status: "ReceiveDisabled",
            resourceName: "west-sub")
            .WithCorrelationRule("simple", correlationId: "corr-1", contentType: "application/json", label: "priority");

        Assert.Equal("dead-letter-queue", dlq.Resource.Name);
        Assert.Equal("orders-queue", orders.Resource.Name);
        Assert.Equal("events-topic", topic.Resource.Name);
        Assert.Equal("west-sub", sub.Resource.Name);

        var brokerHealthCheck = Assert.Single(bus.Resource.Annotations.OfType<HealthCheckAnnotation>());
        Assert.Equal(brokerHealthCheck.Key, Assert.Single(orders.Resource.Annotations.OfType<HealthCheckAnnotation>()).Key);
        Assert.Equal(brokerHealthCheck.Key, Assert.Single(topic.Resource.Annotations.OfType<HealthCheckAnnotation>()).Key);
        Assert.Equal(brokerHealthCheck.Key, Assert.Single(sub.Resource.Annotations.OfType<HealthCheckAnnotation>()).Key);

        var consumer = builder.AddExecutable("consumer", "dotnet", ".", "--version").WaitFor(orders);
        Assert.Contains(consumer.Resource.Annotations.OfType<WaitAnnotation>(),
            w => ReferenceEquals(w.Resource, orders.Resource) && w.WaitType == WaitType.WaitUntilHealthy);
        Assert.Contains(consumer.Resource.Annotations.OfType<WaitAnnotation>(),
            w => ReferenceEquals(w.Resource, bus.Resource) && w.WaitType == WaitType.WaitUntilHealthy);

        var callback = Assert.Single(bus.Resource.Annotations.OfType<ContainerFileSystemCallbackAnnotation>());
        var items = await callback.Callback(new ContainerFileSystemCallbackContext
        {
            Model = bus.Resource,
            Services = null!
        }, CancellationToken.None);
        var file = Assert.IsType<ContainerFile>(Assert.Single(items));
        var json = JsonNode.Parse(file.Contents!)!;
        var ns = json["UserConfig"]!["Namespaces"]![0]!;
        var ordersJson = ns["Queues"]![1]!;
        Assert.Equal("orders", ordersJson["Name"]!.GetValue<string>());
        Assert.True(ordersJson["Properties"]!["RequiresSession"]!.GetValue<bool>());
        Assert.True(ordersJson["Properties"]!["RequiresDuplicateDetection"]!.GetValue<bool>());
        Assert.Equal("PT15M", ordersJson["Properties"]!["DuplicateDetectionHistoryTimeWindow"]!.GetValue<string>());
        Assert.Equal("events", ordersJson["Properties"]!["ForwardTo"]!.GetValue<string>());
        Assert.Equal("dlq", ordersJson["Properties"]!["ForwardDeadLetteredMessagesTo"]!.GetValue<string>());
        Assert.Equal("SendDisabled", ordersJson["Properties"]!["Status"]!.GetValue<string>());

        var topicJson = ns["Topics"]![0]!;
        Assert.True(topicJson["Properties"]!["RequiresDuplicateDetection"]!.GetValue<bool>());
        Assert.Equal("PT5M", topicJson["Properties"]!["DuplicateDetectionHistoryTimeWindow"]!.GetValue<string>());
        Assert.Equal("Active", topicJson["Properties"]!["Status"]!.GetValue<string>());

        var subJson = topicJson["Subscriptions"]![0]!;
        Assert.True(subJson["Properties"]!["RequiresSession"]!.GetValue<bool>());
        Assert.Equal("dlq", subJson["Properties"]!["ForwardTo"]!.GetValue<string>());
        Assert.Equal("ReceiveDisabled", subJson["Properties"]!["Status"]!.GetValue<string>());
        var ruleJson = subJson["Rules"]![0]!;
        Assert.Equal("Correlation", ruleJson["Properties"]!["FilterType"]!.GetValue<string>());
        Assert.Equal("corr-1", ruleJson["Properties"]!["CorrelationFilter"]!["CorrelationId"]!.GetValue<string>());
        Assert.Equal("application/json", ruleJson["Properties"]!["CorrelationFilter"]!["ContentType"]!.GetValue<string>());
        Assert.Equal("priority", ruleJson["Properties"]!["CorrelationFilter"]!["Label"]!.GetValue<string>());
    }

    [Fact]
    public void Tool_broker_supports_fluent_queues_topics_subscriptions_and_WaitFor()
    {
        var builder = CreateBuilder();
        var tool = builder.AddServiceBusLiteTool("tool");
        var queue = tool.AddQueue("orders", requiresSession: true, resourceName: "tool-orders");
        var topic = tool.AddTopic("events", status: "SendDisabled");
        var sub = topic.AddSubscription("west", status: "ReceiveDisabled");

        Assert.Same(tool.Resource, queue.Resource.Broker);
        Assert.Same(tool.Resource, topic.Resource.Broker);
        Assert.Same(tool.Resource, sub.Resource.Broker);
        Assert.Equal("Config.json", ResolveEnvironment(tool.Resource, "SERVICEBUSLITE_CONFIG_PATH"));
        Assert.Equal(
            Assert.Single(tool.Resource.Annotations.OfType<HealthCheckAnnotation>()).Key,
            Assert.Single(queue.Resource.Annotations.OfType<HealthCheckAnnotation>()).Key);

        var consumer = builder.AddExecutable("consumer", "dotnet", ".", "--version").WithReference(queue).WaitFor(queue);
        Assert.Contains(consumer.Resource.Annotations.OfType<WaitAnnotation>(), w => ReferenceEquals(w.Resource, queue.Resource));

        Assert.True(ServiceBusLiteTopologyExtensions.TrySerializeConfiguration(tool.Resource, out var configJson));
        var json = JsonNode.Parse(configJson)!;
        Assert.Equal("orders", json["UserConfig"]!["Namespaces"]![0]!["Queues"]![0]!["Name"]!.GetValue<string>());
        Assert.Equal("events", json["UserConfig"]!["Namespaces"]![0]!["Topics"]![0]!["Name"]!.GetValue<string>());
    }

    [Fact]
    public void Config_file_is_read_only_and_excludes_all_other_declarations_in_either_order()
    {
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLite("bus");
        var path = typeof(ServiceBusLiteTopologyTests).Assembly.Location;
        Assert.Throws<FileNotFoundException>(() => bus.WithConfigFile(path + ".missing"));
        bus.WithConfigFile(Path.GetRelativePath(builder.AppHostDirectory, path));
        var mount = Assert.Single(bus.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Equal(path, mount.Source);
        Assert.True(mount.IsReadOnly);
        Assert.Equal(ContainerMountType.BindMount, mount.Type);
        Assert.Throws<InvalidOperationException>(() => bus.WithConfigFile(path));
        Assert.Throws<InvalidOperationException>(() => bus.AddQueue("orders"));
        Assert.Throws<InvalidOperationException>(() => bus.AddTopic("events"));
        var other = builder.AddServiceBusLite("other");
        other.AddQueue("orders");
        Assert.Throws<InvalidOperationException>(() => other.WithConfigFile(path));
    }

    [Fact]
    public void Data_volumes_and_bind_mounts_are_opt_in_scoped_and_exclusive()
    {
        var builder = CreateBuilder();
        var first = builder.AddServiceBusLite("first");
        var second = builder.AddServiceBusLite("second");
        var third = builder.AddServiceBusLite("third");
        Assert.Empty(first.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Throws<ArgumentException>(() => first.WithDataVolume("../data"));
        Assert.Throws<ArgumentException>(() => first.WithDataBindMount(" "));
        first.WithDataVolume();
        var mount = Assert.Single(first.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Equal("/data", mount.Target);
        Assert.Equal(ContainerMountType.Volume, mount.Type);
        Assert.False(mount.IsReadOnly);
        Assert.Null(first.Resource.Entrypoint);
        Assert.DoesNotContain(first.Resource.Annotations.OfType<CommandLineArgsCallbackAnnotation>(), _ => true);
        Assert.Equal("/data/broker.db", ResolveEnvironment(first.Resource, "SERVICEBUSLITE_METADATA_PATH"));
        Assert.Throws<InvalidOperationException>(() => first.WithDataVolume("another"));
        Assert.Throws<InvalidOperationException>(() => first.WithDataBindMount("data"));
        Assert.Throws<InvalidOperationException>(() => second.WithDataVolume(mount.Source));
        second.WithDataVolume();
        Assert.NotEqual(mount.Source, Assert.Single(second.Resource.Annotations.OfType<ContainerMountAnnotation>()).Source);

        third.WithDataBindMount("data/third");
        var bindMount = Assert.Single(third.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Equal(Path.GetFullPath("data/third", builder.AppHostDirectory), bindMount.Source);
        Assert.Equal("/data", bindMount.Target);
        Assert.Equal(ContainerMountType.BindMount, bindMount.Type);
        Assert.False(bindMount.IsReadOnly);
        Assert.Equal("/data/broker.db", ResolveEnvironment(third.Resource, "SERVICEBUSLITE_METADATA_PATH"));
        Assert.Throws<InvalidOperationException>(() => third.WithDataBindMount("data/other"));
        Assert.Throws<InvalidOperationException>(() => third.WithDataVolume());
    }

    [LocalImageFact]
    public async Task Broker_parses_final_config_routes_sdk_messages_and_blocks_invalid_sql()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        var path = Path.Combine(AppContext.BaseDirectory, $"topology-{Guid.NewGuid():N}.json");
        const string source = """{"UserConfig":{"Namespaces":[{"Name":"other","Queues":[{"Name":"from-file"}]}]}}""";
        await File.WriteAllTextAsync(path, source, ct);
        try
        {
            if (!OperatingSystem.IsWindows())
            {
                File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.GroupRead | UnixFileMode.OtherRead);
            }
            var builder = CreateBuilder();
            var bus = builder.AddServiceBusLite("generated").WithLocalImage(Tag);
            bus.AddQueue("orders", 3, TimeSpan.FromMinutes(1), TimeSpan.FromHours(1), true);
            var events = bus.AddTopic("events", TimeSpan.FromHours(1));
            events.AddSubscription("all");
            events.AddSubscription("west", maxDeliveryCount: 4)
                .WithSqlRule("western", "region = 'west'", "SET routed = 'yes'");
            events.AddSubscription("priority").WithCorrelationRule("match", new(CorrelationId: "tracking",
                Properties: new Dictionary<string, object> { ["priority"] = true }));
            var file = builder.AddServiceBusLite("fromfile").WithLocalImage(Tag).WithConfigFile(path);
            var broken = builder.AddServiceBusLite("badfilter").WithLocalImage(Tag);
            broken.AddTopic("events").AddSubscription("west").WithSqlRule("broken", "region =");
            builder.AddExecutable("blockedreader", "dotnet", ".", "--version")
                .WaitFor(broken, WaitBehavior.StopOnResourceUnavailable);

            await using var app = builder.Build();
            await app.StartAsync(ct);
            await app.ResourceNotifications.WaitForResourceHealthyAsync("generated", WaitBehavior.StopOnResourceUnavailable, ct);
            await app.ResourceNotifications.WaitForResourceHealthyAsync("fromfile", WaitBehavior.StopOnResourceUnavailable, ct);
            await app.ResourceNotifications.WaitForResourceAsync("blockedreader", KnownResourceStates.FailedToStart, ct);
            var admin = new ServiceBusAdministrationClient(await bus.Resource.AdministrationConnectionStringExpression.GetValueAsync(ct));
            var other = new ServiceBusAdministrationClient(await file.Resource.AdministrationConnectionStringExpression.GetValueAsync(ct));
            Assert.True((await other.QueueExistsAsync("from-file", ct)).Value);
            Assert.False((await other.QueueExistsAsync("orders", ct)).Value);
            Assert.False((await admin.QueueExistsAsync("from-file", ct)).Value);
            Assert.Equal(source, await File.ReadAllTextAsync(path, ct));
            var queue = (await admin.GetQueueAsync("orders", ct)).Value;
            Assert.Equal(3, queue.MaxDeliveryCount);
            Assert.Equal(TimeSpan.FromHours(1), queue.DefaultMessageTimeToLive);
            Assert.True(queue.DeadLetteringOnMessageExpiration);
            Assert.Equal(4, (await admin.GetSubscriptionAsync("events", "west", ct)).Value.MaxDeliveryCount);

            await using var client = new ServiceBusClient(await bus.Resource.ConnectionStringExpression.GetValueAsync(ct));
            await using var sender = client.CreateSender(events.Resource.EntityName);
            await sender.SendMessageAsync(new ServiceBusMessage("east") { ApplicationProperties = { ["region"] = "east" } }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("west")
            {
                CorrelationId = "tracking",
                ApplicationProperties = { ["region"] = "west", ["priority"] = true }
            }, ct);
            await using var all = client.CreateReceiver("events", "all");
            await using var west = client.CreateReceiver("events", "west");
            await using var priority = client.CreateReceiver("events", "priority");
            await Receive(all, "east", ct);
            Assert.False((await Receive(all, "west", ct)).ApplicationProperties.ContainsKey("routed"));
            Assert.Equal("yes", (await Receive(west, "west", ct)).ApplicationProperties["routed"]);
            await Receive(priority, "west", ct);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [LocalImageFact]
    public async Task Separate_AppHosts_exclude_concurrent_writers_and_recover_after_replacement()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        var volume = $"sbl-topology-{Guid.NewGuid():N}";
        try
        {
            var builder = CreateBuilder();
            var first = builder.AddServiceBusLite("writer").WithLocalImage(Tag).WithDataVolume(volume);
            first.AddQueue("orders", maxDeliveryCount: 3);
            await using (var app = builder.Build())
            {
                await app.StartAsync(ct);
                await app.ResourceNotifications.WaitForResourceHealthyAsync("writer", WaitBehavior.StopOnResourceUnavailable, ct);
                await using var client = new ServiceBusClient(await first.Resource.ConnectionStringExpression.GetValueAsync(ct));
                await using var sender = client.CreateSender("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("persisted"), ct);

                var concurrent = CreateBuilder();
                var contender = concurrent.AddServiceBusLite("contender").WithLocalImage(Tag).WithDataVolume(volume);
                concurrent.AddExecutable("blockedwriter", "dotnet", ".", "--version")
                    .WaitFor(contender, WaitBehavior.StopOnResourceUnavailable);
                await using var other = concurrent.Build();
                await other.StartAsync(ct);
                await other.ResourceNotifications.WaitForResourceAsync("blockedwriter", KnownResourceStates.FailedToStart, ct);
            }

            var replacement = CreateBuilder();
            var next = replacement.AddServiceBusLite("replacement").WithLocalImage(Tag).WithDataVolume(volume);
            next.AddQueue("orders", maxDeliveryCount: 9);
            await using var restarted = replacement.Build();
            await restarted.StartAsync(ct);
            await restarted.ResourceNotifications.WaitForResourceHealthyAsync("replacement", WaitBehavior.StopOnResourceUnavailable, ct);
            var admin = new ServiceBusAdministrationClient(await next.Resource.AdministrationConnectionStringExpression.GetValueAsync(ct));
            Assert.Equal(3, (await admin.GetQueueAsync("orders", ct)).Value.MaxDeliveryCount);
            await using var recovered = new ServiceBusClient(await next.Resource.ConnectionStringExpression.GetValueAsync(ct));
            await using var receiver = recovered.CreateReceiver("orders");
            await Receive(receiver, "persisted", ct);
        }
        finally
        {
            using var cleanup = Process.Start("docker", $"volume rm {volume}")!;
            await cleanup.WaitForExitAsync();
            Assert.Equal(0, cleanup.ExitCode);
        }
    }

    private static async Task<ServiceBusReceivedMessage> Receive(ServiceBusReceiver receiver, string body, CancellationToken ct)
    {
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(message);
        Assert.Equal(body, message.Body.ToString());
        await receiver.CompleteMessageAsync(message, ct);
        return message;
    }

    private static IDistributedApplicationBuilder CreateBuilder()
    {
        var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
        // Release the volume before the next AppHost starts or Docker removes it.
        builder.Configuration["DcpPublisher:WaitForResourceCleanup"] = "true";
        return builder;
    }

    private static string? ResolveEnvironment(IResource resource, string name)
    {
        var context = new EnvironmentCallbackContext(
            new DistributedApplicationExecutionContext(DistributedApplicationOperation.Run),
            resource, [], CancellationToken.None);
        foreach (var annotation in resource.Annotations.OfType<EnvironmentCallbackAnnotation>())
        {
            annotation.Callback(context).GetAwaiter().GetResult();
        }

        return context.EnvironmentVariables.TryGetValue(name, out var value) ? value as string : null;
    }

    private static string Tag => Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE_TAG")!;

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
