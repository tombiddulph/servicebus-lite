using System.Diagnostics;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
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
        Assert.Throws<ArgumentOutOfRangeException>(() => bus.AddTopic("events", TimeSpan.Zero));
        var topic = bus.AddTopic("events");
        Assert.Throws<ArgumentException>(() => bus.AddQueue("EVENTS"));
        Assert.Throws<ArgumentOutOfRangeException>(() => topic.AddSubscription("west", lockDuration: TimeSpan.FromSeconds(-1)));
        var west = topic.AddSubscription("west").WithSqlRule("western", "region = 'west'");
        Assert.Throws<ArgumentException>(() => topic.AddSubscription("WEST"));
        Assert.Throws<ArgumentException>(() => west.WithSqlRule("x", " "));
        Assert.Throws<ArgumentException>(() => west.WithCorrelationRule("WESTERN", new(CorrelationId: "123")));
        Assert.Throws<ArgumentException>(() => west.WithCorrelationRule("x", new(Properties:
            new Dictionary<string, object> { ["nested"] = NestedPropertyValue })));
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
    public void Data_volumes_are_opt_in_scoped_and_exclusive()
    {
        var builder = CreateBuilder();
        var first = builder.AddServiceBusLite("first");
        var second = builder.AddServiceBusLite("second");
        Assert.Empty(first.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Throws<ArgumentException>(() => first.WithDataVolume("../data"));
        first.WithDataVolume();
        var mount = Assert.Single(first.Resource.Annotations.OfType<ContainerMountAnnotation>());
        Assert.Equal("/data", mount.Target);
        Assert.Equal(ContainerMountType.Volume, mount.Type);
        Assert.False(mount.IsReadOnly);
        Assert.Null(first.Resource.Entrypoint);
        Assert.DoesNotContain(first.Resource.Annotations.OfType<CommandLineArgsCallbackAnnotation>(), _ => true);
        Assert.Equal("/data/broker.db", ResolveEnvironment(first.Resource, "SERVICEBUSLITE_METADATA_PATH"));
        Assert.Throws<InvalidOperationException>(() => first.WithDataVolume("another"));
        Assert.Throws<InvalidOperationException>(() => second.WithDataVolume(mount.Source));
        second.WithDataVolume();
        Assert.NotEqual(mount.Source, Assert.Single(second.Resource.Annotations.OfType<ContainerMountAnnotation>()).Source);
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
            var bus = builder.AddServiceBusLite("generated").WithImageTag(Tag);
            bus.AddQueue("orders", 3, TimeSpan.FromMinutes(1), TimeSpan.FromHours(1), true);
            var events = bus.AddTopic("events", TimeSpan.FromHours(1));
            events.AddSubscription("all");
            events.AddSubscription("west", maxDeliveryCount: 4)
                .WithSqlRule("western", "region = 'west'", "SET routed = 'yes'");
            events.AddSubscription("priority").WithCorrelationRule("match", new(CorrelationId: "tracking",
                Properties: new Dictionary<string, object> { ["priority"] = true }));
            var file = builder.AddServiceBusLite("fromfile").WithImageTag(Tag).WithConfigFile(path);
            var broken = builder.AddServiceBusLite("badfilter").WithImageTag(Tag);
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
            var first = builder.AddServiceBusLite("writer").WithImageTag(Tag).WithDataVolume(volume);
            first.AddQueue("orders", maxDeliveryCount: 3);
            await using (var app = builder.Build())
            {
                await app.StartAsync(ct);
                await app.ResourceNotifications.WaitForResourceHealthyAsync("writer", WaitBehavior.StopOnResourceUnavailable, ct);
                await using var client = new ServiceBusClient(await first.Resource.ConnectionStringExpression.GetValueAsync(ct));
                await using var sender = client.CreateSender("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("persisted"), ct);

                var concurrent = CreateBuilder();
                var contender = concurrent.AddServiceBusLite("contender").WithImageTag(Tag).WithDataVolume(volume);
                concurrent.AddExecutable("blockedwriter", "dotnet", ".", "--version")
                    .WaitFor(contender, WaitBehavior.StopOnResourceUnavailable);
                await using var other = concurrent.Build();
                await other.StartAsync(ct);
                await other.ResourceNotifications.WaitForResourceAsync("blockedwriter", KnownResourceStates.FailedToStart, ct);
            }

            var replacement = CreateBuilder();
            var next = replacement.AddServiceBusLite("replacement").WithImageTag(Tag).WithDataVolume(volume);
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

    private static string? ResolveEnvironment(ServiceBusLiteResource resource, string name)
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
