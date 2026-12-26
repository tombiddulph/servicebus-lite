using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.Tests;

public class ServiceBusLiteResourceTests
{
    [Fact]
    public void Publish_rejects_the_emulator_before_registration()
    {
        var builder = DistributedApplication.CreateBuilder(["--AppHost:Operation=publish"]);
        Assert.True(builder.ExecutionContext.IsPublishMode);
        Assert.Throws<InvalidOperationException>(() => builder.AddServiceBusLite("messaging"));
        Assert.DoesNotContain(builder.Resources, r => r is ServiceBusLiteResource);
    }

    [Fact]
    public async Task Run_uses_default_published_image_and_dynamic_proxied_ports()
    {
        var builder = DistributedApplication.CreateBuilder();
        var bus = builder.AddServiceBusLite("messaging").Resource;
        Assert.True(bus.TryGetContainerImageName(out var image));
        Assert.Equal("ghcr.io/tombiddulph/servicebus-lite:0.2.0-preview.2", image);
        var policy = Assert.Single(bus.Annotations.OfType<ContainerImagePullPolicyAnnotation>());
        Assert.Equal(ImagePullPolicy.Missing, policy.ImagePullPolicy);
        Assert.Single(bus.Annotations.OfType<ResourceIconAnnotation>());
        Allocate(bus.HttpEndpoint, 32102);
        var environment = await EnvironmentFor(bus);
        Assert.Equal("true", environment["SERVICEBUSLITE_CONTAINER_BIND"]);
        Assert.Equal("messaging", environment["SERVICEBUSLITE_ADMIN_ALIAS"]);
        Assert.DoesNotContain(environment.Keys, key => key.Contains("_UI_", StringComparison.Ordinal));
        Assert.Single(bus.Annotations.OfType<HealthCheckAnnotation>());
        Assert.Equal(5672, bus.AmqpEndpoint.TargetPort);
        Assert.Equal(5300, bus.HttpEndpoint.TargetPort);
        foreach (var endpoint in bus.Annotations.OfType<EndpointAnnotation>())
        {
            Assert.Null(endpoint.Port);
            Assert.True(endpoint.IsProxied);
            Assert.False(endpoint.IsExternal);
        }
    }

    [Fact]
    public void WithLocalImage_configures_local_image_without_registry_and_pull_never()
    {
        var builder = DistributedApplication.CreateBuilder();
        var bus = builder.AddServiceBusLite("messaging").WithLocalImage();
        Assert.True(bus.Resource.TryGetContainerImageName(out var localImage));
        Assert.Equal("servicebus-lite:local", localImage);
        var policy = Assert.Single(bus.Resource.Annotations.OfType<ContainerImagePullPolicyAnnotation>());
        Assert.Equal(ImagePullPolicy.Never, policy.ImagePullPolicy);

        bus.WithLocalImage("custom");
        Assert.True(bus.Resource.TryGetContainerImageName(out var customImage));
        Assert.Equal("servicebus-lite:custom", customImage);

        Assert.Throws<ArgumentException>(() => bus.WithLocalImage(" "));
    }

    [Fact]
    public async Task WithOperationLogs_sets_environment_variable()
    {
        var builder = DistributedApplication.CreateBuilder();
        var bus = builder.AddServiceBusLite("messaging").WithOperationLogs();
        Allocate(bus.Resource.HttpEndpoint, 32102);
        Assert.Equal("true", (await EnvironmentFor(bus.Resource))["SERVICEBUSLITE_OPERATION_LOGS"]);
        bus.WithOperationLogs(false);
        Assert.Equal("false", (await EnvironmentFor(bus.Resource))["SERVICEBUSLITE_OPERATION_LOGS"]);
    }

    [Fact]
    public async Task References_resolve_after_allocation_for_each_consumer_and_broker()
    {
        var builder = DistributedApplication.CreateBuilder();
        var first = builder.AddServiceBusLite("messaging");
        var second = builder.AddServiceBusLite("other");
        var host = builder.AddExecutable("host", "dotnet", ".", "--version")
            .WithReference(first).WithReference(second).WaitFor(first);
        var container = builder.AddContainer("worker", "worker").WithReference(first);
        var wait = Assert.Single(host.Resource.Annotations.OfType<WaitAnnotation>());
        Assert.Same(first.Resource, wait.Resource);
        Assert.Equal(WaitType.WaitUntilHealthy, wait.WaitType);

        Allocate(first.Resource.AmqpEndpoint, 32101);
        Allocate(first.Resource.HttpEndpoint, 32102);
        Allocate(second.Resource.AmqpEndpoint, 32103);
        Allocate(second.Resource.HttpEndpoint, 32104);

        var local = await EnvironmentFor(host.Resource);
        Check(local, "messaging", "localhost:32101", "localhost:32102");
        Check(local, "other", "localhost:32103", "localhost:32104");
        Check(await EnvironmentFor(container.Resource), "messaging", "messaging:5672", "messaging:5300");
    }

    [LocalImageFact]
    public async Task WaitFor_reports_failed_startup_and_releases_healthy_sdk_consumers()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = deadline.Token;
        var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
        var tag = Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE_TAG")!;
        var bus = builder.AddServiceBusLite("messaging").WithLocalImage(tag);
        var broken = builder.AddServiceBusLite("broken").WithLocalImage(tag)
            .WithEnvironment("SERVICEBUSLITE_CONFIG_PATH", "/missing.json");
        var consumer = builder.AddExecutable("consumer", "dotnet", ".", "--version")
            .WithReference(bus).WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
        builder.AddExecutable("blocked", "dotnet", ".", "--version")
            .WithReference(broken).WaitFor(broken, WaitBehavior.StopOnResourceUnavailable);

        await using var app = builder.Build();
        await app.StartAsync(ct);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct);
        await app.ResourceNotifications.WaitForResourceAsync("consumer", KnownResourceStates.Finished, ct);
        await app.ResourceNotifications.WaitForResourceAsync("blocked", KnownResourceStates.FailedToStart, ct);

        var env = await EnvironmentFor(consumer.Resource);
        var origin = $"http://localhost:{bus.Resource.HttpEndpoint.Port}";
        using var http = new HttpClient { BaseAddress = new Uri(origin) };
        using var health = await http.GetAsync("/health", ct);
        health.EnsureSuccessStatusCode();
        using var browserWrite = new HttpRequestMessage(HttpMethod.Put, "/queues/smoke")
        {
            Content = new StringContent("<QueueDescription />")
        };
        browserWrite.Headers.Add("Origin", origin);
        using var rejected = await http.SendAsync(browserWrite, ct);
        Assert.Equal(System.Net.HttpStatusCode.Forbidden, rejected.StatusCode);

        var admin = new ServiceBusAdministrationClient(env["MESSAGING_ADMIN_CONNECTION_STRING"]);
        const string queue = "smoke";
        await admin.CreateQueueAsync(queue, ct);
        var properties = (await admin.GetQueueAsync(queue, ct)).Value;
        properties.MaxDeliveryCount = 3;
        await admin.UpdateQueueAsync(properties, ct);
        Assert.Equal(3, (await admin.GetQueueAsync(queue, ct)).Value.MaxDeliveryCount);

        await using var client = new ServiceBusClient(env["ConnectionStrings__messaging"]);
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("order"), ct);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(message);
        Assert.Equal("order", message.Body.ToString());
        await receiver.CompleteMessageAsync(message, ct);
        await admin.DeleteQueueAsync(queue, ct);
        Assert.False((await admin.QueueExistsAsync(queue, ct)).Value);
    }

    [ExplorerImageFact]
    public async Task Bundled_explorer_serves_the_dashboard_link()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
        var bus = builder.AddServiceBusLite("messaging").WithManagementUi()
            .WithImage(Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_EXPLORER_IMAGE")!, "latest")
            .WithImageRegistry(null).WithImagePullPolicy(ImagePullPolicy.Never)
            // The broker can be healthy while the separate Explorer process is starting.
            .WithHttpHealthCheck("/health", endpointName: "explorer");
        await using var app = builder.Build();
        await app.StartAsync(deadline.Token);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, deadline.Token);
        using var client = new HttpClient();
        var origin = $"http://localhost:{bus.Resource.ExplorerEndpoint.Port}";
        using var response = await client.GetAsync($"{origin}/$explorer/", deadline.Token);
        response.EnsureSuccessStatusCode();
        Assert.Contains("text/html", response.Content.Headers.ContentType?.MediaType);
    }

    private sealed class ExplorerImageFactAttribute : FactAttribute
    {
        public ExplorerImageFactAttribute()
        {
            if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_EXPLORER_IMAGE")))
            {
                Skip = "Set SERVICEBUSLITE_TEST_EXPLORER_IMAGE to a local bundled Explorer image name.";
            }
        }
    }

    private sealed class LocalImageFactAttribute : FactAttribute
    {
        public LocalImageFactAttribute()
        {
            if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE_TAG")))
            {
                Skip = "Set SERVICEBUSLITE_TEST_IMAGE_TAG to run against a local servicebus-lite image.";
            }
        }
    }

    private static void Allocate(EndpointReference reference, int hostPort)
    {
        var endpoint = reference.EndpointAnnotation;
        endpoint.AllocatedEndpoint = new(endpoint, "localhost", hostPort);
        var network = KnownNetworkIdentifiers.DefaultAspireContainerNetwork;
        endpoint.AllAllocatedEndpoints.AddOrUpdateAllocatedEndpoint(network,
            new(endpoint, reference.Resource.Name, endpoint.TargetPort!.Value, EndpointBindingMode.SingleAddress, null, network));
    }

    private static void Check(IReadOnlyDictionary<string, string> env, string name, string amqp, string http)
    {
        const string credentials = "SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
        var prefix = name.ToUpperInvariant();
        Assert.Equal($"Endpoint=sb://{amqp};{credentials}", env[$"ConnectionStrings__{name}"]);
        Assert.Equal(env[$"ConnectionStrings__{name}"], env[$"{prefix}_CONNECTION_STRING"]);
        Assert.Equal($"Endpoint=sb://{http};{credentials}", env[$"{prefix}_ADMIN_CONNECTION_STRING"]);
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
}
