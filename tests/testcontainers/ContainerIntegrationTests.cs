using System.Diagnostics;
using System.Net;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using Xunit;

namespace ServiceBusLite.Testcontainers.IntegrationTests;

public sealed class ContainerIntegrationTests
{
    private static ServiceBusLiteBuilder Builder()
    {
        var image = Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE");
        return string.IsNullOrWhiteSpace(image)
            ? new ServiceBusLiteBuilder().WithLocalImage()
            : new ServiceBusLiteBuilder(image);
    }

    private static ServiceBusAdministrationClient Admin(ServiceBusLiteContainer container) =>
        new(container.GetAdministrationConnectionString());

    private static async Task SendAsync(ServiceBusLiteContainer container, string queue, string body)
    {
        await using var client = new ServiceBusClient(container.GetConnectionString());
        await using var sender = client.CreateSender(queue);
        await sender.SendMessageAsync(new ServiceBusMessage(body));
    }

    private static async Task<string?> ReceiveAsync(ServiceBusLiteContainer container, string queue)
    {
        await using var client = new ServiceBusClient(container.GetConnectionString());
        await using var receiver = client.CreateReceiver(queue);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        if (message is null)
        {
            return null;
        }

        await receiver.CompleteMessageAsync(message);
        return message.Body.ToString();
    }

    private static JsonElement InspectContainer(string containerId)
    {
        using var process = Process.Start(new ProcessStartInfo("docker", ["inspect", containerId])
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false
        }) ?? throw new InvalidOperationException("Failed to start docker inspect.");

        var output = process.StandardOutput.ReadToEnd();
        var error = process.StandardError.ReadToEnd();
        process.WaitForExit();
        if (process.ExitCode != 0)
        {
            throw new InvalidOperationException($"docker inspect failed ({process.ExitCode}): {error}");
        }

        using var document = JsonDocument.Parse(output);
        return document.RootElement[0].Clone();
    }

    private static void AssertPublishedPorts(ServiceBusLiteContainer container)
    {
        Assert.NotEqual((ushort)0, container.GetAmqpPort());
        Assert.NotEqual((ushort)0, container.GetAdministrationPort());
        Assert.NotEqual(container.GetAmqpPort(), container.GetAdministrationPort());

        var inspect = InspectContainer(container.Id);
        var requested = inspect.GetProperty("HostConfig").GetProperty("PortBindings");
        var published = inspect.GetProperty("NetworkSettings").GetProperty("Ports");
        var daemonAddresses = Environment.GetEnvironmentVariable(
            "SERVICEBUSLITE_TEST_DAEMON_HOST_IPS"
        );
        var loopback = container.Hostname is "::1" or "[::1]" ? "::1" : "127.0.0.1";
        var expected = (daemonAddresses ?? loopback).Split(',', StringSplitOptions.TrimEntries);

        AssertMapping("5672/tcp", container.GetAmqpPort());
        AssertMapping("5300/tcp", container.GetAdministrationPort());

        void AssertMapping(string port, ushort mappedPort)
        {
            var hostIp = Assert
                .Single(requested.GetProperty(port).EnumerateArray())
                .GetProperty("HostIp")
                .GetString();
            if (File.Exists("/.dockerenv") || daemonAddresses is not null)
            {
                Assert.True(string.IsNullOrEmpty(hostIp));
            }
            else
            {
                Assert.Equal(loopback, hostIp);
            }

            var mappings = published.GetProperty(port).EnumerateArray().ToArray();
            Assert.Equal(
                expected.Order(),
                mappings.Select(mapping => mapping.GetProperty("HostIp").GetString()).Order()
            );
            Assert.All(mappings, mapping =>
                Assert.Equal($"{mappedPort}", mapping.GetProperty("HostPort").GetString())
            );
        }
    }

    [Fact]
    public async Task Startup_binds_loopback_ports_and_supports_messaging_and_administration()
    {
        await using var container = Builder().Build();
        await container.StartAsync();

        AssertPublishedPorts(container);
        Assert.Contains($":{container.GetAmqpPort()};", container.GetConnectionString());
        Assert.Contains($":{container.GetAdministrationPort()};", container.GetAdministrationConnectionString());

        await SendAsync(container, "orders", "hello");
        Assert.Equal("hello", await ReceiveAsync(container, "orders"));

        var admin = Admin(container);
        await admin.CreateQueueAsync("crud-queue");
        Assert.True(await admin.QueueExistsAsync("crud-queue"));
        await admin.DeleteQueueAsync("crud-queue");
        Assert.False(await admin.QueueExistsAsync("crud-queue"));

        await admin.CreateTopicAsync("crud-topic");
        Assert.True(await admin.TopicExistsAsync("crud-topic"));
        await admin.DeleteTopicAsync("crud-topic");
        Assert.False(await admin.TopicExistsAsync("crud-topic"));
    }

    [Fact]
    public async Task Readiness_health_endpoint_requires_loopback_host_header_and_supports_opt_in_non_loopback_host()
    {
        var optInHost = Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_NON_LOOPBACK_HOST");
        var previousOverride = TestcontainersSettings.DockerHostOverride;
        if (!string.IsNullOrWhiteSpace(optInHost))
        {
            TestcontainersSettings.DockerHostOverride = optInHost.Trim();
        }

        try
        {
            await using var container = Builder().Build();
            await container.StartAsync();
            AssertPublishedPorts(container);

            if (!string.IsNullOrWhiteSpace(optInHost))
            {
                var trimmedHost = optInHost.Trim();
                Assert.Equal(trimmedHost, container.Hostname);
                Assert.Contains($"Endpoint=sb://{trimmedHost}:{container.GetAmqpPort()};", container.GetConnectionString());
            }

            using var http = new HttpClient();
            var healthUri = new Uri($"http://{container.Hostname}:{container.GetAdministrationPort()}/health");

            using var nonLoopbackRequest = new HttpRequestMessage(HttpMethod.Get, healthUri);
            nonLoopbackRequest.Headers.Host = $"{(string.IsNullOrWhiteSpace(optInHost) ? "docker" : optInHost.Trim())}:{container.GetAdministrationPort()}";
            using var rejected = await http.SendAsync(nonLoopbackRequest);
            Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);

            using var readinessRequest = new HttpRequestMessage(HttpMethod.Get, healthUri);
            readinessRequest.Headers.Host = "localhost";
            using var ready = await http.SendAsync(readinessRequest);
            Assert.Equal(HttpStatusCode.OK, ready.StatusCode);
            Assert.Equal("""{"ready":true}""", (await ready.Content.ReadAsStringAsync()).Trim());

            await SendAsync(container, "orders", "readiness-amqp");
            Assert.Equal("readiness-amqp", await ReceiveAsync(container, "orders"));
        }
        finally
        {
            TestcontainersSettings.DockerHostOverride = previousOverride;
        }
    }

    [Fact]
    public async Task File_configuration_applies_and_routes_sql_filter_with_action()
    {
        await using var container = Builder()
            .WithConfigFile(Path.Combine(AppContext.BaseDirectory, "Config.json"))
            .Build();
        await container.StartAsync();

        var admin = Admin(container);
        Assert.Equal(3, (await admin.GetQueueAsync("orders")).Value.MaxDeliveryCount);
        Assert.True(await admin.TopicExistsAsync("events"));

        await using var client = new ServiceBusClient(container.GetConnectionString());
        await using var sender = client.CreateSender("events");
        var message = new ServiceBusMessage("west");
        message.ApplicationProperties["region"] = "west";
        await sender.SendMessageAsync(message);

        await using var receiver = client.CreateReceiver("events", "west");
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
        Assert.NotNull(received);
        Assert.Equal("west", received.Body.ToString());
        Assert.Equal("yes", received.ApplicationProperties["routed"]);
        await receiver.CompleteMessageAsync(received);
    }

    [Fact]
    public async Task Inline_configuration_creates_queue_and_last_config_wins()
    {
        const string json = """{"UserConfig":{"Namespaces":[{"Name":"sbemulatorns","Queues":[{"Name":"custom"}]}]}}""";
        await using var container = Builder()
            .WithConfigFile(Path.Combine(AppContext.BaseDirectory, "Config.json"))
            .WithConfigJson(json)
            .Build();
        await container.StartAsync();

        var admin = Admin(container);
        Assert.True(await admin.QueueExistsAsync("custom"));
        Assert.False(await admin.TopicExistsAsync("events"));
        await SendAsync(container, "custom", "inline");
        Assert.Equal("inline", await ReceiveAsync(container, "custom"));
    }

    [Fact]
    public async Task Data_persists_across_containers()
    {
        await using var volume = new VolumeBuilder().Build();
        await volume.CreateAsync();

        var builder = Builder()
            .WithVolumeMount(volume, "/data")
            .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", "/data/broker.db");

        await using (var first = builder.Build())
        {
            await first.StartAsync();
            await SendAsync(first, "orders", "persisted");
            await first.StopAsync();
        }

        await using var second = builder.Build();
        await second.StartAsync();
        Assert.Equal("persisted", await ReceiveAsync(second, "orders"));
    }

    [Fact]
    public async Task Containers_are_isolated()
    {
        await using var first = Builder().Build();
        await using var second = Builder().Build();
        await Task.WhenAll(first.StartAsync(), second.StartAsync());

        await SendAsync(first, "orders", "first");
        await SendAsync(second, "orders", "second");
        Assert.Equal("first", await ReceiveAsync(first, "orders"));
        Assert.Equal("second", await ReceiveAsync(second, "orders"));
    }
}
