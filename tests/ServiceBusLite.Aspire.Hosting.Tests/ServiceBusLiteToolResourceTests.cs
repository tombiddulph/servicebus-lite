using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Text.Json.Nodes;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.Tests;

public class ServiceBusLiteToolResourceTests
{
    private static string? Feed => Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_TOOL_FEED");

    [Fact]
    public void Publish_and_missing_package_fail_before_registration()
    {
        var publish = DistributedApplication.CreateBuilder(["--AppHost:Operation=publish"]);
        Assert.Throws<InvalidOperationException>(() => publish.AddServiceBusLiteTool("bus", "."));
        var builder = DistributedApplication.CreateBuilder();
        using var empty = builder.FileSystemService.TempDirectory.CreateTempSubdirectory();
        var error = Assert.Throws<FileNotFoundException>(() => builder.AddServiceBusLiteTool("bus", empty.Path));
        Assert.Contains("ServiceBusLite.0.1.0-preview.2.nupkg", error.FileName);
        Assert.DoesNotContain(builder.Resources, r => r is ServiceBusLiteToolResource);
    }

    [Fact]
    public async Task Tool_uses_only_the_pinned_local_package_and_dynamic_direct_ports()
    {
        var builder = CreateBuilder();
        using var feed = builder.FileSystemService.TempDirectory.CreateTempSubdirectory("local feed ");
        File.WriteAllText(Path.Combine(feed.Path, "ServiceBusLite.0.1.0-preview.2.nupkg"), "");
        var bus = builder.AddServiceBusLiteTool("messaging", feed.Path).Resource;
        Assert.Equal("dotnet", bus.Command);
        var config = await ExecutionConfigurationBuilder.Create(bus).WithArgumentsConfig()
            .BuildAsync(new(DistributedApplicationOperation.Run), NullLogger.Instance, CancellationToken.None);
        Assert.Null(config.Exception);
        Assert.Equal(["tool", "exec", "--yes", "--source", feed.Path, "ServiceBusLite@0.1.0-preview.2"],
            config.Arguments.Select(a => a.Value));
        Assert.Single(bus.Annotations.OfType<HealthCheckAnnotation>());
        foreach (var endpoint in new[] { bus.AmqpEndpoint, bus.HttpEndpoint })
        {
            Assert.Null(endpoint.EndpointAnnotation.Port);
            Assert.Null(endpoint.TargetPort);
            Assert.False(endpoint.EndpointAnnotation.IsProxied);
        }
    }

    [LocalToolFact]
    public async Task Container_consumers_are_rejected_before_launch()
    {
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging", Feed!);
        builder.AddContainer("worker", "worker").WithReference(bus);
        await using var app = builder.Build();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => app.StartAsync());
        Assert.Contains("loopback-only", error.Message);
    }

    [LocalToolFact]
    public async Task AppHosts_isolate_ports_and_storage_and_restart_the_packed_tool()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = deadline.Token;
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging", Feed!);
        var consumer = builder.AddExecutable("consumer", "dotnet", ".", "--version")
            .WithReference(bus).WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
        var secondBuilder = CreateBuilder();
        var second = secondBuilder.AddServiceBusLiteTool("messaging", Feed!);
        int[] ports;
        await using (var app = builder.Build())
        await using (var other = secondBuilder.Build())
        {
            await Task.WhenAll(app.StartAsync(ct), other.StartAsync(ct));
            await Task.WhenAll(Healthy(app), Healthy(other));
            await app.ResourceNotifications.WaitForResourceAsync("consumer", KnownResourceStates.Finished, ct);
            Assert.NotEqual(bus.Resource.WorkingDirectory, second.Resource.WorkingDirectory);
            ports = [bus.Resource.AmqpEndpoint.Port, bus.Resource.HttpEndpoint.Port,
                second.Resource.AmqpEndpoint.Port, second.Resource.HttpEndpoint.Port];
            Assert.Equal(4, ports.Distinct().Count());
            var listeners = IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners();
            foreach (var port in ports)
            {
                Assert.Equal(IPAddress.Loopback, Assert.Single(listeners, ep => ep.Port == port).Address);
            }

            var config = await ExecutionConfigurationBuilder.Create(consumer.Resource)
                .WithEnvironmentVariablesConfig()
                .BuildAsync(new(DistributedApplicationOperation.Run), NullLogger.Instance, ct);
            Assert.Null(config.Exception);
            var env = config.EnvironmentVariables.ToDictionary();
            var connection = env["ConnectionStrings__messaging"];
            Assert.Equal(env["MESSAGING_CONNECTION_STRING"], connection);
            var admin = new ServiceBusAdministrationClient(env["MESSAGING_ADMIN_CONNECTION_STRING"]);
            const string queue = "smoke";
            await admin.CreateQueueAsync(queue, ct);
            var otherAdmin = new ServiceBusAdministrationClient(
                await second.Resource.AdministrationConnectionStringExpression.GetValueAsync(ct));
            Assert.False((await otherAdmin.QueueExistsAsync(queue, ct)).Value);
            await using (var client = new ServiceBusClient(connection))
            {
                await using var sender = client.CreateSender(queue);
                await sender.SendMessageAsync(new ServiceBusMessage("order"), ct);
            }

            var stop = await app.ResourceCommands.ExecuteCommandAsync("messaging", KnownResourceCommands.StopCommand, ct);
            Assert.True(stop.Success, stop.Message);
            await app.ResourceNotifications.WaitForResourceAsync("messaging", KnownResourceStates.TerminalStates, ct);
            var start = await app.ResourceCommands.ExecuteCommandAsync("messaging", KnownResourceCommands.StartCommand, ct);
            Assert.True(start.Success, start.Message);
            await Healthy(app);
            await using var restarted = new ServiceBusClient(connection);
            await using var receiver = restarted.CreateReceiver(queue);
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
            Assert.NotNull(message);
            Assert.Equal("order", message.Body.ToString());
            await receiver.CompleteMessageAsync(message, ct);
            await Task.WhenAll(app.StopAsync(ct), other.StopAsync(ct));
        }
        Assert.False(Directory.Exists(bus.Resource.WorkingDirectory));
        Assert.False(Directory.Exists(second.Resource.WorkingDirectory));
        Assert.DoesNotContain(IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners(), ep => ports.Contains(ep.Port));

        Task Healthy(DistributedApplication app) => app.ResourceNotifications
            .WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct);
    }

    [LocalToolFact]
    public async Task Missing_sdk_reports_the_required_version_and_blocks_the_consumer()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = deadline.Token;
        var builder = CreateBuilder();
        var bus = builder.AddServiceBusLiteTool("messaging", Feed!).WithExplicitStart();
        builder.AddExecutable("consumer", "dotnet", ".", "--version")
            .WithReference(bus).WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
        await using var app = builder.Build();
        var startup = app.StartAsync(ct);
        try
        {
            await app.ResourceNotifications.WaitForResourceAsync("consumer", KnownResourceStates.Waiting, ct);
            // Search only this launcher's working directory, which contains no SDK.
            var path = Path.Combine(bus.Resource.WorkingDirectory, "global.json");
            var config = JsonNode.Parse(File.ReadAllText(path))!;
            Assert.False(config["sdk"]!["allowPrerelease"]!.GetValue<bool>());
            config["sdk"]!["paths"] = new JsonArray(".");
            File.WriteAllText(path, config.ToJsonString());

            var start = await app.ResourceCommands.ExecuteCommandAsync("messaging", KnownResourceCommands.StartCommand, ct);
            Assert.True(start.Success, start.Message);
            await Assert.ThrowsAsync<DistributedApplicationException>(() => app.ResourceNotifications
                .WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, ct));
            var logs = app.Services.GetRequiredService<ResourceLoggerService>();
            var lines = await logs.GetAllAsync(bus.Resource).ToListAsync(ct);
            var output = string.Join('\n', lines.SelectMany(batch => batch).Select(line => line.Content));
            Assert.Contains("11.0.100", output);
            Assert.Contains("aka.ms/dotnet/sdk-not-found", output);
            Assert.True(app.ResourceNotifications.TryGetCurrentState("consumer", out var consumer));
            // A very fast exit can be observed before Running, failing the dependency immediately.
            if (consumer.Snapshot.State?.Text == KnownResourceStates.Waiting)
            {
                Assert.False(startup.IsCompleted);
            }
            else
            {
                Assert.Equal(KnownResourceStates.FailedToStart, consumer.Snapshot.State?.Text);
            }
        }
        finally
        {
            await deadline.CancelAsync();
            try { await startup; }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
            await app.StopAsync();
        }
    }

    [LocalToolFact]
    public async Task Occupied_port_fails_readiness()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        using var occupied = new TcpListener(IPAddress.Loopback, 0);
        occupied.Start();
        var builder = CreateBuilder();
        builder.AddServiceBusLiteTool("messaging", Feed!)
            .WithEndpoint("amqp", e => e.Port = ((IPEndPoint)occupied.LocalEndpoint).Port);
        await using var app = builder.Build();
        await app.StartAsync(deadline.Token);
        await Assert.ThrowsAsync<DistributedApplicationException>(() => app.ResourceNotifications
            .WaitForResourceHealthyAsync("messaging", WaitBehavior.StopOnResourceUnavailable, deadline.Token));
        await app.StopAsync(deadline.Token);
    }

    private static IDistributedApplicationBuilder CreateBuilder() =>
        DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });

    private sealed class LocalToolFactAttribute : FactAttribute
    {
        public LocalToolFactAttribute()
        {
            if (string.IsNullOrWhiteSpace(Feed))
            {
                Skip = "Set SERVICEBUSLITE_TEST_TOOL_FEED to a local folder containing the packed ServiceBusLite tool.";
            }
        }
    }
}
