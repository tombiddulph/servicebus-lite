using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.Tests;

public class DistributedApplicationTests
{
    [LocalImageFact]
    public async Task Concurrent_apphosts_isolate_brokers_and_route_project_and_container_clients()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = deadline.Token;
        var tag = Environment.GetEnvironmentVariable("SERVICEBUSLITE_TEST_IMAGE_TAG")!;
        await using var first = DistributedApplicationTestingBuilder.Create([]);
        await using var second = DistributedApplicationTestingBuilder.Create([]);
        var left = first.AddServiceBusLite("messaging").WithLocalImage(tag);
        var right = second.AddServiceBusLite("messaging").WithLocalImage(tag);

        var probe = Path.Combine(AppContext.BaseDirectory, "Probe");
        var project = first.AddDotnetProject("project", Path.Combine(probe, "Probe.csproj"))
            .WithArgs("project").WithReference(left).WaitFor(left, WaitBehavior.StopOnResourceUnavailable);
        // The broker image is headless and has no managed runtime.
        first.AddContainer("worker", "mcr.microsoft.com/dotnet/aspnet", "11.0.1")
            .WithImageSHA256("7307feb1b08419ff3d001b9f0280fbc090f5ec31f8de3caddac5b460e9e284a9")
            .WithImagePullPolicy(ImagePullPolicy.Missing)
            .WithBindMount(Path.Combine(probe, "bin", "probe"), "/probe", isReadOnly: true)
            .WithEntrypoint("dotnet").WithArgs("/probe/Probe.dll", "worker")
            .WithReference(left).WaitFor(left, WaitBehavior.StopOnResourceUnavailable).WaitForCompletion(project);

        await using var a = await first.BuildAsync(ct);
        await using var b = await second.BuildAsync(ct);
        await Task.WhenAll(a.StartAsync(ct), b.StartAsync(ct));
        await Task.WhenAll(a.ResourceNotifications.WaitForResourceHealthyAsync("messaging", ct),
            b.ResourceNotifications.WaitForResourceHealthyAsync("messaging", ct));
        foreach (var endpoint in new[] { "amqp", "http" })
        {
            Assert.NotEqual(a.GetEndpoint("messaging", endpoint).Port, b.GetEndpoint("messaging", endpoint).Port);
        }

        const string queue = "isolation";
        var adminA = new ServiceBusAdministrationClient(await left.Resource.AdministrationConnectionStringExpression.GetValueAsync(ct));
        var adminB = new ServiceBusAdministrationClient(await right.Resource.AdministrationConnectionStringExpression.GetValueAsync(ct));
        await adminA.CreateQueueAsync(queue, ct);
        Assert.False((await adminB.QueueExistsAsync(queue, ct)).Value);
        await adminB.CreateQueueAsync(queue, ct);

        await using var clientA = new ServiceBusClient(await a.GetConnectionStringAsync("messaging", ct));
        await using var clientB = new ServiceBusClient(await b.GetConnectionStringAsync("messaging", ct));
        await using var senderA = clientA.CreateSender(queue);
        await using var senderB = clientB.CreateSender(queue);
        await Task.WhenAll(senderA.SendMessageAsync(new ServiceBusMessage("left"), ct),
            senderB.SendMessageAsync(new ServiceBusMessage("right"), ct));
        await using var receiverA = clientA.CreateReceiver(queue);
        await using var receiverB = clientB.CreateReceiver(queue);
        Assert.Equal("left", Assert.Single(await receiverA.PeekMessagesAsync(2, cancellationToken: ct)).Body.ToString());
        Assert.Equal("right", Assert.Single(await receiverB.PeekMessagesAsync(2, cancellationToken: ct)).Body.ToString());
        await adminA.DeleteQueueAsync(queue, ct);
        Assert.True((await adminB.QueueExistsAsync(queue, ct)).Value);

        foreach (var name in new[] { "project", "worker" })
        {
            var result = await a.ResourceNotifications.WaitForResourceAsync(name,
                e => e.Snapshot.ExitCode.HasValue || e.Snapshot.State?.Text == KnownResourceStates.FailedToStart, ct);
            Assert.True(result.Snapshot.ExitCode == 0, $"{name}: {result.Snapshot.State?.Text}, exit {result.Snapshot.ExitCode}");
            Assert.False((await adminB.QueueExistsAsync(name, ct)).Value);
            await using var replacement = clientA.CreateReceiver(name);
            var message = await replacement.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
            Assert.NotNull(message);
            Assert.Equal(name, message.Body.ToString());
            Assert.Equal(2, message.DeliveryCount);
            await replacement.CompleteMessageAsync(message, ct);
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
}
