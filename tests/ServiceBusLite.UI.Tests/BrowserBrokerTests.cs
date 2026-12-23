using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;

namespace ServiceBusLite.UI.Tests;

public sealed class BrowserBrokerTests(ITestOutputHelper output)
{
    [Fact]
    public Task ExplorerNavigationDoesNotRetryAnOrdinaryScriptFailure() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            var requests = 0;
            await page.RouteAsync("**/_framework/blazor.web*.js", route =>
                ++requests == 1 ? route.AbortAsync() : route.ContinueAsync());

            await page.OpenExplorerAsync("/$explorer/");

            Assert.Equal(1, requests);
            await Assertions.Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" }))
                .ToBeDisabledAsync();
        });

    [Fact]
    public async Task ParallelBrokersAreReadyAndOnlyExposeTheirOwnMessages()
    {
        var bothSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sent = 0;
        await Task.WhenAll(
            NativeHeadlessBroker.RunAsync(output, sqlite: false, broker => CheckAsync(broker, "memory")),
            NativeHeadlessBroker.RunAsync(output, sqlite: true, broker => CheckAsync(broker, "sqlite")));

        async Task CheckAsync(NativeHeadlessBroker broker, string id)
        {
            using var http = new HttpClient { BaseAddress = broker.AdministrationEndpoint };
            using var response = await http.GetAsync("/health");
            Assert.Equal(System.Net.HttpStatusCode.OK, response.StatusCode);
            using var health = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            Assert.True(health.RootElement.GetProperty("ready").GetBoolean());

            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new ServiceBusMessage("synthetic") { MessageId = id });
            if (Interlocked.Increment(ref sent) == 2)
            {
                bothSent.SetResult();
            }

            await bothSent.Task.WaitAsync(TimeSpan.FromSeconds(30));

            await using var receiver = broker.Client.CreateReceiver("events", "all");
            var message = Assert.Single(await receiver.PeekMessagesAsync(2));
            Assert.Equal(id, message.MessageId);
        }
    }

    [Fact]
    public async Task FailedWorkflowClosesBrowserAndClientAndRemovesSqliteFiles()
    {
        BrowserBroker? started = null;
        var failure = new InvalidOperationException("Forced workflow failure");
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            BrowserBroker.RunAsync(output, sqlite: true, broker =>
            {
                started = broker;
                Assert.True(File.Exists(Path.Combine(broker.DataDirectory, "broker.db-wal")));
                throw failure;
            }));

        Assert.Same(failure, error);
        Assert.NotNull(started);
        Assert.True(started.Page.IsClosed);
        Assert.False(started.Page.Context.Browser!.IsConnected);
        Assert.True(started.Client.IsClosed);
        Assert.False(Directory.Exists(started.DataDirectory));
    }
}
