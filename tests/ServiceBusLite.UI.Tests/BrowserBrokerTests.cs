using Azure.Messaging.ServiceBus;
using Xunit;
using Xunit.Abstractions;

namespace ServiceBusLite.UI.Tests;

public sealed class BrowserBrokerTests(ITestOutputHelper output)
{
    [Fact]
    public async Task ParallelBrokersAreReadyAndOnlyExposeTheirOwnMessages()
    {
        var bothSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sent = 0;
        await Task.WhenAll(
            BrowserBroker.RunAsync(output, sqlite: false, broker => CheckAsync(broker, "memory")),
            BrowserBroker.RunAsync(output, sqlite: true, broker => CheckAsync(broker, "sqlite")));

        async Task CheckAsync(BrowserBroker broker, string id)
        {
            var response = await broker.Page.GotoAsync("/health");
            Assert.NotNull(response);
            Assert.Equal(200, response.Status);
            Assert.True((await response.JsonAsync())?.GetProperty("ready").GetBoolean());

            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new ServiceBusMessage("synthetic") { MessageId = id });
            if (Interlocked.Increment(ref sent) == 2)
                bothSent.SetResult();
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
