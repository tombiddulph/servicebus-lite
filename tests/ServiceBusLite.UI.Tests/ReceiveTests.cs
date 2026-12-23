using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class ReceiveTests(ITestOutputHelper output)
{
    [Fact]
    public Task Defer_and_retrieve_a_batch_then_complete_and_abandon_independently() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync([new("first") { MessageId = "A" }, new("second") { MessageId = "B" }]);
            var panel = await OpenAsync(broker.Page);
            await Expect(Button(panel, "Complete")).ToHaveCountAsync(0);
            await panel.GetByLabel("Maximum messages").FillAsync("2");
            await Button(panel, "Receive").ClickAsync();
            await panel.GetByLabel("Select all locked deliveries").CheckAsync();
            await Button(panel, "Renew lock").ClickAsync();
            await Expect(panel.GetByText("Renewed", new() { Exact = true })).ToHaveCountAsync(2);
            await Button(panel, "Defer").ClickAsync();
            await Expect(panel.GetByText("Deferred", new() { Exact = true })).ToHaveCountAsync(2);

            await panel.GetByLabel("Retrieve deferred").CheckAsync();
            var sequences = panel.GetByLabel("Deferred sequences");
            await sequences.FillAsync("1,999");
            await Button(panel, "Receive deferred").ClickAsync();
            await Expect(panel.GetByRole(AriaRole.Alert)).ToContainTextAsync("unavailable");
            await sequences.FillAsync("1, 2");
            await Button(panel, "Receive deferred").ClickAsync();
            await panel.GetByLabel("Select delivery 1").CheckAsync();
            await Button(panel, "Complete").ClickAsync();
            await panel.GetByLabel("Select delivery 2").CheckAsync();
            await Button(panel, "Abandon").ClickAsync();
            await Expect(panel.GetByText("Completed", new() { Exact = true })).ToBeVisibleAsync();
            await Expect(panel.GetByText("Abandoned", new() { Exact = true })).ToBeVisibleAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            var redelivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("B", redelivery.MessageId);
            Assert.True(redelivery.DeliveryCount > 1);
            await receiver.CompleteMessageAsync(redelivery);
            Assert.Empty(await receiver.PeekMessagesAsync(2));
        });

    [Fact]
    public Task Subscription_dead_letter_requires_reason_and_cannot_be_dead_lettered_again() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new("invalid"));
            var panel = await OpenAsync(broker.Page, "topic=events&subscription=all");
            await Button(panel, "Receive").ClickAsync();
            await panel.GetByLabel("Select delivery 1").CheckAsync();
            await Expect(Button(panel, "Dead-letter")).ToBeDisabledAsync();
            await panel.GetByLabel("Dead-letter reason").FillAsync("InvalidOrder");
            await Button(panel, "Dead-letter").ClickAsync();
            await Expect(panel.GetByText("Dead-lettered")).ToBeVisibleAsync();
            await using var dlq = broker.Client.CreateReceiver("events", "all", new() { SubQueue = SubQueue.DeadLetter });
            Assert.Equal("InvalidOrder", (await dlq.PeekMessageAsync()).DeadLetterReason);
            await panel.GetByLabel("Receive from").SelectOptionAsync("DeadLetter");
            await Button(panel, "Receive").ClickAsync();
            await panel.GetByLabel("Select all locked deliveries").CheckAsync();
            await Expect(Button(panel, "Dead-letter")).ToHaveCountAsync(0);
            await Button(panel, "Complete").ClickAsync();
            await Expect(panel.GetByText("Completed", new() { Exact = true })).ToBeVisibleAsync();
            Assert.Empty(await dlq.PeekMessagesAsync(1, fromSequenceNumber: 0));
        });

    [Fact]
    public Task Receive_and_delete_warns_on_every_request_and_never_exposes_settlement() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("<p>original</p>"));
            await using var receiver = broker.Client.CreateReceiver("orders");
            await CaptureSocketAsync(broker.Page);
            var panel = await OpenAsync(broker.Page);
            await panel.GetByLabel("Receive mode").SelectOptionAsync("ReceiveAndDelete");
            await Button(panel, "Receive").ClickAsync();
            await Expect(panel.GetByRole(AriaRole.Alert)).ToContainTextAsync("cannot be undone");
            await Button(panel, "Cancel deletion").ClickAsync();
            Assert.Single(await receiver.PeekMessagesAsync(1));
            await Button(panel, "Receive").ClickAsync();
            await Expect(Button(panel, "Confirm receive and delete")).ToBeVisibleAsync();
            await broker.Page.EvaluateAsync("window.explorerSocket.close(4001)");
            await Expect(panel.GetByRole(AriaRole.Status)).ToContainTextAsync("Reconnected", new() { Timeout = 15000 });
            await Expect(Button(panel, "Confirm receive and delete")).ToHaveCountAsync(0);
            await Button(panel, "Receive").ClickAsync();
            await Button(panel, "Confirm receive and delete").ClickAsync();
            await Expect(panel.GetByText("Deleted", new() { Exact = true })).ToBeVisibleAsync();
            await Expect(Button(panel, "Complete")).ToHaveCountAsync(0);
            await Button(panel, "Received body 1").ClickAsync();
            await Expect(panel.GetByRole(AriaRole.Textbox)).ToHaveValueAsync("<p>original</p>");
            Assert.Empty(await receiver.PeekMessagesAsync(1, fromSequenceNumber: 0));
            await Button(panel, "Receive").ClickAsync();
            await Expect(Button(panel, "Confirm receive and delete")).ToBeVisibleAsync();
        });

    [Fact]
    public Task Opt_in_renewal_stops_on_disconnect_and_an_expired_tab_cannot_settle_redelivery() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.GotoAsync("/health");
            var admin = new ServiceBusAdministrationClient(
                $"Endpoint=sb://{new Uri(page.Url).Authority};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
            await admin.CreateQueueAsync(new CreateQueueOptions("short") { LockDuration = TimeSpan.FromSeconds(4) });
            await using var sender = broker.Client.CreateSender("short");
            await sender.SendMessageAsync(new("exclusive"));
            await CaptureSocketAsync(page);
            var first = await OpenAsync(page, "queue=short");
            await using var context = await page.Context.Browser!.NewContextAsync(new() { BaseURL = page.Url });
            var second = await OpenAsync(await context.NewPageAsync(), "queue=short");
            await Button(first, "Receive").ClickAsync();
            await first.GetByLabel("Select delivery 1").CheckAsync();
            var renew = first.GetByLabel("Auto-renew all locks");
            await Expect(renew).Not.ToBeCheckedAsync();
            await renew.CheckAsync();
            await Expect(first).ToContainTextAsync("s left");
            await Button(second, "Receive").ClickAsync();
            await Expect(second).ToContainTextAsync("timed out");
            await using var competitor = broker.Client.CreateReceiver("short");
            Assert.Null(await competitor.ReceiveMessageAsync(TimeSpan.FromMilliseconds(500)));
            await competitor.CloseAsync();
            await Expect(first.GetByText("Renewed", new() { Exact = true })).ToBeVisibleAsync();
            await page.EvaluateAsync("window.explorerSocket.close(4001)");
            await Expect(first).ToContainTextAsync("Reconnected", new() { Timeout = 15000 });
            await Expect(renew).Not.ToBeCheckedAsync();
            await Expect(first).ToContainTextAsync("Expired", new() { Timeout = 10000 });
            await Button(second, "Receive").ClickAsync();
            await second.GetByLabel("Select delivery 1").CheckAsync();
            await Expect(Button(first, "Complete")).ToBeDisabledAsync();
            await Button(second, "Complete").ClickAsync();
            await Expect(second).ToContainTextAsync("Completed");
        });

    [Fact]
    public Task Interrupted_wait_is_not_replayed_on_reconnect() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await CaptureSocketAsync(broker.Page);
            var panel = await OpenAsync(broker.Page);
            await panel.GetByLabel("Wait seconds").FillAsync("30");
            await Button(panel, "Receive").ClickAsync();
            await Expect(Button(panel, "Cancel receive")).ToBeVisibleAsync();
            await broker.Page.EvaluateAsync("window.explorerSocket.close(4001)");
            await Expect(panel.GetByRole(AriaRole.Status)).ToContainTextAsync("Peek before retrying", new() { Timeout = 15000 });
            await Expect(Button(panel, "Receive")).ToBeEnabledAsync();
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("still available"));
            await using var receiver = broker.Client.CreateReceiver("orders");
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, message.DeliveryCount);
            await receiver.CompleteMessageAsync(message);
        });

    private static Task<IAsyncDisposable> CaptureSocketAsync(IPage page) => page.AddInitScriptAsync("""
        window.WebSocket = class extends WebSocket {
            constructor(...args) { super(...args); window.explorerSocket = this; }
        };
        """);

    private static async Task<ILocator> OpenAsync(IPage page, string target = "queue=orders")
    {
        await page.OpenExplorerAsync("/$explorer/entities?" + target);
        await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
        var panel = page.GetByRole(AriaRole.Region, new() { Name = "Message receiver" });
        await Button(panel, "Receive messages").ClickAsync();
        return panel;
    }

    private static ILocator Button(ILocator panel, string name) =>
        panel.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });
}
