using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class MessageGridTests(ITestOutputHelper output)
{
    [Fact]
    public Task PeekPagesAcrossGapsAndClearsMissingSelection() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync([new("first"), new("second"), new("third")]);
            await using var receiver = broker.Client.CreateReceiver("orders");
            await receiver.DeferMessageAsync(await receiver.ReceiveMessageAsync());
            await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(), "bad order");

            var page = broker.Page;
            await page.GotoAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "orders" }).ClickAsync();
            var grid = page.GetByRole(AriaRole.Region, new() { Name = "Peek messages" });
            ILocator Button(string name) => grid.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });
            await grid.GetByLabel("From sequence").FillAsync("1");
            await grid.GetByLabel("Max rows").FillAsync("1");
            await Button("Peek").ClickAsync();
            await Expect(Button("Inspect 3")).ToHaveCountAsync(0);
            await Button("Next").PressAsync("Space");
            await Expect(Button("Inspect 3")).ToBeVisibleAsync();
            await Button("Previous").ClickAsync();
            await Expect(Button("Inspect 1")).ToBeVisibleAsync();

            await grid.GetByLabel("State").SelectOptionAsync("Active");
            await Button("Inspect 3").PressAsync("Enter");
            await Expect(Button("Inspect 3")).ToHaveAttributeAsync("aria-pressed", "true");
            await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync());
            await Button("Refresh").ClickAsync();
            await Expect(grid.GetByRole(AriaRole.Status)).ToContainTextAsync("no longer on this page");
            await Expect(page.GetByLabel("Message body")).ToHaveCountAsync(0);

            await grid.GetByLabel("Subqueue").SelectOptionAsync("DeadLetter");
            await Expect(grid.GetByText("bad order")).ToBeVisibleAsync();
            await grid.GetByLabel("From sequence").FillAsync("9007199254740993");
            await Button("Peek").ClickAsync();
            await Expect(grid.GetByText("No messages found.")).ToBeVisibleAsync();
            await Expect(grid.GetByLabel("From sequence")).ToHaveValueAsync("9007199254740993");
        });

    [Fact]
    public Task TopicShowsScheduledPublishesWithoutSubqueueControls() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("events");
            await sender.ScheduleMessageAsync(new("pending") { MessageId = "later" }, DateTimeOffset.UtcNow.AddHours(1));
            var page = broker.Page;
            await page.GotoAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "events" }).ClickAsync();
            await Expect(page.GetByRole(AriaRole.Cell, new() { Name = "later" })).ToBeVisibleAsync();
            await Expect(page.GetByLabel("Subqueue")).ToHaveCountAsync(0);
        });
}
