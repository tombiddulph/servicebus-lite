using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class SearchTests(ITestOutputHelper output)
{
    [Fact]
    public Task RecoveryRequiresAReviewOfTheCurrentSelectionAndPreservesLockedMessages() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await using var receiver = broker.Client.CreateReceiver("orders");
            await using var dlq = broker.Client.CreateReceiver("orders", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            await sender.SendMessagesAsync([new("locked"), new("move"), new("keep")]);
            for (var i = 0; i < 3; i++)
            {
                await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "Retry");
            }

            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            var search = page.GetByRole(AriaRole.Region, new() { Name = "Message search", Exact = true });
            ILocator Button(string name) => search.GetByRole(AriaRole.Button, new() { Name = name });
            await Button("Search and export messages").ClickAsync();
            await search.GetByLabel("Search subqueue").SelectOptionAsync("DeadLetter");
            await Button("Search entity").ClickAsync();
            await search.GetByLabel("Select 1").CheckAsync();
            var review = Button("Review DLQ recovery");
            await review.PressAsync("Enter");
            await Expect(Button("Cancel recovery")).ToBeFocusedAsync();
            await page.Keyboard.PressAsync("Enter");
            await Expect(review).ToBeFocusedAsync();
            await review.ClickAsync();
            await Expect(Button("Move eligible messages")).ToBeDisabledAsync();
            await search.GetByLabel("Select 2").CheckAsync();
            await Expect(Button("Move eligible messages")).ToHaveCountAsync(0);
            await Button("Review DLQ recovery (2)").ClickAsync();
            await Expect(search.GetByText("#2: orders × 1")).ToBeVisibleAsync();
            var locked = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            await search.GetByLabel("Type orders to confirm recovery").FillAsync("orders");
            await Button("Move eligible messages").PressAsync("Enter");
            await Expect(search.GetByRole(AriaRole.Status)).ToContainTextAsync("#1: Skipped; #2: Committed");
            await dlq.CompleteMessageAsync(locked);
            Assert.Equal("keep", Assert.Single(await dlq.PeekMessagesAsync(5)).Body.ToString());
            Assert.Equal("move", Assert.Single(await receiver.PeekMessagesAsync(5)).Body.ToString());
        });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task FindsBeyondPeekPageAndDownloadsOnlyExplicitSelection(bool sqlite) =>
        BrowserBroker.RunAsync(output, sqlite, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync(Enumerable.Range(1, 100).Select(i =>
                new ServiceBusMessage("ordinary") { MessageId = $"order-{i}" }));
            await sender.SendMessageAsync(new ServiceBusMessage("private needle")
            {
                MessageId = "late",
                Subject = "invoice",
                ApplicationProperties = { ["priority"] = 42 }
            });
            byte[] binary = [0, 255, 128];
            await sender.SendMessageAsync(new ServiceBusMessage(binary)
            {
                MessageId = "binary",
                Subject = "invoice",
                ApplicationProperties = { ["priority"] = 42 }
            });

            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true }).ClickAsync();
            var search = page.GetByRole(AriaRole.Region, new() { Name = "Message search", Exact = true });
            ILocator Button(string name) => search.GetByRole(AriaRole.Button, new() { Name = name });
            await Expect(search.GetByLabel("Search body")).ToHaveCountAsync(0);
            await Button("Search and export messages").ClickAsync();
            await search.GetByLabel("Search body").CheckAsync();
            await search.GetByLabel("Body contains").FillAsync("private needle");
            await Button("Search entity").ClickAsync();
            await Expect(search.GetByText("Partial results.", new() { Exact = false })).ToBeVisibleAsync();
            await Button("Continue search").ClickAsync();
            await Expect(search.GetByText("1 non-text")).ToBeVisibleAsync();
            var target = search.GetByRole(AriaRole.Link, new() { Name = "101" });
            await Expect(target).ToBeVisibleAsync();
            Assert.DoesNotContain("needle", page.Url);
            Assert.DoesNotContain("needle", await search.InnerTextAsync());

            await search.GetByLabel("Search body").UncheckAsync();
            await search.GetByLabel("Subject", new() { Exact = true }).FillAsync("invoice");
            await search.GetByLabel("Application property").FillAsync("priority");
            await search.GetByLabel("AMQP type").FillAsync("int");
            await search.GetByLabel("Property value").FillAsync("42");
            await Button("Search entity").ClickAsync();
            await search.GetByLabel("Select 101").CheckAsync();
            await search.GetByLabel("Filter this results page").FillAsync("binary");
            await Expect(target).ToHaveCountAsync(0);
            await Expect(Button("Download selected")).ToBeDisabledAsync();
            await search.GetByLabel("Select 102").CheckAsync();
            var download = await page.RunAndWaitForDownloadAsync(() => Button("Download selected").ClickAsync());
            using var export = JsonDocument.Parse(await File.ReadAllBytesAsync(await download.PathAsync()));
            var item = Assert.Single(export.RootElement.EnumerateArray());
            Assert.Equal("102", item.GetProperty("SequenceNumber").GetString());
            Assert.Equal(binary, item.GetProperty("Body").GetBytesFromBase64());
            Assert.Equal("int", item.GetProperty("ApplicationProperties").GetProperty("priority").GetProperty("Type").GetString());
            await search.GetByLabel("Filter this results page").ClearAsync();
            await target.ClickAsync();
            await Expect(page.GetByLabel("Message body")).ToHaveValueAsync("private needle");
            Assert.Contains("sequence=101", page.Url);
            Assert.Contains("from=101", page.Url);
            Assert.Contains("subqueue=Main", page.Url);
        });

    [Fact]
    public Task DeletionReviewsOnlyTheSelectedSearchResults() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync([new("first"), new("preserve"), new("third")]);
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            var search = page.GetByRole(AriaRole.Region, new() { Name = "Message search", Exact = true });
            ILocator Button(string name) => search.GetByRole(AriaRole.Button, new() { Name = name });
            await Button("Search and export messages").ClickAsync();
            await Button("Search entity").ClickAsync();
            await search.GetByLabel("Select 1").CheckAsync();
            await search.GetByLabel("Select 3").CheckAsync();
            await search.GetByText("Delete messages", new() { Exact = true }).ClickAsync();
            await Button("Review purge: selected search results (2)").ClickAsync();
            await Expect(search.GetByText("Eligible (2): 1, 3")).ToBeVisibleAsync();
            await search.GetByLabel("Type orders to confirm deletion").FillAsync("orders");
            await Button("Delete eligible messages").ClickAsync();
            await Expect(search.GetByRole(AriaRole.Status)).ToContainTextAsync("Deleted 2: 1, 3.");
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Equal("preserve", Assert.Single(await receiver.PeekMessagesAsync(3)).Body.ToString());
        });

    [Fact]
    public Task ReportsRemovedSelectionWithoutExportingNextMessage() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync([new("first"), new("second")]);
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true }).ClickAsync();
            var search = page.GetByRole(AriaRole.Region, new() { Name = "Message search", Exact = true });
            await search.GetByRole(AriaRole.Button, new() { Name = "Search and export messages" }).ClickAsync();
            await search.GetByRole(AriaRole.Button, new() { Name = "Search entity" }).ClickAsync();
            await search.GetByLabel("Select 1").CheckAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
            await search.GetByRole(AriaRole.Button, new() { Name = "Download selected" }).ClickAsync();
            await Expect(search.GetByRole(AriaRole.Status)).ToContainTextAsync("Exported 0. Skipped stale sequences: 1.");
        });
}
