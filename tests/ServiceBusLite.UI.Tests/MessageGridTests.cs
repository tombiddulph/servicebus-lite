using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using ServiceBusLite.Management;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class MessageGridTests(ITestOutputHelper output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task FullPageReadsOnceWithoutDetailsAndSupportsOlderBrokers(bool legacy)
    {
        var reader = new CountingReader(legacy);
        return BrowserBroker.RunWithReaderAsync(output, reader, async (page, _) =>
        {
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "orders" }).ClickAsync();
            var grid = page.GetByRole(AriaRole.Region, new() { Name = "Peek messages" });
            await Expect(grid.GetByRole(AriaRole.Button, new() { Name = "Inspect 100" }))
                .ToHaveCountAsync(1);
            Assert.Equal(1, reader.Pages);
            await grid.GetByText("Columns and saved views").ClickAsync();
            await grid.GetByLabel("Application properties").FillAsync("priority");
            await grid.GetByLabel("View name").ClickAsync();
            await Expect(grid.Locator("td[data-column='Property: priority']").Last)
                .ToHaveTextAsync(legacy ? "Unavailable" : "level-100");
            await Expect(grid.GetByRole(AriaRole.Button, new() { Name = "Refresh", Exact = true }))
                .ToBeEnabledAsync();
            Assert.Equal(legacy ? 3 : 2, reader.Pages);
            Assert.Equal(0, reader.Details);
        });
    }

    private sealed class CountingReader(bool legacy) : IManagementReader
    {
        private readonly EntityId orders = new(EntityKind.Queue, "orders", Guid.NewGuid());
        public int Pages, Details;

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken token) =>
            Task.FromResult(new BrokerSummary(true, "test", "memory", DateTimeOffset.UtcNow));

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken token) =>
            Task.FromResult(
                new EntityPage(
                    query.Kind == EntityKind.Queue ? [new(orders, false, false, true, true)] : []
                )
            );

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken token) =>
            Task.FromResult(new MessageCounts(100, 0, 0, 0, 0, DateTimeOffset.UtcNow));

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken token)
        {
            Pages++;
            if (legacy && query.PropertyNames is not null)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Unknown field.");
            }
            return Task.FromResult(new MessagePage([.. Enumerable.Range(1, query.Limit).Select(i =>
                new MessageSummary(new(orders, query.Subqueue, i), DeliveryState.Active, DateTimeOffset.UnixEpoch, 0, 42)
                {
                    PropertyValues = query.PropertyNames is ["priority"]
                        ? new Dictionary<string, string?> { ["priority"] = $"level-{i}" } : null
                })]));
        }

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken token)
        {
            Details++;
            throw new ManagementException(ManagementError.NotFound, "Unexpected inspection.");
        }
    }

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
            await page.OpenExplorerAsync("/$explorer/entities");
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

            await page.GetByRole(AriaRole.Link, new() { Name = "Show dead letters: 1" }).ClickAsync();
            await Expect(grid.GetByLabel("Subqueue")).ToHaveValueAsync("DeadLetter");
            await Expect(grid.GetByText("bad order")).ToBeVisibleAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "Show deferred: 1" }).PressAsync("Enter");
            await Expect(grid.GetByLabel("Subqueue")).ToHaveValueAsync("Main");
            await Expect(grid.GetByLabel("State")).ToHaveValueAsync("Deferred");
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
    public Task ExactLinkReloadsAndNeverFallsForwardOrAcrossInstances() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync([new("original"), new("later")]);
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "orders" }).PressAsync("Enter");
            var grid = page.GetByRole(AriaRole.Region, new() { Name = "Peek messages" });
            await grid.GetByLabel("State").SelectOptionAsync("Active");
            await page.WaitForURLAsync("**state=Active*");
            await grid.GetByLabel("From sequence").FillAsync("1");
            await grid.GetByRole(AriaRole.Button, new() { Name = "Peek", Exact = true }).PressAsync("Enter");
            await page.WaitForURLAsync("**from=1*");
            await grid.GetByRole(AriaRole.Button, new() { Name = "Inspect 1" }).PressAsync("Enter");
            await page.WaitForURLAsync("**sequence=1*");
            var link = page.Url;
            Assert.Contains("state=Active", link);
            Assert.Contains("subqueue=Main", link);
            Assert.Contains("from=1", link);
            await page.ReloadExplorerAsync();
            var body = page.GetByLabel("Message body");
            await Expect(body).ToHaveValueAsync("original");
            await Expect(grid.GetByLabel("State")).ToHaveValueAsync("Active");

            await using var receiver = broker.Client.CreateReceiver("orders");
            await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(), "moved");
            await page.ReloadExplorerAsync();
            await Expect(grid.GetByRole(AriaRole.Status)).ToContainTextAsync("Message no longer available");
            await Expect(grid.GetByRole(AriaRole.Button, new() { Name = "Inspect 2" }))
                .ToHaveAttributeAsync("aria-pressed", "false");
            await Expect(body).ToHaveCountAsync(0);

            await page.OpenExplorerAsync(link.Replace("subqueue=Main", "subqueue=DeadLetter"));
            await Expect(grid.GetByText("moved")).ToBeVisibleAsync();
            await Expect(body).ToHaveValueAsync("original");

            await page.OpenExplorerAsync(link.Replace("subqueue=Main", "subqueue=invalid"));
            await Expect(grid.GetByRole(AriaRole.Status)).ToContainTextAsync("Invalid message link");
            await Expect(body).ToHaveCountAsync(0);
            var stale = System.Text.RegularExpressions.Regex.Replace(link, "instance=[^&]+", $"instance={Guid.NewGuid()}");
            await page.OpenExplorerAsync(stale.Replace("sequence=1", "sequence=2"));
            await Expect(page.GetByText("This entity was removed or recreated.", new() { Exact = false })).ToBeVisibleAsync();
            await Expect(body).ToHaveCountAsync(0);
        });

    [Fact]
    public Task SavedColumnsAndRefreshPreserveSelectionAndViewport() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync(Enumerable.Range(1, 30).Select(i => new ServiceBusMessage($"body-{i}")
            {
                CorrelationId = $"batch-{i}",
                ApplicationProperties = { ["priority"] = $"level-{i}", ["note"] = new string('x', 255) + "😀" }
            }));
            var page = broker.Page;
            await page.SetViewportSizeAsync(480, 600);
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.Locator("#toggle-directory").ClickAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "orders" }).ClickAsync();
            var grid = page.GetByRole(AriaRole.Region, new() { Name = "Peek messages" });
            ILocator Button(string name) => grid.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });
            await grid.GetByText("Columns and saved views").PressAsync("Enter");
            await Button("Correlation ID").PressAsync("Space");
            await grid.GetByLabel("Application properties").FillAsync("priority,note,missing");
            await grid.GetByLabel("View name").FillAsync("Tracing");
            await Expect(grid.GetByRole(AriaRole.Cell, new() { Name = "level-25" })).ToBeVisibleAsync();
            await Expect(Button("Save view")).ToBeEnabledAsync();
            await Button("Save view").PressAsync("Enter");
            await Expect(Button("Use Tracing")).ToBeVisibleAsync();
            var stored = await page.EvaluateAsync<string>("() => JSON.stringify(localStorage)");
            Assert.DoesNotContain("level-", stored);
            Assert.DoesNotContain("body-", stored);
            await page.ReloadExplorerAsync();
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            await grid.GetByText("Columns and saved views").PressAsync("Enter");
            await Button("Use Tracing").ClickAsync();
            await Expect(grid.GetByLabel("Application properties")).ToHaveValueAsync("priority,note,missing");
            await Expect(grid.Locator("td[data-column='Property: note']").First).ToHaveTextAsync(new string('x', 255) + "…");
            await Expect(grid.Locator("td[data-column='Property: missing']").First).ToHaveTextAsync("—");
            await Expect(grid.GetByRole(AriaRole.Cell, new() { Name = "level-25" })).ToBeVisibleAsync();
            await Expect(grid.GetByRole(AriaRole.Cell, new() { Name = "batch-25" })).ToBeVisibleAsync();
            await Button("Inspect 25").ClickAsync();
            await Expect(page.GetByLabel("Message body")).ToHaveValueAsync("body-25");
            var rows = grid.GetByRole(AriaRole.Region, new() { Name = "Message summaries" });
            var top = await rows.EvaluateAsync<double>("el => el.scrollTop");
            Assert.True(top > 0);
            await sender.SendMessageAsync(new("new arrival"));
            await Button("Refresh").ClickAsync();
            await Expect(Button("Inspect 31")).ToHaveCountAsync(1);
            await Expect(grid.Locator("td[data-column='Property: priority']").Last).ToHaveTextAsync("—");
            await Expect(Button("Inspect 25")).ToHaveAttributeAsync("aria-pressed", "true");
            Assert.Equal(top, await rows.EvaluateAsync<double>("el => el.scrollTop"));
        });

    [Fact]
    public Task SplitResizesAndRestoresBoundedLayoutAndDenseCells() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("first"));
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "orders" }).ClickAsync();
            await page.GetByRole(AriaRole.Button, new() { Name = "Inspect 1", Exact = true }).ClickAsync();
            var splitter = page.GetByRole(AriaRole.Separator, new() { Name = "Inspector height" });
            await Expect(splitter).ToBeVisibleAsync();
            await Expect(splitter).ToHaveAttributeAsync("aria-valuenow", "16");
            await splitter.PressAsync("ArrowUp");
            await Expect(splitter).ToHaveAttributeAsync("aria-valuenow", "17");
            await Expect(page.Locator(".state-badge").First).ToHaveAttributeAsync("data-state", "Active");
            Assert.Matches(@"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} UTC$",
                await page.Locator(".message-rows time").First.GetAttributeAsync("title"));
            await page.ReloadExplorerAsync();
            await Expect(splitter).ToHaveAttributeAsync("aria-valuenow", "17");
            await page.EvaluateAsync(
                "() => localStorage.setItem('sbl.explorer.message-layout', JSON.stringify({ inspector: 999, grid: 'wide' }))");
            await page.ReloadExplorerAsync();
            await Expect(splitter).ToHaveAttributeAsync("aria-valuenow", "16");
        });

    [Fact]
    public Task ColumnWidthsAreBoundedPersistedAndInvalidSettingsFallBack() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("first"));
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "orders" }).ClickAsync();
            await page.GetByText("Columns and saved views").ClickAsync();
            var width = page.GetByLabel("Width", new() { Exact = true });
            var messageId = page.Locator(".message-rows th[data-column='Message ID']");
            var before = (await messageId.BoundingBoxAsync())!.Width;
            await width.PressAsync("End");
            await Expect(width).ToHaveValueAsync("24");
            await Expect(messageId).ToHaveAttributeAsync("data-width", "24");
            Assert.True((await messageId.BoundingBoxAsync())!.Width > before + 20, "Column did not grow");
            await page.ReloadExplorerAsync();
            await Expect(messageId).ToHaveAttributeAsync("data-width", "24");
            await page.EvaluateAsync(
                "() => localStorage.setItem('servicebus-lite.column-widths', JSON.stringify({ 'Message ID': 999, Unknown: 10 }))");
            await page.ReloadExplorerAsync();
            await Expect(messageId).ToBeVisibleAsync();
            Assert.Null(await messageId.GetAttributeAsync("data-width"));
        });

    [Fact]
    public Task TopicShowsScheduledPublishesWithoutSubqueueControls() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("events");
            await sender.ScheduleMessageAsync(new("pending") { MessageId = "later" }, DateTimeOffset.UtcNow.AddHours(1));
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "events" }).ClickAsync();
            await Expect(page.GetByRole(AriaRole.Cell, new() { Name = "later" })).ToBeVisibleAsync();
            await Expect(page.GetByLabel("Subqueue")).ToHaveCountAsync(0);
        });
}
