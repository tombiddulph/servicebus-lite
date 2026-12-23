using System.Globalization;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class DeadLettersTests(ITestOutputHelper output)
{
    private static readonly string[] DeadLetterMessageIds = ["first", "second"];

    [Fact]
    public Task SameReasonOnTwoSubscriptionsOpensTheExactCopyAndKeepsTheOriginal() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("events");
            await using var all = broker.Client.CreateReceiver("events", "all");
            await using var west = broker.Client.CreateReceiver("events", "west");
            foreach (var id in DeadLetterMessageIds)
            {
                await sender.SendMessageAsync(new(id) { MessageId = id, ApplicationProperties = { ["region"] = "west" } });
                await all.DeadLetterMessageAsync(await all.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "bad data", "all only");
                await west.DeadLetterMessageAsync(await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "bad data", "west <img src=/probe>");
            }

            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/dead-letters");
            var westQueue = page.GetByRole(AriaRole.Region, new() { Name = "events / west" });
            var allQueue = page.GetByRole(AriaRole.Region, new() { Name = "events / all" });
            await Expect(allQueue).ToContainTextAsync("bad data × 2");
            await Expect(westQueue).ToContainTextAsync("bad data × 2");
            await page.GetByLabel("Filter by entity").FillAsync("WEST");
            await Expect(allQueue).ToHaveCountAsync(0);
            await westQueue.GetByRole(AriaRole.Button, new() { Name = "Details for #1" }).ClickAsync();
            await Expect(westQueue).ToContainTextAsync("west <img src=/probe>");
            await Expect(westQueue.Locator("img")).ToHaveCountAsync(0);
            await westQueue.GetByRole(AriaRole.Link, new() { Name = "Inspect 2 in events / west" }).ClickAsync();
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "events / west" })).ToBeVisibleAsync();
            await Expect(page.GetByRole(AriaRole.Combobox, new() { Name = "Subqueue", Exact = true })).ToHaveValueAsync("DeadLetter");
            await Expect(page.GetByLabel("Message body")).ToHaveValueAsync("second");
            var search = page.GetByRole(AriaRole.Region, new() { Name = "Message search", Exact = true });
            await search.GetByRole(AriaRole.Button, new() { Name = "Search and export messages" }).ClickAsync();
            await search.GetByLabel("Search subqueue").SelectOptionAsync("DeadLetter");
            await search.GetByLabel("DLQ reason").FillAsync("bad data");
            await search.GetByRole(AriaRole.Button, new() { Name = "Search entity" }).ClickAsync();
            await search.GetByLabel("Select 2").CheckAsync();
            var download = await page.RunAndWaitForDownloadAsync(() =>
                search.GetByRole(AriaRole.Button, new() { Name = "Download selected" }).ClickAsync());
            using var export = JsonDocument.Parse(await File.ReadAllBytesAsync(await download.PathAsync()));
            var item = Assert.Single(export.RootElement.EnumerateArray());
            Assert.Equal("west", item.GetProperty("Entity").GetProperty("Name").GetString());
            Assert.Equal("DeadLetter", item.GetProperty("Subqueue").GetString());
            Assert.Equal("2", item.GetProperty("SequenceNumber").GetString());

            await page.GetByRole(AriaRole.Button, new() { Name = "Send a copy" }).ClickAsync();
            var composer = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
            await Expect(composer).ToContainTextAsync("every matching subscription");
            await Expect(composer.GetByLabel("Message body")).ToHaveValueAsync("second");
            await composer.GetByLabel("Message body").FillAsync("corrected");
            await using var dlq = broker.Client.CreateReceiver("events", "west", new() { SubQueue = SubQueue.DeadLetter });
            Assert.Equal(["first", "second"], (await dlq.PeekMessagesAsync(10)).Select(m => m.Body.ToString()));
        });

    [Fact]
    public async Task PagesEntitiesAndLargeQueuesWithMissingReasonsAndUnavailableDetails()
    {
        var reader = new Reader();
        await using var server = await QueueAdministrationServer.StartAsync(reader: reader);
        using var playwright = await Playwright.CreateAsync();
        await using var browser = await playwright.Chromium.LaunchAsync();
        var page = await browser.NewPageAsync();
        await page.OpenExplorerAsync(new Uri(server.Endpoint, "/$explorer/dead-letters").AbsoluteUri);
        await Expect(page.GetByRole(AriaRole.Alert)).ToContainTextAsync("counts unavailable");
        await Expect(page.Locator("main")).Not.ToContainTextAsync("private-path");
        reader.Available = true;
        ILocator Button(string name) => page.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });
        await Button("Refresh").ClickAsync();
        await Expect(page.GetByText("No dead letters on this entity page.")).ToBeVisibleAsync();
        await Button("Next entity page").ClickAsync();
        await Expect(page.GetByRole(AriaRole.Link, new() { Name = "queue-25", Exact = true })).ToBeVisibleAsync();
        await Expect(page.Locator("main")).ToContainTextAsync("No reason provided × 25");
        Assert.Equal(1, reader.PageReads);
        Assert.Equal(0, reader.DetailReads);
        await Button("Details for #1").ClickAsync();
        await Expect(page.GetByRole(AriaRole.Alert)).ToContainTextAsync("Message unavailable");
        Assert.Equal(1, reader.DetailReads);
        await page.GetByLabel("Filter by reason").FillAsync("expired");
        await Expect(page.GetByText("No matching messages on this DLQ page.")).ToBeVisibleAsync();
        await Expect(page.GetByRole(AriaRole.Link, new() { Name = "Inspect 1 in queue-25" })).ToHaveCountAsync(0);
        await Button("Next messages").ClickAsync();
        await Expect(page.GetByRole(AriaRole.Link, new() { Name = "Inspect 101 in queue-25" })).ToBeVisibleAsync();
        Assert.Equal(2, reader.PageReads);
        await Button("First entity page").ClickAsync();
        await Expect(page.GetByText("No dead letters on this entity page.")).ToBeVisibleAsync();
    }

    private sealed class Reader : IManagementReader
    {
        public bool Available;
        public int PageReads, DetailReads;

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken token) =>
            Task.FromResult(new BrokerSummary(true, "test", "memory", DateTimeOffset.UtcNow));

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken token)
        {
            if (query.Kind != EntityKind.Queue)
            {
                return Task.FromResult(new EntityPage([]));
            }

            var offset = int.Parse(query.Continuation ?? "0", CultureInfo.InvariantCulture);
            var rows = Enumerable.Range(1, 25).Skip(offset).Take(query.Limit)
                .Select(i => new EntitySummary(new(EntityKind.Queue, $"queue-{i}", Guid.Empty), false, true, true, true)).ToArray();
            var next = offset + rows.Length;
            return Task.FromResult(new EntityPage(rows, next < 25 ? next.ToString(CultureInfo.InvariantCulture) : null));
        }

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken token) =>
            Available ? Task.FromResult(new MessageCounts(0, 0, 0, 0, entity.Name == "queue-25" ? 100000 : 0, DateTimeOffset.UtcNow))
                : throw new ManagementException(ManagementError.Unavailable, "private-path");

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken token)
        {
            PageReads++;
            Assert.Equal(Subqueue.DeadLetter, query.Subqueue);
            Assert.Equal("queue-25", query.Entity.Name);
            Assert.Equal(25, query.Limit);
            var start = query.FromSequence == 0 ? 1 : query.FromSequence;
            var rows = Enumerable.Range(0, query.Limit).Select(i => new MessageSummary(
                new(query.Entity, query.Subqueue, start + i), DeliveryState.Active, DateTimeOffset.UtcNow, 1, 42,
                DeadLetterReason: start == 1 ? null : "Expired")).ToArray();
            return Task.FromResult(new MessagePage(rows, start + 100));
        }

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken token)
        {
            DetailReads++;
            throw new ManagementException(ManagementError.NotFound, "private-path");
        }
    }
}
