using System.Globalization;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class OverviewTests(ITestOutputHelper output)
{
    [Fact]
    public Task ShowsIndependentDeliveriesAndOpensTheDeadLetterQueue() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new("copy") { ApplicationProperties = { ["region"] = "west" } });
            await sender.ScheduleMessageAsync(new("pending"), DateTimeOffset.UtcNow.AddHours(1));
            await using var orders = broker.Client.CreateSender("orders");
            await orders.SendMessageAsync(new("rejected"));
            await using var receiver = broker.Client.CreateReceiver("orders");
            await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(), "bad order");

            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/");
            ILocator Link(string name) => page.GetByRole(AriaRole.Link, new() { Name = name, Exact = true });
            await Expect(page.GetByRole(AriaRole.Status)).ToContainTextAsync("SQLite");
            await Expect(Link("1 active in events / all")).ToBeVisibleAsync();
            await Expect(Link("1 active in events / west")).ToBeVisibleAsync();
            await Expect(Link("1 scheduled in events")).ToBeVisibleAsync();
            await Expect(page.Locator("tfoot td")).ToHaveTextAsync(["2", "0", "0", "1", "1", ""]);
            await Expect(Link("Send to orders")).ToBeVisibleAsync();
            await Expect(Link("Send to events / west")).ToHaveCountAsync(0);
            await Link("Send to events").ClickAsync();
            var composer = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
            await Expect(composer).ToBeVisibleAsync();
            await composer.GetByRole(AriaRole.Button, new() { Name = "Close" }).ClickAsync();
            await Link("Overview").ClickAsync();
            await Link("1 active in events / west").ClickAsync();
            await Expect(page.GetByRole(AriaRole.Combobox, new() { Name = "State", Exact = true })).ToHaveValueAsync("Active");
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "events / west" })).ToBeVisibleAsync();
            await Link("Overview").ClickAsync();
            await Expect(Link("1 active in events / west")).ToBeVisibleAsync();
            await using var west = broker.Client.CreateReceiver("events", "west");
            await using var all = broker.Client.CreateReceiver("events", "all");
            var locked = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            await all.DeferMessageAsync(await all.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
            await page.GetByRole(AriaRole.Button, new() { Name = "Refresh", Exact = true }).ClickAsync();
            await Expect(page.Locator("tfoot td")).ToHaveTextAsync(["0", "1", "1", "1", "1", ""]);
            await west.CompleteMessageAsync(locked);
            await Link("orders · 1 dead-lettered").ClickAsync();
            await Expect(page.GetByLabel("Subqueue")).ToHaveValueAsync("DeadLetter");
            await Expect(page.GetByText("bad order")).ToBeVisibleAsync();
            await Link("Connection").ClickAsync();
            await Expect(page.Locator("main")).ToContainTextAsync($"Endpoint=sb://{new Uri(page.Url).Authority};");
            await Expect(page.Locator("main")).ToContainTextAsync($"127.0.0.1:{broker.AmqpPort}");
            await Expect(page.Locator("main")).Not.ToContainTextAsync(broker.DataDirectory);
        });

    [Fact]
    public async Task RefreshCancelsStaleReadsKeepsFocusAndReportsSafeErrors()
    {
        var reader = new TestReader();
        await using var server = await QueueAdministrationServer.StartAsync(reader: reader);
        using var playwright = await Playwright.CreateAsync();
        await using var browser = await playwright.Chromium.LaunchAsync();
        var page = await browser.NewPageAsync();
        await page.OpenExplorerAsync(new Uri(server.Endpoint, "/$explorer/").AbsoluteUri);
        var refresh = page.GetByRole(AriaRole.Button, new() { Name = "Refresh", Exact = true });
        await Expect(page.GetByRole(AriaRole.Status)).ToContainTextAsync("Not ready");
        await Expect(refresh).ToBeEnabledAsync();
        reader.Ready = true;
        await refresh.ClickAsync();
        await Expect(page.GetByText("No queues or topics yet.")).ToBeVisibleAsync();
        await Expect(refresh).ToBeFocusedAsync();

        reader.Pause = true;
        await refresh.ClickAsync();
        await Expect(page.GetByRole(AriaRole.Region, new() { Name = "Broker information" }))
            .ToHaveAttributeAsync("aria-busy", "true");
        await Expect(page.GetByText("Refreshing…")).ToBeVisibleAsync();
        await Expect(page.GetByRole(AriaRole.Status)).Not.ToContainTextAsync("Last refresh");
        reader.Pause = false;
        reader.QueueCount = 25;
        await refresh.ClickAsync();
        await reader.Cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Expect(page.GetByText("Page totals")).ToBeVisibleAsync();
        await Expect(page.GetByText("queue-25", new() { Exact = true })).ToHaveCountAsync(0);
        await page.GetByRole(AriaRole.Button, new() { Name = "Next page" }).ClickAsync();
        await Expect(page.GetByText("queue-25", new() { Exact = true })).ToBeVisibleAsync();
        reader.Fail = true;
        await refresh.ClickAsync();
        await Expect(page.GetByRole(AriaRole.Alert)).ToContainTextAsync("Refresh failed");
        await Expect(page.Locator("main")).Not.ToContainTextAsync("private-path");
        await Expect(page.GetByText("queue-25", new() { Exact = true })).ToBeVisibleAsync();
    }

    private sealed class TestReader : IManagementReader
    {
        public bool Ready, Pause, Fail;
        public int QueueCount;
        public TaskCompletionSource Cancelled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken)
        {
            if (Fail)
            {
                throw new ManagementException(ManagementError.Busy, "private-path");
            }

            if (Pause)
            {
                using var registration = cancellationToken.Register(() => Cancelled.TrySetResult());
                await Cancelled.Task;
                return new(false, "stale", "in-memory", DateTimeOffset.UtcNow);
            }
            return new(Ready, "test", "in-memory", DateTimeOffset.UtcNow);
        }

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
        {
            int offset = int.Parse(query.Continuation ?? "0", CultureInfo.InvariantCulture);
            int total = query.Kind == EntityKind.Queue ? QueueCount : 0;
            var items = Enumerable.Range(1, total).Skip(offset).Take(query.Limit)
                .Select(i => new EntitySummary(new(EntityKind.Queue, $"queue-{i}", Guid.Empty), false, true, true, true)).ToArray();
            int next = offset + items.Length;
            return Task.FromResult(new EntityPage(items, next < total ? next.ToString(CultureInfo.InvariantCulture) : null));
        }

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            Task.FromResult(new MessageCounts(0, 0, 0, 0, 0, DateTimeOffset.UtcNow));

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
