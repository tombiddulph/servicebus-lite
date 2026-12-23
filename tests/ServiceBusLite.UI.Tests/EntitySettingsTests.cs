using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Playwright;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class EntitySettingsTests(ITestOutputHelper output)
{
    [Fact]
    public Task Page_filter_and_sort_counts_then_open_a_subscription_from_the_table() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            var panel = await OpenAsync(page);
            var admin = Admin(page);
            for (var n = 0; n < 20; n++)
            {
                await admin.CreateQueueAsync($"test-{n:00}");
            }

            await using var sender = broker.Client.CreateSender("test-12");
            await sender.SendMessageAsync(new ServiceBusMessage("pending"));
            await Button(panel, "Show entity table").ClickAsync();
            var links = panel.GetByRole(AriaRole.Table).GetByRole(AriaRole.Link);
            await Expect(links).ToHaveCountAsync(20);
            await Button(panel, "Next page").ClickAsync();
            await Expect(links).ToHaveTextAsync(["test-19"]);
            await panel.GetByLabel("Filter by name").FillAsync("test-1");
            await Button(panel, "Apply filters").ClickAsync();
            await Expect(links).ToHaveCountAsync(10);
            await panel.GetByLabel("Sort this page").SelectOptionAsync("Most active");
            await Expect(links.First).ToHaveTextAsync("test-12");
            await Link(page, "events").ClickAsync();
            await ManageAsync(page);
            await Button(panel, "Show entity table").ClickAsync();
            await Link(page, "Open west").ClickAsync();
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "events / west" })).ToBeVisibleAsync();
        });

    [Fact]
    public async Task Unavailable_counts_keep_the_row_and_show_unknown()
    {
        await using var services = new ServiceCollection().AddLogging()
            .AddSingleton<IManagementReader>(new UnavailableCounts()).BuildServiceProvider();
        await using var renderer = new HtmlRenderer(services, services.GetRequiredService<ILoggerFactory>());
        var html = await renderer.Dispatcher.InvokeAsync(async () =>
            (await renderer.RenderComponentAsync<EntityTable>()).ToHtmlString());
        Assert.Contains("pending", html);
        Assert.Contains("Unknown", html);
    }

    private sealed class UnavailableCounts : IManagementReader
    {
        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken token) =>
            Task.FromResult(new EntityPage([new(new(EntityKind.Queue, "pending", Guid.NewGuid()), false, true, true, true)]));
        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken token) =>
            throw new ManagementException(ManagementError.Busy, "Busy");
        public Task<BrokerSummary> GetBrokerAsync(CancellationToken token) => throw new NotSupportedException();
        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken token) => throw new NotSupportedException();
        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken token) => throw new NotSupportedException();
    }

    [Fact]
    public Task Suspend_and_resume_receives_without_losing_a_waiting_delivery() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            var panel = await OpenAsync(page);
            var admin = Admin(page);
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("before suspension"));
            await Link(page, "orders").PressAsync("Enter");
            await ManageAsync(page);

            async Task ChangeStatus(EntityStatus status)
            {
                await Button(panel, "Edit settings").ClickAsync();
                await panel.GetByRole(AriaRole.Combobox, new() { Name = "Status" }).SelectOptionAsync(status.ToString());
                await Button(panel, "Save changes").ClickAsync();
                await Expect(panel).ToContainTextAsync($"Status: {status}");
                Assert.Equal(status, (await admin.GetQueueAsync("orders")).Value.Status);
            }

            await ChangeStatus(EntityStatus.ReceiveDisabled);
            await using var receiver = broker.Client.CreateReceiver("orders");
            var failure = await Assert.ThrowsAsync<ServiceBusException>(() =>
                receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityDisabled, failure.Reason);
            await ChangeStatus(EntityStatus.Active);
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(received);
            Assert.Equal("before suspension", received.Body.ToString());
            await receiver.CompleteMessageAsync(received);
        });

    [Fact]
    public Task Edit_seeded_queue_by_keyboard_and_review_an_sdk_conflict() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            var panel = await OpenAsync(page);
            var admin = Admin(page);
            await Link(page, "orders").PressAsync("Enter");
            await ManageAsync(page);
            await Expect(panel).ToContainTextAsync("empty on restart");
            await Button(panel, "Edit settings").PressAsync("Enter");
            var ttl = panel.GetByLabel("Default TTL");
            await Expect(ttl).ToHaveValueAsync("3600");
            await ttl.FillAsync("0");
            await ttl.PressAsync("Enter");
            await Expect(panel.GetByRole(AriaRole.Alert)).ToContainTextAsync("positive seconds");
            await ttl.FillAsync("90.5");
            await panel.GetByLabel("Dead-letter on expiration").PressAsync("Space");
            await Button(panel, "Save changes").PressAsync("Enter");
            await Expect(panel.GetByRole(AriaRole.Status)).ToContainTextAsync("Updated queue orders");
            var queue = (await admin.GetQueueAsync("orders")).Value;
            Assert.Equal(TimeSpan.FromSeconds(90.5), queue.DefaultMessageTimeToLive);
            Assert.True(queue.DeadLetteringOnMessageExpiration);

            await Button(panel, "Edit settings").PressAsync("Enter");
            var maximum = panel.GetByLabel("Maximum deliveries");
            await maximum.FillAsync("9");
            queue.MaxDeliveryCount = 7;
            await admin.UpdateQueueAsync(queue);
            await Button(panel, "Save changes").PressAsync("Enter");
            await Expect(panel.GetByRole(AriaRole.Alert)).ToContainTextAsync("changed");
            await Expect(maximum).ToHaveValueAsync("9");
            await Button(panel, "Discard draft and reload").PressAsync("Enter");
            await Expect(maximum).ToHaveValueAsync("7");
        });

    [Fact]
    public Task Duplicate_only_queue_settings_and_refuse_delete_on_a_recreated_selection() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            var panel = await OpenAsync(page);
            var admin = Admin(page);
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("original"));
            await Link(page, "orders").ClickAsync();
            await ManageAsync(page);
            await Button(panel, "Duplicate definition").ClickAsync();
            var name = panel.GetByLabel("Queue name");
            await name.FillAsync("orders");
            await Button(panel, "Create queue").ClickAsync();
            await Expect(panel.GetByRole(AriaRole.Alert)).ToContainTextAsync("already exists");
            await Expect(name).ToHaveValueAsync("orders");
            await name.FillAsync("copy");
            await Button(panel, "Create queue").ClickAsync();
            await Link(page, "copy").ClickAsync();
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "copy", Exact = true })).ToBeVisibleAsync();
            await ManageAsync(page);
            Assert.Equal(3, (await admin.GetQueueAsync("copy")).Value.MaxDeliveryCount);
            await using var receiver = broker.Client.CreateReceiver("copy");
            Assert.Null(await receiver.PeekMessageAsync());
            await Button(panel, "Delete queue").ClickAsync();
            await Expect(panel).ToContainTextAsync("Dead-letter store: 0");
            await panel.GetByLabel("to confirm deletion").FillAsync("copy");
            var changed = (await admin.GetQueueAsync("copy")).Value;
            changed.MaxDeliveryCount = 6;
            await admin.UpdateQueueAsync(changed);
            await Button(panel, "Confirm deletion").ClickAsync();
            await Expect(panel.GetByRole(AriaRole.Alert)).ToContainTextAsync("changed");
            await Expect(Button(panel, "Confirm deletion")).ToBeDisabledAsync();
            await Button(panel, "Cancel").ClickAsync();
            await Expect(Button(panel, "Delete queue")).ToBeVisibleAsync();
            await admin.DeleteQueueAsync("copy");
            await admin.CreateQueueAsync("copy");
            await Button(panel, "Delete queue").ClickAsync();
            await Expect(panel.GetByRole(AriaRole.Alert)).ToContainTextAsync("out of date");
            await Expect(Button(panel, "Confirm deletion")).ToHaveCountAsync(0);
            Assert.True((await admin.QueueExistsAsync("copy")).Value);
        });

    [Fact]
    public Task Configured_topology_is_read_only_and_topic_deletion_lists_new_subscriptions() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            var panel = await OpenAsync(page);
            await Link(page, "events").ClickAsync();
            await ManageAsync(page);
            await Expect(panel).ToContainTextAsync("read-only");
            await Expect(Button(panel, "Create subscription")).ToHaveCountAsync(0);
            await Link(page, "west").ClickAsync();
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "events / west" })).ToBeVisibleAsync();
            await ManageAsync(page);
            await Expect(panel).ToContainTextAsync("Messaging is still available");
            await Expect(Button(panel, "Delete subscription")).ToHaveCountAsync(0);
            await Button(panel, "View settings").ClickAsync();
            await Expect(panel.GetByLabel("Lock duration")).ToBeDisabledAsync();
            await Button(panel, "Close").ClickAsync();

            await Button(panel, "Create topic").ClickAsync();
            await panel.GetByLabel("Topic name").FillAsync("local");
            await Button(panel, "Create topic").ClickAsync();
            await Link(page, "local").ClickAsync();
            await ManageAsync(page);
            await Button(panel, "Create subscription").ClickAsync();
            await panel.GetByLabel("Subscription name").FillAsync("inbox");
            await panel.GetByLabel("Maximum deliveries").FillAsync("5");
            await Button(panel, "Create subscription").ClickAsync();
            await Link(page, "inbox").ClickAsync();
            await ManageAsync(page);
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "local / inbox" })).ToBeVisibleAsync();
            var admin = Admin(page);
            Assert.Equal(5, (await admin.GetSubscriptionAsync("local", "inbox")).Value.MaxDeliveryCount);
            await Button(panel, "Duplicate definition").ClickAsync();
            await panel.GetByLabel("Subscription name").FillAsync("second");
            await Button(panel, "Create subscription").ClickAsync();
            await Expect(Link(page, "second")).ToBeVisibleAsync();
            Assert.Equal(5, (await admin.GetSubscriptionAsync("local", "second")).Value.MaxDeliveryCount);
            await Link(page, "local").ClickAsync();
            await ManageAsync(page);
            await Button(panel, "Delete topic").ClickAsync();
            await Expect(panel.GetByRole(AriaRole.Listitem)).ToHaveTextAsync(["inbox", "second"]);
            await Expect(panel).ToContainTextAsync("dead-letter stores");
            var confirm = panel.GetByLabel("to confirm deletion");
            await confirm.FillAsync("LOCAL");
            await Expect(Button(panel, "Confirm deletion")).ToBeDisabledAsync();
            await confirm.FillAsync("local");
            await Button(panel, "Confirm deletion").ClickAsync();
            await Expect(Link(page, "local")).ToHaveCountAsync(0);
            Assert.False((await admin.TopicExistsAsync("local")).Value);
        });

    private static Task ManageAsync(IPage page) =>
        page.Locator("details.administration:not([open]) > summary").ClickAsync();

    private static async Task<ILocator> OpenAsync(IPage page)
    {
        await page.OpenExplorerAsync("/$explorer/entities");
        await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
        return page.GetByRole(AriaRole.Region, new() { Name = "Entity settings" });
    }

    private static ILocator Button(ILocator panel, string name) =>
        panel.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });

    private static ILocator Link(IPage page, string name) =>
        page.GetByRole(AriaRole.Link, new() { Name = name, Exact = true });

    private static ServiceBusAdministrationClient Admin(IPage page) =>
        new($"Endpoint=sb://{new Uri(page.Url).Authority};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
}
