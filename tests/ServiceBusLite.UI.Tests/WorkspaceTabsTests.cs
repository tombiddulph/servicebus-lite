using System.Text.RegularExpressions;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.AspNetCore.WebUtilities;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class WorkspaceTabsTests(ITestOutputHelper output)
{
    [Fact]
    public Task Tabs_switch_between_entity_identities_and_restore_only_safe_peek_query() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("one"));
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await ReadyAsync(page);
            var ordersUrl = await page.Locator("#sidebar a.entity-link[href^='entities?queue=orders']")
                .First.GetAttributeAsync("href");
            Assert.NotNull(ordersUrl);
            await page.OpenExplorerAsync(new Uri(new Uri(page.Url), ordersUrl).AbsoluteUri +
                "&subqueue=Main&state=Active&from=0&sequence=1&deliveryToken=never-store-me");
            await ReadyAsync(page);
            await Expect(Switch(page, "Queue: orders")).ToBeVisibleAsync();

            await page.Locator("#sidebar a.entity-link[href^='entities?topic=events&instance=']").First.ClickAsync();
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "events", Exact = true })).ToBeVisibleAsync();
            await Expect(Switch(page, "Topic: events")).ToBeVisibleAsync();

            await page.Locator("#sidebar a.entity-link[href*='subscription=west']").First.ClickAsync();
            await Expect(Switch(page, "Subscription: events / west")).ToBeVisibleAsync();
            // Deactivate the tab so its stored href is visible on the switch link.
            await Switch(page, "Topic: events").ClickAsync();
            await Expect(Switch(page, "Subscription: events / west"))
                .ToHaveAttributeAsync("href", new Regex("subscription=west"));
            var westHref = await Switch(page, "Subscription: events / west").GetAttributeAsync("href");
            Assert.NotNull(westHref);
            Assert.Contains("topic=events", westHref);
            Assert.Contains("parent=", westHref);
            Assert.Contains("subscription=west", westHref);
            Assert.Contains("instance=", westHref);
            await Switch(page, "Subscription: events / west").ClickAsync();

            var ordersHref = await Switch(page, "Queue: orders").GetAttributeAsync("href");
            Assert.NotNull(ordersHref);
            Assert.Contains("queue=orders", ordersHref);
            Assert.Contains("subqueue=Main", ordersHref);
            Assert.Contains("state=Active", ordersHref);
            Assert.Contains("from=0", ordersHref);
            Assert.Contains("sequence=1", ordersHref);
            Assert.DoesNotContain("deliveryToken", ordersHref);

            await Switch(page, "Queue: orders").ClickAsync();
            await Expect(page).ToHaveURLAsync(new Regex(@"queue=orders.*subqueue=Main.*state=Active.*from=0.*sequence=1"));
            Assert.DoesNotContain("deliveryToken", page.Url);
            await ExpectActiveAsync(page, "Queue: orders");

            await page.GoBackAsync();
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "events / west", Exact = true })).ToBeVisibleAsync();
            await ExpectActiveAsync(page, "Subscription: events / west");
        });

    [Fact]
    public Task Closing_tabs_keeps_the_remaining_entity_and_clears_the_active_tab() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await ReadyAsync(page);
            await page.Locator("#sidebar a.entity-link[href^='entities?topic=events&instance=']").First.ClickAsync();
            await Expect(Switch(page, "Queue: orders")).ToBeVisibleAsync();
            await Expect(Switch(page, "Topic: events")).ToBeVisibleAsync();

            await Close(page, "Queue: orders").ClickAsync();
            await Expect(Switch(page, "Queue: orders")).ToHaveCountAsync(0);
            await ExpectActiveAsync(page, "Topic: events");

            await Close(page, "Topic: events").ClickAsync();
            await Expect(Tabs(page)).ToHaveCountAsync(0);
            await Expect(page).ToHaveURLAsync(new Regex(@"/entities$"));
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Entities", Exact = true })).ToBeVisibleAsync();
        });

    [Fact]
    public Task A_stale_tab_errors_instead_of_retargeting_a_recreated_queue() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await ReadyAsync(page);
            var original = page.Url;
            var oldInstance = QueryHelpers.ParseQuery(new Uri(original).Query)["instance"].ToString();
            Assert.False(string.IsNullOrEmpty(oldInstance));

            await page.Locator("#sidebar a.entity-link[href^='entities?topic=events&instance=']").First.ClickAsync();
            await Expect(Switch(page, "Queue: orders")).ToBeVisibleAsync();

            var admin = Admin(page);
            await admin.DeleteQueueAsync("orders");
            await admin.CreateQueueAsync("orders");

            await Switch(page, "Queue: orders").ClickAsync();
            await Expect(page.GetByText("This entity was removed or recreated.", new() { Exact = false })).ToBeVisibleAsync();
            Assert.Contains("instance=" + oldInstance, page.Url);

            await page.GetByLabel("Refresh entities").ClickAsync();
            await page.Locator("#sidebar a.entity-link[href^='entities?queue=orders']").First.ClickAsync();
            await Expect(Switch(page, "Queue: orders (1)")).ToBeVisibleAsync();
            await Expect(Switch(page, "Queue: orders (2)")).ToBeVisibleAsync();
            var staleHref = await Switch(page, "Queue: orders (1)").GetAttributeAsync("href");
            Assert.Contains(oldInstance, staleHref);
        });

    [Fact]
    public Task Narrow_tab_strip_reveals_the_latest_of_nine_and_leaves_an_open_draft_alone() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await ReadyAsync(page);
            var admin = Admin(page);
            for (var i = 0; i < 10; i++)
            {
                await admin.CreateQueueAsync($"synthetic-test-queue-{i}");
            }

            await page.GetByLabel("Refresh entities").ClickAsync();
            await page.SetViewportSizeAsync(320, 640);
            for (var i = 0; i < 10; i++)
            {
                await page.GetByLabel("Toggle sidebar").ClickAsync();
                await page.GetByRole(AriaRole.Link, new() { Name = $"synthetic-test-queue-{i}", Exact = true }).ClickAsync();
                await Expect(Switch(page, $"Queue: synthetic-test-queue-{i}")).ToBeInViewportAsync();
            }
            await Expect(Tabs(page).Locator(".workspace-tab")).ToHaveCountAsync(9);
            await Expect(Switch(page, "Queue: synthetic-test-queue-0")).ToHaveCountAsync(0);
            await page.GetByRole(AriaRole.Button, new() { Name = "Send message" }).ClickAsync();
            var body = page.GetByLabel("Message body");
            await body.FillAsync("private synthetic draft");
            await page.GetByRole(AriaRole.Tab, new() { Name = "Body" }).PressAsync("Alt+1");
            await page.Keyboard.PressAsync("Alt+w");
            await Expect(body).ToHaveValueAsync("private synthetic draft");
            Assert.Contains("queue=synthetic-test-queue-9", page.Url);
            Assert.DoesNotContain("private synthetic draft", await page.EvaluateAsync<string>("JSON.stringify(localStorage)"));
        });

    [Fact]
    public Task Alt_number_switches_and_Alt_W_closes_the_active_tab_but_not_from_inputs() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await ReadyAsync(page);
            await page.Locator("#sidebar a.entity-link[href^='entities?topic=events&instance=']").First.ClickAsync();
            await Expect(Switch(page, "Topic: events")).ToBeVisibleAsync();

            await page.SetViewportSizeAsync(320, 640);
            await page.Keyboard.PressAsync("Alt+1");
            await ExpectActiveAsync(page, "Queue: orders");
            await Expect(Switch(page, "Queue: orders")).ToBeInViewportAsync();
            await Expect(page).ToHaveURLAsync(new Regex(@"queue=orders"));

            await page.Keyboard.PressAsync("Alt+W");
            await Expect(Switch(page, "Queue: orders")).ToHaveCountAsync(0);
            await ExpectActiveAsync(page, "Topic: events");

            // Shortcuts are ignored while typing.
            await page.Locator("#toggle-directory").ClickAsync();
            await page.GetByLabel("Find an entity").FillAsync("orders");
            await page.Keyboard.PressAsync("Alt+W");
            await page.Keyboard.PressAsync("Escape");
            await Expect(Switch(page, "Topic: events")).ToBeVisibleAsync();
            await page.Keyboard.PressAsync("Alt+W");
            await Expect(Tabs(page)).ToHaveCountAsync(0);
        });

    private static ILocator Tabs(IPage page) => page.Locator(".workspace-tabs");

    private static ILocator Switch(IPage page, string label) =>
        page.GetByLabel($"Switch to {label}", new() { Exact = true });

    private static ILocator Close(IPage page, string label) =>
        page.GetByLabel($"Close {label}", new() { Exact = true });

    private static Task ExpectActiveAsync(IPage page, string label) =>
        Expect(Switch(page, label).Locator("xpath=..")).ToHaveAttributeAsync("aria-current", "page");

    private static Task ReadyAsync(IPage page) =>
        Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();

    private static ServiceBusAdministrationClient Admin(IPage page) =>
        new($"Endpoint=sb://{new Uri(page.Url).Authority};SharedAccessKeyName=RootManageSharedAccessKey;" +
            "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
}
