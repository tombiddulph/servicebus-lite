using System.Text.RegularExpressions;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class EntityNavigationTests(ITestOutputHelper output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task Two_tabs_reconcile_an_SDK_drain_on_refresh_and_reconnect(bool sqlite) =>
        BrowserBroker.RunAsync(output, sqlite, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync([new("complete"), new("reject")]);
            var first = broker.Page;
            var second = await first.Context.NewPageAsync();
            await second.AddInitScriptAsync("""
                window.WebSocket = class extends WebSocket {
                    constructor(...args) { super(...args); window.socket = this; }
                };
                """);
            foreach (var page in new[] { first, second })
            {
                await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
                await Expect(Count(page, "Active")).ToHaveTextAsync("2");
                await Expect(Count(page, "Dead-letter")).ToHaveTextAsync("0");
            }
            await using var receiver = broker.Client.CreateReceiver("orders");
            await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
            await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "Test");
            await first.GetByRole(AriaRole.Button, new() { Name = "Refresh entities" }).ClickAsync();
            await second.EvaluateAsync("window.socket.close(4001)");
            foreach (var page in new[] { first, second })
            {
                await Expect(Count(page, "Active")).ToHaveTextAsync("0", new() { Timeout = 15000 });
                await Expect(Count(page, "Dead-letter")).ToHaveTextAsync("1");
            }

            static ILocator Count(IPage page, string name) =>
                page.Locator(".counts div").Filter(new() { HasText = name }).Locator("dd");
        });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task Refresh_reconciles_sdk_changes_and_rejects_recreated_targets(bool sqlite) =>
        BrowserBroker.RunAsync(output, sqlite, async broker =>
        {
            var page = broker.Page;
            await page.Clock.InstallAsync();
            await page.OpenExplorerAsync("/$explorer/entities");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            var sdk = new ServiceBusAdministrationClient(
                $"Endpoint=sb://{new Uri(page.Url).Authority};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
            await sdk.CreateQueueAsync("changes");
            var refresh = page.GetByRole(AriaRole.Button, new() { Name = "Refresh entities" });
            await refresh.ClickAsync();
            var link = page.GetByRole(AriaRole.Link, new() { Name = "changes", Exact = true });
            await link.ClickAsync();
            var active = page.Locator(".counts div").Filter(new() { HasText = "Active" }).Locator("dd");
            await Expect(active).ToHaveTextAsync("0");
            var original = page.Url;
            await using (var sender = broker.Client.CreateSender("changes"))
            {
                await sender.SendMessageAsync(new ServiceBusMessage("first"));
            }

            await page.GetByLabel("Refresh lists and counts").CheckAsync();
            await page.Clock.FastForwardAsync(15000);
            await Expect(active).ToHaveTextAsync("1");
            await page.GetByLabel("Refresh lists and counts").UncheckAsync();
            await using (var receiver = broker.Client.CreateReceiver("changes"))
            {
                await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(), "rejected");
            }

            await refresh.ClickAsync();
            await Expect(active).ToHaveTextAsync("0");
            await Expect(page.Locator(".counts div").Filter(new() { HasText = "Dead-letter" }).Locator("dd")).ToHaveTextAsync("1");
            await sdk.DeleteQueueAsync("changes");
            await sdk.CreateQueueAsync("changes");
            await refresh.ClickAsync();
            await Expect(page.GetByText("This entity was removed or recreated.", new() { Exact = false })).ToBeVisibleAsync();
            await link.ClickAsync();
            await Expect(active).ToHaveTextAsync("0");
            Assert.NotEqual(original, page.Url);
        });

    [Fact]
    public Task Browse_routed_copy_by_keyboard_reload_and_receive_the_first_delivery() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new ServiceBusMessage("order-97") { ApplicationProperties = { ["region"] = "west" } });
            await page.OpenExplorerAsync("/$explorer/");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "Entities", Exact = true }).PressAsync("Enter");
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Entities", Exact = true })).ToBeVisibleAsync();
            var search = page.GetByRole(AriaRole.Searchbox);
            await search.FillAsync("EVEN");
            await Expect(page.GetByRole(AriaRole.Link, new() { Name = "orders" })).ToHaveCountAsync(0);
            await page.GetByRole(AriaRole.Link, new() { Name = "events", Exact = true }).PressAsync("Enter");
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Scheduled publishes" })).ToBeVisibleAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "west", Exact = true }).PressAsync("Enter");
            var row = page.GetByRole(AriaRole.Button, new() { Name = "Inspect 1", Exact = true });
            await Expect(row).ToBeVisibleAsync();
            await page.ReloadExplorerAsync();
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            await row.PressAsync("Enter");
            await Expect(page.GetByLabel("Message body")).ToHaveValueAsync("order-97");
            await page.GetByLabel("Inspector view").SelectOptionAsync("Application properties");
            await Expect(page.GetByRole(AriaRole.Table, new() { Name = "Application properties" })).ToContainTextAsync("routed");
            await using var receiver = broker.Client.CreateReceiver("events", "west");
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(received);
            Assert.Equal(1, received.DeliveryCount);
            await receiver.CompleteMessageAsync(received);
            await page.GoBackAsync();
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Scheduled publishes" })).ToBeVisibleAsync();
        });

    [Fact]
    public Task Counts_and_metrics_stay_separated_when_they_wrap() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            var meta = page.Locator(".count-meta");
            await Expect(meta).ToBeVisibleAsync();
            var timestamp = meta.Locator("time");
            var link = meta.GetByRole(AriaRole.Link, new() { Name = "Entity metrics" });
            await Expect(timestamp).ToContainTextAsync("UTC");
            await Expect(timestamp).ToHaveAttributeAsync("datetime", new Regex(@"^\d{4}-\d{2}-\d{2}T"));
            await Expect(link).ToHaveAttributeAsync("href", new Regex(@"^metrics\?instance="));
            foreach (var (width, scheme) in new[] { (1440, ColorScheme.Light), (1440, ColorScheme.Dark), (320, ColorScheme.Dark) })
            {
                await page.SetViewportSizeAsync(width, 640);
                await page.EmulateMediaAsync(new() { ColorScheme = scheme });
                var gap = await meta.EvaluateAsync<double>("""
                    el => {
                        const time = el.querySelector('time').getBoundingClientRect();
                        const link = el.querySelector('a').getBoundingClientRect();
                        return link.top >= time.bottom ? link.top - time.bottom : link.left - time.right;
                    }
                    """);
                Assert.True(gap >= 8, $"Counts and metrics gap at {width}px: {gap}px");
                Assert.True(await page.Locator("html").EvaluateAsync<bool>("el => el.scrollWidth <= el.clientWidth"));
            }
        });
}
