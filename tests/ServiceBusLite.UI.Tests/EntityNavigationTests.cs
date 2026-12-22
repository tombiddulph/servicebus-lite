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
                await page.GotoAsync("/$explorer/entities?queue=orders");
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
            await page.GotoAsync("/$explorer/entities");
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
                await sender.SendMessageAsync(new ServiceBusMessage("first"));
            await page.GetByLabel("Refresh lists and counts").CheckAsync();
            await page.Clock.FastForwardAsync(15000);
            await Expect(active).ToHaveTextAsync("1");
            await page.GetByLabel("Refresh lists and counts").UncheckAsync();
            await using (var receiver = broker.Client.CreateReceiver("changes"))
                await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(), "rejected");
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
            await page.GotoAsync("/$explorer/");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "Entities", Exact = true }).PressAsync("Enter");
            var search = page.GetByRole(AriaRole.Searchbox);
            await search.FillAsync("EVEN");
            await Expect(page.GetByRole(AriaRole.Link, new() { Name = "orders" })).ToHaveCountAsync(0);
            await page.GetByRole(AriaRole.Link, new() { Name = "events", Exact = true }).PressAsync("Enter");
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Scheduled publishes" })).ToBeVisibleAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "west", Exact = true }).PressAsync("Enter");
            var row = page.GetByRole(AriaRole.Button, new() { Name = "Inspect 1", Exact = true });
            await Expect(row).ToBeVisibleAsync();
            await page.ReloadAsync();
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
}
