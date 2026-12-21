using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class EntityNavigationTests(ITestOutputHelper output)
{
    [Fact]
    public Task Browse_routed_copy_by_keyboard_reload_and_receive_the_first_delivery() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new ServiceBusMessage("order-97") { ApplicationProperties = { ["region"] = "west" } });
            await page.GotoAsync("/$explorer/");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "Entities" }).PressAsync("Enter");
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
