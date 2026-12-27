using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class ClockDeadlineBrowserTests(ITestOutputHelper output)
{
    [Fact]
    public Task Select_cancel_confirm_and_refresh_deadline() =>
        BrowserBroker.RunAsync(
            output,
            sqlite: false,
            async broker =>
            {
                var target = new DateTimeOffset(2026, 12, 26, 8, 1, 0, TimeSpan.Zero);
                await using var sender = broker.Client.CreateSender("orders");
                await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled"), target);
                var page = broker.Page;
                await page.OpenExplorerAsync("/$explorer/");
                var region = page.GetByRole(
                    AriaRole.Region,
                    new() { Name = "Manual broker clock" }
                );
                var scheduled = region
                    .GetByRole(AriaRole.Listitem)
                    .Filter(new() { HasText = "Scheduled activation:" });
                await Expect(scheduled).ToContainTextAsync("2026-12-26T08:01:00");
                await scheduled.GetByRole(AriaRole.Button, new() { Name = "Select" }).ClickAsync();
                var confirm = region.GetByRole(AriaRole.Button, new() { Name = "Confirm advance" });
                await Expect(confirm).ToBeVisibleAsync();
                await region.GetByRole(AriaRole.Button, new() { Name = "Cancel" }).ClickAsync();
                await Expect(confirm).ToHaveCountAsync(0);
                await Expect(scheduled).ToContainTextAsync("2026-12-26T08:01:00");
                await Expect(page.Locator("dl div").Filter(new() { HasText = "Broker time" }))
                    .ToContainTextAsync("2026-12-26 08:00:00 UTC");
                await scheduled.GetByRole(AriaRole.Button, new() { Name = "Select" }).ClickAsync();
                await confirm.ClickAsync();
                await Expect(region.GetByRole(AriaRole.Status))
                    .ToContainTextAsync("Advanced broker clock to");
                await Expect(scheduled).ToContainTextAsync("None available");
                await page.GetByRole(AriaRole.Button, new() { Name = "Refresh", Exact = true })
                    .ClickAsync();
                await Expect(scheduled).ToContainTextAsync("None available");
                await page.ReloadAsync();
                await Expect(scheduled).ToContainTextAsync("None available");
                await Expect(page.Locator("dl div").Filter(new() { HasText = "Broker time" }))
                    .ToContainTextAsync("2026-12-26 08:01:00 UTC");
            },
            manualClock: true
        );
}
