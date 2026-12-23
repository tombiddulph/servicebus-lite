using System.Collections.Concurrent;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class MetricsTests(ITestOutputHelper output)
{
    [Fact]
    public Task Keyboard_access_to_shared_charts_samples_and_filtered_messages() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            var external = new ConcurrentQueue<string>();
            page.Request += (_, request) =>
            {
                var uri = new Uri(request.Url);
                if (!uri.IsLoopback)
                {
                    external.Enqueue(uri.Host);
                }
            };
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("private-payload"));
            await page.OpenExplorerAsync("/$explorer/metrics");
            var refresh = page.GetByRole(AriaRole.Button, new() { Name = "Refresh", Exact = true });
            await Expect(refresh).ToBeEnabledAsync();
            var range = page.GetByLabel("Time range");
            await range.FocusAsync();
            await range.PressAsync("End");
            await Expect(range).ToHaveValueAsync("60");
            await Expect(page.GetByRole(AriaRole.Status)).ToContainTextAsync("Last sample:");
            var resources = page.GetByRole(AriaRole.Region, new() { Name = "Resources summary" });
            await Expect(resources).ToContainTextAsync("SQLite");
            await Expect(resources).Not.ToContainTextAsync("Unknown");
            var backlog = page.GetByRole(AriaRole.Region, new() { Name = "Backlog summary" });
            await Expect(backlog.GetByRole(AriaRole.Row, new() { Name = "Active 1 1" })).ToBeVisibleAsync();
            var bars = backlog.Locator("svg path").First;
            await Expect(bars).ToHaveAttributeAsync("d", new System.Text.RegularExpressions.Regex("^M"));
            await page.EmulateMediaAsync(new() { ColorScheme = ColorScheme.Light });
            var light = await bars.EvaluateAsync<string>("el => getComputedStyle(el).stroke");
            await page.EmulateMediaAsync(new() { ColorScheme = ColorScheme.Dark });
            var dark = await bars.EvaluateAsync<string>("el => getComputedStyle(el).stroke");
            Assert.NotEqual("none", light);
            Assert.NotEqual("none", dark);
            Assert.NotEqual(light, dark);
            await Expect(page.Locator("main")).Not.ToContainTextAsync(broker.DataDirectory);
            await Expect(page.Locator("main")).Not.ToContainTextAsync("private-payload");
            var scope = page.GetByRole(AriaRole.Combobox, new() { Name = "Scope" });
            await scope.SelectOptionAsync(new SelectOptionValue { Label = "Queue · orders" });
            var show = page.GetByRole(AriaRole.Button, new() { Name = "Show samples" }).First;
            await show.PressAsync("Enter");
            var table = page.GetByRole(AriaRole.Region, new() { Name = "Throughput samples" });
            await Expect(table).ToContainTextAsync("Time (UTC)");
            await Expect(table.Locator("tbody tr").First).Not.ToContainTextAsync("Unknown", new() { Timeout = 15000 });
            await page.GetByRole(AriaRole.Checkbox, new() { Name = "Refresh every 5 seconds" }).PressAsync("Space");
            await refresh.PressAsync("Enter");
            await Expect(refresh).ToBeFocusedAsync();
            await page.EvaluateAsync("""
                () => {
                    const timer = document.querySelector("metric-refresh").timer;
                    const clear = window.clearInterval;
                    window.clearInterval = id => {
                        if (id === timer) window.metricStopped = true;
                        clear(id);
                    };
                }
                """);
            await page.GetByRole(AriaRole.Link, new() { Name = "Active messages" }).PressAsync("Enter");
            await Expect(page.GetByRole(AriaRole.Combobox, new() { Name = "State", Exact = true })).ToHaveValueAsync("Active");
            Assert.True(await page.EvaluateAsync<bool>("window.metricStopped === true"));
            Assert.Empty(external);
        });
}
