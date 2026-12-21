using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class ActivityTests(ITestOutputHelper output)
{
    [Fact]
    public Task Trace_redelivery_and_dead_letter_without_disclosing_body_properties_or_locks() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.GotoAsync("/$explorer/activity");
            await Expect(Button("Pause")).ToBeEnabledAsync();
            await using var sender = broker.Client.CreateSender("orders");
            await using var receiver = broker.Client.CreateReceiver("orders");
            ServiceBusMessage Message() => new("private-body")
            {
                MessageId = "repeat",
                CorrelationId = "checkout",
                ApplicationProperties = { ["private-key"] = "private-value" }
            };
            await sender.SendMessageAsync(Message());
            var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            await receiver.AbandonMessageAsync(first);
            var retry = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            await receiver.CompleteMessageAsync(retry);
            await sender.SendMessageAsync(Message());
            var second = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            await receiver.DeadLetterMessageAsync(second, "private-reason");

            var rows = page.GetByRole(AriaRole.Table, new() { Name = "Events" }).Locator("tbody tr");
            await Expect(rows.Filter(new() { HasText = "DeadLettered" })).ToHaveCountAsync(1);
            var history = await page.ContentAsync();
            await page.GetByLabel("Message or correlation ID").FillAsync("checkout");
            await page.GetByLabel("Result", new() { Exact = true }).FillAsync("Completed");
            await Expect(rows).ToHaveCountAsync(1);
            await rows.GetByRole(AriaRole.Button).ClickAsync();
            await Expect(rows.Filter(new() { HasText = "Delivered" })).ToHaveCountAsync(2);
            await Expect(rows.Filter(new() { HasText = "Abandoned" })).ToHaveCountAsync(1);
            await Expect(rows.Filter(new() { HasText = "DeadLettered" })).ToHaveCountAsync(0);
            var download = await page.RunAndWaitForDownloadAsync(() =>
                page.GetByRole(AriaRole.Link, new() { Name = "Export selected metadata" }).ClickAsync());
            var json = await File.ReadAllTextAsync((await download.PathAsync())!);
            using var document = JsonDocument.Parse(json);
            var metadata = document.RootElement.GetProperty("event");
            Assert.Equal(2, metadata.GetProperty("deliveryAttempt").GetInt32());
            Assert.Equal(["correlationId", "deliveryAttempt", "entityPath", "instanceId", "messageId", "parentInstanceId",
                "position", "result", "ruleName", "sequenceNumber", "timestampUtc"],
                metadata.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal));
            await Button("Connections").ClickAsync();
            var links = page.GetByRole(AriaRole.Table, new() { Name = "AMQP links" });
            await Expect(links).ToContainTextAsync("Receiver");
            await Expect(links).ToContainTextAsync("orders", new() { IgnoreCase = true });
            var content = history + json + await page.ContentAsync();
            foreach (var secret in new[] { "private-", "SAS_KEY_VALUE", first.LockToken, retry.LockToken, second.LockToken })
                Assert.DoesNotContain(secret, content, StringComparison.OrdinalIgnoreCase);

            ILocator Button(string name) => page.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });
        });

    [Fact]
    public Task Reconnect_resyncs_filtered_activity_and_follows_sibling_copies() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            await page.AddInitScriptAsync("""
                sessionStorage.setItem("sbl.activity.broker", crypto.randomUUID());
                window.WebSocket = class extends WebSocket {
                    constructor(...args) { super(...args); window.socket = this; }
                };
                """);
            await page.GotoAsync("/$explorer/activity");
            await using var sender = broker.Client.CreateSender("events");
            await Expect(page.GetByText("Broker restarted.", new() { Exact = false })).ToBeVisibleAsync();
            await page.GetByLabel("Entity", new() { Exact = true }).FillAsync("west");
            await page.EvaluateAsync("window.socket.close()");
            await sender.SendMessageAsync(new ServiceBusMessage("sample") { ApplicationProperties = { ["region"] = "west" } });
            var rows = page.GetByRole(AriaRole.Table, new() { Name = "Events" }).Locator("tbody tr");
            await Expect(rows).ToHaveCountAsync(1, new() { Timeout = 15000 });
            await Expect(rows).ToContainTextAsync("western");
            await rows.GetByRole(AriaRole.Button).ClickAsync();
            await Expect(rows).ToHaveCountAsync(3);
            await Expect(rows.Filter(new() { HasText = "Copied" })).ToHaveCountAsync(2);
            await Expect(rows.Filter(new() { HasText = "Published" })).ToHaveCountAsync(1);
        });

    [Fact]
    public Task Pause_and_page_a_burst_then_clear_only_history() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.GotoAsync("/$explorer/activity");
            await Button("Pause").ClickAsync();
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync(Enumerable.Range(1, 120).Select(i => new ServiceBusMessage("item") { MessageId = $"m-{i}" }));
            await Expect(page.GetByText("History · paused")).ToBeVisibleAsync();
            var rows = page.GetByRole(AriaRole.Table, new() { Name = "Events" }).Locator("tbody tr");
            await Expect(rows).ToHaveCountAsync(0);
            await Button("Resume").ClickAsync();
            await Expect(rows).ToHaveCountAsync(100);
            await Button("Older events").ClickAsync();
            await Expect(rows).ToHaveCountAsync(20);
            await page.GetByText("Capture and retention").ClickAsync();
            await Button("Clear history").ClickAsync();
            await Button("Confirm clear history").ClickAsync();
            await Expect(rows).ToHaveCountAsync(0);
            await Expect(page.GetByText("History incomplete:", new() { Exact = false })).ToBeVisibleAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Equal("m-1", (await receiver.PeekMessageAsync()).MessageId);
            await Button("Disable capture").ClickAsync();
            await Button("Confirm disable capture").ClickAsync();
            await Expect(page.GetByText("Capture disabled.", new() { Exact = false })).ToBeVisibleAsync();
            await Button("Enable capture").ClickAsync();
            await Expect(Button("Disable capture")).ToBeVisibleAsync();

            ILocator Button(string name) => page.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });
        });
}
