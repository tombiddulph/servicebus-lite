using System.Net.Http.Json;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class MessageWorkflowTests(ITestOutputHelper output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task Purge_preserves_a_racing_SDK_lock_and_new_arrivals(bool sqlite) =>
        BrowserBroker.RunAsync(output, sqlite, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await using var receiver = broker.Client.CreateReceiver("orders");
            await sender.SendMessagesAsync([new("locked"), new("remove")]);
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await InteractiveAsync(page);
            await page.GetByText("Delete messages", new() { Exact = true }).ClickAsync();
            await Button(page, "Review purge: entire displayed subqueue (2)").ClickAsync();
            await Expect(page.GetByText("Eligible (2): 1, 2")).ToBeVisibleAsync();
            var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            await sender.SendMessageAsync(new("new"));
            var confirm = Button(page, "Delete eligible messages");
            await Expect(confirm).ToBeDisabledAsync();
            await page.GetByLabel("Type orders to confirm deletion").FillAsync("orders");
            await confirm.ClickAsync();
            await Expect(page.GetByText("Deleted 1: 2. Skipped 1: 1.")).ToBeVisibleAsync();
            await receiver.CompleteMessageAsync(locked);
            var remaining = Assert.Single(await receiver.PeekMessagesAsync(10));
            Assert.Equal("new", remaining.Body.ToString());
            Assert.Equal(3, remaining.SequenceNumber);
        });

    [Fact]
    public Task Preview_matches_the_sample_configuration_before_publishing() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var all = broker.Client.CreateReceiver("events", "all");
            await using var west = broker.Client.CreateReceiver("events", "west");
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?topic=events");
            await InteractiveAsync(page);
            await Button(page, "Send message").ClickAsync();
            var dialog = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Properties" }).ClickAsync();
            await Button(page, "Add property").ClickAsync();
            await dialog.GetByLabel("Property name").FillAsync("region");
            await dialog.GetByLabel("Property value").FillAsync("east");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Preview" }).ClickAsync();
            await dialog.GetByLabel("Explain SQL rules").CheckAsync();
            await Button(page, "Preview routing").ClickAsync();
            await Expect(dialog.GetByText("west · Copies: 0")).ToBeVisibleAsync();
            await dialog.GetByText("west · Copies: 0").ClickAsync();
            await Expect(dialog.GetByText("SQL result: false")).ToBeVisibleAsync();
            await Button(page, "Edit draft").ClickAsync();
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Properties" }).ClickAsync();
            await dialog.GetByLabel("Property value").FillAsync("west");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Preview" }).ClickAsync();
            await Button(page, "Preview routing").ClickAsync();
            await dialog.GetByText("west · Copies: 1").ClickAsync();
            await Expect(dialog.GetByText("routed: absent → string yes")).ToBeVisibleAsync();
            Assert.Null(await all.PeekMessageAsync());
            Assert.Null(await west.PeekMessageAsync());
            await Button(page, "Send").ClickAsync();
            await Expect(dialog.GetByText("Sent 1 of 1.")).ToBeVisibleAsync();
            Assert.Equal("yes", (await west.PeekMessageAsync()).ApplicationProperties["routed"]);
            Assert.False((await all.PeekMessageAsync()).ApplicationProperties.ContainsKey("routed"));
        });

    [Theory]
    [InlineData("orders", "queue")]
    [InlineData("events", "topic")]
    public Task Cancellation_requires_a_second_action_on_the_exact_schedule(string name, string kind) =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender(name);
            var when = DateTimeOffset.UtcNow.AddDays(1);
            var first = await sender.ScheduleMessageAsync(new("first"), when);
            var other = await sender.ScheduleMessageAsync(new("second"), when);
            var page = broker.Page;
            await page.OpenExplorerAsync($"/$explorer/entities?{kind}={name}");
            await InteractiveAsync(page);
            Assert.Contains("instance=", page.Url);
            await Button(page, $"Inspect {first}").ClickAsync();
            await Button(page, "Cancel schedule").ClickAsync();
            await Expect(Button(page, "Keep schedule")).ToBeFocusedAsync();
            await page.Keyboard.PressAsync("Enter");
            await Expect(Button(page, "Cancel schedule")).ToBeFocusedAsync();
            await Expect(Button(page, $"Inspect {first}")).ToBeVisibleAsync();
            await Button(page, "Cancel schedule").ClickAsync();
            await Button(page, "Confirm cancellation").ClickAsync();
            await Expect(page.GetByText("Schedule cancelled.", new() { Exact = true })).ToBeVisibleAsync();
            await page.ReloadExplorerAsync();
            await InteractiveAsync(page);
            await Expect(Button(page, $"Inspect {other}")).ToBeVisibleAsync();
            await Expect(Button(page, $"Inspect {first}")).ToHaveCountAsync(0);
            await sender.CancelScheduledMessageAsync(other);
        });

    [Fact]
    public Task Subscription_resubmission_requires_review_and_moves_the_original_atomically() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new ServiceBusMessage("before") { ApplicationProperties = { ["region"] = "west" } });
            await using var west = broker.Client.CreateReceiver("events", "west");
            await west.DeadLetterMessageAsync(await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "BadOrder");
            await using var dlq = broker.Client.CreateReceiver("events", "west",
                new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            var original = await dlq.PeekMessageAsync();
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?topic=events&subscription=west");
            await InteractiveAsync(page);
            await page.GetByRole(AriaRole.Combobox, new() { Name = "Subqueue", Exact = true }).SelectOptionAsync("DeadLetter");
            await Button(page, $"Inspect {original.SequenceNumber}").ClickAsync();
            await Button(page, "Resubmit or move").ClickAsync();
            var dialog = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
            await dialog.GetByLabel("Message body").FillAsync("after");
            await Button(page, "Review move").ClickAsync();
            await Expect(dialog.GetByText("west · Copies: 1")).ToBeVisibleAsync();
            await Expect(dialog.GetByText("all · Copies: 1")).ToBeVisibleAsync();
            await Expect(Button(page, "Confirm move")).ToBeDisabledAsync();
            Assert.Null(await west.PeekMessageAsync());
            await dialog.GetByLabel("Type west to confirm the move").FillAsync("west");
            await Button(page, "Confirm move").ClickAsync();
            await Expect(dialog.GetByText("Moved to events.")).ToBeVisibleAsync();
            Assert.Null(await dlq.PeekMessageAsync(fromSequenceNumber: original.SequenceNumber));
            var delivered = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.Equal("after", delivered.Body.ToString());
            Assert.Null(delivered.DeadLetterReason);
            await using var all = broker.Client.CreateReceiver("events", "all");
            Assert.Equal(2, (await all.PeekMessagesAsync(3)).Count);
        });

    [Fact]
    public Task Correcting_a_dead_letter_sends_a_fresh_message_and_keeps_the_original() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("""{"Id":102,"Quantity":0}""")
            {
                MessageId = "order-102",
                ContentType = "application/json",
                });
            await using var receiver = broker.Client.CreateReceiver("orders");
            await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(), "InvalidQuantity");
            await CorrectOrderAsync(broker.Page, "/$explorer/");
            var copy = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(copy);
            Assert.Equal("order-102-fixed", copy.MessageId);
            Assert.Equal(1, copy.DeliveryCount);
            Assert.Null(copy.DeadLetterReason);
            Assert.Equal(2, copy.Body.ToObjectFromJson<JsonElement>().GetProperty("Quantity").GetInt32());
            await receiver.CompleteMessageAsync(copy);
            await using var dlq = broker.Client.CreateReceiver("orders", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            var original = Assert.Single(await dlq.PeekMessagesAsync(2));
            Assert.Equal("order-102", original.MessageId);
            Assert.Equal("InvalidQuantity", original.DeadLetterReason);
            Assert.Equal(0, original.Body.ToObjectFromJson<JsonElement>().GetProperty("Quantity").GetInt32());
        });

    [OrdersSampleFact]
    public async Task Recover_a_failed_order_in_the_running_Aspire_sample()
    {
        var explorer = LocalUrl("SERVICEBUSLITE_ORDERS_EXPLORER");
        Assert.Equal("/$explorer/", explorer.AbsolutePath);
        using var api = new HttpClient { BaseAddress = LocalUrl("SERVICEBUSLITE_ORDERS_API") };
        var original = await api.GetFromJsonAsync<JsonElement[]>("orders/dead-letters");
        Assert.Equal("order-102", Assert.Single(original!).GetProperty("messageId").GetString());
        using var playwright = await Playwright.CreateAsync();
        await using var browser = await playwright.Chromium.LaunchAsync();
        var page = await browser.NewPageAsync();
        await CorrectOrderAsync(page, explorer.AbsoluteUri);
        var retained = await api.GetFromJsonAsync<JsonElement[]>("orders/dead-letters");
        Assert.Equal(Assert.Single(original!).GetRawText(), Assert.Single(retained!).GetRawText());
    }

    private static async Task CorrectOrderAsync(IPage page, string explorer)
    {
        await page.OpenExplorerAsync(explorer);
        await InteractiveAsync(page);
        await page.GetByRole(AriaRole.Link, new() { Name = "Entities", Exact = true }).ClickAsync();
        await page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true }).ClickAsync();
        await page.GetByRole(AriaRole.Combobox, new() { Name = "Subqueue", Exact = true }).SelectOptionAsync("DeadLetter");
        await page.GetByRole(AriaRole.Row).Filter(new() { HasText = "order-102" })
            .GetByRole(AriaRole.Button, new() { Name = "Inspect" }).ClickAsync();
        await Button(page, "Send a copy").ClickAsync();
        var dialog = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
        var editor = dialog.GetByRole(AriaRole.Textbox, new() { Name = "JSON body" });
        await Expect(editor).ToHaveTextAsync("""{"Id":102,"Quantity":0}""");
        await editor.PressAsync("Control+a");
        await page.Keyboard.InsertTextAsync("""{"Id":102,"Quantity":2}""");
        await dialog.GetByRole(AriaRole.Tab, new() { Name = "Advanced" }).ClickAsync();
        await dialog.GetByLabel("ID policy").SelectOptionAsync(new SelectOptionValue { Label = "Use the same ID for all sends" });
        await dialog.GetByLabel("Message ID", new() { Exact = true }).FillAsync("order-102-fixed");
        await Button(page, "Send").ClickAsync();
        await Expect(dialog.GetByText("Sent 1 of 1.")).ToBeVisibleAsync();
        await Button(page, "Close").ClickAsync();
    }

    private static ILocator Button(IPage page, string name) =>
        page.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });

    private static Task InteractiveAsync(IPage page) => Expect(Button(page, "Skip to content")).ToBeEnabledAsync();

    private static Uri LocalUrl(string variable)
    {
        var uri = new Uri(Environment.GetEnvironmentVariable(variable)!);
        Assert.True(uri.IsLoopback && uri.Scheme == "http" && uri.UserInfo == "");
        return uri;
    }

    private sealed class OrdersSampleFactAttribute : FactAttribute
    {
        public OrdersSampleFactAttribute()
        {
            if (Environment.GetEnvironmentVariable("SERVICEBUSLITE_ORDERS_EXPLORER") is null)
            {
                Skip = "Run the Aspire orders walkthrough to exercise the packed sample.";
            }
        }
    }
}
