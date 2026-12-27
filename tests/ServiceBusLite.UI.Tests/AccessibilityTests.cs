using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class AccessibilityTests(ITestOutputHelper output)
{
    [Fact]
    public Task Keyboard_opens_queue_sends_inspects_and_completes_one_delivery() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            var keys = page.Keyboard;
            await page.Clock.InstallAsync();
            await page.OpenExplorerAsync("/$explorer/entities");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Commands" })).ToBeEnabledAsync();
            await TabToAsync(page.GetByLabel("Refresh lists and counts"));
            await keys.PressAsync("Space");
            await TabToAsync(page.GetByRole(AriaRole.Searchbox, new() { Name = "Find an entity" }));
            await keys.PressAsync("ArrowDown");
            var queue = page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true });
            await Expect(queue).ToBeFocusedAsync();
            await keys.PressAsync("Enter");
            await Expect(queue).ToHaveAttributeAsync("aria-current", "page");
            var url = page.Url;
            await page.GoBackAsync();
            await Expect(Button(page, "Send message")).ToHaveCountAsync(0);
            await page.GoForwardAsync();
            await Expect(page).ToHaveURLAsync(url);
            await Expect(queue).ToHaveAttributeAsync("aria-current", "page");

            var send = Button(page, "Send message");
            await EnterAsync(send);
            var composer = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
            await Expect(composer.GetByLabel("Message body")).ToBeFocusedAsync();
            await keys.TypeAsync("keyboard order");
            await TabToAsync(composer.GetByRole(AriaRole.Tab, new() { Name = "Body" }), backwards: true);
            await keys.PressAsync("ArrowRight");
            await Expect(composer.GetByRole(AriaRole.Tab, new() { Name = "Properties" })).ToBeFocusedAsync();
            await TabToAsync(composer.GetByLabel("Subject"));
            await keys.TypeAsync("order-143");
            await EnterAsync(Button(page, "Send"));
            await Expect(composer.GetByRole(AriaRole.Status).Filter(new() { HasText = "Sent 1 of 1" })).ToBeVisibleAsync();
            await Expect(composer.GetByRole(AriaRole.Button, new() { Name = "Close" })).ToBeEnabledAsync();
            await keys.PressAsync("Escape");
            await Expect(send).ToBeFocusedAsync();

            var row = Button(page, "Inspect 1");
            await EnterAsync(row);
            await Expect(row).ToHaveAttributeAsync("aria-pressed", "true");
            await Expect(page.GetByLabel("Message body")).ToHaveValueAsync("keyboard order");
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("next"));
            await page.Clock.FastForwardAsync(15000);
            await Expect(page.Locator(".counts div").Filter(new() { Has = page.GetByText("Active", new() { Exact = true }) }).Locator("dd")).ToHaveTextAsync("2");
            await Expect(row).ToBeFocusedAsync();
            await Expect(row).ToHaveAttributeAsync("aria-pressed", "true");
            await EnterAsync(Button(page, "Skip to inspector"), backwards: true);
            await Expect(page.Locator(":focus").GetByRole(AriaRole.Region, new() { Name = "Message inspector" })).ToBeVisibleAsync();
            await TabToAsync(page.GetByRole(AriaRole.Tab, new() { Name = "Body" }));
            await keys.PressAsync("ArrowRight");
            var properties = page.GetByRole(AriaRole.Tab, new() { Name = "System properties", Selected = true });
            await Expect(properties).ToBeFocusedAsync();
            await Expect(page.GetByRole(AriaRole.Tabpanel, new() { Name = "System properties" })).ToContainTextAsync("order-143");
            var height = page.GetByRole(AriaRole.Slider, new() { Name = "Pane height" });
            await TabToAsync(height);
            await keys.PressAsync("ArrowRight");
            await Expect(height).ToHaveValueAsync("18");

            await EnterAsync(Button(page, "Receive messages"), backwards: true);
            await EnterAsync(Button(page, "Receive"));
            await TabToAsync(page.GetByLabel("Select delivery 1"));
            await keys.PressAsync("Space");
            await EnterAsync(Button(page, "Complete"));
            await Expect(page.GetByRole(AriaRole.Region, new() { Name = "Message receiver" })
                .GetByRole(AriaRole.Status)).ToContainTextAsync("Complete: 1 of 1 succeeded");
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Equal("next", Assert.Single(await receiver.PeekMessagesAsync(3)).Body.ToString());
        });

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task Deletion_defaults_to_cancel_and_restores_focus(bool onReceive) =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("keep"));
            await OpenQueueAsync(page);
            var trigger = Button(page, onReceive ? "Receive" : "Review deletion of #1");
            if (onReceive)
            {
                await EnterAsync(Button(page, "Receive messages"));
                await TabToAsync(page.GetByLabel("Receive mode"));
                await page.Keyboard.PressAsync("End");
                await EnterAsync(trigger);
                await Expect(page.GetByRole(AriaRole.Alert)).ToContainTextAsync("cannot be undone");
            }
            else
            {
                await EnterAsync(Button(page, "Inspect 1"));
                await Expect(Button(page, "Inspect 1")).ToHaveAttributeAsync("aria-pressed", "true");
                await EnterAsync(page.GetByText("Delete messages", new() { Exact = true }));
                await EnterAsync(trigger);
                await Expect(Button(page, "Delete eligible messages")).ToBeDisabledAsync();
            }
            await Expect(Button(page, "Cancel deletion")).ToBeFocusedAsync();
            await page.Keyboard.PressAsync("Enter");
            await Expect(trigger).ToBeFocusedAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Equal("keep", (await receiver.PeekMessageAsync()).Body.ToString());
        });

    [Fact]
    public Task Reconnect_preserves_draft_and_interrupts_pending_receive_without_replay() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            await page.AddInitScriptAsync("""
                window.WebSocket = class extends WebSocket {
                    constructor(...args) {
                        super(...args);
                        if (this.url.includes("/_blazor")) window.hub = this;
                    }
                };
                """);
            await OpenQueueAsync(page);
            await EnterAsync(Button(page, "Receive messages"));
            var url = page.Url;
            await TabToAsync(page.GetByLabel("Wait seconds"));
            await page.Keyboard.PressAsync("Control+a");
            await page.Keyboard.TypeAsync("30");
            await EnterAsync(Button(page, "Receive"));
            await Expect(Button(page, "Cancel receive")).ToBeVisibleAsync();
            await EnterAsync(Button(page, "Send message"), backwards: true);
            var body = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" }).GetByLabel("Message body");
            await Expect(body).ToBeFocusedAsync();
            await page.Keyboard.TypeAsync("unsent draft");
            await page.RunAndWaitForWebSocketAsync(() => page.EvaluateAsync("window.hub.close(4001)"),
                new() { Predicate = socket => socket.Url.Contains("/_blazor"), Timeout = 15000 });
            var panel = page.GetByRole(AriaRole.Region, new() { Name = "Message receiver", IncludeHidden = true });
            await Expect(panel.GetByRole(AriaRole.Status, new() { IncludeHidden = true }))
                .ToContainTextAsync("Peek before retrying", new() { Timeout = 15000 });
            await Expect(page).ToHaveURLAsync(url);
            await Expect(body).ToBeFocusedAsync();
            await Expect(body).ToHaveValueAsync("unsent draft");
            await page.Keyboard.PressAsync("Escape");
            await Expect(Button(page, "Keep editing")).ToBeFocusedAsync();
            await page.Keyboard.PressAsync("Enter");
            await Expect(body).ToBeFocusedAsync();
            await Expect(body).ToHaveValueAsync("unsent draft");
            await page.Keyboard.PressAsync("Escape");
            await Expect(Button(page, "Keep editing")).ToBeFocusedAsync();
            await EnterAsync(Button(page, "Discard draft"));
            await Expect(Button(page, "Send message")).ToBeFocusedAsync();
            await Expect(panel.GetByRole(AriaRole.Status)).ToContainTextAsync("Peek before retrying");
            await Expect(Button(page, "Receive")).ToBeEnabledAsync();
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("after reconnect"));
            await using var receiver = broker.Client.CreateReceiver("orders");
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(message);
            Assert.Equal("after reconnect", message.Body.ToString());
            Assert.Equal(1, message.DeliveryCount);
            await receiver.CompleteMessageAsync(message);
            Assert.Empty(await receiver.PeekMessagesAsync(2, fromSequenceNumber: 0));
        });

    [Fact]
    public Task Keyboard_preferences_and_forced_colours_keep_the_queue_reachable() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.EmulateMediaAsync(new() { ColorScheme = ColorScheme.Dark });
            await OpenQueueAsync(page);
            var send = Button(page, "Send message");
            await TabToAsync(send);
            await page.Keyboard.PressAsync("Control+k");
            await EnterAsync(page.GetByText("Workspace preferences"));
            var theme = page.GetByRole(AriaRole.Combobox, new() { Name = "Theme" });
            await TabToAsync(theme);
            await Expect(theme).ToHaveValueAsync("System");
            var root = page.Locator("html");
            var system = await root.EvaluateAsync<string>("el => getComputedStyle(el).backgroundColor");
            await page.Keyboard.PressAsync("ArrowDown");
            await Expect(theme).ToHaveValueAsync("Light");
            await Expect(root).Not.ToHaveCSSAsync("background-color", system);
            await page.Keyboard.PressAsync("ArrowDown");
            await Expect(theme).ToHaveValueAsync("Dark");
            await Expect(root).ToHaveCSSAsync("background-color", system);
            var width = page.GetByRole(AriaRole.Slider, new() { Name = "Navigation width" });
            await TabToAsync(width);
            await page.Keyboard.PressAsync("ArrowRight");
            await Expect(width).ToHaveValueAsync("16");
            await page.Keyboard.PressAsync("Escape");
            await Expect(send).ToBeFocusedAsync();
            await page.EmulateMediaAsync(new() { ForcedColors = ForcedColors.Active });
            await page.SetViewportSizeAsync(320, 640);
            var receive = Button(page, "Receive messages");
            await TabToAsync(receive);
            await Expect(receive).ToBeInViewportAsync();
            await Expect(receive).Not.ToHaveCSSAsync("outline-style", "none");
            Assert.True(await root.EvaluateAsync<bool>("el => el.scrollWidth <= el.clientWidth"));
        });

    [Fact]
    public Task Dashboard_refresh_keeps_focus_and_counts_outside_live_regions() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Commands" })).ToBeEnabledAsync();
            var queue = page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true });
            await TabToAsync(queue);
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("update"));
            await page.Keyboard.PressAsync("Control+k");
            await Expect(page.GetByRole(AriaRole.Searchbox, new() { Name = "Find commands or entities" })).ToBeFocusedAsync();
            await page.Keyboard.TypeAsync("Refresh overview");
            await page.Keyboard.PressAsync("Enter");
            var count = page.GetByRole(AriaRole.Link, new() { Name = "1 active in orders" });
            await Expect(count).ToBeVisibleAsync();
            await Expect(queue).ToBeFocusedAsync();
            Assert.False(await count.EvaluateAsync<bool>("el => !!el.closest('[role=status],[role=alert],[aria-live=polite],[aria-live=assertive]')"));
        });

    private static async Task OpenQueueAsync(IPage page)
    {
        await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
        await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Commands" })).ToBeEnabledAsync();
    }

    private static ILocator Button(IPage page, string name) =>
        page.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });

    private static async Task EnterAsync(ILocator target, bool backwards = false)
    {
        await TabToAsync(target, backwards);
        await target.Page.Keyboard.PressAsync("Enter");
    }

    // Locator.PressAsync would focus the target even if it were missing from the tab order.
    private static async Task TabToAsync(ILocator target, bool backwards = false)
    {
        await Expect(target).ToBeEnabledAsync();
        var focused = target.And(target.Page.Locator(":focus"));
        for (var i = 0; i < 40 && await focused.CountAsync() == 0; i++)
        {
            await target.Page.Keyboard.PressAsync(backwards ? "Shift+Tab" : "Tab");
        }

        await Expect(target).ToBeFocusedAsync();
    }
}
