using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class AccessibilityRenderingTests(ITestOutputHelper output)
{
    private static readonly string[] ComposerFields = ["Content type", "Subject", "Correlation ID", "Reply to", "TTL (seconds)"];

    [Fact]
    public Task Queue_shows_the_first_message_without_scrolling_on_a_laptop() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync(Enumerable.Range(1, 20).Select(i => new Azure.Messaging.ServiceBus.ServiceBusMessage($"visible-{i}")));
            var page = broker.Page;
            await page.SetViewportSizeAsync(1366, 768);
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Inspect 1", Exact = true }))
                .ToBeInViewportAsync(new() { Ratio = 1 });
            await page.SetViewportSizeAsync(1440, 950);
            var grid = page.GetByRole(AriaRole.Region, new() { Name = "Peek messages" });
            var top = await grid.EvaluateAsync<double>("el => el.getBoundingClientRect().top + scrollY");
            Assert.InRange(top, 0, 450);
            await page.SetViewportSizeAsync(1366, 768);
            var selected = page.GetByRole(AriaRole.Button, new() { Name = "Inspect 8", Exact = true });
            await selected.ClickAsync();
            await Expect(page.GetByLabel("Message body")).ToBeInViewportAsync();
            await Expect(selected).ToBeInViewportAsync(new() { Ratio = 1 });
            var split = page.GetByRole(AriaRole.Separator, new() { Name = "Inspector height" });
            var start = (await split.BoundingBoxAsync())!;
            await split.HoverAsync();
            await page.Mouse.DownAsync();
            await page.Mouse.MoveAsync(start.X + start.Width / 2, start.Y + start.Height / 2 + 32);
            await page.Mouse.UpAsync();
            Assert.InRange((await split.BoundingBoxAsync())!.Y - start.Y, 30, 34);
        });

    [Theory]
    [InlineData(ColorScheme.Light)]
    [InlineData(ColorScheme.Dark)]
    public Task Preview_filter_hint_and_rule_error_have_readable_text(ColorScheme scheme) =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            output.WriteLine($"Chromium {page.Context.Browser!.Version}");
            await page.EmulateMediaAsync(new() { ColorScheme = scheme });
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("poison"));
            await using var receiver = broker.Client.CreateReceiver("orders");
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(message);
            await receiver.DeadLetterMessageAsync(message, deadLetterReason: "contrast fixture");

            await page.OpenExplorerAsync("/$explorer/dead-letters");
            var hint = await ContrastAsync(page.GetByText("Filters and reason counts"));

            await page.OpenExplorerAsync("/$explorer/entities?topic=events&subscription=west");
            await page.GetByRole(AriaRole.Button, new() { Name = "Simulate rule" }).ClickAsync();
            await page.GetByLabel("Sample properties (JSON)").FillAsync("{");
            await page.GetByRole(AriaRole.Button, new() { Name = "Run simulation" }).ClickAsync();
            var rules = page.GetByRole(AriaRole.Region, new() { Name = "Subscription rules" });
            var error = await ContrastAsync(rules.GetByRole(AriaRole.Alert));

            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await page.GetByRole(AriaRole.Button, new() { Name = "Send message" }).ClickAsync();
            var composer = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
            await composer.GetByLabel("Message body").FillAsync("preview body");
            await composer.GetByRole(AriaRole.Tab, new() { Name = "Preview" }).ClickAsync();
            await composer.GetByRole(AriaRole.Button, new() { Name = "Preview batch" }).ClickAsync();
            var preview = await ContrastAsync(composer.GetByText("preview body", new() { Exact = true }));
            output.WriteLine($"Filter hint {hint:F2}:1, rule error {error:F2}:1, preview {preview:F2}:1");
            Assert.All([hint, error, preview], ratio => Assert.True(ratio >= 4.5, $"{ratio:F2}:1"));
        });

    // WCAG 1.4.3 for normal text on these opaque sRGB surfaces.
    private static async Task<double> ContrastAsync(ILocator text)
    {
        await Expect(text).ToBeVisibleAsync();
        return await text.EvaluateAsync<double>("""
            el => {
                function luminance(color) {
                    const [, r, g, b] = /^rgb\((\d+), (\d+), (\d+)\)$/.exec(color);
                    const linear = c => c <= .04045 ? c / 12.92 : ((c + .055) / 1.055) ** 2.4;
                    return .2126 * linear(r/255) + .7152 * linear(g/255) + .0722 * linear(b/255);
                }
                const fg = luminance(getComputedStyle(el).color);
                while (getComputedStyle(el).backgroundColor === 'rgba(0, 0, 0, 0)') el = el.parentElement;
                const bg = luminance(getComputedStyle(el).backgroundColor);
                return (Math.max(fg, bg) + .05) / (Math.min(fg, bg) + .05);
            }
            """);
    }

    [Theory]
    [InlineData(1280, 800, 100)]
    [InlineData(640, 400, 100)]
    [InlineData(320, 200, 100)]
    [InlineData(1280, 800, 200)]
    public Task Overview_queue_and_composer_reflow(int width, int height, int textPercent) =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.SetViewportSizeAsync(width, height);
            await page.OpenExplorerAsync("/$explorer/");
            var root = page.Locator("html");
            await root.EvaluateAsync("(el, percent) => el.style.fontSize = percent + '%'", textPercent);
            var orders = page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true });
            await Expect(orders).ToBeVisibleAsync();
            await CheckWidthAsync(root);
            await orders.ClickAsync();
            var send = page.GetByRole(AriaRole.Button, new() { Name = "Send message" });
            await Expect(send).ToBeEnabledAsync();
            await CheckWidthAsync(root);
            await send.ClickAsync();
            var dialog = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
            var body = dialog.GetByLabel("Message body");
            await Expect(body).ToBeFocusedAsync();
            await CheckWidthAsync(dialog);
            await Expect(root).ToHaveCSSAsync("font-size", textPercent == 200 ? "32px" : "16px");
            await SelectTabAsync("Properties");
            foreach (var label in ComposerFields)
            {
                if (label == "TTL (seconds)")
                {
                    await SelectTabAsync("Advanced");
                }

                await page.Keyboard.PressAsync("Tab");
                var field = dialog.GetByLabel(label);
                await Expect(field).ToBeFocusedAsync();
                Assert.True(await field.EvaluateAsync<bool>("""
                    el => {
                        const r = el.getBoundingClientRect();
                        return document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2) === el;
                    }
                """), $"Composer actions cover {label}");
            }

            async Task SelectTabAsync(string name)
            {
                var tab = dialog.GetByRole(AriaRole.Tab, new() { Name = name });
                await tab.ClickAsync();
                await Expect(tab).ToHaveAttributeAsync("aria-selected", "true");
            }
        });

    private static async Task CheckWidthAsync(ILocator element) =>
        Assert.True(await element.EvaluateAsync<bool>("el => el.scrollWidth <= el.clientWidth"),
            $"Horizontal overflow in {element}");

    [Fact]
    public Task Backlog_and_inspector_expose_named_headers_counts_and_panels() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new("test body"));
            await page.OpenExplorerAsync("/$explorer/");
            await Expect(page.GetByRole(AriaRole.Main)).ToMatchAriaSnapshotAsync("""
                - heading "Namespace overview" [level=1]
                - region "Message backlog":
                  - region "Backlog by entity":
                    - table:
                      - rowgroup:
                        - row:
                          - columnheader "Entity"
                          - columnheader "Active"
                      - rowgroup:
                        - row:
                          - rowheader:
                            - link "orders"
                          - cell:
                            - link "1 active in orders"
                """);
            await page.GetByRole(AriaRole.Link, new() { Name = "1 active in orders" }).ClickAsync();
            await page.GetByRole(AriaRole.Button, new() { Name = "Inspect 1" }).ClickAsync();
            await Expect(page.GetByRole(AriaRole.Region, new() { Name = "Message inspector" }))
                .ToMatchAriaSnapshotAsync("""
                    - tablist "Message details":
                      - tab "Body" [selected]
                      - tab "System properties"
                    - slider "Pane height"
                    - tabpanel "Body":
                      - textbox "Message body"
                    """);
            await page.EmulateMediaAsync(new() { ForcedColors = ForcedColors.Active });
            var body = page.GetByRole(AriaRole.Tab, new() { Name = "Body" });
            var properties = page.GetByRole(AriaRole.Tab, new() { Name = "System properties" });
            await Expect(page.GetByRole(AriaRole.Slider, new() { Name = "Pane height" })).ToBeEnabledAsync();
            await Expect(body).ToHaveCSSAsync("text-decoration-line", "underline");
            await body.PressAsync("ArrowRight");
            await Expect(properties).ToHaveCSSAsync("text-decoration-line", "underline");
            await Expect(body).ToHaveCSSAsync("text-decoration-line", "none");
        });
}
