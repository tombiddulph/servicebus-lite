using System.Text;
using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class InspectorTests(ITestOutputHelper output)
{
    [Fact]
    public Task ShowsInertContentAndTypedPropertiesUntilTheExactMessageDisappears() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            const string markup = "</textarea><img src=/probe onerror=alert(1)></script>";
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage(markup)
            {
                MessageId = "sample",
                ApplicationProperties = { ["priority"] = 42, ["payload"] = markup }
            });
            await sender.SendMessageAsync(new ServiceBusMessage("later"));

            var page = broker.Page;
            var inspector = await OpenAsync(page);
            var body = inspector.GetByLabel("Message body");
            await Expect(body).ToHaveValueAsync(markup);
            await ExpectDownloadAsync(page, inspector, Encoding.UTF8.GetBytes(markup));
            var view = inspector.GetByLabel("Inspector view");
            await view.SelectOptionAsync("Application properties");
            await Expect(inspector.GetByRole(AriaRole.Row).Filter(new() { HasText = "priority" })
                .Locator("td")).ToHaveTextAsync(["int", "42"]);
            await Expect(inspector.GetByText(markup)).ToBeVisibleAsync();
            await Expect(page.Locator("img")).ToHaveCountAsync(0);
            await view.SelectOptionAsync("System properties");
            await Expect(inspector.GetByText("sample")).ToBeVisibleAsync();
            await view.SelectOptionAsync("Lifecycle");
            await Expect(inspector.GetByText("Expires")).ToBeVisibleAsync();
            var events = inspector.GetByRole(
                AriaRole.Table,
                new() { Name = "Broker-observed events" }
            );
            ILocator OrderEvent(string result) =>
                events
                    .GetByRole(AriaRole.Row)
                    .Filter(new() { Has = page.GetByText(result, new() { Exact = true }) })
                    .Filter(new() { Has = page.GetByText("orders", new() { Exact = true }) });
            await Expect(OrderEvent("Published")).ToBeVisibleAsync();

            await using var receiver = broker.Client.CreateReceiver("orders");
            var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, first.SequenceNumber);
            Assert.Equal(1, first.DeliveryCount);
            await page.Locator("#refresh-messages").ClickAsync();
            await Expect(OrderEvent("Delivered")).ToBeVisibleAsync();
            await Expect(inspector.GetByText("Locked", new() { Exact = true })).ToBeVisibleAsync();
            await receiver.CompleteMessageAsync(first);
            await view.SelectOptionAsync("Text");
            await Expect(body).ToHaveValueAsync(markup);
            await inspector.GetByRole(AriaRole.Button, new() { Name = "Refresh message" }).ClickAsync();
            await Expect(inspector.GetByRole(AriaRole.Status)).ToContainTextAsync("Message no longer available");
            await Expect(body).ToHaveCountAsync(0);
            await Expect(inspector.GetByRole(AriaRole.Link, new() { Name = "Download original" })).ToHaveCountAsync(0);
            await InspectAsync(page, 2);
            await Expect(body).ToHaveValueAsync("later");
        });

    [Fact]
    public Task FormatsBoundedDataAndFallsBackToOriginalBytes() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            const string hostile = "<!DOCTYPE x [<!ENTITY file SYSTEM 'http://127.0.0.1/probe'>]><x>&file;</x>";
            var nested = new string('[', 40) + "1" + new string(']', 40);
            var binary = new byte[255 * 1024];
            binary[0] = 0xff;
            binary[^1] = 0x01;
            await using var sender = broker.Client.CreateSender("orders");
            foreach (var content in new[] { """{"n":42}""", "<x><y>ok</y></x>", hostile, nested })
            {
                await sender.SendMessageAsync(new ServiceBusMessage(content));
            }

            await sender.SendMessageAsync(new ServiceBusMessage(binary));
            var sections = AmqpMessageBody.FromData([new byte[] { 0x00 }, new byte[] { 0xff }]);
            await sender.SendMessageAsync(new ServiceBusMessage(new AmqpAnnotatedMessage(sections)));

            var page = broker.Page;
            var inspector = await OpenAsync(page);
            var view = inspector.GetByLabel("Inspector view");
            var body = inspector.GetByLabel("Message body");
            await Expect(view).ToHaveValueAsync("JSON");
            var viewer = inspector.GetByRole(AriaRole.Textbox, new() { Name = "JSON body" });
            await Expect(viewer).ToHaveAttributeAsync("aria-readonly", "true");
            await Expect(viewer).Not.ToBeEditableAsync();
            await viewer.PressAsync("Control+f");
            await Expect(inspector.GetByLabel("Find", new() { Exact = true })).ToBeVisibleAsync();
            await Expect(inspector.GetByLabel("Replace", new() { Exact = true })).ToHaveCountAsync(0);
            await page.Keyboard.PressAsync("Escape");
            await Expect(body).ToHaveValueAsync("{\n  \"n\": 42\n}");
            await view.SelectOptionAsync("Compact JSON");
            await Expect(viewer).ToHaveTextAsync("""{"n":42}""");
            await InspectAsync(page, 2);
            await Expect(viewer).ToHaveCountAsync(0);
            await Expect(body).ToHaveValueAsync("<x><y>ok</y></x>");
            await view.SelectOptionAsync("XML");
            await Expect(body).ToHaveValueAsync("<x>\n  <y>ok</y>\n</x>");
            await InspectAsync(page, 3);
            await Expect(body).ToHaveValueAsync(hostile);
            await view.SelectOptionAsync("XML");
            await Expect(body).ToHaveValueAsync(Convert.ToBase64String(Encoding.UTF8.GetBytes(hostile)));
            await InspectAsync(page, 4);
            await Expect(body).ToHaveValueAsync(nested);
            await view.SelectOptionAsync("JSON");
            await Expect(body).ToHaveValueAsync(Convert.ToBase64String(Encoding.UTF8.GetBytes(nested)));
            await InspectAsync(page, 5);
            await Expect(view).ToHaveValueAsync("Base64");
            Assert.Equal(binary, Convert.FromBase64String(await body.InputValueAsync()));
            await ExpectDownloadAsync(page, inspector, binary);
            await InspectAsync(page, 6);
            await Expect(inspector.GetByRole(AriaRole.Status)).ToContainTextAsync("2 data sections");
            await view.SelectOptionAsync("Hex");
            await Expect(body).ToHaveValueAsync("00FF");
            await ExpectDownloadAsync(page, inspector, [0x00, 0xff]);
        });

    [Fact]
    public Task ResizesAndCopiesTheVisibleViewByKeyboard() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("""{"n":42}""") { MessageId = "sample" });
            var page = broker.Page;
            var inspector = await OpenAsync(page);
            var height = inspector.GetByRole(AriaRole.Slider, new() { Name = "Pane height" });
            await Expect(height).ToBeEnabledAsync();
            var panel = inspector.GetByRole(AriaRole.Tabpanel);
            var initial = (await panel.BoundingBoxAsync())!.Height;
            await height.PressAsync("ArrowRight");
            Assert.True((await panel.BoundingBoxAsync())!.Height > initial);
            await height.PressAsync("Home");
            Assert.True((await panel.BoundingBoxAsync())!.Height < initial);
            var expand = inspector.GetByLabel("Expand body");
            await expand.PressAsync("Space");
            Assert.True((await panel.BoundingBoxAsync())!.Height > initial);
            await expand.PressAsync("Space");
            Assert.Equal(initial, (await panel.BoundingBoxAsync())!.Height);

            // Keep test data off the host clipboard.
            await page.EvaluateAsync("() => { navigator.clipboard.writeText = async text => window.copied = text; }");
            await inspector.GetByLabel("Inspector view").SelectOptionAsync("JSON");
            const string formatted = "{\n  \"n\": 42\n}";
            await Expect(inspector.GetByLabel("Message body")).ToHaveValueAsync(formatted);
            var copy = inspector.GetByRole(AriaRole.Button, new() { Name = "Copy view" });
            await copy.PressAsync("Enter");
            await Expect(inspector.GetByText("Copied.")).ToBeVisibleAsync();
            Assert.Equal(formatted, await page.EvaluateAsync<string>("window.copied"));

            await inspector.GetByRole(AriaRole.Tab, new() { Name = "Body" }).PressAsync("ArrowRight");
            await Expect(panel).ToHaveAccessibleNameAsync("System properties");
            await copy.PressAsync("Enter");
            await Expect(inspector.GetByText("Copied.")).ToBeVisibleAsync();
            Assert.Contains("sample", await page.EvaluateAsync<string>("window.copied"));
            await page.EvaluateAsync("() => { navigator.clipboard.writeText = async () => { throw new Error(); }; }");
            await copy.PressAsync("Enter");
            await Expect(inspector.GetByText("Clipboard unavailable")).ToBeVisibleAsync();
        });

    [Fact]
    public Task SelectingAMessageRevealsTheInspectorAtALaptopViewport() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessagesAsync(Enumerable.Range(1, 12).Select(i => new ServiceBusMessage($"body-{i}")));
            var page = broker.Page;
            await page.SetViewportSizeAsync(1366, 768);
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await page.GetByRole(AriaRole.Button, new() { Name = "Inspect 2", Exact = true }).ClickAsync();
            await Expect(page.GetByRole(AriaRole.Region, new() { Name = "Message inspector" })).ToBeInViewportAsync();
        });

    [Fact]
    public Task DownloadsOriginalSubscriptionBytesFromFormattedView() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            const string json = """{"n":42}""";
            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new ServiceBusMessage(json));
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "events", Exact = true }).ClickAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "all", Exact = true }).ClickAsync();
            await InspectAsync(page, 1);
            var inspector = page.GetByRole(AriaRole.Region, new() { Name = "Message inspector" });
            await inspector.GetByLabel("Inspector view").SelectOptionAsync("JSON");
            await Expect(inspector.GetByLabel("Message body")).ToHaveValueAsync("{\n  \"n\": 42\n}");
            await ExpectDownloadAsync(page, inspector, Encoding.UTF8.GetBytes(json));
        });

    private static async Task ExpectDownloadAsync(IPage page, ILocator inspector, byte[] original)
    {
        var link = inspector.GetByRole(AriaRole.Link, new() { Name = "Download original" });
        var download = await page.RunAndWaitForDownloadAsync(() => link.ClickAsync());
        Assert.Matches(@"^[A-Za-z0-9_-]+\.bin$", download.SuggestedFilename);
        Assert.Equal(original, await File.ReadAllBytesAsync(await download.PathAsync()));
    }

    private static async Task<ILocator> OpenAsync(IPage page)
    {
        await page.OpenExplorerAsync("/$explorer/entities");
        await page.GetByRole(AriaRole.Link, new() { Name = "orders" }).ClickAsync();
        await InspectAsync(page, 1);
        return page.GetByRole(AriaRole.Region, new() { Name = "Message inspector" });
    }

    private static Task InspectAsync(IPage page, int sequence) =>
        page.GetByRole(AriaRole.Button, new() { Name = $"Inspect {sequence}", Exact = true }).ClickAsync();
}
