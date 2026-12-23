using Azure.Messaging.ServiceBus;
using Microsoft.Playwright;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class ComposerTests(ITestOutputHelper output)
{
    [Fact]
    public Task ValidatesAndFormatsBeforeSendingDistinctIdsAndTypedProperties() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await OpenAsync(page);
            var dialog = Composer(page);
            var body = dialog.GetByLabel("Message body");
            await Expect(body).ToBeFocusedAsync();
            var format = dialog.GetByLabel("Body format");
            await format.SelectOptionAsync("XML");
            const string xml = "<!DOCTYPE x [<!ENTITY e SYSTEM 'http://127.0.0.1/probe'>]><x>&e;</x>";
            await body.FillAsync(xml);
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("Invalid XML");
            await Expect(body).ToHaveValueAsync(xml);
            await format.SelectOptionAsync("JSON");
            var editor = dialog.GetByRole(AriaRole.Textbox, new() { Name = "JSON body" });
            await editor.PressAsync("Control+a");
            await page.Keyboard.InsertTextAsync("{");
            await Expect(dialog.GetByText("JSON syntax error on line 1")).ToBeVisibleAsync();
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("Invalid JSON");
            await editor.PressAsync("Control+a");
            await page.Keyboard.InsertTextAsync("""{"order":1}""");
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Format JSON" }).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Button, new() { Name = "Format JSON" }))
                .ToHaveAttributeAsync("aria-keyshortcuts", "Alt+Shift+F");
            await Expect(body).ToHaveValueAsync("{\n  \"order\": 1\n}");
            var gutter = dialog.Locator(".cm-lineNumbers");
            await Expect(gutter).ToBeVisibleAsync();
            var numbers = (await gutter.BoundingBoxAsync())!;
            var code = (await editor.BoundingBoxAsync())!;
            Assert.True(numbers.X + numbers.Width <= code.X && numbers.Y + numbers.Height > code.Y);
            await SelectTabAsync(dialog, "Properties");
            await dialog.GetByLabel("Reply to").FillAsync("replies");
            await SelectTabAsync(dialog, "Advanced");
            await dialog.GetByLabel("TTL").FillAsync("60");
            await SelectTabAsync(dialog, "Properties");
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Add property" }).ClickAsync();
            await dialog.GetByLabel("Property name").FillAsync("order");
            await dialog.GetByLabel("Property type").SelectOptionAsync("long");
            await dialog.GetByLabel("Property value").FillAsync("9007199254740993");
            await SelectTabAsync(dialog, "Advanced");
            await dialog.GetByLabel("Repeat count").FillAsync("2");
            await Expect(dialog.GetByText("Count: 2")).ToBeVisibleAsync();
            await Send(dialog).EvaluateAsync("button => { button.click(); button.click(); }");
            await Expect(dialog.GetByText("Sent 2 of 2")).ToBeVisibleAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            var rows = await receiver.PeekMessagesAsync(10);
            Assert.Equal(2, rows.Count);
            Assert.NotEqual(rows[0].MessageId, rows[1].MessageId);
            Assert.All(rows, row =>
            {
                Assert.Equal("{\n  \"order\": 1\n}", row.Body.ToString());
                Assert.Equal("application/json", row.ContentType);
                Assert.Equal("replies", row.ReplyTo);
                Assert.Equal(TimeSpan.FromSeconds(60), row.TimeToLive);
                Assert.Equal(9007199254740993L, row.ApplicationProperties["order"]);
            });
            await page.Keyboard.PressAsync("Escape");
            await Expect(dialog).ToHaveCountAsync(0);
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Send message" })).ToBeFocusedAsync();
        });

    [Fact]
    public Task JsonEditorsPreserveNumbersDuplicateKeysAndUneditedFileBytes() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            await OpenAsync(page);
            var dialog = Composer(page);
            const string compact = """{"n":9007199254740993,"n":1.20e+3}""";
            var original = System.Text.Encoding.UTF8.GetBytes("{\r\n  \"n\": 9007199254740993, \"n\": 1.20e+3\r\n}\r\n");
            var file = new FilePayload { Name = "body.json", MimeType = "application/json", Buffer = original };
            var upload = dialog.GetByLabel("Load body from file");
            await upload.SetInputFilesAsync(file);
            var editor = dialog.GetByRole(AriaRole.Textbox, new() { Name = "JSON body" });
            await Expect(editor).ToContainTextAsync("9007199254740993");
            await editor.PressAsync("Control+f");
            await Expect(dialog.GetByLabel("Replace", new() { Exact = true })).ToBeVisibleAsync();
            await page.Keyboard.PressAsync("Escape");
            await dialog.GetByText("Minify JSON", new() { Exact = true }).ClickAsync();
            await Expect(editor).ToHaveTextAsync(compact);
            await dialog.GetByText("Plain editor").ClickAsync();
            await Expect(dialog.GetByLabel("Message body")).ToHaveValueAsync(compact);
            await dialog.GetByText("Code editor").ClickAsync();
            await Expect(editor).ToHaveTextAsync(compact);
            await upload.SetInputFilesAsync(file);
            await Expect(editor.Locator(".cm-line")).ToHaveCountAsync(4);
            await SelectTabAsync(dialog, "Preview");
            await dialog.GetByText("Preview batch", new() { Exact = true }).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Region, new() { Name = "Batch preview" })).ToBeVisibleAsync();
            await Expect(dialog.Locator("sbl-json[inert]")).ToHaveCountAsync(1);
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByText("Sent 1 of 1.")).ToBeVisibleAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Equal(original, (await receiver.PeekMessageAsync()).Body.ToArray());
        });

    [Fact]
    public Task StreamsBoundedBinaryFilesAndKeepsEditsOnOversizedInput() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await OpenAsync(broker.Page);
            var dialog = Composer(broker.Page);
            var body = dialog.GetByLabel("Message body");
            await body.FillAsync(new string('a', 256 * 1024 + 1));
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("256 KiB");
            await dialog.GetByLabel("Body format").SelectOptionAsync("Base64");
            await body.FillAsync("??");
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("Invalid Base64");
            var file = dialog.GetByLabel("Load body from file");
            await file.SetInputFilesAsync(new FilePayload
            {
                Name = "large.bin",
                MimeType = "application/octet-stream",
                Buffer = new byte[256 * 1024 + 1]
            });
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("256 KiB");
            await Expect(body).ToHaveValueAsync("??");
            var bytes = new byte[255 * 1024];
            bytes[0] = 255;
            bytes[^1] = 42;
            await file.SetInputFilesAsync(new FilePayload
            {
                Name = "body.bin",
                MimeType = "application/octet-stream",
                Buffer = bytes
            });
            await Expect(dialog.GetByText($"{bytes.Length} body bytes")).ToBeVisibleAsync();
            await SelectTabAsync(dialog, "Properties");
            await dialog.GetByLabel("Subject").FillAsync(new string('s', 1024));
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("256 KiB");
            Assert.Equal(bytes, Convert.FromBase64String(await body.InputValueAsync()));
            await dialog.GetByLabel("Subject").FillAsync("");
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByText("Sent 1 of 1")).ToBeVisibleAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Equal(bytes, (await receiver.PeekMessageAsync()).Body.ToArray());
        });

    [Fact]
    public Task CopiesSubscriptionDeadLetterToParentWithoutSettlingOrCopyingDiagnostics() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            await using var sender = broker.Client.CreateSender("events");
            await sender.SendMessageAsync(new ServiceBusMessage("original")
            {
                MessageId = "source",
                CorrelationId = "trace",
                ReplyTo = "replies"
            });
            await using var all = broker.Client.CreateReceiver("events", "all");
            await all.DeadLetterMessageAsync(await all.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "bad", "details");
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await page.GetByRole(AriaRole.Link, new() { Name = "events", Exact = true }).ClickAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "all", Exact = true }).ClickAsync();
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Send message" })).ToHaveCountAsync(0);
            await page.GetByLabel("Subqueue").SelectOptionAsync("DeadLetter");
            await page.GetByRole(AriaRole.Button, new() { Name = "Inspect 1", Exact = true }).ClickAsync();
            await page.GetByRole(AriaRole.Button, new() { Name = "Send a copy" }).ClickAsync();
            var dialog = Composer(page);
            await Expect(dialog.GetByText("Topic: events")).ToBeVisibleAsync();
            await Expect(dialog.GetByText("every matching subscription")).ToBeVisibleAsync();
            await Expect(dialog.GetByLabel("Message body")).ToHaveValueAsync("original");
            await Expect(dialog.GetByLabel("Property name")).ToHaveCountAsync(0);
            await dialog.GetByLabel("Message body").FillAsync("edited");
            await SelectTabAsync(dialog, "Properties");
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Add property" }).ClickAsync();
            await dialog.GetByLabel("Property name").FillAsync("region");
            await dialog.GetByLabel("Property value").FillAsync("west");
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByText("Sent 1 of 1")).ToBeVisibleAsync();

            var copy = await all.PeekMessageAsync();
            Assert.NotEqual("source", copy.MessageId);
            Assert.Equal("edited", copy.Body.ToString());
            Assert.Equal("trace", copy.CorrelationId);
            Assert.Equal("replies", copy.ReplyTo);
            Assert.Equal("region", Assert.Single(copy.ApplicationProperties).Key);
            await using var west = broker.Client.CreateReceiver("events", "west");
            Assert.Equal("yes", (await west.PeekMessageAsync()).ApplicationProperties["routed"]);
            await using var dlq = broker.Client.CreateReceiver("events", "all", new() { SubQueue = SubQueue.DeadLetter });
            Assert.Equal("source", (await dlq.PeekMessageAsync()).MessageId);
        });

    [Fact]
    public Task StopsAtUncertainResponseAndRetainsTheScheduledDraft() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var sender = new LostResponse();
            await using var admin = await QueueAdministrationServer.StartAsync(reader: sender);
            await OpenAsync(broker.Page, admin.Endpoint.AbsoluteUri.TrimEnd('/'));
            var dialog = Composer(broker.Page);
            await SelectTabAsync(dialog, "Advanced");
            await dialog.GetByLabel("ID policy").SelectOptionAsync("true");
            await dialog.GetByLabel("Message ID").FillAsync("same");
            await dialog.GetByLabel("Repeat count").FillAsync("3");
            await dialog.GetByLabel("Schedule (UTC)").FillAsync("2099-06-15T09:32");
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("Outcome uncertain");
            await Expect(dialog.GetByText("Scheduled 1 of 3")).ToBeVisibleAsync();
            await Expect(Send(dialog)).ToHaveCountAsync(0);
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Edit draft" }).ClickAsync();
            await SelectTabAsync(dialog, "Advanced");
            await Expect(dialog.GetByLabel("Message ID")).ToHaveValueAsync("same");
            Assert.Equal(2, sender.Requests.Count);
            Assert.All(sender.Requests, request =>
            {
                Assert.Equal("same", request.MessageId);
                Assert.Equal(new DateTimeOffset(2099, 6, 15, 9, 32, 0, TimeSpan.Zero), request.ScheduledFor);
                Assert.True(request.Body.IsEmpty);
            });
        });

    [Fact]
    public Task ValidationSelectsTheTabThatOwnsTheField() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await OpenAsync(broker.Page);
            var dialog = Composer(broker.Page);
            var advanced = dialog.GetByRole(AriaRole.Tab, new() { Name = "Advanced", Exact = true });
            var properties = dialog.GetByRole(AriaRole.Tab, new() { Name = "Properties", Exact = true });
            await advanced.ClickAsync();
            await dialog.GetByLabel("TTL").FillAsync("0");
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("TTL must be positive");
            await Expect(advanced).ToHaveAttributeAsync("aria-selected", "true");
            await Expect(advanced).ToBeFocusedAsync();
            await dialog.GetByLabel("TTL").FillAsync("1");
            await properties.ClickAsync();
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Add property" }).ClickAsync();
            await Send(dialog).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("unique, non-blank name");
            await Expect(properties).ToHaveAttributeAsync("aria-selected", "true");
            await Expect(properties).ToBeFocusedAsync();
        });

    [Fact]
    public Task ShortcutsDriveOnlyTheVisibleSendAndFormatActions() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await OpenAsync(page);
            var dialog = Composer(page);
            var body = dialog.GetByLabel("Message body");
            await body.FillAsync("shortcut");
            await body.PressAsync("Control+Enter");
            await Expect(dialog.GetByText("Sent 1 of 1.")).ToBeVisibleAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Equal("shortcut", Assert.Single(await receiver.PeekMessagesAsync(10)).Body.ToString());
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Edit draft" }).ClickAsync();

            await dialog.GetByLabel("Body format").SelectOptionAsync("JSON");
            var editor = dialog.GetByRole(AriaRole.Textbox, new() { Name = "JSON body" });
            await editor.PressAsync("Control+a");
            await page.Keyboard.InsertTextAsync("""{"a":1}""");
            await editor.PressAsync("Alt+Shift+F");
            await Expect(body).ToHaveValueAsync("{\n  \"a\": 1\n}");

            await editor.PressAsync("Control+f");
            await Expect(dialog.GetByLabel("Replace", new() { Exact = true })).ToBeVisibleAsync();
            await page.Keyboard.PressAsync("Control+Enter");
            await Expect(dialog.GetByText("Sent 1 of 1.")).ToHaveCountAsync(0);
            await page.Keyboard.PressAsync("Escape");

            await SelectTabAsync(dialog, "Preview");
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Preview batch", Exact = true }).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Region, new() { Name = "Batch preview" })).ToBeVisibleAsync();
            await page.Keyboard.PressAsync("Control+Enter");
            Assert.Single(await receiver.PeekMessagesAsync(10, fromSequenceNumber: 0));
        });

    [Fact]
    public Task TabsStartOnBodySupportArrowKeysAndKeepDraftAcrossSwitches() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            await OpenAsync(broker.Page);
            var dialog = Composer(broker.Page);
            var tabs = dialog.GetByRole(AriaRole.Tablist, new() { Name = "Composer sections" });
            await Expect(tabs).ToBeVisibleAsync();
            var bodyTab = dialog.GetByRole(AriaRole.Tab, new() { Name = "Body", Exact = true });
            var propertiesTab = dialog.GetByRole(AriaRole.Tab, new() { Name = "Properties", Exact = true });
            var advancedTab = dialog.GetByRole(AriaRole.Tab, new() { Name = "Advanced", Exact = true });
            var previewTab = dialog.GetByRole(AriaRole.Tab, new() { Name = "Preview", Exact = true });
            await Expect(bodyTab).ToHaveAttributeAsync("aria-selected", "true");
            await Expect(Panel(dialog, "Body")).ToBeVisibleAsync();
            await Expect(Panel(dialog, "Properties")).ToBeHiddenAsync();
            await Expect(Send(dialog)).ToHaveAttributeAsync("aria-keyshortcuts", "Control+Enter");

            await bodyTab.FocusAsync();
            await bodyTab.PressAsync("ArrowRight");
            await Expect(propertiesTab).ToBeFocusedAsync();
            await Expect(propertiesTab).ToHaveAttributeAsync("aria-selected", "true");
            await Expect(Panel(dialog, "Properties")).ToBeVisibleAsync();
            await Expect(Panel(dialog, "Body")).ToBeHiddenAsync();
            await propertiesTab.PressAsync("ArrowRight");
            await Expect(advancedTab).ToBeFocusedAsync();
            await advancedTab.PressAsync("End");
            await Expect(previewTab).ToBeFocusedAsync();
            await previewTab.PressAsync("Home");
            await Expect(bodyTab).ToBeFocusedAsync();

            var body = dialog.GetByLabel("Message body");
            await body.FillAsync("hello");
            await Expect(dialog.GetByText("5 body bytes")).ToBeVisibleAsync();
            await propertiesTab.ClickAsync();
            await bodyTab.ClickAsync();
            await Expect(body).ToHaveValueAsync("hello");

            await previewTab.ClickAsync();
            await dialog.GetByRole(AriaRole.Button, new() { Name = "Preview batch", Exact = true }).ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Region, new() { Name = "Batch preview" })).ToBeVisibleAsync();
            await Expect(previewTab).ToHaveAttributeAsync("aria-selected", "true");
        });

    private static async Task SelectTabAsync(ILocator dialog, string name) =>
        await dialog.GetByRole(AriaRole.Tab, new() { Name = name, Exact = true }).ClickAsync();

    private static ILocator Panel(ILocator dialog, string name) =>
        dialog.GetByRole(AriaRole.Tabpanel, new() { Name = name, IncludeHidden = true });

    private static async Task OpenAsync(IPage page, string origin = "")
    {
        await page.OpenExplorerAsync(origin + "/$explorer/entities");
        await page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true }).ClickAsync();
        await page.GetByRole(AriaRole.Button, new() { Name = "Send message" }).ClickAsync();
    }

    private static ILocator Composer(IPage page) => page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
    private static ILocator Send(ILocator dialog) => dialog.GetByRole(AriaRole.Button, new() { Name = "Send", Exact = true });

    private sealed class LostResponse : IManagementReader, IMessageSender
    {
        private readonly EntityId orders = new(EntityKind.Queue, "orders", Guid.NewGuid());
        public List<SendRequest> Requests { get; } = [];

        public Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken)
        {
            Requests.Add(request);
            if (Requests.Count == 2)
            {
                throw new ManagementException(ManagementError.Uncertain, "Lost acknowledgement.");
            }

            return Task.FromResult(new SendResult(request.MessageId!, Requests.Count));
        }

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "memory", DateTimeOffset.UtcNow));
        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(new EntityPage(query.Kind == EntityKind.Queue ? [new(orders, false, true, true, true)] : []));
        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            Task.FromResult(new MessageCounts(0, 0, 0, 0, 0, DateTimeOffset.UtcNow));
        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(new MessagePage([]));
        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task CancelAsync(MessageKey key, CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
