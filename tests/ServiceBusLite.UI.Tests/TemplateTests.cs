using System.Text;
using System.Text.Json;
using Microsoft.Playwright;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class TemplateTests(ITestOutputHelper output)
{
    private static readonly EntityId Orders = new(EntityKind.Queue, "orders", Guid.NewGuid());

    [Fact]
    public Task ExplicitDownloadAndImportPreserveBinaryAndLargeIntegerWithoutSending() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            var dialog = await OpenAsync(page);
            var body = dialog.GetByLabel("Message body");
            var bytes = new byte[64 * 1024];
            bytes[0] = 255;
            bytes[^1] = 42;
            await dialog.GetByLabel("Body format").SelectOptionAsync("Base64");
            await body.FillAsync(Convert.ToBase64String(bytes));
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Properties" }).ClickAsync();
            await Button(dialog, "Add property").ClickAsync();
            await dialog.GetByLabel("Property name").FillAsync("large");
            await dialog.GetByLabel("Property type").SelectOptionAsync("long");
            await dialog.GetByLabel("Property value").FillAsync("9007199254740993");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Advanced" }).ClickAsync();
            await dialog.GetByLabel("Repeat count").FillAsync("5");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Templates" }).ClickAsync();
            var download = await page.RunAndWaitForDownloadAsync(() => Button(dialog, "Export template").ClickAsync());
            var json = await File.ReadAllTextAsync(await download.PathAsync());
            using var parsed = JsonDocument.Parse(json);
            var template = parsed.RootElement;
            Assert.Equal(1, template.GetProperty("Version").GetInt32());
            Assert.Equal("orders", template.GetProperty("DestinationName").GetString());
            Assert.False(template.TryGetProperty("InstanceId", out _));
            Assert.Null(template.GetProperty("MessageId").GetString());
            Assert.Equal("9007199254740993", template.GetProperty("ApplicationProperties")
                .GetProperty("large").GetProperty("Value").GetString());
            await Button(dialog, "Close").ClickAsync();
            await Button(page.Locator("main"), "Send message").ClickAsync();
            await Expect(body).ToHaveValueAsync("");
            await body.FillAsync("retain on failure");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Templates" }).ClickAsync();
            var import = dialog.GetByLabel("Import template");
            await import.SetInputFilesAsync(new FilePayload
            {
                Name = "invalid.json",
                MimeType = "application/json",
                Buffer = Encoding.UTF8.GetBytes(json.Replace("9007199254740993", "not an integer"))
            });
            await Expect(dialog.GetByRole(AriaRole.Alert)).ToContainTextAsync("Invalid template");
            await Expect(body).ToHaveValueAsync("retain on failure");
            await import.SetInputFilesAsync(await download.PathAsync());
            await Expect(dialog.GetByText("Template loaded.")).ToBeVisibleAsync();
            await Expect(dialog.GetByLabel("Repeat count")).ToHaveValueAsync("1");
            await Expect(dialog.GetByLabel("Body format")).ToHaveValueAsync("Base64");
            Assert.Equal(bytes, Convert.FromBase64String(await body.InputValueAsync()));
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Null(await receiver.PeekMessageAsync());
            await Button(dialog, "Send").ClickAsync();
            await Expect(dialog.GetByText("Sent 1 of 1.")).ToBeVisibleAsync();
            var received = Assert.Single(await receiver.PeekMessagesAsync(5));
            Assert.Equal(bytes, received.Body.ToArray());
            Assert.Equal(9007199254740993L, received.ApplicationProperties["large"]);
        });

    [Fact]
    public Task PreviewsFirstGeneratedMessageAndStopsBeforeNextSend() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var dialog = await OpenAsync(broker.Page);
            var body = dialog.GetByLabel("Message body");
            await body.FillAsync("item-{{counter}}:{{guid}}:{{utc}}:{{2+2}}");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Advanced" }).ClickAsync();
            await dialog.GetByLabel("Expand placeholders").CheckAsync();
            await dialog.GetByLabel("Repeat count").FillAsync("10");
            await dialog.GetByLabel("Messages per second").FillAsync("1");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Preview" }).ClickAsync();
            await Button(dialog, "Preview batch").ClickAsync();
            var preview = dialog.GetByRole(AriaRole.Region, new() { Name = "Batch preview" });
            await Expect(preview).ToContainTextAsync("item-1:");
            var first = await preview.Locator("pre").InnerTextAsync();
            Assert.EndsWith("Z:{{2+2}}", first);
            await Expect(body).ToBeDisabledAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Null(await receiver.PeekMessageAsync());
            await Button(dialog, "Send").ClickAsync();
            await Expect(dialog.GetByText("Confirmed 1 of 10.")).ToBeVisibleAsync();
            await Button(dialog, "Cancel batch").ClickAsync();
            await Expect(dialog.GetByText("Batch cancelled.")).ToBeVisibleAsync();
            await Expect(dialog.GetByText("Failed: 0. Unknown: 0.")).ToBeVisibleAsync();
            Assert.Equal(first, Assert.Single(await receiver.PeekMessagesAsync(10)).Body.ToString());
        });

    [Fact]
    public Task RoutingPreviewKeepsTemplateAndGeneratorControlsReadOnlyUntilEdited() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var dialog = await OpenAsync(broker.Page, "events");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Preview" }).ClickAsync();
            await Button(dialog, "Preview routing").ClickAsync();
            await Expect(dialog.GetByRole(AriaRole.Region, new() { Name = "Routing preview" })).ToBeVisibleAsync();
            await Expect(dialog.GetByLabel("Import template")).ToBeDisabledAsync();
            await Expect(dialog.GetByLabel("Expand placeholders")).ToBeDisabledAsync();
            await Expect(dialog.GetByLabel("Message body")).ToBeDisabledAsync();
            await Button(dialog, "Edit draft").ClickAsync();
            await Expect(dialog.GetByLabel("Import template")).ToBeEnabledAsync();
            await Expect(dialog.GetByLabel("Expand placeholders")).ToBeEnabledAsync();
        });

    [Fact]
    public void ImportRejectsUnknownFieldsTargetsInvalidTypesAndOversize()
    {
        const string json = """
            {"Version":1,"DestinationKind":"Queue","DestinationName":"orders","Format":"Text","Body":"test",
             "ApplicationProperties":{"number":{"Type":"long","Value":"42"}}}
            """;
        foreach (var invalid in new[]
        {
            json.Replace("\"Version\":1", "\"Version\":2"),
            json.Replace("\"Version\":1", "\"Version\":1,\"Version\":1"),
            json.Replace("\"Version\":1", "\"Version\":1,\"LockToken\":\"secret\""),
            json.Replace("orders", "other"),
            json.Replace("Queue", "Subscription"),
            json.Replace("number", "x-opt-lock-token"),
            json.Replace("long", "expression"),
            json.Replace("\"42\"", "42"),
            json.Replace("\"42\"", "null"),
            json.Replace("\"test\"", "null"),
            json.Replace("test", new string('x', 256 * 1024))
        })
        {
            Assert.Throws<FormatException>(() => MessageTemplate.Import(Encoding.UTF8.GetBytes(invalid), Orders));
        }

        Assert.Throws<FormatException>(() => MessageTemplate.Import(new byte[MessageTemplate.MaxBytes + 1], Orders));
    }

    [Theory]
    [InlineData(ManagementError.Busy)]
    [InlineData(ManagementError.Uncertain)]
    public async Task RateAndSubstitutionsUseClockAndStopOnFirstFailure(ManagementError failure)
    {
        var clock = new Clock();
        var sender = new RecordingSender(failure);
        var draft = new MessageDraft(null)
        {
            Count = 5,
            Rate = 4,
            Substitute = true,
            Body = "{{counter}} {{utc}}",
            Subject = "{{guid}}"
        };
        draft.Properties.Add(new("counter", "long", "{{counter}}"));
        var first = draft.Prepare(Orders, clock.GetUtcNow());
        var result = await MessageBatch.SendAsync(sender, draft, first, clock, _ => { }, default, default);
        Assert.Equal(1, result.Confirmed);
        Assert.Equal(failure == ManagementError.Uncertain, result.Unknown);
        Assert.Equal(failure == ManagementError.Busy ? 1 : 0, result.Failed);
        Assert.Equal(TimeSpan.FromMilliseconds(250), Assert.Single(clock.Delays));
        Assert.Equal(2, sender.Requests.Count);
        var second = sender.Requests[1];
        Assert.Equal("2 2026-12-21T00:00:00.250Z", Encoding.UTF8.GetString(second.Body.Span));
        Assert.Equal(new PropertyValue("long", "2"), second.ApplicationProperties!["counter"]);
        Assert.NotEqual(first.MessageId, second.MessageId);
        Assert.NotEqual(first.Subject, second.Subject);
        Assert.True(Guid.TryParse(second.Subject, out _));
    }

    [Fact]
    public async Task CancellationHonoursTheCurrentAcknowledgementAndStopsNewWork()
    {
        using var stop = new CancellationTokenSource();
        var sender = new RecordingSender(null, stop);
        var clock = new Clock();
        var draft = new MessageDraft(null) { Count = 3, Rate = 0 };
        Assert.Throws<FormatException>(() => draft.Prepare(Orders, clock.GetUtcNow()));
        draft.Rate = 5;
        var first = draft.Prepare(Orders, clock.GetUtcNow());
        var result = await MessageBatch.SendAsync(sender, draft, first, clock, _ => { }, stop.Token, default);
        Assert.True(result.Stopped);
        Assert.Equal(1, result.Confirmed);
        Assert.False(result.Unknown);
        Assert.Single(sender.Requests);
        Assert.Empty(clock.Delays);
    }

    private static async Task<ILocator> OpenAsync(IPage page, string entity = "orders")
    {
        await page.OpenExplorerAsync("/$explorer/entities");
        await page.GetByRole(AriaRole.Link, new() { Name = entity, Exact = true }).ClickAsync();
        await Button(page.Locator("main"), "Send message").ClickAsync();
        return page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
    }

    private static ILocator Button(ILocator root, string name) =>
        root.GetByRole(AriaRole.Button, new() { Name = name, Exact = true });

    private sealed class Clock : TimeProvider
    {
        private DateTimeOffset now = new(2026, 12, 21, 0, 0, 0, TimeSpan.Zero);
        public List<TimeSpan> Delays { get; } = [];
        public override DateTimeOffset GetUtcNow() => now;
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Delays.Add(dueTime);
            now += dueTime;
            return base.CreateTimer(callback, state, TimeSpan.Zero, period);
        }
    }

    private sealed class RecordingSender(ManagementError? failure, CancellationTokenSource? stop = null) : IMessageSender
    {
        public List<SendRequest> Requests { get; } = [];
        public Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken)
        {
            Requests.Add(request);
            stop?.Cancel();
            cancellationToken.ThrowIfCancellationRequested();
            if (Requests.Count == 2 && failure is { } error)
            {
                throw new ManagementException(error, "Failed");
            }

            return Task.FromResult(new SendResult(request.MessageId!, Requests.Count));
        }
        public Task CancelAsync(MessageKey key, CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
