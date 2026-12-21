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

            await using var receiver = broker.Client.CreateReceiver("orders");
            var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, first.SequenceNumber);
            Assert.Equal(1, first.DeliveryCount);
            await receiver.CompleteMessageAsync(first);
            await view.SelectOptionAsync("Text");
            await Expect(body).ToHaveValueAsync(markup);
            await inspector.GetByRole(AriaRole.Button, new() { Name = "Refresh message" }).ClickAsync();
            await Expect(inspector.GetByRole(AriaRole.Status)).ToContainTextAsync("Message no longer available");
            await Expect(body).ToHaveCountAsync(0);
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
                await sender.SendMessageAsync(new ServiceBusMessage(content));
            await sender.SendMessageAsync(new ServiceBusMessage(binary));
            var sections = AmqpMessageBody.FromData([new byte[] { 0x00 }, new byte[] { 0xff }]);
            await sender.SendMessageAsync(new ServiceBusMessage(new AmqpAnnotatedMessage(sections)));

            var page = broker.Page;
            var inspector = await OpenAsync(page);
            var view = inspector.GetByLabel("Inspector view");
            var body = inspector.GetByLabel("Message body");
            await view.SelectOptionAsync("JSON");
            await Expect(body).ToHaveValueAsync("{\n  \"n\": 42\n}");
            await InspectAsync(page, 2);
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
            await InspectAsync(page, 6);
            await Expect(inspector.GetByRole(AriaRole.Status)).ToContainTextAsync("2 data sections");
            await view.SelectOptionAsync("Hex");
            await Expect(body).ToHaveValueAsync("00FF");
        });

    private static async Task<ILocator> OpenAsync(IPage page)
    {
        await page.GotoAsync("/$explorer/entities");
        await page.GetByRole(AriaRole.Link, new() { Name = "orders" }).ClickAsync();
        await InspectAsync(page, 1);
        return page.GetByRole(AriaRole.Region, new() { Name = "Message inspector" });
    }

    private static Task InspectAsync(IPage page, int sequence) =>
        page.GetByRole(AriaRole.Button, new() { Name = $"Inspect {sequence}", Exact = true }).ClickAsync();
}
