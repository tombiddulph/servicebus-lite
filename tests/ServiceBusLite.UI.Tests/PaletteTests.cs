using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Playwright;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class PaletteTests(ITestOutputHelper output)
{
    [Fact]
    public Task Sidebar_resizes_by_keyboard_and_pointer_and_reopens_on_mobile() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/");
            await Expect(page.Locator(".command-box")).ToBeEnabledAsync();
            var divider = page.GetByRole(AriaRole.Separator, new() { Name = "Sidebar width" });
            await divider.PressAsync("ArrowRight");
            await Expect(divider).ToHaveAttributeAsync("aria-valuenow", "16");
            await divider.HoverAsync();
            await page.Mouse.DownAsync();
            await page.Mouse.MoveAsync(320, 220);
            await page.Mouse.UpAsync();
            await page.ReloadExplorerAsync();
            await Expect(divider).ToHaveAttributeAsync("aria-valuenow", "20");
            await divider.PressAsync("Control+b");
            await Expect(page.Locator("#sidebar")).ToBeHiddenAsync();
            await page.Keyboard.PressAsync("/");
            await Expect(page.GetByLabel("Find an entity")).ToBeFocusedAsync();
            await page.SetViewportSizeAsync(320, 640);
            var toggle = page.GetByLabel("Toggle sidebar");
            await toggle.ClickAsync();
            await page.Locator(".directory .entity-link").First.PressAsync("Shift+F10");
            await page.GetByRole(AriaRole.Button, new() { Name = "Peek dead letters" }).ClickAsync();
            await Expect(page.GetByRole(AriaRole.Combobox, new() { Name = "Subqueue", Exact = true })).ToHaveValueAsync("DeadLetter");
            await Expect(toggle).ToHaveAttributeAsync("aria-expanded", "false");
        });

    [Fact]
    public Task Context_actions_copy_local_values_and_shortcuts_peek_without_receiving() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.Context.GrantPermissionsAsync(["clipboard-write", "clipboard-read"]);
            await page.OpenExplorerAsync("/$explorer/connection");
            await Expect(page.Locator(".command-box")).ToBeEnabledAsync();
            await page.GetByText("Copy AMQP connection string").ClickAsync();
            await Expect(page.Locator("#workspace-feedback")).ToHaveTextAsync("Copied.");
            Assert.Equal(await page.Locator(".sdk-examples pre").Last.InnerTextAsync(),
                await page.EvaluateAsync<string>("navigator.clipboard.readText()"));
            await page.GetByRole(AriaRole.Link, new() { Name = "Configuration" }).ClickAsync();
            await page.GetByText("Prepare download").ClickAsync();
            await Expect(page.Locator(".config-preview .cm-content")).ToHaveAttributeAsync("contenteditable", "false");
            await page.Locator(".directory .entity-link").First.ClickAsync();
            await Expect(page.Locator("#refresh-messages")).ToBeEnabledAsync();
            await using var sender = broker.Client.CreateSender("orders");
            await sender.SendMessageAsync(new Azure.Messaging.ServiceBus.ServiceBusMessage("hello") { MessageId = "test-copy" });
            await page.Keyboard.PressAsync("Alt+r");
            var inspect = page.GetByRole(AriaRole.Button, new() { Name = "Inspect 1", Exact = true });
            await inspect.ClickAsync(new() { Button = MouseButton.Right });
            var menu = page.GetByRole(AriaRole.Dialog, new() { Name = "Context actions" });
            await menu.GetByText("Copy message ID").ClickAsync();
            await Expect(inspect).ToBeFocusedAsync();
            Assert.Equal("test-copy", await page.EvaluateAsync<string>("navigator.clipboard.readText()"));
            await inspect.PressAsync("Shift+F10");
            await Expect(menu.GetByText("Inspect message")).ToBeFocusedAsync();
            await page.Keyboard.PressAsync("Enter");
            await Expect(page.GetByLabel("Message body")).ToHaveValueAsync("hello");
            await using var receiver = broker.Client.CreateReceiver("orders");
            Assert.Equal("test-copy", (await receiver.PeekMessageAsync()).MessageId);
        });

    [Fact]
    public Task Composer_shortcuts_open_and_send_the_visible_draft_once() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities?queue=orders");
            await Expect(page.Locator(".command-box")).ToBeEnabledAsync();
            await Expect(page.Locator(".entity-summary .primary")).ToBeVisibleAsync();
            await page.Keyboard.PressAsync("Control+Enter");
            var dialog = page.GetByRole(AriaRole.Dialog, new() { Name = "Message composer" });
            await dialog.GetByLabel("Body format").SelectOptionAsync("JSON");
            var editor = dialog.GetByRole(AriaRole.Textbox, new() { Name = "JSON body" });
            await editor.ClickAsync();
            await page.Keyboard.InsertTextAsync("""{"order":9007199254740993}""");
            await dialog.GetByRole(AriaRole.Tab, new() { Name = "Properties" }).ClickAsync();
            var subject = dialog.GetByLabel("Subject");
            await subject.FillAsync("latest subject");
            await subject.PressAsync("Control+Enter");
            await Expect(dialog.GetByText("Sent 1 of 1.")).ToBeVisibleAsync();
            await using var receiver = broker.Client.CreateReceiver("orders");
            var sent = Assert.Single(await receiver.PeekMessagesAsync(2));
            Assert.Equal("latest subject", sent.Subject);
            Assert.Equal("""{"order":9007199254740993}""", sent.Body.ToString());
        });

    [Fact]
    public Task KeyboardNavigationRestoresFocusAndRemembersOnlyEntityLinks() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            var trigger = page.GetByRole(AriaRole.Button, new() { Name = "Commands" });
            var palette = page.GetByRole(AriaRole.Dialog, new() { Name = "Command palette" });
            await Expect(trigger).ToBeEnabledAsync();
            var search = page.GetByRole(AriaRole.Searchbox, new() { Name = "Find an entity" });
            await search.PressAsync("ArrowDown");
            var queue = page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true });
            await Expect(queue).ToBeFocusedAsync();
            await queue.PressAsync("Control+k");
            await Expect(palette.GetByRole(AriaRole.Searchbox)).ToBeFocusedAsync();
            await page.Keyboard.PressAsync("Escape");
            await Expect(queue).ToBeFocusedAsync();

            await page.Keyboard.PressAsync("Control+k");
            await palette.GetByRole(AriaRole.Searchbox).FillAsync("even");
            await Expect(palette.GetByRole(AriaRole.Link, new() { Name = "events" })).ToBeVisibleAsync();
            await page.Keyboard.PressAsync("Enter");
            await page.GetByRole(AriaRole.Link, new() { Name = "west", Exact = true }).PressAsync("Enter");
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "events / west" })).ToBeVisibleAsync();
            var link = page.Url;
            await page.OpenExplorerAsync(link + "&deliveryToken=never-store-me&sequence=63");
            await trigger.ClickAsync();
            await palette.GetByRole(AriaRole.Button, new() { Name = "Add to favourites" }).PressAsync("Enter");
            await Expect(palette.GetByRole(AriaRole.Button, new() { Name = "Remove from favourites" })).ToBeFocusedAsync();
            await palette.GetByRole(AriaRole.Button, new() { Name = "Connection" }).PressAsync("Enter");
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "Connection", Exact = true })).ToBeVisibleAsync();
            await page.ReloadExplorerAsync();
            await trigger.ClickAsync();
            var favourites = palette.GetByRole(AriaRole.Group, new() { Name = "Favourites" });
            var recent = palette.GetByRole(AriaRole.Group, new() { Name = "Recent" });
            await Expect(recent.GetByRole(AriaRole.Link).First).ToHaveTextAsync("Subscription: events / west");
            await favourites.GetByRole(AriaRole.Link).PressAsync("Enter");
            await Expect(page).ToHaveURLAsync(link);
            var stored = await page.EvaluateAsync<string>("() => JSON.stringify(localStorage)");
            Assert.DoesNotContain("never-store-me", stored);
            Assert.DoesNotContain("sequence", stored);
        });

    [Fact]
    public Task PagesAndFiltersLargeDirectoriesWithoutRetargetingADeletedFavourite() =>
        BrowserBroker.RunAsync(output, sqlite: false, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            var admin = new ServiceBusAdministrationClient(
                $"Endpoint=sb://{new Uri(page.Url).Authority};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
            for (var i = 0; i < 200; i++)
            {
                await admin.CreateQueueAsync($"sample-{i:D3}");
            }

            var trigger = page.GetByRole(AriaRole.Button, new() { Name = "Commands" });
            var palette = page.GetByRole(AriaRole.Dialog, new() { Name = "Command palette" });
            await trigger.ClickAsync();
            await palette.GetByText("Workspace preferences").ClickAsync();
            await palette.GetByLabel("Palette page size").SelectOptionAsync("10");
            var search = palette.GetByRole(AriaRole.Searchbox);
            await search.FillAsync("sample-");
            await Expect(palette.GetByRole(AriaRole.Link)).ToHaveCountAsync(10);
            await palette.GetByRole(AriaRole.Button, new() { Name = "Next" }).ClickAsync();
            await Expect(palette.GetByRole(AriaRole.Link).First).ToHaveTextAsync("sample-010");
            await search.FillAsync("sample-19");
            await search.FillAsync("sample-199");
            await Expect(palette.GetByRole(AriaRole.Link)).ToHaveTextAsync("sample-199");
            await search.PressAsync("Enter");
            await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "sample-199" })).ToBeVisibleAsync();
            await trigger.ClickAsync();
            await palette.GetByRole(AriaRole.Button, new() { Name = "Add to favourites" }).ClickAsync();
            await admin.DeleteQueueAsync("sample-199");
            await admin.CreateQueueAsync("sample-199");
            await palette.GetByRole(AriaRole.Button, new() { Name = "Entities", Exact = true }).ClickAsync();
            await Expect(page).ToHaveURLAsync(new Uri(new Uri(page.Url), "/$explorer/entities").AbsoluteUri);
            await trigger.ClickAsync();
            var favourites = palette.GetByRole(AriaRole.Group, new() { Name = "Favourites" });
            await favourites.GetByRole(AriaRole.Link).ClickAsync();
            await Expect(page.GetByText("This entity was removed or recreated.")).ToBeVisibleAsync();
            await trigger.ClickAsync();
            await favourites.GetByRole(AriaRole.Button, new() { Name = "Remove from favourites" }).ClickAsync();
            await Expect(favourites).ToHaveCountAsync(0);
        });

    [Fact]
    public Task PreferencesSurviveReloadAndFollowTheEntityRefreshControl() =>
        BrowserBroker.RunAsync(output, sqlite: true, async broker =>
        {
            var page = broker.Page;
            await page.OpenExplorerAsync("/$explorer/entities");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Commands" })).ToBeEnabledAsync();
            await page.GetByRole(AriaRole.Link, new() { Name = "orders", Exact = true }).ClickAsync();
            var trigger = page.GetByRole(AriaRole.Button, new() { Name = "Commands" });
            await trigger.ClickAsync();
            await page.GetByText("Workspace preferences").ClickAsync();
            await page.GetByRole(AriaRole.Combobox, new() { Name = "Theme" }).SelectOptionAsync("Dark");
            await page.GetByLabel("Density").SelectOptionAsync("Compact");
            await page.GetByLabel("Palette page size").SelectOptionAsync("50");
            await page.GetByLabel("Entity refresh").SelectOptionAsync("on");
            await page.GetByLabel("Count timestamps").SelectOptionAsync("Local");
            await page.GetByLabel("Navigation width").PressAsync("ArrowRight");
            await page.Keyboard.PressAsync("Escape");
            await page.ReloadExplorerAsync();
            await Expect(trigger).ToBeEnabledAsync();
            await Expect(page.Locator("html")).ToHaveCSSAsync("color-scheme", "dark");
            await Expect(page.Locator("html")).ToHaveAttributeAsync("data-density", "Compact");
            await Expect(page.Locator(".directory")).ToHaveCSSAsync("width", "256px");
            var timestamp = page.Locator(".count-meta time");
            await Expect(timestamp).ToHaveTextAsync(await timestamp.EvaluateAsync<string>(
                "t => new Date(t.dateTime).toLocaleTimeString(undefined, { timeZoneName: 'short' })"));
            var refresh = page.Locator("#entity-auto-refresh");
            await Expect(refresh).ToBeCheckedAsync();
            await refresh.UncheckAsync();
            await trigger.ClickAsync();
            await page.GetByText("Workspace preferences").ClickAsync();
            await Expect(page.GetByLabel("Entity refresh")).ToHaveValueAsync("off");
            await Expect(page.GetByLabel("Palette page size")).ToHaveValueAsync("50");
            await Expect(page.GetByLabel("Count timestamps")).ToHaveValueAsync("Local");
        });
}
