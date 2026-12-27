using Microsoft.Playwright;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;
using Xunit.Abstractions;
using static Microsoft.Playwright.Assertions;

namespace ServiceBusLite.UI.Tests;

public sealed class DependencyBrowserTests(ITestOutputHelper output)
{
    [Fact]
    public Task Keyboard_filter_reaches_entities_after_the_first_five_hundred() =>
        BrowserBroker.RunWithReaderAsync(output, new GraphReader("queue", 650), async (page, _) =>
        {
            await page.OpenExplorerAsync("/$explorer/dependencies");
            await Expect(page.GetByText("Partial snapshot:", new() { Exact = false }))
                .ToBeVisibleAsync(new() { Timeout = 15000 });
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" }))
                .ToBeEnabledAsync(new() { Timeout = 15000 });
            var filter = page.GetByRole(
                AriaRole.Searchbox,
                new() { Name = "Filter graph and table" }
            );
            await filter.FocusAsync();
            await Expect(filter).ToBeFocusedAsync();
            await filter.FillAsync("queue-649");
            await filter.PressAsync("Enter");
            var paths = page.GetByRole(AriaRole.Region, new() { Name = "Dependency paths" });
            await Expect(paths.GetByText("queue-649", new() { Exact = true })).ToBeVisibleAsync();
            await Expect(paths.GetByText("target-649", new() { Exact = true })).ToBeVisibleAsync();
            await Expect(page.Locator(".dependency-graph svg line")).ToHaveCountAsync(1);
            await filter.PressAsync("Tab");
            await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Apply filter" }))
                .ToBeFocusedAsync();
            await filter.FillAsync("target-648");
            await filter.PressAsync("Enter");
            await Expect(paths.GetByText("queue-648", new() { Exact = true })).ToBeVisibleAsync();
        });

    [Fact]
    public async Task View_recovers_after_management_endpoint_restarts()
    {
        var instance = $"dep-{Guid.NewGuid():N}"[..16];
        var server = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = new GraphReader("before", 1),
            }
        );
        try
        {
            await using var explorer = await ExplorerHostServer.StartAsync(
                new ExplorerHostOptions
                {
                    Port = 0,
                    LocalManagement = new LocalManagementClientOptions
                    {
                        Instance = instance,
                        ConnectTimeout = TimeSpan.FromSeconds(1),
                    },
                }
            );
            using var playwright = await Playwright.CreateAsync();
            await using var browser = await playwright.Chromium.LaunchAsync();
            await using var context = await browser.NewContextAsync(
                new() { BaseURL = explorer.Endpoint.AbsoluteUri }
            );
            var page = await context.NewPageAsync();
            await page.OpenExplorerAsync("/$explorer/dependencies");
            var paths = page.GetByRole(AriaRole.Region, new() { Name = "Dependency paths" });
            await Expect(paths.GetByText("before-000", new() { Exact = true })).ToBeVisibleAsync();
            await server.DisposeAsync();
            await Expect(page.GetByText("Could not refresh dependencies.", new() { Exact = false }))
                .ToContainTextAsync("Could not refresh", new() { Timeout = 15000 });
            server = await LocalManagementServer.StartAsync(
                new LocalManagementServerOptions
                {
                    Enabled = true,
                    Instance = instance,
                    Reader = new GraphReader("after", 1),
                }
            );
            await Expect(paths.GetByText("after-000", new() { Exact = true }))
                .ToBeVisibleAsync(new() { Timeout = 20000 });
            await Expect(paths.GetByText("before-000", new() { Exact = true })).ToHaveCountAsync(0);
        }
        finally
        {
            await server.DisposeAsync();
        }
    }

    private sealed class GraphReader(string prefix, int count) : IManagementReader
    {
        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "memory", DateTimeOffset.UtcNow));

        public Task<EntityPage> ListEntitiesAsync(
            EntityQuery query,
            CancellationToken cancellationToken
        )
        {
            if (query.Kind != EntityKind.Queue)
            {
                return Task.FromResult(new EntityPage([]));
            }
            var matching = Enumerable
                .Range(0, count)
                .Select(i => new EntitySummary(
                    new(EntityKind.Queue, $"{prefix}-{i:D3}", Guid.Empty),
                    false,
                    true,
                    true,
                    true,
                    ForwardTo: $"target-{i:D3}"
                ))
                .Where(entity =>
                    (
                        query.Search is null
                        || entity.Id.Name.Contains(query.Search, StringComparison.OrdinalIgnoreCase)
                    )
                    && (
                        query.Continuation is null
                        || string.Compare(
                            entity.Id.Name,
                            query.Continuation,
                            StringComparison.OrdinalIgnoreCase
                        ) > 0
                    )
                )
                .Take(query.Limit + 1)
                .ToArray();
            return Task.FromResult(
                matching.Length > query.Limit
                    ? new EntityPage(matching[..query.Limit], matching[query.Limit - 1].Id.Name)
                    : new EntityPage(matching)
            );
        }

        public Task<MessageCounts> GetCountsAsync(
            EntityId entity,
            CancellationToken cancellationToken
        ) => Task.FromResult(new MessageCounts(0, 0, 0, 0, 0, DateTimeOffset.UtcNow));

        public Task<MessagePage> ListMessagesAsync(
            MessageQuery query,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public Task<MessageDetail> GetMessageAsync(
            MessageKey key,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();
    }
}
