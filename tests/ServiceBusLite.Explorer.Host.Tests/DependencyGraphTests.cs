using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Explorer.Host.Tests;

public sealed class DependencyGraphTests
{
    [Fact]
    public void Shared_entities_are_one_node_and_same_label_clients_remain_distinct()
    {
        var now = DateTimeOffset.UtcNow;
        var activity = new ConnectionActivity(
            [new(1, null, now, now, "worker"), new(2, null, now, now, "worker")],
            2,
            [
                new(1, 1, 1, "Receiver", "orders", now, 0),
                new(2, 2, 2, "Receiver", "orders", now, 0),
            ],
            false
        );
        var edges = DependencyGraph.Build([], activity, now);
        var graph = new DependencyLayout(edges);
        Assert.Equal(3, graph.Nodes.Count);
        Assert.Single(graph.Nodes, n => n.Name == "orders");
        Assert.Contains(graph.Nodes, n => n.Name == "worker (client 1)");
        Assert.Contains(graph.Nodes, n => n.Name == "worker (client 2)");
        Assert.Same(graph.Links[0].From, graph.Links[1].From);
    }

    [Fact]
    public void Projection_distinguishes_configured_attached_and_recent_and_keeps_duplicate_clients_distinct()
    {
        var now = DateTimeOffset.UtcNow;
        EntitySummary[] entities =
        [
            new(
                new(EntityKind.Queue, "sorting", Guid.NewGuid()),
                false,
                true,
                true,
                true,
                ForwardTo: "sink"
            ),
            new(
                new(EntityKind.Subscription, "tracking", Guid.NewGuid(), "orders"),
                false,
                true,
                false,
                true
            ),
        ];
        var activity = new ConnectionActivity(
            [new(1, "same-hash", now, now), new(2, "same-hash", now, now)],
            2,
            [
                new(10, 1, 3, "Receiver", "sorting", now, 0),
                new(11, 2, 4, "Receiver", "sorting", now, 1),
            ],
            false
        );

        var edges = DependencyGraph.Build(entities, activity, now);
        Assert.Contains(edges, e =>
            e.From == "sorting" && e.To == "sink" && e.State == "Configured"
        );
        Assert.Contains(edges, e => e.From == "orders" && e.To == "orders/Subscriptions/tracking");
        Assert.Contains(edges, e => e.To == "Anonymous client 1" && e.State == "Attached");
        Assert.Contains(edges, e =>
            e.To == "Anonymous client 2" && e.State == "Attached · recent activity"
        );
        Assert.DoesNotContain(edges, e => e.To.Contains("same-hash", StringComparison.Ordinal));
        Assert.Equal(2, edges.Count(e => DependencyGraph.Matches(e, "anonymous")));
        Assert.DoesNotContain(edges, e => DependencyGraph.Matches(e, "not-present"));
    }

    [Fact]
    public void Filtering_can_find_a_path_after_the_first_hundred_and_detach_removes_only_the_link()
    {
        var entities = Enumerable
            .Range(0, 150)
            .Select(i => new EntitySummary(
                new(EntityKind.Queue, $"queue-{i:D3}", Guid.NewGuid()),
                false,
                true,
                true,
                true,
                ForwardTo: $"target-{i:D3}"
            ))
            .ToArray();
        var now = DateTimeOffset.UtcNow;
        var activity = new ConnectionActivity(
            [],
            1,
            [new(1, 1, 1, "Receiver", "queue-149", now, 0)],
            false
        );
        var attached = DependencyGraph
            .Build(entities, activity, now)
            .Where(e => DependencyGraph.Matches(e, "queue-149"))
            .ToArray();
        Assert.Equal(2, attached.Length);
        Assert.Contains(attached, e => e.State == "Attached");
        var detached = DependencyGraph
            .Build(entities, null, now)
            .Where(e => DependencyGraph.Matches(e, "queue-149"))
            .ToArray();
        Assert.Single(detached);
        Assert.Equal("Configured", detached[0].State);
    }

    [Fact]
    public async Task View_renders_keyboard_accessible_filter_and_equivalent_paths_and_entity_tables()
    {
        await using var services = new ServiceCollection()
            .AddLogging()
            .AddSingleton<IManagementReader>(new Reader())
            .BuildServiceProvider();
        await using var renderer = new HtmlRenderer(
            services,
            services.GetRequiredService<ILoggerFactory>()
        );
        var html = await renderer.Dispatcher.InvokeAsync(async () =>
            (await renderer.RenderComponentAsync<Dependencies>()).ToHtmlString()
        );
        Assert.Contains("for=\"dependency-filter\"", html, StringComparison.Ordinal);
        Assert.Contains("type=\"search\"", html, StringComparison.Ordinal);
        Assert.Contains("Equivalent paths table", html, StringComparison.Ordinal);
        Assert.Contains("aria-label=\"Dependency paths\"", html, StringComparison.Ordinal);
        Assert.Contains("aria-hidden=\"true\"", html, StringComparison.Ordinal);
        Assert.Contains("sorting", html, StringComparison.Ordinal);
        Assert.Contains("sink", html, StringComparison.Ordinal);
        Assert.Contains("Configured", html, StringComparison.Ordinal);
        Assert.Contains("Required", html, StringComparison.Ordinal);
        Assert.Contains("Unavailable", html, StringComparison.Ordinal);
    }

    private sealed class Reader : IManagementReader
    {
        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "memory", DateTimeOffset.UtcNow));

        public Task<EntityPage> ListEntitiesAsync(
            EntityQuery query,
            CancellationToken cancellationToken
        ) =>
            Task.FromResult(
                query.Kind == EntityKind.Queue
                    ? new EntityPage([
                        new(
                            new(EntityKind.Queue, "sorting", Guid.Empty),
                            false,
                            true,
                            true,
                            true,
                            RequiresSession: true,
                            ForwardTo: "sink"
                        ),
                    ])
                    : new EntityPage([])
            );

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
